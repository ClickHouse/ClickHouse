#pragma once

#include <Common/DynamicLoader/LoadedLibrary.h>

#include <map>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>


namespace DB::DynamicLinker
{

/** A self-contained dynamic loader: it can map a shared library (a ".so" built for the ordinary glibc
  * toolchain), wire up its relocations, load and link its dependencies recursively, and let you call
  * functions from it - all while living as a plain library inside a *statically linked* host binary that
  * has no dynamic linker of its own.
  *
  * It is deliberately independent of the host: a loaded library does not see, and must not use, any symbol
  * from the host program. Everything the library needs it must bring with it - if it calls malloc it must
  * pull in a C library of its own, which this loader will load and link just like any other dependency.
  *
  * Assumptions and limitations (see also ThreadLocalStorage.h):
  *   - The library must be well contained: memory it hands you must be released by its own functions, not
  *     by the host's free(), because the host and the loaded library have separate C runtimes.
  *   - Symbols are resolved within the opened library's own dependency closure, then against the table of
  *     symbols the host explicitly provides (see provideSymbol) - never against the host's own symbols.
  *   - Only the general-dynamic TLS model is supported. Initial-exec thread-local variables are rejected.
  *     This is why glibc's own libc.so.6 (which uses initial-exec TLS and imports the dynamic linker's
  *     private ABI) cannot be loaded as-is; a well-contained library with its own minimal runtime can.
  *
  * The public interface mirrors the familiar dlopen/dlsym/dlclose trio, spelled out in full.
  */
class DynamicLoader
{
public:
    struct Options
    {
        /// Make the host's memcpy/memmove/memset/memcmp available to loaded libraries. These are stateless and
        /// safe to share across the host/library runtime boundary, and are commonly needed even by tiny libraries.
        bool provide_host_memory_functions = true;

        /// Extra directories searched for dependencies, tried before the default system directories.
        std::vector<std::string> search_paths;

        /// Names of libraries (as written in DT_NEEDED, e.g. "libc.so.6") that are not loaded at all, because the host
        /// provides their symbols itself (see provideSymbol). This lets a library built against a system C runtime be
        /// linked against the C runtime of the host, so that there is only one C runtime in the process.
        std::vector<std::string> libraries_provided_by_host;
    };

    DynamicLoader() : DynamicLoader(Options{}) {}
    explicit DynamicLoader(Options options_);
    ~DynamicLoader();

    DynamicLoader(const DynamicLoader &) = delete;
    DynamicLoader & operator=(const DynamicLoader &) = delete;

    /// Register a symbol the host supplies to loaded libraries (e.g. a shim for a runtime the library expects).
    /// Used as the last resort when resolving imports, after the library's own dependency closure.
    /// A provided function must not let an exception escape into the loaded code that called it: the unwind tables
    /// of loaded objects are not registered, so the exception would terminate the process.
    /// `__tls_get_addr` cannot be provided: it always resolves to the loader's own implementation.
    void provideSymbol(const std::string & name, void * address);

    /// Add a directory to the front of the dependency search path.
    void addSearchPath(const std::string & directory);

    /// The counterpart of dlopen: map the library at `path`, load its dependencies, relocate, run its
    /// initializers, and return an opaque handle. Repeated opens of the same object share one instance.
    ///
    /// `open` and `close` must not be called from code of a loaded library that runs inside another `open` or
    /// `close` (an initializer or a finalizer, directly or through a provided host symbol): such a nested call
    /// would see objects that are not fully initialized yet, or tear down objects the outer call is still using.
    /// A nested call throws instead.
    ///
    /// "The same object" means the same file: every dependency is first resolved to a canonical path through
    /// the search path of the object that refers to it, and only then deduplicated. Two different files that
    /// merely share a name (or a DT_SONAME) are two different objects.
    ///
    /// The call is transactional: if it throws, every object it has mapped is unloaded again, so the loader is
    /// left exactly as it was and the call can be retried (e.g. after fixing the search path).
    LoadedLibrary * open(const std::string & path);

    /// The counterpart of dlsym: find `name` in the library and its dependency closure. Returns nullptr if
    /// the symbol is not defined (an undefined-but-declared symbol is treated as absent).
    void * getSymbol(LoadedLibrary * library, const std::string & name);

    /// Convenience wrapper that casts the result of getSymbol to a function/object pointer type.
    /// Call a function obtained this way with `callLoadedFunction`: a plain indirect call traps in a CFI build.
    template <typename Pointer>
    Pointer getSymbol(LoadedLibrary * library, const std::string & name)
    {
        return reinterpret_cast<Pointer>(getSymbol(library, name));
    }

    /// The counterpart of dlclose: release one handle returned by `open`. Every object that is neither open nor
    /// reachable from an open object (through its dependencies or the objects its relocations are bound to) then
    /// has its finalizers run and is unmapped.
    void close(LoadedLibrary * library);

private:
    Options options;

    /// The default system library directories for the host architecture (e.g. /usr/lib/aarch64-linux-gnu).
    std::vector<std::string> default_search_paths;
    std::vector<std::string> extra_search_paths;
    /// The directories of LD_LIBRARY_PATH, as it was when the loader was created.
    std::vector<std::string> environment_search_paths;

    /// Symbols the host provides, consulted only after a library's own dependency closure.
    std::unordered_map<std::string, void *> provided_symbols;

    /// Loaded objects, deduplicated by resolved real path. Every object here went through a successful `open`,
    /// so it is fully linked: its dependencies are loaded, it is relocated, and its initializers have run.
    std::map<std::string, std::unique_ptr<LoadedLibrary>> libraries_by_real_path;

    /// Set while `open`, `close`, or the destructor runs code that may call back into the loader (initializers
    /// and finalizers). Nested `open` and `close` calls are rejected while it is set.
    bool is_busy = false;

    /// Mark the loader busy; throw if it is busy already. The caller resets `is_busy` when it is done.
    void enter(const char * operation);

    /// Resolve a needed library name to an absolute path using run paths, options, and system directories.
    [[nodiscard]] std::string findLibrary(const std::string & name, const std::vector<std::string> & run_paths) const;

    /// Load one object (or return the already-loaded instance), mapping and parsing it but not yet relocating.
    /// An object that was not loaded before is appended to `newly_loaded`.
    LoadedLibrary * loadObject(
        const std::string & path, const std::string & requested_name, std::vector<LoadedLibrary *> & newly_loaded);

    /// Load `path` with its whole dependency closure, relocate the objects that were not loaded before, and
    /// run their initializers. Every object mapped along the way is appended to `newly_loaded`.
    LoadedLibrary * loadAndLink(const std::string & path, std::vector<LoadedLibrary *> & newly_loaded);

    /// Follow DT_NEEDED of every object in `newly_loaded` (which grows along the way), filling dependency lists.
    void buildDependencyClosure(std::vector<LoadedLibrary *> & newly_loaded);

    /// Resolve `name`/`version` across `scope` (a breadth-first dependency list), then the provided symbols.
    ResolvedSymbol resolveSymbol(
        const std::vector<LoadedLibrary *> & scope, const char * name, const VersionRequirement & version) const;

    /// Unmap `libraries_dependencies_first` (each object after the objects of the list it depends on or its
    /// relocations are bound to), running the finalizers of those whose initializers have completed. All the
    /// finalizers run, dependents first, before anything is unmapped, so a finalizer never runs against unmapped
    /// code or data. It does not allocate, so a failed `open` can always be rolled back.
    void unload(const std::vector<LoadedLibrary *> & libraries_dependencies_first) noexcept;

    /// The objects that are neither open nor reachable from an open object, dependencies first (as `unload` takes).
    [[nodiscard]] std::vector<LoadedLibrary *> collectUnreachable() const;
};

}
