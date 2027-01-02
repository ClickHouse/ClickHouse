#pragma once

#include <Common/DynamicLoader/ElfTypes.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <base/sanitizer_defs.h>

#include <cstddef>
#include <functional>
#include <span>
#include <string>
#include <utility>
#include <vector>


namespace DB::DynamicLinker
{

/** Call a function of a loaded object: an initializer, a finalizer, an IFUNC resolver, or a function pointer
  * returned by `DynamicLoader::getSymbol`. Every call into loaded code must go through it.
  * Clang CFI (`cfi-icall`) checks an indirect call against the type tables of the statically linked host, and code
  * mapped at run time is never in them, so a checked call traps. UBSan's `-fsanitize=function` reads a type
  * signature right before the entry, which loaded code does not have (and may be the start of a mapping).
  * The checks are disabled only for this call: the loader has validated that the address is executable code
  * of a loaded object, and the caller is responsible for the function type, as with `dlsym`.
  */
template <typename F, typename... Args>
NO_SANITIZE_UNDEFINED __attribute__((no_sanitize("cfi-icall"))) inline decltype(auto) callLoadedFunction(F function, Args &&... args)
{
    return function(std::forward<Args>(args)...);
}

/// A version constraint attached to an imported symbol, e.g. it wants "memcpy" specifically at version "GLIBC_2.14".
struct VersionRequirement
{
    const char * name = nullptr;    /// nullptr means "any version" (an unversioned reference).
    bool weak = false;              /// A weak requirement may go unsatisfied without an error.
};

class LoadedLibrary;

/// The outcome of resolving a symbol name across a set of libraries.
struct ResolvedSymbol
{
    const LoadedLibrary * library = nullptr;    /// The library that defines the symbol (null for a host-provided one).
    const Symbol * symbol = nullptr;            /// The symbol table entry in that library (null for a host-provided one).
    void * address = nullptr;                   /// Run-time address of the symbol itself. For an indirect function (IFUNC)
                                                /// this is the address of its resolver, see `finalAddress`.
    bool found = false;                         /// Whether a definition was found at all (address may legitimately be null).

    explicit operator bool() const { return found; }

    /// Whether the definition is an indirect function, whose real address is chosen by running its resolver.
    [[nodiscard]] bool isIndirectFunction() const { return symbol != nullptr && symbol->isIndirectFunction(); }

    /// The address a caller must use: for an indirect function this runs its resolver, which is only valid
    /// once the defining library has had its ordinary relocations applied.
    [[nodiscard]] void * finalAddress() const;
};

/// Called by relocation code to find where an imported symbol lives, searching the whole load scope.
using SymbolResolver = std::function<ResolvedSymbol(const char * name, const VersionRequirement & version)>;

/** One shared object mapped into memory and prepared for use.
  *
  * The lifecycle, driven by DynamicLoader, is:
  *   1. map()                - reserve address space and map the PT_LOAD segments.
  *   2. parseDynamicSection() - locate the string/symbol/relocation/hash/version/TLS tables.
  *   3. (DynamicLoader loads dependencies named by neededLibraries())
  *   4. applyRelocations()   - patch the GOT/data using a resolver over the whole scope, except for the
  *                             relocations that need an indirect function (IFUNC) resolver to be run.
  *      applyIndirectRelocations() - apply those, once every object of the scope went through the step above.
  *   5. protectReadOnlyRelocations() - re-protect the RELRO region.
  *   6. runInitializers()    - call DT_INIT and the DT_INIT_ARRAY functions.
  * and on teardown:
  *   7. runFinalizers()      - call DT_FINI_ARRAY and DT_FINI.
  *   8. unmap()              - release the address space.
  */
class LoadedLibrary
{
public:
    LoadedLibrary(std::string path_, std::string requested_name_);
    ~LoadedLibrary();

    LoadedLibrary(const LoadedLibrary &) = delete;
    LoadedLibrary & operator=(const LoadedLibrary &) = delete;

    /// Steps 1-2. Reads the file, maps segments, and parses the dynamic section.
    void mapAndParse();

    /// The library names this object requires (from DT_NEEDED), to be loaded by DynamicLoader.
    [[nodiscard]] const std::vector<std::string> & neededLibraries() const { return needed_libraries; }

    /// The directories of DT_RUNPATH, with `$ORIGIN` not expanded yet. They apply to the direct dependencies of
    /// this object only.
    [[nodiscard]] bool hasRunPath() const { return has_run_path; }
    [[nodiscard]] const std::vector<std::string> & runPaths() const { return run_paths; }

    /// The directories of DT_RPATH, with `$ORIGIN` not expanded yet; empty if the object has DT_RUNPATH. Unlike
    /// DT_RUNPATH, they apply to the whole dependency tree loaded through this object.
    [[nodiscard]] const std::vector<std::string> & legacyRunPaths() const { return legacy_run_paths; }

    /// The canonical name this object advertises (DT_SONAME), or its requested name if it has none.
    [[nodiscard]] const std::string & sharedObjectName() const { return shared_object_name; }
    [[nodiscard]] const std::string & path() const { return file_path; }

    /// Step 4. `resolver` maps an imported name to its definition anywhere in the load scope.
    /// Relocations that require running an indirect function (IFUNC) resolver are only collected here: a
    /// resolver is code of a library, and it may run only after the ordinary relocations of that library
    /// (and of everything else in the scope) are applied. `applyIndirectRelocations` finishes the job.
    /// `before_indirect_function_resolver` is called with the object that defines an indirect function right before
    /// its resolver runs, so that the caller can finish relocating that object and its dependencies first.
    void applyRelocations(const SymbolResolver & resolver);
    void applyIndirectRelocations(
        const SymbolResolver & resolver, const std::function<void(const LoadedLibrary *)> & before_indirect_function_resolver);

    /// Step 5. Make the RELRO ("relocations read-only") region read-only to harden the GOT.
    void protectReadOnlyRelocations();

    /// Steps 6/7. Run/undo static initializers and finalizers. Idempotent. Finalizers run only if the
    /// initializers have completed. A throwing finalizer does not prevent the others from running.
    ///
    /// The loader does not register the unwind tables of loaded objects, so an exception cannot propagate through
    /// a frame of a loaded object: it terminates the process. Initializers, finalizers, and every host function
    /// a loaded object calls (see `DynamicLoader::provideSymbol`) must not let an exception escape.
    ///
    /// The entries of `DT_INIT_ARRAY` and `DT_FINI_ARRAY` are relocated pointers, and ordinary ELF interposition can
    /// bind them to the code of another object of the scope or to a function the host provides, so each entry
    /// must be either within an executable segment of this object or accepted by `is_code_in_scope`.
    void runInitializers(const std::function<bool(uint64_t)> & is_code_in_scope);
    void runFinalizers();

    /// Whether `address` is within an executable loadable segment of this object.
    [[nodiscard]] bool isExecutableAddress(uint64_t address) const { return isAccessible(address, 1, Access::Execute); }

    /// Look up a symbol defined by this object only (used both by dlsym and by the scope-wide resolver).
    ResolvedSymbol lookup(const char * name, const VersionRequirement & version) const;

    /// Turn a symbol of this object into the address a caller must use, calling the IFUNC resolver for
    /// indirect functions.
    [[nodiscard]] void * addressOfSymbol(const Symbol & symbol) const;

    /// The run-time address of a defined symbol, without calling an IFUNC resolver: the link-time value
    /// adjusted by `load_bias`, except for an absolute (`SHN_ABS`) symbol, whose value is used as is.
    [[nodiscard]] uint64_t runtimeValueOfSymbol(const Symbol & symbol) const
    {
        return symbol.isAbsolute() ? symbol.value : load_bias + symbol.value;
    }

    /// The version name an imported symbol requires (for the resolver to match against), or nullptr.
    [[nodiscard]] VersionRequirement importedSymbolVersion(uint32_t symbol_index) const;

    /// TLS accounting. A library with a PT_TLS segment registers itself and gets a module id in mapAndParse().
    [[nodiscard]] bool hasThreadLocalStorage() const { return tls_memory_size != 0; }
    [[nodiscard]] uint64_t threadLocalStorageModuleID() const { return tls_module_id; }
    [[nodiscard]] uint64_t threadLocalStorageSize() const { return tls_memory_size; }

    /// The number of handles returned by `DynamicLoader::open` for this object that are not closed yet.
    /// An object stays loaded while it is open itself or reachable from an open object, see `DynamicLoader::close`.
    void incrementOpenCount() { ++open_count; }
    void decrementOpenCount() { --open_count; }
    [[nodiscard]] size_t openCount() const { return open_count; }

    /// The object's direct dependencies (one per DT_NEEDED). Filled in by DynamicLoader.
    std::vector<LoadedLibrary *> & dependencyList() { return dependency_list; }
    [[nodiscard]] const std::vector<LoadedLibrary *> & dependencyList() const { return dependency_list; }

    /// Every other object that a relocation of this object was bound to. A relocation may bind to an object
    /// outside of the dependency closure of this object (e.g. to the object that was opened, if it comes first in
    /// the scope), so this object must keep each of them loaded for as long as it is loaded itself.
    [[nodiscard]] const UnorderedSetWithMemoryTracking<const LoadedLibrary *> & relocationDependencies() const
    {
        return relocation_dependencies;
    }

private:
    std::string file_path;              /// Absolute path we loaded from.
    std::string requested_name;         /// The name the caller / DT_NEEDED asked for.
    std::string shared_object_name;     /// DT_SONAME (falls back to requested_name).

    /// Mapping.
    std::byte * load_address = nullptr; /// Start of the reserved region we mapped the object into.
    size_t mapped_size = 0;             /// Size of that reserved region.
    uint64_t load_bias = 0;             /// Added to every link-time address to get a run-time address.

    /// The run-time address ranges of the `PT_LOAD` segments, exactly as described by the program headers.
    /// Every table, string and relocation target named by the (untrusted) dynamic section is checked to lie
    /// within one of them before it is accessed.
    /// `page_begin`/`page_end` are the pages the segment is mapped to: a segment mapped later replaces the pages
    /// it shares with this one. The ranges are kept in the order of mapping.
    struct MappedRange
    {
        uint64_t begin = 0;
        uint64_t end = 0;
        uint64_t page_begin = 0;
        uint64_t page_end = 0;
        bool readable = false;
        bool writable = false;
        bool executable = false;
    };
    std::vector<MappedRange> mapped_ranges;

    /// The RELRO region (page-aligned), if any.
    std::byte * relro_start = nullptr;
    size_t relro_size = 0;

    /// Dynamic linking tables (all pointers already adjusted by load_bias).
    const char * string_table = nullptr;
    size_t string_table_size = 0;
    const Symbol * symbol_table = nullptr;

    const RelocationWithAddend * rela_relocations = nullptr;
    size_t rela_relocations_count = 0;
    const RelocationWithAddend * plt_relocations = nullptr;
    size_t plt_relocations_count = 0;
    const uint64_t * relr_relocations = nullptr;
    size_t relr_relocations_count = 0;

    /// Symbol hash tables (we use whichever is present to look symbols up quickly).
    const uint32_t * gnu_hash_table = nullptr;
    const uint32_t * sysv_hash_table = nullptr;
    size_t symbol_count = 0;            /// Total symbols (derived from the hash table).

    /// Symbol versioning tables.
    const uint16_t * version_symbols = nullptr;         /// DT_VERSYM: one version index per symbol.
    std::vector<std::string> version_names_by_index;    /// version index -> version name.

    /// Initializers / finalizers.
    /// Like glibc, we pass the arguments and the environment of the process `(argc, argv, envp)` to initializers;
    /// a plain `void()` initializer simply ignores them.
    using Initializer = void (*)(int, char **, char **);
    using Finalizer = void (*)();
    Initializer init_function = nullptr;
    Finalizer fini_function = nullptr;
    std::span<const Initializer> init_array;
    std::span<const Finalizer> fini_array;

    /// Thread-local storage template (the bytes copied into each thread's TLS block).
    std::span<const std::byte> tls_template;
    size_t tls_memory_size = 0;
    size_t tls_alignment = 1;
    uint64_t tls_module_id = 0;

    std::vector<std::string> needed_libraries;
    bool has_run_path = false;
    std::vector<std::string> run_paths;
    std::vector<std::string> legacy_run_paths;
    std::vector<LoadedLibrary *> dependency_list;
    UnorderedSetWithMemoryTracking<const LoadedLibrary *> relocation_dependencies;

    /// Relocations against an indirect function, left by `applyRelocations` for `applyIndirectRelocations`.
    std::vector<const RelocationWithAddend *> deferred_indirect_relocations;

    bool text_relocations = false;      /// DT_TEXTREL: relocations write into read-only code.
    bool symbolic_binding = false;      /// DT_SYMBOLIC or DF_SYMBOLIC: references bind to own definitions first.
    bool initializers_ran = false;      /// Every initializer has completed.
    bool finalizers_ran = false;
    size_t open_count = 0;

    /// Helpers used by mapAndParse().
    /// `guard_branches`: map executable segments as guarded pages for branch target identification (AArch64).
    void mapSegments(bool guard_branches, int file_descriptor, uint64_t file_size, const ProgramHeader * program_headers, size_t program_header_count);
    void parseDynamicSection(const DynamicEntry * dynamic_section, size_t dynamic_entries_count);
    void buildVersionIndex(
        const void * version_definitions, uint16_t definitions_count,
        const void * version_needs, uint16_t needs_count);
    [[nodiscard]] size_t countSymbols() const;

    /// Throws `CANNOT_PARSE_ELF` unless `size` bytes starting at `address` lie within a single loadable segment
    /// that is readable (and writable, if `writable` is set). `what` names the data for the error message.
    void checkMapped(uint64_t address, uint64_t size, bool writable, const char * what) const;
    /// Throws `CANNOT_PARSE_ELF` unless `address` is within an executable loadable segment.
    void checkExecutable(uint64_t address, const char * what) const;

    /// Whether `size` bytes starting at `address` lie within a single loadable segment and are accessible as
    /// requested in the final mapping (taking into account the segments mapped later over shared pages).
    enum class Access : uint8_t
    {
        Read,
        Write,
        Execute,
    };
    [[nodiscard]] bool isAccessible(uint64_t address, uint64_t size, Access access) const;
    void checkMapped(const void * address, uint64_t size, bool writable, const char * what) const
    {
        checkMapped(reinterpret_cast<uint64_t>(address), size, writable, what);
    }

    /// The string at `offset` in the string table, or an exception if the offset is out of bounds.
    [[nodiscard]] const char * stringAt(uint64_t offset) const;

    /// The symbol table entry at `index`, or an exception if the index is out of bounds.
    [[nodiscard]] const Symbol & symbolAt(uint32_t index) const;

    /// Helpers used by lookup(). Walks the appropriate hash chain, honoring symbol versioning.
    const Symbol * findDefinedSymbol(const char * name, const VersionRequirement & version) const;
    [[nodiscard]] const char * symbolName(const Symbol & symbol) const { return stringAt(symbol.name_offset); }
    [[nodiscard]] const char * versionNameOfSymbol(uint32_t symbol_index) const;

    /// Relocation helpers.
    /// Also records the defining object in `relocation_dependencies`.
    [[nodiscard]] ResolvedSymbol resolveForRelocation(uint32_t symbol_index, const SymbolResolver & resolver, bool is_copy = false);
    /// Returns false if the relocation needs an indirect function resolver while `allow_indirect` is not set.
    bool applyOneRelocation(
        const RelocationWithAddend & relocation, const SymbolResolver & resolver, bool allow_indirect,
        const std::function<void(const LoadedLibrary *)> & before_indirect_function_resolver);
    void applyCompactRelativeRelocations();
};

}
