#include <Common/DynamicLoader/DynamicLoader.h>
#include <Common/DynamicLoader/ThreadLocalStorage.h>

#include <Common/Exception.h>
#include <base/clickhouseGetEnv.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <cstring>
#include <deque>
#include <functional>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

#include <climits>
#include <cstdlib>
#include <unistd.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_DLOPEN;
    extern const int CANNOT_DLSYM;
}

namespace DynamicLinker
{

namespace
{
    /// The name of the helper that general-dynamic thread-local accesses call, see `ThreadLocalStorage.h`.
    constexpr std::string_view thread_local_storage_accessor_name = "__tls_get_addr";

    std::string directoryName(const std::string & path)
    {
        auto slash = path.find_last_of('/');
        return slash == std::string::npos ? std::string(".") : path.substr(0, slash);
    }

    std::string baseName(const std::string & path)
    {
        auto slash = path.find_last_of('/');
        return slash == std::string::npos ? path : path.substr(slash + 1);
    }

    /// Resolve `path` to a canonical absolute path, or return an empty string if it does not exist.
    std::string canonicalPath(const std::string & path)
    {
        char resolved[PATH_MAX];
        if (::realpath(path.c_str(), resolved) == nullptr)
            return {};
        return std::string(resolved);
    }

    /// Split a colon-separated path list (as in LD_LIBRARY_PATH) into its directories.
    std::vector<std::string> splitPathList(const char * list)
    {
        std::vector<std::string> result;
        if (list == nullptr)
            return result;
        const char * begin = list;
        while (true)
        {
            const char * colon = std::strchr(begin, ':');
            if (colon == nullptr)
            {
                if (*begin)
                    result.emplace_back(begin);
                break;
            }
            if (colon != begin)
                result.emplace_back(begin, colon);
            begin = colon + 1;
        }
        return result;
    }

    /// Expand the origin token (the directory of the loading object) inside a run path.
    /// Both spellings the system dynamic linker accepts are supported: `$ORIGIN` and `${ORIGIN}`.
    std::string expandOrigin(const std::string & run_path, const std::string & object_directory)
    {
        static constexpr std::string_view bare_token = "$ORIGIN";
        static constexpr std::string_view braced_token = "${ORIGIN}";
        std::string result;
        size_t position = 0;
        while (true)
        {
            size_t found = run_path.find('$', position);
            if (found == std::string::npos)
            {
                result.append(run_path, position, std::string::npos);
                break;
            }
            result.append(run_path, position, found - position);
            std::string_view rest = std::string_view(run_path).substr(found);
            if (rest.starts_with(braced_token))
            {
                result.append(object_directory);
                position = found + braced_token.size();
            }
            else if (rest.starts_with(bare_token))
            {
                result.append(object_directory);
                position = found + bare_token.size();
            }
            else
            {
                result.push_back('$');
                position = found + 1;
            }
        }
        return result;
    }

    /// The breadth-first list of an object and its whole dependency closure: the symbol resolution scope.
    std::vector<LoadedLibrary *> breadthFirstScope(LoadedLibrary * root)
    {
        std::vector<LoadedLibrary *> scope;
        std::unordered_set<const LoadedLibrary *> seen;
        std::deque<LoadedLibrary *> queue{root};
        seen.insert(root);
        while (!queue.empty())
        {
            LoadedLibrary * library = queue.front();
            queue.pop_front();
            scope.push_back(library);
            for (LoadedLibrary * dependency : library->dependencyList())
                if (seen.insert(dependency).second)
                    queue.push_back(dependency);
        }
        return scope;
    }

    void appendInDependencyOrder(
        LoadedLibrary * library, std::unordered_set<const LoadedLibrary *> & visited, std::vector<LoadedLibrary *> & order)
    {
        if (!visited.insert(library).second)
            return;
        for (LoadedLibrary * dependency : library->dependencyList())
            appendInDependencyOrder(dependency, visited, order);
        order.push_back(library);
    }

    /// The objects reachable from `roots` through `DT_NEEDED`, ordered so that every object comes after everything
    /// it depends on (a depth-first post-order). This is the order of initialization.
    std::vector<LoadedLibrary *> dependencyOrder(const std::vector<LoadedLibrary *> & roots)
    {
        std::vector<LoadedLibrary *> order;
        std::unordered_set<const LoadedLibrary *> visited;
        for (LoadedLibrary * root : roots)
            appendInDependencyOrder(root, visited, order);
        return order;
    }

    /// `libraries` reordered so that every object comes after those of them it depends on, either through
    /// `DT_NEEDED` or through the objects its relocations are bound to. Its reverse is the order of teardown: an
    /// object bound to a symbol of another one (e.g. a sibling dependency that comes later in the scope) may use it
    /// from its finalizer, so the provider of the symbol is finalized after it, like the system dynamic linker does.
    /// A `DT_NEEDED` dependency takes precedence: a relocation binding that would close a cycle with the edges
    /// accepted so far (e.g. a dependency bound to a symbol of its dependent) is ignored for the ordering.
    std::vector<LoadedLibrary *> inTeardownOrder(const std::vector<LoadedLibrary *> & libraries)
    {
        /// Every object reachable from `libraries` through either kind of edge, numbered.
        std::vector<LoadedLibrary *> nodes;
        std::unordered_map<const LoadedLibrary *, size_t> index_of;
        auto add_node = [&](const LoadedLibrary * library)
        {
            if (index_of.emplace(library, nodes.size()).second)
                /// Every object is owned by the loader, which may modify it: the set of relocation dependencies
                /// holds const pointers only because the object that records them never modifies them.
                nodes.push_back(const_cast<LoadedLibrary *>(library));
        };
        for (LoadedLibrary * library : libraries)
            add_node(library);
        /// A worklist: `add_node` appends to `nodes`, so it cannot be iterated with a range-based loop.
        size_t next_node = 0;
        while (next_node < nodes.size())
        {
            const LoadedLibrary * node = nodes[next_node];
            ++next_node;
            for (LoadedLibrary * dependency : node->dependencyList())
                add_node(dependency);
            for (const LoadedLibrary * dependency : node->relocationDependencies())
                add_node(dependency);
        }

        /// The `DT_NEEDED` edges first, in their order.
        std::vector<std::vector<size_t>> edges(nodes.size());
        for (size_t i = 0; i < nodes.size(); ++i)
            for (LoadedLibrary * dependency : nodes[i]->dependencyList())
                edges[i].push_back(index_of.at(dependency));

        auto reaches = [&](size_t from, size_t to)
        {
            std::vector<bool> seen(nodes.size());
            std::vector<size_t> stack{from};
            seen[from] = true;
            while (!stack.empty())
            {
                size_t current = stack.back();
                stack.pop_back();
                if (current == to)
                    return true;
                for (size_t next : edges[current])
                {
                    if (!seen[next])
                    {
                        seen[next] = true;
                        stack.push_back(next);
                    }
                }
            }
            return false;
        };

        /// Then the relocation bindings that keep the graph free of new cycles. The set of relocation dependencies
        /// is unordered, so they are taken in the (deterministic) order of the paths.
        for (size_t i = 0; i < nodes.size(); ++i)
        {
            std::vector<size_t> providers;
            for (const LoadedLibrary * dependency : nodes[i]->relocationDependencies())
                providers.push_back(index_of.at(dependency));
            std::sort(providers.begin(), providers.end(),
                [&](size_t lhs, size_t rhs) { return nodes[lhs]->path() < nodes[rhs]->path(); });
            for (size_t provider : providers)
                if (provider != i && !reaches(provider, i))
                    edges[i].push_back(provider);
        }

        /// A depth-first post-order over the accepted edges.
        std::vector<bool> visited(nodes.size());
        std::vector<LoadedLibrary *> order;
        order.reserve(nodes.size());
        auto visit = [&](auto & self, size_t node) -> void
        {
            if (visited[node])
                return;
            visited[node] = true;
            for (size_t next : edges[node])
                self(self, next);
            order.push_back(nodes[node]);
        };
        for (LoadedLibrary * library : libraries)
            visit(visit, index_of.at(library));

        std::unordered_set<const LoadedLibrary *> selected(libraries.begin(), libraries.end());
        std::vector<LoadedLibrary *> result;
        result.reserve(libraries.size());
        for (LoadedLibrary * library : order)
            if (selected.contains(library))
                result.push_back(library);
        return result;
    }
}


DynamicLoader::DynamicLoader(Options options_)
    : options(std::move(options_))
{
    /// Default system library directories for the host architecture.
#if defined(__x86_64__)
    default_search_paths = {"/lib/x86_64-linux-gnu", "/usr/lib/x86_64-linux-gnu", "/lib64", "/usr/lib64"};
#elif defined(__aarch64__)
    default_search_paths = {"/lib/aarch64-linux-gnu", "/usr/lib/aarch64-linux-gnu"};
#endif
    default_search_paths.insert(default_search_paths.end(), {"/lib", "/usr/lib", "/usr/local/lib"});

    extra_search_paths = options.search_paths;

    /// Read once, here: the environment is not safe to read while other threads may be modifying it.
    environment_search_paths = splitPathList(clickhouseGetEnv("LD_LIBRARY_PATH"));

    if (options.provide_host_memory_functions)
    {
        provided_symbols["memcpy"] = reinterpret_cast<void *>(&std::memcpy);
        provided_symbols["memmove"] = reinterpret_cast<void *>(&std::memmove);
        provided_symbols["memset"] = reinterpret_cast<void *>(&std::memset);
        provided_symbols["memcmp"] = reinterpret_cast<void *>(&std::memcmp);
    }
}

void DynamicLoader::enter(const char * operation)
{
    if (is_busy)
        throw Exception(ErrorCodes::CANNOT_DLOPEN,
            "Cannot {} a shared library from an initializer or a finalizer of another one: nested calls are not supported",
            operation);
    is_busy = true;
}


DynamicLoader::~DynamicLoader()
{
    /// A finalizer calling back into the loader at this point gets an exception from the nested call.
    is_busy = true;

    /// Release every remaining object, the same way `close` does: dependents before their dependencies.
    std::vector<LoadedLibrary *> remaining;
    remaining.reserve(libraries_by_real_path.size());
    for (const auto & [_, library] : libraries_by_real_path)
        remaining.push_back(library.get());
    unload(inTeardownOrder(remaining));
}


void DynamicLoader::provideSymbol(const std::string & name, void * address)
{
    if (name == thread_local_storage_accessor_name)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot provide '{}': it is implemented by the loader itself", name);
    provided_symbols[name] = address;
}

void DynamicLoader::addSearchPath(const std::string & directory)
{
    extra_search_paths.insert(extra_search_paths.begin(), directory);
}


std::string DynamicLoader::findLibrary(const std::string & name, const std::vector<std::string> & run_paths) const
{
    /// A name containing a slash is a path, used as given.
    if (name.contains('/'))
    {
        std::string resolved = canonicalPath(name);
        if (!resolved.empty())
            return resolved;
        throw Exception(ErrorCodes::CANNOT_DLOPEN, "Cannot find shared library '{}'", name);
    }

    /// Search order: the object's run paths, then explicit paths, then LD_LIBRARY_PATH, then system directories.
    std::vector<std::string> directories = run_paths;
    directories.insert(directories.end(), extra_search_paths.begin(), extra_search_paths.end());
    directories.insert(directories.end(), environment_search_paths.begin(), environment_search_paths.end());
    directories.insert(directories.end(), default_search_paths.begin(), default_search_paths.end());

    for (const std::string & directory : directories)
    {
        std::string candidate = directory + "/" + name;
        if (::access(candidate.c_str(), F_OK) == 0)
            return canonicalPath(candidate);
    }

    throw Exception(ErrorCodes::CANNOT_DLOPEN, "Cannot find shared library '{}' in any search path", name);
}


LoadedLibrary * DynamicLoader::loadObject(
    const std::string & path, const std::string & requested_name, std::vector<LoadedLibrary *> & newly_loaded)
{
    /// Deduplicate by canonical path so a library reached by two different names is loaded once.
    if (auto it = libraries_by_real_path.find(path); it != libraries_by_real_path.end())
        return it->second.get();

    auto library = std::make_unique<LoadedLibrary>(path, requested_name);
    LoadedLibrary * pointer = library.get();
    pointer->mapAndParse();

    /// Reserve first, so that an object which got into the map is certainly recorded for a rollback.
    newly_loaded.reserve(newly_loaded.size() + 1);
    libraries_by_real_path.emplace(path, std::move(library));
    newly_loaded.push_back(pointer);
    return pointer;
}


void DynamicLoader::buildDependencyClosure(std::vector<LoadedLibrary *> & newly_loaded)
{
    /// The expanded DT_RPATH directories of the objects through which each new object was loaded, nearest first.
    /// As in the system dynamic linker, DT_RPATH (unlike DT_RUNPATH) applies to the whole tree loaded through
    /// an object, not only to its direct dependencies.
    std::unordered_map<const LoadedLibrary *, std::vector<std::string>> inherited_legacy_run_paths;

    /// Only the objects mapped by this `open` need their DT_NEEDED followed: every other object went through
    /// a successful `open` already. `newly_loaded` grows while we iterate, which makes it a breadth-first queue.
    for (size_t i = 0; i < newly_loaded.size(); ++i)
    {
        LoadedLibrary * library = newly_loaded[i];
        std::string object_directory = directoryName(library->path());

        /// The DT_RPATH of this object (empty if it has DT_RUNPATH), then those of the objects it was loaded through.
        std::vector<std::string> legacy_run_paths;
        for (const std::string & run_path : library->legacyRunPaths())
            legacy_run_paths.push_back(expandOrigin(run_path, object_directory));
        if (auto it = inherited_legacy_run_paths.find(library); it != inherited_legacy_run_paths.end())
            legacy_run_paths.insert(legacy_run_paths.end(), it->second.begin(), it->second.end());

        /// The dependencies of an object with DT_RUNPATH are searched for in its DT_RUNPATH only; otherwise in the
        /// chain of DT_RPATH collected above.
        std::vector<std::string> run_paths;
        if (library->hasRunPath())
        {
            for (const std::string & run_path : library->runPaths())
                run_paths.push_back(expandOrigin(run_path, object_directory));
        }
        else
        {
            run_paths = legacy_run_paths;
        }

        for (const std::string & needed : library->neededLibraries())
        {
            if (std::find(options.libraries_provided_by_host.begin(), options.libraries_provided_by_host.end(), needed)
                != options.libraries_provided_by_host.end())
                continue;

            /// Resolve the name through the search path of the referring object first, and deduplicate by the
            /// canonical path only then. A name alone does not identify an object: two plugins may each ship a
            /// different library under the same name, and each must get its own.
            size_t loaded_before = newly_loaded.size();
            LoadedLibrary * dependency = loadObject(findLibrary(needed, run_paths), needed, newly_loaded);
            library->dependencyList().push_back(dependency);
            /// The object was loaded through this one, so it inherits the chain of DT_RPATH.
            if (newly_loaded.size() != loaded_before && !legacy_run_paths.empty())
                inherited_legacy_run_paths.emplace(dependency, legacy_run_paths);
        }
    }
}


ResolvedSymbol DynamicLoader::resolveSymbol(
    const std::vector<LoadedLibrary *> & scope, const char * name, const VersionRequirement & version) const
{
    /// The thread-local storage helper is a part of the loader itself, not an ordinary symbol: our thread-local
    /// blocks are reachable only through it, so a definition of the same name in a loaded object (such as one
    /// in a copy of the C runtime) must not preempt it.
    if (std::string_view(name) == thread_local_storage_accessor_name)
        return ResolvedSymbol{nullptr, nullptr, threadLocalStorageAccessor(), true};

    /// The first definition in scope order wins, matching the ELF rule for a dlopen'd object's local scope.
    for (const LoadedLibrary * library : scope)
        if (ResolvedSymbol resolved = library->lookup(name, version))
            return resolved;

    /// Only then fall back to symbols the host explicitly provides - never to the host's own symbol table.
    if (auto it = provided_symbols.find(name); it != provided_symbols.end())
        return ResolvedSymbol{nullptr, nullptr, it->second, true};

    return {};
}


LoadedLibrary * DynamicLoader::loadAndLink(const std::string & path, std::vector<LoadedLibrary *> & newly_loaded)
{
    /// Locate and map the requested object (dedup returns an already-open instance).
    std::string resolved_path;
    if (path.contains('/'))
    {
        resolved_path = canonicalPath(path);
        if (resolved_path.empty())
            throw Exception(ErrorCodes::CANNOT_DLOPEN, "Cannot find shared library '{}'", path);
    }
    else
    {
        resolved_path = findLibrary(path, {});
    }

    LoadedLibrary * root = loadObject(resolved_path, baseName(resolved_path), newly_loaded);

    /// Load the whole dependency closure and compute the breadth-first resolution scope from `root`.
    buildDependencyClosure(newly_loaded);
    std::vector<LoadedLibrary *> scope = breadthFirstScope(root);

    auto resolver = [&](const char * name, const VersionRequirement & version)
    {
        return resolveSymbol(scope, name, version);
    };

    /// The new objects, each after everything it depends on. Every new object is reachable from `root`.
    std::unordered_map<const LoadedLibrary *, LoadedLibrary *> new_objects;
    for (LoadedLibrary * library : newly_loaded)
        new_objects.emplace(library, library);
    std::vector<LoadedLibrary *> new_in_dependency_order;
    for (LoadedLibrary * library : dependencyOrder({root}))
        if (new_objects.contains(library))
            new_in_dependency_order.push_back(library);
    chassert(new_in_dependency_order.size() == newly_loaded.size());

    /// From now on, `newly_loaded` is in the order of initialization, so that a rollback can run the finalizers of
    /// the objects whose initializers have completed in the reverse order. Both vectors have the same size, so the
    /// assignment does not allocate.
    newly_loaded = new_in_dependency_order;

    /// Relocate every new object using the shared scope. This goes in two phases over all of them: an indirect
    /// function (IFUNC) resolver is run on behalf of whoever refers to the function, but it is code of the
    /// object that defines it, so it must not run before that object has its ordinary relocations applied -
    /// whichever of the two comes first in the scope.
    for (LoadedLibrary * library : new_in_dependency_order)
        library->applyRelocations(resolver);

    /// The resolver may also call into the dependencies of its object, whose own indirect relocations must be
    /// in place by then. So before an object gets its indirect relocations applied, so do its dependencies, and
    /// before a resolver runs, so does the object that defines it with all its dependencies. An object already
    /// in progress (in a cycle of dependencies) is not waited for.
    std::unordered_set<const LoadedLibrary *> indirect_relocations_started;
    std::function<void(const LoadedLibrary *)> finish_indirect_relocations;
    finish_indirect_relocations = [&](const LoadedLibrary * object)
    {
        auto it = new_objects.find(object);
        if (it == new_objects.end() || !indirect_relocations_started.insert(object).second)
            return;
        LoadedLibrary * library = it->second;
        for (const LoadedLibrary * dependency : library->dependencyList())
            finish_indirect_relocations(dependency);
        library->applyIndirectRelocations(resolver, finish_indirect_relocations);
    };
    for (LoadedLibrary * library : new_in_dependency_order)
        finish_indirect_relocations(library);

    /// Harden the RELRO regions, then run the static initializers so that an object's initializers see a ready
    /// environment.
    for (LoadedLibrary * library : new_in_dependency_order)
        library->protectReadOnlyRelocations();
    /// An entry of an initializer or finalizer array may be bound to the code of any object of the scope, or to
    /// a function the host provides.
    auto is_code_in_scope = [&](uint64_t address)
    {
        for (const LoadedLibrary * library : scope)
            if (library->isExecutableAddress(address))
                return true;
        for (const auto & [_, provided] : provided_symbols)
            if (reinterpret_cast<uint64_t>(provided) == address)
                return true;
        return false;
    };
    for (LoadedLibrary * library : new_in_dependency_order)
        library->runInitializers(is_code_in_scope);

    /// The handle keeps the object loaded, and with it everything reachable from it, see `close`.
    root->incrementOpenCount();

    return root;
}


LoadedLibrary * DynamicLoader::open(const std::string & path)
{
    enter("open");
    SCOPE_EXIT(is_busy = false);

    /// Everything this call maps. If the call fails at any step (a missing dependency, an undefined symbol, an
    /// unsupported relocation, a throwing initializer), these objects are unloaded again. Otherwise a half-built
    /// object would stay cached, and a retry would take it for a fully linked one. Initializers run only once it
    /// is in the order of initialization, see `loadAndLink`, so it is always valid for `unload`.
    std::vector<LoadedLibrary *> newly_loaded;
    try
    {
        return loadAndLink(path, newly_loaded);
    }
    catch (...)
    {
        unload(newly_loaded);
        throw;
    }
}


void DynamicLoader::unload(const std::vector<LoadedLibrary *> & libraries_dependencies_first) noexcept
{
    /// Nothing here allocates: this is also how a failed `open` is rolled back.

    /// First run the finalizers of all of them in the reverse order, which finalizes dependents (and the objects
    /// bound to symbols of others) first. Only then unmap anything: a finalizer may call into any object its relocations are bound
    /// to, which is not necessarily its dependency.
    for (auto it = libraries_dependencies_first.rbegin(); it != libraries_dependencies_first.rend(); ++it)
    {
        try
        {
            (*it)->runFinalizers();
        }
        catch (...) // NOLINT(bugprone-empty-catch)
        {
            /// Ok: the object is unloaded anyway; the other finalizers have already run.
        }
    }

    for (LoadedLibrary * library : libraries_dependencies_first)
        if (auto it = libraries_by_real_path.find(library->path()); it != libraries_by_real_path.end() && it->second.get() == library)
            libraries_by_real_path.erase(it);
}


void * DynamicLoader::getSymbol(LoadedLibrary * library, const std::string & name)
{
    /// dlsym searches the object and its dependency closure.
    std::unordered_set<const LoadedLibrary *> seen;
    std::deque<LoadedLibrary *> queue{library};
    seen.insert(library);
    while (!queue.empty())
    {
        LoadedLibrary * current = queue.front();
        queue.pop_front();

        if (ResolvedSymbol resolved = current->lookup(name.c_str(), VersionRequirement{}))
        {
            /// The value of a thread-local symbol is an offset inside the module's per-thread block, not an
            /// address: return the instance that belongs to the calling thread, as `dlsym` does.
            if (resolved.symbol->isThreadLocal())
            {
                if (!resolved.symbol->fitsInThreadLocalBlock(resolved.library->threadLocalStorageSize()))
                    throw Exception(ErrorCodes::CANNOT_DLSYM,
                        "Thread-local symbol '{}' of {} bytes at offset {} does not fit into the thread-local block "
                        "of {} bytes of '{}'", name, resolved.symbol->size, resolved.symbol->value,
                        resolved.library->threadLocalStorageSize(), resolved.library->path());
                return getThreadLocalAddress(ThreadLocalStorageIndex{
                    .module_id = resolved.library->threadLocalStorageModuleID(),
                    .offset = resolved.symbol->value});
            }
            /// The resolver of an indirect function is code of a loaded object, and it may call a provided host
            /// function, which must not close the object (or open another one) while the resolver runs.
            if (resolved.isIndirectFunction())
            {
                bool was_busy = is_busy;
                is_busy = true;
                SCOPE_EXIT(is_busy = was_busy);
                return resolved.finalAddress();
            }
            return resolved.address;
        }

        for (LoadedLibrary * dependency : current->dependencyList())
            if (seen.insert(dependency).second)
                queue.push_back(dependency);
    }

    return nullptr;
}


void DynamicLoader::close(LoadedLibrary * library)
{
    if (library == nullptr)
        return;

    enter("close");
    SCOPE_EXIT(is_busy = false);

    if (library->openCount() == 0)
        throw Exception(ErrorCodes::CANNOT_DLSYM, "Closing a library '{}' that is not open", library->path());

    library->decrementOpenCount();

    /// Computing what to unload may throw (it allocates); then the handle stays open.
    std::vector<LoadedLibrary *> to_unload;
    try
    {
        to_unload = collectUnreachable();
    }
    catch (...)
    {
        library->incrementOpenCount();
        throw;
    }

    unload(to_unload);
}


std::vector<LoadedLibrary *> DynamicLoader::collectUnreachable() const
{
    /// An object stays loaded while it is open, or reachable from an open object through its `DT_NEEDED`
    /// dependencies or through the objects its relocations are bound to. The latter matters when a relocation
    /// binds outside of the dependency closure of the object: a dependency of an opened object may bind to that
    /// object, and the dependency may also be open by itself. Every other object is unloaded.
    std::unordered_set<const LoadedLibrary *> live;
    std::vector<const LoadedLibrary *> stack;
    for (const auto & [_, current] : libraries_by_real_path)
        if (current->openCount() != 0 && live.insert(current.get()).second)
            stack.push_back(current.get());
    while (!stack.empty())
    {
        const LoadedLibrary * current = stack.back();
        stack.pop_back();
        for (const LoadedLibrary * dependency : current->dependencyList())
            if (live.insert(dependency).second)
                stack.push_back(dependency);
        for (const LoadedLibrary * dependency : current->relocationDependencies())
            if (live.insert(dependency).second)
                stack.push_back(dependency);
    }

    std::vector<LoadedLibrary *> to_unload;
    for (const auto & [_, current] : libraries_by_real_path)
        if (!live.contains(current.get()))
            to_unload.push_back(current.get());

    return inTeardownOrder(to_unload);
}

}

}
