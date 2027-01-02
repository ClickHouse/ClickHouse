#include <gtest/gtest.h>

/// The loader is built only on Linux for x86-64 and AArch64 (see `src/CMakeLists.txt`).
#if defined(OS_LINUX) && (defined(__x86_64__) || defined(__aarch64__))

#include <Common/DynamicLoader/DynamicLoader.h>
#include <Common/Exception.h>
#include <Common/ShellCommand.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <base/scope_guard.h>

/** These tests exercise the userspace dynamic loader by compiling tiny freestanding shared objects
  * (with -nostdlib, so they depend on nothing) at run time and loading them. If no C compiler is
  * available, or the platform is not supported, the tests skip rather than fail.
  */

namespace
{

namespace fs = std::filesystem;
using DB::DynamicLinker::DynamicLoader;
using DB::DynamicLinker::LoadedLibrary;

/// A private directory for the fixtures of one test: created atomically with owner-only permissions and a unique
/// name under the system temporary directory, so that neither another user nor a concurrent run of the same test
/// can touch the files that get compiled and loaded. It is removed with everything in it at the end of the test.
class TemporaryDirectory
{
public:
    explicit TemporaryDirectory(const std::string & prefix)
    {
        std::string pattern = (fs::temp_directory_path() / (prefix + "_XXXXXX")).string();
        if (::mkdtemp(pattern.data()) == nullptr)
            throw std::runtime_error("cannot create a temporary directory");
        directory = pattern;
    }

    ~TemporaryDirectory()
    {
        std::error_code error;
        fs::remove_all(directory, error);
    }

    TemporaryDirectory(const TemporaryDirectory &) = delete;
    TemporaryDirectory & operator=(const TemporaryDirectory &) = delete;

    [[nodiscard]] const fs::path & path() const { return directory; }

private:
    fs::path directory;
};

/// Run a shell command, discarding its output, and tell whether it succeeded.
bool runCommand(const std::string & command)
{
    /// The command is composed by the test itself, so going through the shell is fine here.
    /// `system` is trapped in every build (see `base/harmful/harmful.c`), so use `ShellCommand`.
    auto process = DB::ShellCommand::execute(command + " > /dev/null 2>&1 < /dev/null");
    return process->tryWait() == 0;
}

std::string findCompiler()
{
    for (const char * compiler : {"cc", "gcc", "clang"})
        if (runCommand(std::string("command -v ") + compiler))
            return compiler;
    return {};
}

/// Compile `source` into a freestanding shared object `name`.so in `directory`, returning whether it succeeded.
/// `dependencies` are the shared objects to link against (recorded in DT_NEEDED); they go after the source
/// file, because a linker defaulting to `--as-needed` drops the libraries that precede their users.
bool compileSharedObject(
    const std::string & compiler, const fs::path & directory, const std::string & name,
    const std::string & source, const std::string & extra_flags = {}, const std::string & dependencies = {})
{
    fs::path source_path = directory / (name + ".c");
    fs::path output_path = directory / (name + ".so");
    {
        std::ofstream stream(source_path);
        stream << source;
    }
    return runCommand(compiler + " -O1 -nostdlib -shared -fPIC " + extra_flags + " "
        + source_path.string() + " " + dependencies + " -o " + output_path.string());
}

/// Records what the loaded libraries report through the `host_record` symbol the tests provide to them.
std::vector<int> recorded_events;

void hostRecord(int event)
{
    recorded_events.push_back(event);
}

/// The TLS dialect flag differs by architecture; the loader implements the traditional general-dynamic model.
std::string traditionalTLSFlag()
{
#if defined(__aarch64__)
    return "-ftls-model=global-dynamic -mtls-dialect=trad";
#else
    return "-ftls-model=global-dynamic";
#endif
}

}


TEST(DynamicLoader, SelfContainedLibrary)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_simple");
    const fs::path & directory = temporary_directory.path();

    const std::string source = R"(
        static const char * message = "hello";
        const char * get_message(void) { return message; }
        int add(int a, int b) { return a + b; }
    )";
    if (!compileSharedObject(compiler, directory, "self_contained", source))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    DynamicLoader loader;
    LoadedLibrary * library = loader.open((directory / "self_contained.so").string());

    auto add = loader.getSymbol<int (*)(int, int)>(library, "add");
    auto get_message = loader.getSymbol<const char * (*)()>(library, "get_message");

    ASSERT_NE(add, nullptr);
    ASSERT_NE(get_message, nullptr);
    EXPECT_EQ(add(2, 3), 5);
    EXPECT_STREQ(get_message(), "hello");
    EXPECT_EQ(loader.getSymbol(library, "does_not_exist"), nullptr);

    loader.close(library);
}


TEST(DynamicLoader, DependencyResolution)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_deps");
    const fs::path & directory = temporary_directory.path();

    /// The provider exports a function (reached via JUMP_SLOT), a variable (GLOB_DAT), and an indirect
    /// function (IRELATIVE), so the consumer exercises all three cross-module relocation kinds.
    const std::string provider_source = R"(
        int provided_value(void) { return 42; }
        int provided_global = 55;
        static int real_choice(void) { return 7; }
        static void * choose(void) { return (void *) real_choice; }
        int chosen(void) __attribute__((ifunc("choose")));
    )";
    if (!compileSharedObject(compiler, directory, "provider", provider_source, "-Wl,-soname,provider.so"))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    /// The consumer references those symbols and links against provider.so, recording it in DT_NEEDED.
    std::string consumer_source = R"(
        extern int provided_value(void);
        extern int provided_global;
        extern int chosen(void);
        int consume(void) { return provided_value() + provided_global + chosen(); }
    )";
    fs::path consumer_source_path = directory / "consumer.c";
    {
        std::ofstream stream(consumer_source_path);
        stream << consumer_source;
    }
    std::string command = compiler + " -O1 -nostdlib -shared -fPIC -Wl,-soname,consumer.so "
        + consumer_source_path.string() + " " + (directory / "provider.so").string()
        + " -o " + (directory / "consumer.so").string();
    if (!runCommand(command))
        GTEST_SKIP() << "cannot link a freestanding shared object against a dependency";

    DynamicLoader loader;
    loader.addSearchPath(directory.string());

    LoadedLibrary * library = loader.open((directory / "consumer.so").string());
    auto consume = loader.getSymbol<int (*)()>(library, "consume");
    ASSERT_NE(consume, nullptr);
    EXPECT_EQ(consume(), 42 + 55 + 7);

    loader.close(library);
}


TEST(DynamicLoader, ThreadLocalStorage)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_tls");
    const fs::path & directory = temporary_directory.path();

    const std::string source = R"(
        __thread int counter = 100;
        int increment(void) { return ++counter; }
        int get(void) { return counter; }
    )";
    if (!compileSharedObject(compiler, directory, "tls", source, traditionalTLSFlag()))
        GTEST_SKIP() << "cannot compile a general-dynamic thread-local shared object on this platform";

    DynamicLoader loader;
    LoadedLibrary * library = loader.open((directory / "tls.so").string());

    auto increment = loader.getSymbol<int (*)()>(library, "increment");
    auto get = loader.getSymbol<int (*)()>(library, "get");
    ASSERT_NE(increment, nullptr);
    ASSERT_NE(get, nullptr);

    EXPECT_EQ(get(), 100);
    EXPECT_EQ(increment(), 101);
    EXPECT_EQ(increment(), 102);

    /// A separate thread must see its own, independent copy starting from the template value.
    int other_thread_value = 0;
    std::thread worker([&] { other_thread_value = increment(); });
    worker.join();
    EXPECT_EQ(other_thread_value, 101);
    EXPECT_EQ(get(), 102);

    loader.close(library);
}


/// An indirect function resolver is code of the library that defines the function. It must see that library
/// relocated, even when the reference that triggers it comes from an object that is earlier in the scope.
TEST(DynamicLoader, IndirectFunctionResolverSeesRelocatedProvider)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_ifunc_order");
    const fs::path & directory = temporary_directory.path();

    /// The resolver reads a table of function pointers: the table is filled by a relative relocation, and it is
    /// reached through the GOT (it is a preemptible global), which is filled by another relocation.
    const std::string provider_source = R"(
        static int first(void) { return 7; }
        static int second(void) { return 8; }
        int (*selection_table[2])(void) = { first, second };
        int selected_index = 1;
        static void * choose(void) { return (void *) selection_table[selected_index]; }
        int chosen(void) __attribute__((ifunc("choose")));
    )";
    if (!compileSharedObject(compiler, directory, "ifunc_provider", provider_source, "-Wl,-soname,ifunc_provider.so"))
        GTEST_SKIP() << "cannot compile a shared object with an indirect function on this platform";

    const std::string consumer_source = R"(
        extern int chosen(void);
        int (*chosen_pointer)(void) = chosen;
        int consume(void) { return chosen() + chosen_pointer(); }
    )";
    if (!compileSharedObject(compiler, directory, "ifunc_consumer", consumer_source,
            "-Wl,-soname,ifunc_consumer.so", (directory / "ifunc_provider.so").string()))
        GTEST_SKIP() << "cannot link a freestanding shared object against a dependency";

    DynamicLoader loader;
    loader.addSearchPath(directory.string());

    LoadedLibrary * library = loader.open((directory / "ifunc_consumer.so").string());
    auto consume = loader.getSymbol<int (*)()>(library, "consume");
    ASSERT_NE(consume, nullptr);
    EXPECT_EQ(consume(), 8 + 8);

    /// The lookup by name goes through the resolver as well.
    auto chosen = loader.getSymbol<int (*)()>(library, "chosen");
    ASSERT_NE(chosen, nullptr);
    EXPECT_EQ(chosen(), 8);

    loader.close(library);
}


/// A reference from an object to its own protected symbol binds to that symbol, even if an object that is
/// earlier in the scope defines a symbol with the same name.
TEST(DynamicLoader, ProtectedSymbolIsNotPreempted)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_protected");
    const fs::path & directory = temporary_directory.path();

    /// Depending on the toolchain, the function may reach the protected variable without any symbolic relocation;
    /// the pointer to it in the data always needs one (`GLOB_DAT` or an absolute relocation against the symbol).
    const std::string dependency_source = R"(
        __attribute__((visibility("protected"))) int protected_value = 2;
        int preemptible_value = 20;
        int * protected_value_pointer = &protected_value;
        int read_protected_value(void) { return protected_value; }
        int read_protected_value_through_pointer(void) { return *protected_value_pointer; }
        int read_preemptible_value(void) { return preemptible_value; }
    )";
    if (!compileSharedObject(compiler, directory, "protected_dependency", dependency_source, "-Wl,-soname,protected_dependency.so"))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    /// The root object comes first in the scope and defines both names too.
    const std::string root_source = R"(
        extern int read_protected_value(void);
        extern int read_protected_value_through_pointer(void);
        extern int read_preemptible_value(void);
        int protected_value = 1;
        int preemptible_value = 10;
        int read_all(void)
        {
            return read_protected_value() * 10000 + read_protected_value_through_pointer() * 100 + read_preemptible_value();
        }
    )";
    if (!compileSharedObject(compiler, directory, "protected_root", root_source,
            "-Wl,-soname,protected_root.so", (directory / "protected_dependency.so").string()))
        GTEST_SKIP() << "cannot link a freestanding shared object against a dependency";

    DynamicLoader loader;
    loader.addSearchPath(directory.string());

    LoadedLibrary * library = loader.open((directory / "protected_root.so").string());
    auto read_all = loader.getSymbol<int (*)()>(library, "read_all");
    ASSERT_NE(read_all, nullptr);
    /// The protected symbol is the dependency's own; the ordinary one is preempted by the root object.
    EXPECT_EQ(read_all(), 2 * 10000 + 2 * 100 + 10);

    loader.close(library);
}


/// Two plugins, each with its own library of the same name next to it, must each get their own.
TEST(DynamicLoader, SameNameDependenciesInDifferentDirectories)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_same_name");
    const fs::path & directory = temporary_directory.path();

    for (const char * variant : {"1", "2"})
    {
        fs::path subdirectory = directory / variant;
        fs::create_directories(subdirectory);

        const std::string codec_source = std::string("int codec_version(void) { return ") + variant + "; }";
        if (!compileSharedObject(compiler, subdirectory, "libcodec", codec_source, "-Wl,-soname,libcodec.so"))
            GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

        const std::string plugin_source = R"(
            extern int codec_version(void);
            int plugin_codec_version(void) { return codec_version(); }
        )";
        /// The second plugin spells the origin token as `${ORIGIN}`, which the system dynamic linker accepts too.
        const std::string run_path = std::string(variant) == "1" ? "-Wl,-rpath,'$ORIGIN'" : "-Wl,-rpath,'${ORIGIN}'";
        if (!compileSharedObject(compiler, subdirectory, "plugin", plugin_source,
                run_path, (subdirectory / "libcodec.so").string()))
            GTEST_SKIP() << "cannot link a freestanding shared object against a dependency";
    }

    DynamicLoader loader;
    LoadedLibrary * first = loader.open((directory / "1" / "plugin.so").string());
    LoadedLibrary * second = loader.open((directory / "2" / "plugin.so").string());

    auto first_version = loader.getSymbol<int (*)()>(first, "plugin_codec_version");
    auto second_version = loader.getSymbol<int (*)()>(second, "plugin_codec_version");
    ASSERT_NE(first_version, nullptr);
    ASSERT_NE(second_version, nullptr);
    EXPECT_EQ(first_version(), 1);
    EXPECT_EQ(second_version(), 2);

    loader.close(second);
    loader.close(first);
}


/// A failed `open` leaves nothing behind, so it can be retried once the reason of the failure is gone.
TEST(DynamicLoader, FailedOpenIsRolledBack)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_rollback");
    const fs::path & directory = temporary_directory.path();
    fs::path dependencies_directory = directory / "dependencies";
    fs::create_directories(dependencies_directory);

    recorded_events.clear();

    /// The first dependency is found and initialized; the second one is not on the search path at first.
    const std::string present_source = R"(
        extern void host_record(int);
        __attribute__((constructor)) static void initialize(void) { host_record(1); }
        __attribute__((destructor)) static void finalize(void) { host_record(-1); }
        int present_value(void) { return 30; }
    )";
    if (!compileSharedObject(compiler, directory, "present", present_source, "-Wl,-soname,present.so"))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    const std::string missing_source = "int missing_value(void) { return 12; }";
    if (!compileSharedObject(compiler, dependencies_directory, "missing", missing_source, "-Wl,-soname,missing.so"))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    const std::string plugin_source = R"(
        extern int present_value(void);
        extern int missing_value(void);
        int plugin_value(void) { return present_value() + missing_value(); }
    )";
    if (!compileSharedObject(compiler, directory, "rollback_plugin", plugin_source,
            {}, (directory / "present.so").string() + " " + (dependencies_directory / "missing.so").string()))
        GTEST_SKIP() << "cannot link a freestanding shared object against a dependency";

    DynamicLoader loader;
    loader.provideSymbol("host_record", reinterpret_cast<void *>(&hostRecord));
    loader.addSearchPath(directory.string());

    const std::string plugin_path = (directory / "rollback_plugin.so").string();
    EXPECT_THROW(loader.open(plugin_path), DB::Exception);
    /// Nothing was initialized, because the failure happened before the initializers.
    EXPECT_TRUE(recorded_events.empty());

    /// The retry must notice the dependency that could not be found the first time.
    loader.addSearchPath(dependencies_directory.string());
    LoadedLibrary * library = loader.open(plugin_path);
    auto plugin_value = loader.getSymbol<int (*)()>(library, "plugin_value");
    ASSERT_NE(plugin_value, nullptr);
    EXPECT_EQ(plugin_value(), 30 + 12);
    EXPECT_EQ(recorded_events, (std::vector<int>{1}));

    loader.close(library);
    EXPECT_EQ(recorded_events, (std::vector<int>{1, -1}));
}


/// Finalizers of a dependent run while its dependencies are still mapped and not yet finalized - both on
/// `close` and when the loader is destroyed with libraries still open.
TEST(DynamicLoader, DependentsAreFinalizedBeforeDependencies)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_teardown");
    const fs::path & directory = temporary_directory.path();

    /// The dependency is named so that it sorts before its dependent by path.
    const std::string dependency_source = R"(
        extern void host_record(int);
        static int state = 0;
        __attribute__((constructor)) static void initialize(void) { state = 5; host_record(1); }
        __attribute__((destructor)) static void finalize(void) { state = 0; host_record(-1); }
        int dependency_state(void) { return state; }
    )";
    if (!compileSharedObject(compiler, directory, "a_dependency", dependency_source, "-Wl,-soname,a_dependency.so"))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    /// The dependent calls into the dependency from both its initializer and its finalizer.
    const std::string dependent_source = R"(
        extern void host_record(int);
        extern int dependency_state(void);
        __attribute__((constructor)) static void initialize(void) { host_record(2 + 10 * dependency_state()); }
        __attribute__((destructor)) static void finalize(void) { host_record(-2 - 10 * dependency_state()); }
        int dependent_value(void) { return dependency_state(); }
    )";
    if (!compileSharedObject(compiler, directory, "z_dependent", dependent_source,
            "-Wl,-soname,z_dependent.so", (directory / "a_dependency.so").string()))
        GTEST_SKIP() << "cannot link a freestanding shared object against a dependency";

    const std::vector<int> expected_events{1, 52, -52, -1};

    /// An explicit `close`.
    {
        recorded_events.clear();
        DynamicLoader loader;
        loader.provideSymbol("host_record", reinterpret_cast<void *>(&hostRecord));
        loader.addSearchPath(directory.string());
        LoadedLibrary * library = loader.open((directory / "z_dependent.so").string());
        loader.close(library);
        EXPECT_EQ(recorded_events, expected_events);
    }

    /// The loader is destroyed while the library is still open.
    {
        recorded_events.clear();
        {
            DynamicLoader loader;
            loader.provideSymbol("host_record", reinterpret_cast<void *>(&hostRecord));
            loader.addSearchPath(directory.string());
            loader.open((directory / "z_dependent.so").string());
        }
        EXPECT_EQ(recorded_events, expected_events);
    }
}


namespace
{

/// The global owns the loader, so that the initializer never reaches a loader that lives on the stack of a test.
std::unique_ptr<DynamicLoader> reentrant_loader;
std::string reentrant_path;

/// Called from an initializer: try to open a library through the loader that is running the initializer.
void hostReenter()
{
    try
    {
        reentrant_loader->open(reentrant_path);
        recorded_events.push_back(1);
    }
    catch (const DB::Exception &)
    {
        recorded_events.push_back(-1);
    }
}

}

/// An initializer that calls back into the loader must not observe, or tear down, objects of the `open` in
/// progress: the nested call is rejected, and the outer `open` completes normally.
TEST(DynamicLoader, NestedOpenFromInitializerIsRejected)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_reentrant");
    const fs::path & directory = temporary_directory.path();

    const std::string dependency_source = "int dependency_value(void) { return 7; }";
    if (!compileSharedObject(compiler, directory, "reentrant_dependency", dependency_source, "-Wl,-soname,reentrant_dependency.so"))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    const std::string plugin_source = R"(
        extern void host_reenter(void);
        extern int dependency_value(void);
        __attribute__((constructor)) static void initialize(void) { host_reenter(); }
        int plugin_value(void) { return dependency_value(); }
    )";
    if (!compileSharedObject(compiler, directory, "reentrant_plugin", plugin_source,
            {}, (directory / "reentrant_dependency.so").string()))
        GTEST_SKIP() << "cannot link a freestanding shared object against a dependency";

    recorded_events.clear();
    reentrant_loader = std::make_unique<DynamicLoader>();
    SCOPE_EXIT({ reentrant_loader.reset(); });
    DynamicLoader & loader = *reentrant_loader;
    reentrant_path = (directory / "reentrant_dependency.so").string();
    loader.provideSymbol("host_reenter", reinterpret_cast<void *>(&hostReenter));
    loader.addSearchPath(directory.string());

    LoadedLibrary * library = loader.open((directory / "reentrant_plugin.so").string());
    EXPECT_EQ(recorded_events, (std::vector<int>{-1}));

    auto plugin_value = loader.getSymbol<int (*)()>(library, "plugin_value");
    ASSERT_NE(plugin_value, nullptr);
    EXPECT_EQ(plugin_value(), 7);

    /// Outside of an initializer, the loader is usable again.
    LoadedLibrary * dependency = loader.open(reentrant_path);
    loader.close(dependency);
    loader.close(library);
}


/// A loadable segment that claims more bytes in the file than in memory would be mapped with `MAP_FIXED` past
/// the reserved address range. Such a file is rejected before anything is mapped.
TEST(DynamicLoader, MalformedLoadSegmentIsRejected)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_malformed");
    const fs::path & directory = temporary_directory.path();

    if (!compileSharedObject(compiler, directory, "malformed", "int value(void) { return 1; }"))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    /// Patch the first PT_LOAD header in place: make its file size exceed its memory size.
    const fs::path path = directory / "malformed.so";
    {
        std::fstream stream(path, std::ios::in | std::ios::out | std::ios::binary);
        DB::DynamicLinker::ElfHeader header{};
        stream.read(reinterpret_cast<char *>(&header), sizeof(header));
        ASSERT_TRUE(stream.good());
        bool patched = false;
        for (size_t i = 0; i < header.program_header_count && !patched; ++i)
        {
            const auto offset = static_cast<std::streamoff>(header.program_header_offset) + static_cast<std::streamoff>(i * sizeof(DB::DynamicLinker::ProgramHeader));
            DB::DynamicLinker::ProgramHeader segment{};
            stream.seekg(offset);
            stream.read(reinterpret_cast<char *>(&segment), sizeof(segment));
            ASSERT_TRUE(stream.good());
            if (segment.type != static_cast<uint32_t>(DB::DynamicLinker::SegmentType::Load))
                continue;
            segment.file_size = segment.memory_size + 16 * 4096;
            stream.seekp(offset);
            stream.write(reinterpret_cast<const char *>(&segment), sizeof(segment));
            patched = true;
        }
        ASSERT_TRUE(patched);
    }

    DynamicLoader loader;
    EXPECT_THROW(loader.open(path.string()), DB::Exception);
}


namespace
{

/// Read a value of type `T` at `offset` of the file, or write it there.
template <typename T>
T readAt(std::fstream & stream, uint64_t offset)
{
    T value{};
    stream.seekg(static_cast<std::streamoff>(offset));
    stream.read(reinterpret_cast<char *>(&value), sizeof(value));
    if (!stream.good())
        throw std::runtime_error("cannot read the shared object");
    return value;
}

template <typename T>
void writeAt(std::fstream & stream, uint64_t offset, const T & value)
{
    stream.seekp(static_cast<std::streamoff>(offset));
    stream.write(reinterpret_cast<const char *>(&value), sizeof(value));
    if (!stream.good())
        throw std::runtime_error("cannot write the shared object");
}

std::vector<DB::DynamicLinker::ProgramHeader> readProgramHeaders(std::fstream & stream)
{
    auto header = readAt<DB::DynamicLinker::ElfHeader>(stream, 0);
    std::vector<DB::DynamicLinker::ProgramHeader> result;
    for (size_t i = 0; i < header.program_header_count; ++i)
        result.push_back(readAt<DB::DynamicLinker::ProgramHeader>(
            stream, header.program_header_offset + i * sizeof(DB::DynamicLinker::ProgramHeader)));
    return result;
}

/// The file offset of the program header of the first segment of `type`.
uint64_t programHeaderOffset(std::fstream & stream, DB::DynamicLinker::SegmentType type)
{
    auto header = readAt<DB::DynamicLinker::ElfHeader>(stream, 0);
    for (size_t i = 0; i < header.program_header_count; ++i)
    {
        uint64_t offset = header.program_header_offset + i * sizeof(DB::DynamicLinker::ProgramHeader);
        if (readAt<DB::DynamicLinker::ProgramHeader>(stream, offset).type == static_cast<uint32_t>(type))
            return offset;
    }
    throw std::runtime_error("no segment of the requested type");
}

/// Translate a link-time address into the file offset holding its bytes.
uint64_t fileOffsetOfAddress(std::fstream & stream, uint64_t address)
{
    for (const auto & segment : readProgramHeaders(stream))
        if (segment.type == static_cast<uint32_t>(DB::DynamicLinker::SegmentType::Load)
            && address >= segment.virtual_address && address < segment.virtual_address + segment.file_size)
            return segment.file_offset + (address - segment.virtual_address);
    throw std::runtime_error("the address is not backed by the file");
}

}


/// A dynamic section without a terminating `DT_NULL` within its segment is rejected instead of being read past.
TEST(DynamicLoader, UnterminatedDynamicSectionIsRejected)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_unterminated_dynamic");
    const fs::path & directory = temporary_directory.path();

    if (!compileSharedObject(compiler, directory, "malformed", "int value(void) { return 1; }"))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    const fs::path path = directory / "malformed.so";
    {
        std::fstream stream(path, std::ios::in | std::ios::out | std::ios::binary);
        uint64_t offset = programHeaderOffset(stream, DB::DynamicLinker::SegmentType::Dynamic);
        auto segment = readAt<DB::DynamicLinker::ProgramHeader>(stream, offset);
        /// Shrink the segment to its first entry, which is not `DT_NULL`.
        segment.memory_size = sizeof(DB::DynamicLinker::DynamicEntry);
        writeAt(stream, offset, segment);
    }

    DynamicLoader loader;
    EXPECT_THROW(loader.open(path.string()), DB::Exception);
}


/// A relocation whose target lies outside of the object is rejected instead of being written through.
TEST(DynamicLoader, RelocationOutsideOfObjectIsRejected)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_bad_relocation");
    const fs::path & directory = temporary_directory.path();

    /// A pointer initialized with an address needs a relative relocation; keep them in the `RELA` table.
    const std::string source = R"(
        int target = 1;
        int * pointer = &target;
        int value(void) { return *pointer; }
    )";
    if (!compileSharedObject(compiler, directory, "malformed", source, "-Wl,-z,nopack-relative-relocs")
        && !compileSharedObject(compiler, directory, "malformed", source))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    const fs::path path = directory / "malformed.so";
    bool patched = false;
    {
        std::fstream stream(path, std::ios::in | std::ios::out | std::ios::binary);
        auto dynamic = readAt<DB::DynamicLinker::ProgramHeader>(
            stream, programHeaderOffset(stream, DB::DynamicLinker::SegmentType::Dynamic));
        for (uint64_t offset = dynamic.file_offset; offset < dynamic.file_offset + dynamic.file_size;
             offset += sizeof(DB::DynamicLinker::DynamicEntry))
        {
            auto entry = readAt<DB::DynamicLinker::DynamicEntry>(stream, offset);
            if (entry.tag == static_cast<int64_t>(DB::DynamicLinker::DynamicTag::Null))
                break;
            if (entry.tag != static_cast<int64_t>(DB::DynamicLinker::DynamicTag::RelocationsWithAddend))
                continue;
            /// Point the first relocation far past the end of the object.
            uint64_t relocation_offset = fileOffsetOfAddress(stream, entry.value);
            auto relocation = readAt<DB::DynamicLinker::RelocationWithAddend>(stream, relocation_offset);
            relocation.offset += 1ULL << 40;
            writeAt(stream, relocation_offset, relocation);
            patched = true;
            break;
        }
    }
    if (!patched)
        GTEST_SKIP() << "the shared object has no RELA relocations";

    DynamicLoader loader;
    EXPECT_THROW(loader.open(path.string()), DB::Exception);
}


/// `getSymbol` on a thread-local variable returns the instance of the calling thread, as `dlsym` does.
TEST(DynamicLoader, ThreadLocalSymbolAddress)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_tls_symbol");
    const fs::path & directory = temporary_directory.path();

    const std::string source = R"(
        __thread int tls_variable = 100;
        int * tls_variable_address(void) { return &tls_variable; }
    )";
    if (!compileSharedObject(compiler, directory, "tls_symbol", source, traditionalTLSFlag()))
        GTEST_SKIP() << "cannot compile a general-dynamic thread-local shared object on this platform";

    DynamicLoader loader;
    LoadedLibrary * library = loader.open((directory / "tls_symbol.so").string());

    auto address_function = loader.getSymbol<int * (*)()>(library, "tls_variable_address");
    ASSERT_NE(address_function, nullptr);
    auto * variable = loader.getSymbol<int *>(library, "tls_variable");
    ASSERT_NE(variable, nullptr);
    EXPECT_EQ(variable, address_function());
    EXPECT_EQ(*variable, 100);

    int * other_thread_variable = nullptr;
    int * other_thread_expected = nullptr;
    std::thread worker([&]
    {
        other_thread_variable = loader.getSymbol<int *>(library, "tls_variable");
        other_thread_expected = address_function();
    });
    worker.join();
    EXPECT_EQ(other_thread_variable, other_thread_expected);
    EXPECT_NE(other_thread_variable, variable);

    loader.close(library);
}


/// A run path is a colon-separated list of directories; a dependency may be in any of them.
TEST(DynamicLoader, RunPathWithSeveralDirectories)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_run_path_list");
    const fs::path & directory = temporary_directory.path();
    fs::create_directories(directory / "first");
    fs::create_directories(directory / "second");

    if (!compileSharedObject(compiler, directory / "second", "libvalue", "int value(void) { return 5; }", "-Wl,-soname,libvalue.so"))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    const std::string plugin_source = R"(
        extern int value(void);
        int plugin_value(void) { return value(); }
    )";
    if (!compileSharedObject(compiler, directory, "plugin", plugin_source,
            "-Wl,--enable-new-dtags -Wl,-rpath,'$ORIGIN/first:$ORIGIN/second'", (directory / "second" / "libvalue.so").string()))
        GTEST_SKIP() << "cannot link a freestanding shared object against a dependency";

    DynamicLoader loader;
    LoadedLibrary * library = loader.open((directory / "plugin.so").string());
    auto plugin_value = loader.getSymbol<int (*)()>(library, "plugin_value");
    ASSERT_NE(plugin_value, nullptr);
    EXPECT_EQ(plugin_value(), 5);
    loader.close(library);
}


/// A reference to `foo@V1` must not be bound to a definition `foo@@V2` of a different version.
TEST(DynamicLoader, VersionedReferenceIsNotBoundToAnotherVersion)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_versions");
    const fs::path & directory = temporary_directory.path();

    {
        std::ofstream(directory / "v1.map") << "V1 { global: versioned_value; local: *; };";
        std::ofstream(directory / "v2.map") << "V2 { global: versioned_value; local: *; };";
    }

    const std::string provider_source = "int versioned_value(void) { return 1; }";
    if (!compileSharedObject(compiler, directory, "libversioned", provider_source,
            "-Wl,-soname,libversioned.so -Wl,--version-script=" + (directory / "v1.map").string()))
        GTEST_SKIP() << "cannot compile a versioned shared object on this platform";

    const std::string plugin_source = R"(
        extern int versioned_value(void);
        int plugin_value(void) { return versioned_value(); }
    )";
    if (!compileSharedObject(compiler, directory, "plugin", plugin_source,
            "-Wl,-rpath,'$ORIGIN'", (directory / "libversioned.so").string()))
        GTEST_SKIP() << "cannot link a freestanding shared object against a dependency";

    {
        DynamicLoader loader;
        LoadedLibrary * library = loader.open((directory / "plugin.so").string());
        auto plugin_value = loader.getSymbol<int (*)()>(library, "plugin_value");
        ASSERT_NE(plugin_value, nullptr);
        EXPECT_EQ(plugin_value(), 1);
        loader.close(library);
    }

    /// Replace the provider with one that only defines `versioned_value@@V2`.
    if (!compileSharedObject(compiler, directory, "libversioned", provider_source,
            "-Wl,-soname,libversioned.so -Wl,--version-script=" + (directory / "v2.map").string()))
        GTEST_SKIP() << "cannot compile a versioned shared object on this platform";

    DynamicLoader loader;
    EXPECT_THROW(loader.open((directory / "plugin.so").string()), DB::Exception);
}


/// An unresolved weak thread-local reference does not fail the load, and its address is null.
TEST(DynamicLoader, UnresolvedWeakThreadLocalReference)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_weak_tls");
    const fs::path & directory = temporary_directory.path();

    const std::string source = R"(
        __attribute__((weak)) extern __thread int maybe;
        int * maybe_address(void) { return &maybe; }
    )";
    if (!compileSharedObject(compiler, directory, "weak_tls", source, traditionalTLSFlag()))
        GTEST_SKIP() << "cannot compile a general-dynamic thread-local shared object on this platform";

    DynamicLoader loader;
    LoadedLibrary * library = loader.open((directory / "weak_tls.so").string());

    auto maybe_address = loader.getSymbol<int * (*)()>(library, "maybe_address");
    ASSERT_NE(maybe_address, nullptr);
    EXPECT_EQ(maybe_address(), nullptr);

    loader.close(library);
}


/// An absolute (`SHN_ABS`) symbol is not relocated by the load address of the object that defines it.
TEST(DynamicLoader, AbsoluteSymbol)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_absolute");
    const fs::path & directory = temporary_directory.path();

    const std::string provider_source = R"(
        int provided_value(void) { return 1; }
    )";
    if (!compileSharedObject(compiler, directory, "absolute_provider", provider_source,
            "-Wl,-soname,absolute_provider.so -Wl,--defsym,absolute_answer=0x1234"))
        GTEST_SKIP() << "cannot compile a shared object with an absolute symbol on this platform";

    const std::string consumer_source = R"(
        extern char absolute_answer;
        char * answer_address(void) { return &absolute_answer; }
    )";
    if (!compileSharedObject(compiler, directory, "absolute_consumer", consumer_source,
            "-Wl,-soname,absolute_consumer.so", (directory / "absolute_provider.so").string()))
        GTEST_SKIP() << "cannot link a freestanding shared object against a dependency";

    DynamicLoader loader;
    loader.addSearchPath(directory.string());
    LoadedLibrary * provider = loader.open((directory / "absolute_provider.so").string());
    LoadedLibrary * consumer = loader.open((directory / "absolute_consumer.so").string());

    EXPECT_EQ(reinterpret_cast<uintptr_t>(loader.getSymbol(provider, "absolute_answer")), 0x1234u);

    auto answer_address = loader.getSymbol<char * (*)()>(consumer, "answer_address");
    ASSERT_NE(answer_address, nullptr);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(answer_address()), 0x1234u);

    loader.close(consumer);
    loader.close(provider);
}


#if defined(__aarch64__)
/// On AArch64 an indirect function resolver gets the hardware capabilities tagged with `_IFUNC_ARG_HWCAP`
/// and a pointer to a populated `__ifunc_arg_t`, as the system dynamic linker passes them.
TEST(DynamicLoader, IndirectFunctionResolverArgumentsOnAArch64)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_ifunc_arguments");
    const fs::path & directory = temporary_directory.path();

    const std::string source = R"(
        struct ifunc_arg { unsigned long size; unsigned long hwcap; unsigned long hwcap2; };
        static int slow(void) { return 1; }
        static int fast(void) { return 2; }
        static void * choose(unsigned long hwcap, const struct ifunc_arg * arg)
        {
            const unsigned long flag = 1UL << 62;
            if ((hwcap & flag) && arg && arg->size >= sizeof(*arg) && arg->hwcap == (hwcap & ~flag))
                return (void *) fast;
            return (void *) slow;
        }
        int chosen(void) __attribute__((ifunc("choose")));
        int call_chosen(void) { return chosen(); }
    )";
    if (!compileSharedObject(compiler, directory, "ifunc_arguments", source))
        GTEST_SKIP() << "cannot compile a shared object with an indirect function on this platform";

    DynamicLoader loader;
    LoadedLibrary * library = loader.open((directory / "ifunc_arguments.so").string());

    auto call_chosen = loader.getSymbol<int (*)()>(library, "call_chosen");
    ASSERT_NE(call_chosen, nullptr);
    EXPECT_EQ(call_chosen(), 2);

    auto chosen = loader.getSymbol<int (*)()>(library, "chosen");
    ASSERT_NE(chosen, nullptr);
    EXPECT_EQ(chosen(), 2);

    loader.close(library);
}
#endif


/// A thread-local access goes through the loader's own `__tls_get_addr`, even if a dependency of the object
/// exports a function of the same name.
TEST(DynamicLoader, ThreadLocalAccessorIsNotPreempted)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_tls_accessor");
    const fs::path & directory = temporary_directory.path();

    const std::string shim_source = R"(
        void * __tls_get_addr(void * index) { (void) index; return 0; }
    )";
    if (!compileSharedObject(compiler, directory, "tls_shim", shim_source, "-Wl,-soname,tls_shim.so"))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    const std::string user_source = R"(
        __thread int counter = 100;
        int increment(void) { return ++counter; }
    )";
    if (!compileSharedObject(compiler, directory, "tls_user", user_source,
            traditionalTLSFlag() + " -Wl,-soname,tls_user.so -Wl,--no-as-needed", (directory / "tls_shim.so").string()))
        GTEST_SKIP() << "cannot link a general-dynamic thread-local shared object against a dependency";

    DynamicLoader loader;
    loader.addSearchPath(directory.string());
    EXPECT_THROW(loader.provideSymbol("__tls_get_addr", nullptr), DB::Exception);

    LoadedLibrary * library = loader.open((directory / "tls_user.so").string());
    auto increment = loader.getSymbol<int (*)()>(library, "increment");
    ASSERT_NE(increment, nullptr);
    EXPECT_EQ(increment(), 101);
    EXPECT_EQ(increment(), 102);

    loader.close(library);
}


/// A thread-local offset relocation pointing past the thread-local block of its module is rejected.
TEST(DynamicLoader, ThreadLocalOffsetOutsideOfBlockIsRejected)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_bad_tls_offset");
    const fs::path & directory = temporary_directory.path();

    const std::string source = R"(
        __thread int tls_value = 1;
        int * tls_address(void) { return &tls_value; }
    )";
    if (!compileSharedObject(compiler, directory, "bad_tls_offset", source, traditionalTLSFlag()))
        GTEST_SKIP() << "cannot compile a general-dynamic thread-local shared object on this platform";

    const fs::path path = directory / "bad_tls_offset.so";
    bool patched = false;
    {
        std::fstream stream(path, std::ios::in | std::ios::out | std::ios::binary);
        auto dynamic = readAt<DB::DynamicLinker::ProgramHeader>(
            stream, programHeaderOffset(stream, DB::DynamicLinker::SegmentType::Dynamic));
        uint64_t table_address = 0;
        uint64_t table_size = 0;
        for (uint64_t offset = dynamic.file_offset; offset < dynamic.file_offset + dynamic.file_size;
             offset += sizeof(DB::DynamicLinker::DynamicEntry))
        {
            auto entry = readAt<DB::DynamicLinker::DynamicEntry>(stream, offset);
            if (entry.tag == static_cast<int64_t>(DB::DynamicLinker::DynamicTag::Null))
                break;
            if (entry.tag == static_cast<int64_t>(DB::DynamicLinker::DynamicTag::RelocationsWithAddend))
                table_address = entry.value;
            else if (entry.tag == static_cast<int64_t>(DB::DynamicLinker::DynamicTag::RelocationsWithAddendSize))
                table_size = entry.value;
        }

        if (table_address != 0)
        {
            uint64_t table_offset = fileOffsetOfAddress(stream, table_address);
            for (uint64_t offset = table_offset; offset < table_offset + table_size;
                 offset += sizeof(DB::DynamicLinker::RelocationWithAddend))
            {
                auto relocation = readAt<DB::DynamicLinker::RelocationWithAddend>(stream, offset);
                if (relocation.type() != DB::DynamicLinker::RelocationType::TLSModuleOffset)
                    continue;
                /// Far past the end of the block of a single `int`.
                relocation.addend += 0x10000;
                writeAt(stream, offset, relocation);
                patched = true;
                break;
            }
        }
    }
    if (!patched)
        GTEST_SKIP() << "the shared object has no thread-local offset relocations";

    DynamicLoader loader;
    EXPECT_THROW(loader.open(path.string()), DB::Exception);
}


/// A `PT_TLS` segment with an absurd memory size is rejected when the object is opened, instead of making the
/// first thread-local access allocate a wrapped-around size and zero-fill far past it.
TEST(DynamicLoader, HugeThreadLocalBlockIsRejected)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_huge_tls");
    const fs::path & directory = temporary_directory.path();

    const std::string source = R"(
        __thread int tls_value = 1;
        int get(void) { return tls_value; }
    )";
    if (!compileSharedObject(compiler, directory, "huge_tls", source, traditionalTLSFlag()))
        GTEST_SKIP() << "cannot compile a general-dynamic thread-local shared object on this platform";

    const fs::path path = directory / "huge_tls.so";
    {
        std::fstream stream(path, std::ios::in | std::ios::out | std::ios::binary);
        uint64_t offset = programHeaderOffset(stream, DB::DynamicLinker::SegmentType::ThreadLocalStorage);
        auto segment = readAt<DB::DynamicLinker::ProgramHeader>(stream, offset);
        segment.memory_size = 0xfffffffffffffff8ULL;
        writeAt(stream, offset, segment);
    }

    DynamicLoader loader;
    EXPECT_THROW(loader.open(path.string()), DB::Exception);
}


/// Initializers receive the arguments of the process, as they do under `dlopen`.
TEST(DynamicLoader, InitializerReceivesProcessArguments)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_initializer_arguments");
    const fs::path & directory = temporary_directory.path();

    const std::string source = R"(
        extern void host_record(int);
        __attribute__((constructor)) static void initialize(int argc, char ** argv, char ** envp)
        {
            (void) envp;
            host_record(argc <= 0 || argv == 0 || argv[0] == 0 || argv[argc] != 0 ? -1 : argc);
        }
        int exported(void) { return 0; }
    )";
    if (!compileSharedObject(compiler, directory, "initializer_arguments", source))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    recorded_events.clear();
    DynamicLoader loader;
    loader.provideSymbol("host_record", reinterpret_cast<void *>(&hostRecord));
    LoadedLibrary * library = loader.open((directory / "initializer_arguments.so").string());

    ASSERT_EQ(recorded_events.size(), 1);
    EXPECT_GT(recorded_events[0], 0);

    loader.close(library);
}


/// A dependency may bind to the opened object, which comes first in the scope. If the dependency is also open by
/// itself, closing the opened object must not unmap what the relocations of the dependency are bound to.
TEST(DynamicLoader, RelocationTargetStaysLoadedWhileBoundObjectIsOpen)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_relocation_target");
    const fs::path & directory = temporary_directory.path();

    const std::string dependency_source = R"(
        int shared_value = 2;
        int read_value(void) { return shared_value; }
    )";
    if (!compileSharedObject(compiler, directory, "bound_dependency", dependency_source, "-Wl,-soname,bound_dependency.so"))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    const std::string root_source = R"(
        extern int read_value(void);
        int shared_value = 1;
        int call_dependency(void) { return read_value(); }
    )";
    if (!compileSharedObject(compiler, directory, "bound_root", root_source,
            "-Wl,-soname,bound_root.so", (directory / "bound_dependency.so").string()))
        GTEST_SKIP() << "cannot link a freestanding shared object against a dependency";

    DynamicLoader loader;
    loader.addSearchPath(directory.string());

    LoadedLibrary * root = loader.open((directory / "bound_root.so").string());
    LoadedLibrary * dependency = loader.open((directory / "bound_dependency.so").string());

    auto read_value = loader.getSymbol<int (*)()>(dependency, "read_value");
    ASSERT_NE(read_value, nullptr);
    /// The reference of the dependency to `shared_value` is preempted by the root object.
    EXPECT_EQ(read_value(), 1);

    /// The root object is not open anymore, but the dependency, which is, is bound to it.
    loader.close(root);
    EXPECT_EQ(read_value(), 1);

    loader.close(dependency);
}


/// The load bias must be a multiple of the largest alignment of a loadable segment, even when it exceeds a page.
TEST(DynamicLoader, SegmentAlignmentLargerThanPage)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_segment_alignment");
    const fs::path & directory = temporary_directory.path();

    constexpr uintptr_t alignment = 1 << 20;
    const std::string source = R"(
        __attribute__((aligned(1048576))) int aligned_value = 7;
        int read_aligned_value(void) { return aligned_value; }
    )";
    if (!compileSharedObject(compiler, directory, "aligned", source))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    /// Keep several instances mapped at once (one loader each), so that they cannot all happen to be aligned.
    std::vector<std::unique_ptr<DynamicLoader>> loaders;
    for (size_t i = 0; i < 8; ++i)
    {
        auto & loader = loaders.emplace_back(std::make_unique<DynamicLoader>());
        LoadedLibrary * library = loader->open((directory / "aligned.so").string());
        auto * value = loader->getSymbol<int *>(library, "aligned_value");
        ASSERT_NE(value, nullptr);
        EXPECT_EQ(reinterpret_cast<uintptr_t>(value) % alignment, 0);
        EXPECT_EQ(*value, 7);
        auto read_aligned_value = loader->getSymbol<int (*)()>(library, "read_aligned_value");
        ASSERT_NE(read_aligned_value, nullptr);
        EXPECT_EQ(read_aligned_value(), 7);
    }
}


#if defined(__aarch64__)
/// The executable pages of an object marked as compatible with branch target identification are guarded pages.
TEST(DynamicLoader, BranchTargetIdentificationOnAArch64)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_bti");
    const fs::path & directory = temporary_directory.path();

    const std::string source = R"(
        int value(void) { return 7; }
    )";
    if (!compileSharedObject(compiler, directory, "bti", source, "-mbranch-protection=standard -Wl,-z,force-bti"))
        GTEST_SKIP() << "cannot compile a shared object with branch target identification";

    DynamicLoader loader;
    LoadedLibrary * library = loader.open((directory / "bti.so").string());
    auto value = loader.getSymbol<int (*)()>(library, "value");
    ASSERT_NE(value, nullptr);
    EXPECT_EQ(value(), 7);

    bool system_supports_bti = false;
    {
        std::ifstream cpu_information("/proc/cpuinfo");
        std::string line;
        while (std::getline(cpu_information, line))
            if (line.starts_with("Features") && (" " + line + " ").contains(" bti "))
                system_supports_bti = true;
    }

    /// Find the mapping that contains the function and check its flags.
    std::ifstream maps("/proc/self/smaps");
    std::string line;
    bool in_mapping = false;
    bool found = false;
    bool guarded = false;
    uintptr_t address = reinterpret_cast<uintptr_t>(value);
    while (std::getline(maps, line))
    {
        uintptr_t begin = 0;
        uintptr_t end = 0;
        char dash = 0;
        std::istringstream header(line);
        if (header >> std::hex >> begin >> dash >> end && dash == '-' && line.find(':') > line.find(' '))
        {
            in_mapping = address >= begin && address < end;
            continue;
        }
        if (in_mapping && line.starts_with("VmFlags:"))
        {
            found = true;
            guarded = (line + " ").contains(" bt ");
            break;
        }
    }

    loader.close(library);

    if (!found)
        GTEST_SKIP() << "cannot read the flags of the mapping from /proc/self/smaps";
    EXPECT_EQ(guarded, system_supports_bti);
}
#endif


/// `DT_RPATH` (unlike `DT_RUNPATH`) applies to the whole tree of dependencies loaded through the object: a dependency
/// of a dependency is found through the `DT_RPATH` of the object that was opened.
TEST(DynamicLoader, LegacyRunPathIsInherited)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_inherited_rpath");
    const fs::path & directory = temporary_directory.path();
    fs::create_directories(directory / "lib");

    if (!compileSharedObject(compiler, directory / "lib", "libcdep", "int c_value(void) { return 7; }",
            "-Wl,-soname,libcdep.so"))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    const std::string b_source = R"(
        extern int c_value(void);
        int b_value(void) { return c_value(); }
    )";
    if (!compileSharedObject(compiler, directory / "lib", "libbdep", b_source,
            "-Wl,-soname,libbdep.so", (directory / "lib" / "libcdep.so").string()))
        GTEST_SKIP() << "cannot link a freestanding shared object against a dependency";

    const std::string a_source = R"(
        extern int b_value(void);
        int a_value(void) { return b_value(); }
    )";
    for (const char * tags : {"-Wl,--disable-new-dtags", "-Wl,--enable-new-dtags"})
    {
        if (!compileSharedObject(compiler, directory, "liba", a_source,
                std::string(tags) + " -Wl,-rpath,'$ORIGIN/lib'", (directory / "lib" / "libbdep.so").string()))
            GTEST_SKIP() << "cannot link a freestanding shared object against a dependency";

        DynamicLoader loader;
        if (std::string_view(tags) == "-Wl,--disable-new-dtags")
        {
            /// `DT_RPATH` of `liba.so` is used to find `libcdep.so`, which is needed by `libbdep.so`.
            LoadedLibrary * library = loader.open((directory / "liba.so").string());
            auto a_value = loader.getSymbol<int (*)()>(library, "a_value");
            ASSERT_NE(a_value, nullptr);
            EXPECT_EQ(a_value(), 7);
            loader.close(library);
        }
        else
        {
            /// `DT_RUNPATH` applies to the direct dependencies only, as in the system dynamic linker.
            EXPECT_THROW(loader.open((directory / "liba.so").string()), DB::Exception);
        }
    }
}


/// A hidden (non-default) version `foo@V1` satisfies only a reference to that exact version, not an unversioned one.
TEST(DynamicLoader, UnversionedReferenceIsNotBoundToHiddenVersion)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_hidden_version");
    const fs::path & directory = temporary_directory.path();

    {
        std::ofstream(directory / "provider.map") << "V1 { local: foo_v1; };";
    }

    const std::string provider_source = R"(
        int foo_v1(void) { return 1; }
        __asm__(".symver foo_v1,foo@V1");
    )";
    if (!compileSharedObject(compiler, directory, "libprovider", provider_source,
            "-Wl,-soname,libprovider.so -Wl,--version-script=" + (directory / "provider.map").string()))
        GTEST_SKIP() << "cannot compile a versioned shared object on this platform";

    const std::string consumer_source = R"(
        extern int foo(void);
        int call_foo(void) { return foo(); }
    )";
    if (!compileSharedObject(compiler, directory, "consumer", consumer_source,
            "-Wl,-rpath,'$ORIGIN'", (directory / "libprovider.so").string()))
        GTEST_SKIP() << "cannot link a freestanding shared object against a dependency";

    DynamicLoader loader;
    LoadedLibrary * provider = loader.open((directory / "libprovider.so").string());
    EXPECT_EQ(loader.getSymbol(provider, "foo"), nullptr);
    loader.close(provider);

    EXPECT_THROW(loader.open((directory / "consumer.so").string()), DB::Exception);
}


/// An object that exports nothing but imports a host function: the GNU hash table does not have to cover the
/// imported symbol (GNU ld writes an empty table with the symbol offset 1), with or without a System-V hash table.
TEST(DynamicLoader, ObjectWithImportsAndNoExports)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_no_exports");
    const fs::path & directory = temporary_directory.path();

    const std::string source = R"(
        extern void host_record(int);
        __attribute__((constructor)) static void initialize(void) { host_record(3); }
    )";

    for (const char * hash_style : {"gnu", "both"})
    {
        const std::string name = std::string("no_exports_") + hash_style;
        if (!compileSharedObject(compiler, directory, name, source,
                std::string("-fvisibility=hidden -Wl,--hash-style=") + hash_style))
            GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

        recorded_events.clear();
        DynamicLoader loader;
        loader.provideSymbol("host_record", reinterpret_cast<void *>(&hostRecord));
        LoadedLibrary * library = loader.open((directory / (name + ".so")).string());
        EXPECT_EQ(recorded_events, (std::vector<int>{3}));
        loader.close(library);
    }
}


/// An entry of `DT_INIT_ARRAY` is a relocated pointer, so ELF interposition may bind it to the code of another
/// object of the scope: here the constructor of the dependency is interposed by a function of the same name in
/// the object being opened, as the system dynamic linker does.
TEST(DynamicLoader, InterposedInitializer)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_interposed_initializer");
    const fs::path & directory = temporary_directory.path();

    const std::string dependency_source = R"(
        int init_count = 0;
        __attribute__((constructor)) void initialize(void) { init_count = 2; }
        int dependency_value(void) { return 7; }
    )";
    if (!compileSharedObject(compiler, directory, "interposed_dependency", dependency_source,
            "-Wl,-soname,interposed_dependency.so"))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    const std::string root_source = R"(
        extern int init_count;
        extern int dependency_value(void);
        void initialize(void) { init_count = 1; }
        int initialized(void) { return init_count; }
        int root_value(void) { return dependency_value(); }
    )";
    if (!compileSharedObject(compiler, directory, "interposed_root", root_source, "",
            (directory / "interposed_dependency.so").string()))
        GTEST_SKIP() << "cannot link a freestanding shared object against a dependency";

    DynamicLoader loader;
    loader.addSearchPath(directory.string());
    LoadedLibrary * library = loader.open((directory / "interposed_root.so").string());

    auto root_value = loader.getSymbol<int (*)()>(library, "root_value");
    auto initialized = loader.getSymbol<int (*)()>(library, "initialized");
    ASSERT_NE(root_value, nullptr);
    ASSERT_NE(initialized, nullptr);
    EXPECT_EQ(root_value(), 7);
    EXPECT_EQ(initialized(), 1);

    loader.close(library);
}


/// A relocation addend can be negative (a pointer formed as `end - 1`). The address it produces is the modular
/// sum of the symbol address and the addend, which must not be reported as an unsigned overflow.
TEST(DynamicLoader, NegativeRelocationAddend)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_negative_addend");
    const fs::path & directory = temporary_directory.path();

    const std::string source = R"(
        extern char host_end[];
        char * last = host_end - 1;
        static char local_bytes[4];
        char * local_before = local_bytes - 1;
        char * get_last(void) { return last; }
        char * get_local_before(void) { return local_before; }
        char * get_local_bytes(void) { return local_bytes; }
    )";
    if (!compileSharedObject(compiler, directory, "negative_addend", source))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    static char bytes[2];
    DynamicLoader loader;
    loader.provideSymbol("host_end", static_cast<void *>(bytes + 2));
    LoadedLibrary * library = loader.open((directory / "negative_addend.so").string());

    auto get_last = loader.getSymbol<char * (*)()>(library, "get_last");
    auto get_local_before = loader.getSymbol<char * (*)()>(library, "get_local_before");
    auto get_local_bytes = loader.getSymbol<char * (*)()>(library, "get_local_bytes");
    ASSERT_NE(get_last, nullptr);
    ASSERT_NE(get_local_before, nullptr);
    ASSERT_NE(get_local_bytes, nullptr);

    EXPECT_EQ(get_last(), bytes + 1);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(get_local_before()) + 1, reinterpret_cast<uintptr_t>(get_local_bytes()));

    loader.close(library);
}

/// A RELR (packed relative) relocation keeps its addend in the target word, and it may be negative as well, both for
/// an address entry and for the slots of a bitmap entry.
TEST(DynamicLoader, PackedNegativeRelocationAddend)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_packed_negative_addend");
    const fs::path & directory = temporary_directory.path();

    const std::string source = R"(
        extern const char __ehdr_start[] __attribute__((visibility("hidden")));
        const char * before[4] = { __ehdr_start - 1, __ehdr_start - 2, __ehdr_start - 3, __ehdr_start - 4 };
        const char * base(void) { return __ehdr_start; }
        const char * get_before(int i) { return before[i]; }
    )";
    if (!compileSharedObject(compiler, directory, "packed_negative_addend", source, "-Wl,-z,pack-relative-relocs")
        && !compileSharedObject(compiler, directory, "packed_negative_addend", source, "-fuse-ld=lld -Wl,--pack-dyn-relocs=relr"))
        GTEST_SKIP() << "cannot compile a shared object with packed relative relocations on this platform";

    DynamicLoader loader;
    LoadedLibrary * library = loader.open((directory / "packed_negative_addend.so").string());

    auto base = loader.getSymbol<const char * (*)()>(library, "base");
    auto get_before = loader.getSymbol<const char * (*)(int)>(library, "get_before");
    ASSERT_NE(base, nullptr);
    ASSERT_NE(get_before, nullptr);

    for (int i = 0; i < 4; ++i)
        EXPECT_EQ(reinterpret_cast<uintptr_t>(get_before(i)) + i + 1, reinterpret_cast<uintptr_t>(base()));

    loader.close(library);
}

/// A relocation may patch a pointer at an unaligned address, e.g. a field of a packed structure.
TEST(DynamicLoader, UnalignedRelocationTarget)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_unaligned_relocation");
    const fs::path & directory = temporary_directory.path();

    const std::string source = R"(
        extern int host_value;
        static int value = 7;
        struct __attribute__((packed)) Packed { char tag; int * local_pointer; char other_tag; int * host_pointer; };
        struct Packed packed = { 1, &value, 2, &host_value };
        int get_local(void) { return *packed.local_pointer; }
        int get_host(void) { return *packed.host_pointer; }
    )";
    if (!compileSharedObject(compiler, directory, "unaligned_relocation", source))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";

    static int host_value = 11;
    DynamicLoader loader;
    loader.provideSymbol("host_value", static_cast<void *>(&host_value));
    LoadedLibrary * library = loader.open((directory / "unaligned_relocation.so").string());

    auto get_local = loader.getSymbol<int (*)()>(library, "get_local");
    auto get_host = loader.getSymbol<int (*)()>(library, "get_host");
    ASSERT_NE(get_local, nullptr);
    ASSERT_NE(get_host, nullptr);
    EXPECT_EQ(get_local(), 7);
    EXPECT_EQ(get_host(), 11);

    loader.close(library);
}

/// A consumer bound to a symbol of a sibling dependency (not its own `DT_NEEDED`) may use it from its finalizer, so
/// the sibling is finalized after it, as with the system dynamic linker.
TEST(DynamicLoader, SymbolProviderIsFinalizedAfterItsConsumer)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_provider_teardown");
    const fs::path & directory = temporary_directory.path();

    const std::string consumer_source = R"(
        extern void host_record(int);
        extern int provider_state(void);
        __attribute__((destructor)) static void finalize(void) { host_record(provider_state()); }
        int consumer_value(void) { return 7; }
    )";
    const std::string provider_source = R"(
        extern void host_record(int);
        static int state;
        __attribute__((constructor)) static void initialize(void) { state = 42; }
        __attribute__((destructor)) static void finalize(void) { state = 0; host_record(-1); }
        int provider_state(void) { return state; }
    )";
    if (!compileSharedObject(compiler, directory, "consumer", consumer_source, "-Wl,-soname,consumer.so")
        || !compileSharedObject(compiler, directory, "provider", provider_source, "-Wl,-soname,provider.so"))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";
    if (!compileSharedObject(compiler, directory, "root", "int root_value(void) { return 0; }",
            "-Wl,--no-as-needed", (directory / "consumer.so").string() + " " + (directory / "provider.so").string()))
        GTEST_SKIP() << "cannot link a freestanding shared object against its dependencies";

    const std::vector<int> expected_events{42, -1};

    /// An explicit `close`.
    {
        recorded_events.clear();
        DynamicLoader loader;
        loader.provideSymbol("host_record", reinterpret_cast<void *>(&hostRecord));
        loader.addSearchPath(directory.string());
        LoadedLibrary * library = loader.open((directory / "root.so").string());
        loader.close(library);
        EXPECT_EQ(recorded_events, expected_events);
    }

    /// The loader is destroyed while the library is still open.
    {
        recorded_events.clear();
        {
            DynamicLoader loader;
            loader.provideSymbol("host_record", reinterpret_cast<void *>(&hostRecord));
            loader.addSearchPath(directory.string());
            loader.open((directory / "root.so").string());
        }
        EXPECT_EQ(recorded_events, expected_events);
    }
}


/// A dependency bound to a symbol of its dependent (a relocation cycle against a `DT_NEEDED` edge) is still
/// finalized after the dependent: the `DT_NEEDED` edge takes precedence, regardless of the order of the paths.
TEST(DynamicLoader, DependencyBoundToItsDependentIsFinalizedLast)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_teardown_cycle");
    const fs::path & directory = temporary_directory.path();

    /// The names are chosen so that the dependency comes first in the order of the paths.
    const std::string dependency_source = R"(
        extern void host_record(int);
        extern int root_anchor;
        static int state;
        __attribute__((constructor)) static void initialize(void) { state = 42; }
        __attribute__((destructor)) static void finalize(void) { state = 0; host_record(-1); }
        int dependency_state(void) { return state; }
        int dependency_value(void) { return state + root_anchor; }
    )";
    const std::string dependent_source = R"(
        extern void host_record(int);
        extern int dependency_state(void);
        extern int dependency_value(void);
        int root_anchor = 7;
        __attribute__((destructor)) static void finalize(void) { host_record(dependency_state()); }
        int root_value(void) { return dependency_value(); }
    )";
    if (!compileSharedObject(compiler, directory, "a_dependency", dependency_source, "-Wl,-soname,a_dependency.so"))
        GTEST_SKIP() << "cannot compile a freestanding shared object on this platform";
    if (!compileSharedObject(compiler, directory, "z_dependent", dependent_source,
            "-Wl,--no-as-needed", (directory / "a_dependency.so").string()))
        GTEST_SKIP() << "cannot link a freestanding shared object against its dependencies";

    const std::vector<int> expected_events{42, -1};

    /// An explicit `close`.
    {
        recorded_events.clear();
        DynamicLoader loader;
        loader.provideSymbol("host_record", reinterpret_cast<void *>(&hostRecord));
        loader.addSearchPath(directory.string());
        LoadedLibrary * library = loader.open((directory / "z_dependent.so").string());
        EXPECT_EQ(loader.getSymbol<int (*)()>(library, "root_value")(), 49);
        loader.close(library);
        EXPECT_EQ(recorded_events, expected_events);
    }

    /// The loader is destroyed while the library is still open.
    {
        recorded_events.clear();
        {
            DynamicLoader loader;
            loader.provideSymbol("host_record", reinterpret_cast<void *>(&hostRecord));
            loader.addSearchPath(directory.string());
            loader.open((directory / "z_dependent.so").string());
        }
        EXPECT_EQ(recorded_events, expected_events);
    }
}

/// An object linked with `-Bsymbolic` binds to its own definitions before those of the scope: here, to its own
/// indirect function rather than to the function of the same name in the root object.
TEST(DynamicLoader, SymbolicObjectBindsToItsOwnDefinitions)
{
    std::string compiler = findCompiler();
    if (compiler.empty())
        GTEST_SKIP() << "no C compiler available";

    TemporaryDirectory temporary_directory("gtest_dynamic_loader_symbolic");
    const fs::path & directory = temporary_directory.path();

    const std::string dependency_source = R"(
        static int implementation(void) { return 11; }
        static void * choose(void) { return implementation; }
        int chosen(void) __attribute__((ifunc("choose")));
        int dependency_value(void) { return chosen(); }
    )";
    const std::string root_source = R"(
        extern int dependency_value(void);
        int chosen(void) { return 22; }
        int root_value(void) { return dependency_value(); }
    )";
    if (!compileSharedObject(compiler, directory, "dependency", dependency_source, "-Wl,-Bsymbolic,-soname,dependency.so"))
        GTEST_SKIP() << "cannot compile a freestanding shared object with an indirect function on this platform";
    if (!compileSharedObject(compiler, directory, "root", root_source,
            "-Wl,--no-as-needed", (directory / "dependency.so").string()))
        GTEST_SKIP() << "cannot link a freestanding shared object against its dependencies";

    DynamicLoader loader;
    loader.addSearchPath(directory.string());
    LoadedLibrary * library = loader.open((directory / "root.so").string());
    EXPECT_EQ(loader.getSymbol<int (*)()>(library, "root_value")(), 11);
    loader.close(library);
}

#endif
