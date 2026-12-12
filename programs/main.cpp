#include <base/pathToString.h>
#include <base/phdr_cache.h>
#include <base/safeExit.h>
#include <base/scope_guard.h>
#include <base/defines.h>
#include <base/sanitizer_options.h>

#include <Common/EnvironmentChecks.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/getHashOfLoadedBinary.h>
#include <Common/Crypto/OpenSSLInitializer.h>


#include "config.h"
#include "config_tools.h"

#include <fcntl.h>
#include <unistd.h>
#if !defined(OS_WINDOWS)
#include <sched.h>
#include <sys/resource.h>
#endif

#if defined(OS_WINDOWS)
#include <Poco/Net/Net.h>
#include <Poco/UnWindows.h>
#include <shellapi.h>
#endif

#include <algorithm>
#include <cctype>
#include <charconv>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <new>
#include <string>
#include <string_view>
#include <utility> /// pair
#include <vector>

/// Universal executable for various clickhouse applications
int mainEntryClickHouseBenchmark(int argc, char ** argv);
int mainEntryClickHouseCheckMarks(int argc, char ** argv);
int mainEntryClickHouseChecksumForCompressedBlock(int, char **);
int mainEntryClickHouseClient(int argc, char ** argv);
int mainEntryClickHouseCompressor(int argc, char ** argv);
int mainEntryClickHouseDisks(int argc, char ** argv);
int mainEntryClickHouseExtractFromConfig(int argc, char ** argv);
int mainEntryClickHouseFormat(int argc, char ** argv);
int mainEntryClickHouseFstDumpTree(int argc, char ** argv);
#if !defined(OS_WINDOWS)
int mainEntryClickHouseGitImport(int argc, char ** argv);
#endif
int mainEntryClickHouseLocal(int argc, char ** argv);
int mainEntryClickHouseObfuscator(int argc, char ** argv);
int mainEntryClickHouseOomCanary(int argc, char ** argv);
#if ENABLE_CLICKHOUSE_SU
int mainEntryClickHouseSU(int argc, char ** argv);
#endif
#if ENABLE_CLICKHOUSE_DOCKER_INIT
int mainEntryClickHouseDockerInit(int argc, char ** argv);
#endif
int mainEntryClickHouseServer(int argc, char ** argv);
int mainEntryClickHouseStaticFilesDiskUploader(int argc, char ** argv);

#if defined(OS_WINDOWS)
/// The server cannot run on Windows: its startup goes through BaseDaemon, which needs POSIX
/// signals, fork and friends. Without this stub the mode would be dispatched anyway and fail
/// deep inside daemon startup with NOT_IMPLEMENTED from an internal primitive
/// (BaseDaemon::closeFDs). Reject it up front with a clear message instead.
int mainEntryClickHouseServerUnsupportedOnWindows(int argc, char ** argv);
int mainEntryClickHouseServerUnsupportedOnWindows(int, char **)
{
    std::cerr << "ClickHouse server is not supported on Windows.\n"
                 "Use 'clickhouse local' to query data without a server,\n"
                 "or 'clickhouse client' to connect to a server running on another machine." << std::endl;
    return -1;
}
#endif
int mainEntryClickHouseZooKeeperDumpTree(int argc, char ** argv);
int mainEntryClickHouseZooKeeperRemoveByList(int argc, char ** argv);

int mainEntryClickHouseHashBinary(int argc, char ** argv);
int mainEntryClickHouseHashBinary(int argc, char ** argv)
{
    if (argc > 1 && (strcmp(argv[1], "--help") == 0 || strcmp(argv[1], "-h") == 0))
    {
        std::cout << "Usage: clickhouse hash-binary\n"
                     "Prints hash of ClickHouse binary.\n"
                     "  -h, --help   Print this message\n"
                     "Result is intentionally without newline. So you can run:\n"
                     "objcopy --add-section .clickhouse.hash=<(./clickhouse hash-binary) clickhouse\n\n"
                     "Current binary hash: ";
    }
    std::cout << getHashOfLoadedBinaryHex();
    return 0;
}

#if ENABLE_CLICKHOUSE_KEEPER
int mainEntryClickHouseKeeper(int argc, char ** argv);
#endif
#if ENABLE_CLICKHOUSE_KEEPER_CONVERTER
int mainEntryClickHouseKeeperConverter(int argc, char ** argv);
#endif
#if ENABLE_CLICKHOUSE_KEEPER_CLIENT
int mainEntryClickHouseKeeperClient(int argc, char ** argv);
#endif
#if USE_RAPIDJSON && USE_NURAFT
int mainEntryClickHouseKeeperBench(int argc, char ** argv);
#endif
#if USE_NURAFT
int mainEntryClickHouseKeeperDataDumper(int argc, char ** argv);
int mainEntryClickHouseKeeperUtils(int argc, char ** argv);
#endif

#if USE_CHDIG
extern "C" int chdig_main(int argc, char ** argv);
int mainEntryClickHouseChdig(int argc, char ** argv);
int mainEntryClickHouseChdig(int argc, char ** argv)
{
    return chdig_main(argc, argv);
}
#endif

// install
#if ENABLE_CLICKHOUSE_INSTALL
int mainEntryClickHouseInstall(int argc, char ** argv);
int mainEntryClickHouseStart(int argc, char ** argv);
int mainEntryClickHouseStop(int argc, char ** argv);
int mainEntryClickHouseStatus(int argc, char ** argv);
int mainEntryClickHouseRestart(int argc, char ** argv);
#endif

// packed-io: list/extract/create ClickHouse packed-format archives
int mainEntryClickHousePackedIO(int argc, char ** argv);

/// Private-only programs
#if CLICKHOUSE_CLOUD
int mainEntryClickHouseSharedCatalogUtil(int argc, char ** argv);
#if ENABLE_DISTRIBUTED_CACHE
int mainEntryClickHouseDistributedCache(int argc, char ** argv);
#endif
int mainEntryClickHouseSharedMergeTreeGarbageCleaner(int argc, char ** argv);
int mainEntryClickHouseClearZooKeeperLocks(int argc, char ** argv);
int mainEntryClickHouseMangler(int argc, char ** argv);
#endif

namespace
{

using MainFunc = int (*)(int, char**);

/// Forward declaration, since clickhouse_applications is defined after this function.
void printHelp(std::ostream & out);

int mainEntryHelp(int, char **)
{
    printHelp(std::cout);
    return 0;
}

int printHelpOnError(int, char **)
{
    printHelp(std::cerr);
    return -1;
}

/// Add an item here to register new application.
/// This list has a "priority" - e.g. we need to disambiguate clickhouse --format being
/// either clickouse-format or clickhouse-{local, client} --format.
/// Currently we will prefer the latter option.
std::pair<std::string_view, MainFunc> clickhouse_applications[] =
{
    {"local", mainEntryClickHouseLocal},
    {"client", mainEntryClickHouseClient},
#if USE_CHDIG
    {"chdig", mainEntryClickHouseChdig},
    {"dig", mainEntryClickHouseChdig},
#endif
    {"benchmark", mainEntryClickHouseBenchmark},
#if defined(OS_WINDOWS)
    /// Registered so that `clickhouse server` and the `clickhouse-server` alias reject the mode
    /// with a clear message instead of failing inside daemon startup; hidden from the help.
    {"server", mainEntryClickHouseServerUnsupportedOnWindows},
#else
    {"server", mainEntryClickHouseServer},
#endif
    {"extract-from-config", mainEntryClickHouseExtractFromConfig},
    {"compressor", mainEntryClickHouseCompressor},
    {"format", mainEntryClickHouseFormat},
    {"obfuscator", mainEntryClickHouseObfuscator},
    {"oom-canary", mainEntryClickHouseOomCanary},
#if !defined(OS_WINDOWS)
    {"git-import", mainEntryClickHouseGitImport},
#endif
    {"static-files-disk-uploader", mainEntryClickHouseStaticFilesDiskUploader},
#if ENABLE_CLICKHOUSE_SU
    {"su", mainEntryClickHouseSU},
#endif
#if ENABLE_CLICKHOUSE_DOCKER_INIT
    {"docker-init", mainEntryClickHouseDockerInit},
#endif
    {"hash-binary", mainEntryClickHouseHashBinary},
    {"disks", mainEntryClickHouseDisks},
    {"check-marks", mainEntryClickHouseCheckMarks},
    {"checksum-for-compressed-block", mainEntryClickHouseChecksumForCompressedBlock},
    {"zookeeper-dump-tree", mainEntryClickHouseZooKeeperDumpTree},
    {"zookeeper-remove-by-list", mainEntryClickHouseZooKeeperRemoveByList},

    // keeper
#if ENABLE_CLICKHOUSE_KEEPER && !defined(OS_WINDOWS)
    {"keeper", mainEntryClickHouseKeeper},
#endif
#if ENABLE_CLICKHOUSE_KEEPER_CONVERTER
    {"keeper-converter", mainEntryClickHouseKeeperConverter},
#endif
#if ENABLE_CLICKHOUSE_KEEPER_CLIENT
    {"keeper-client", mainEntryClickHouseKeeperClient},
#endif
#if USE_RAPIDJSON && USE_NURAFT
    {"keeper-bench", mainEntryClickHouseKeeperBench},
#endif
#if USE_NURAFT
    {"keeper-data-dumper", mainEntryClickHouseKeeperDataDumper},
    {"keeper-utils", mainEntryClickHouseKeeperUtils},
#endif
    // install
#if ENABLE_CLICKHOUSE_INSTALL
    {"install", mainEntryClickHouseInstall},
    {"start", mainEntryClickHouseStart},
    {"stop", mainEntryClickHouseStop},
    {"status", mainEntryClickHouseStatus},
    {"restart", mainEntryClickHouseRestart},
#endif
    // help
    {"help", mainEntryHelp},
    {"packed-io", mainEntryClickHousePackedIO},

/// Private-only programs
#if CLICKHOUSE_CLOUD
    {"shared-merge-tree-garbage-cleaner", mainEntryClickHouseSharedMergeTreeGarbageCleaner},
    {"clear-zookeeper-locks", mainEntryClickHouseClearZooKeeperLocks},
    {"shared-catalog-util", mainEntryClickHouseSharedCatalogUtil},
    {"mangler", mainEntryClickHouseMangler},
#if ENABLE_DISTRIBUTED_CACHE
    {"distributed-cache", mainEntryClickHouseDistributedCache}
#endif
#endif
};

void printHelp(std::ostream & out)
{
    out << "Use one of the following commands:" << std::endl;
    for (const auto & application : clickhouse_applications)
    {
#if defined(OS_WINDOWS)
        /// The entry only exists to print that the mode is unsupported - do not advertise it.
        if (application.second == mainEntryClickHouseServerUnsupportedOnWindows)
            continue;
#endif
        out << "clickhouse " << application.first << " [args] " << std::endl;
    }
}

/// Add an item here to register a new short name
std::pair<std::string_view, std::string_view> clickhouse_short_names[] =
{
    {"chl", "local"},
    {"chc", "client"},
#if USE_CHDIG
    {"chdig", "chdig"},
#endif
};

}

/// `argv[0]` reduced to a program name: the basename, with the Windows executable suffix
/// stripped, so that "/usr/bin/clickhouse-local", "clickhouse-local.exe" and
/// "C:\Programs\clickhouse-local.exe" all compare equal to "clickhouse-local".
static std::string_view programNameFromArgv0(std::string_view argv0)
{
#if defined(OS_WINDOWS)
    /// Windows path components are separated by either slash; a backslash is a legal (if
    /// unusual) file-name character on POSIX, so it is a separator only here.
    static constexpr std::string_view separators = "/\\";
#else
    static constexpr std::string_view separators = "/";
#endif
    if (const auto pos = argv0.find_last_of(separators); pos != std::string_view::npos)
        argv0.remove_prefix(pos + 1);

#if defined(OS_WINDOWS)
    /// Windows file names are case-insensitive, so ".EXE" spells the same suffix.
    static constexpr std::string_view suffix = ".exe";
    if (argv0.size() > suffix.size())
    {
        const auto tail = argv0.substr(argv0.size() - suffix.size());
        if (std::equal(tail.begin(), tail.end(), suffix.begin(), [](char a, char b) { return std::tolower(static_cast<unsigned char>(a)) == b; }))
            argv0.remove_suffix(suffix.size());
    }
#endif

    return argv0;
}

static bool isClickHouseApp(std::string_view app_suffix, std::vector<char *> & argv)
{
    for (const auto & [alias, name] : clickhouse_short_names)
        if (app_suffix == name
            && !argv.empty() && programNameFromArgv0(argv[0]) == alias)
            return true;

    /// Use app if the first arg 'app' is passed (the arg should be quietly removed)
    if (argv.size() >= 2)
    {
        auto first_arg = argv.begin() + 1;

        /// 'clickhouse --client ...' and 'clickhouse client ...' are Ok
        if (*first_arg == app_suffix
            || (std::string_view(*first_arg).starts_with("--") && std::string_view(*first_arg).substr(2) == app_suffix))
        {
            argv.erase(first_arg);
            return true;
        }
    }

    /// Use app if clickhouse binary is run through symbolic link with name clickhouse-app
    std::string app_name = "clickhouse-" + std::string(app_suffix);
    return !argv.empty() && programNameFromArgv0(argv[0]) == app_name;
}

#if ENABLE_CLICKHOUSE_KEEPER
/// `clickhouse-keeper` used to be a separate binary with its own dispatcher (see `programs/keeper/keeper_main.cpp`).
/// Now it is a symlink to `clickhouse`, so keep the subcommands that dispatcher supported working:
/// `clickhouse-keeper client`, `clickhouse-keeper keeper-client`, `clickhouse-keeper converter`,
/// `clickhouse-keeper keeper-converter` and `clickhouse-keeper keeper` (also with the `--` prefix).
/// `clickhouse-keeper help` lists these subcommands, as the former dispatcher did.
/// Any other invocation runs the Keeper server, as before.
static const std::pair<std::string_view, MainFunc> keeper_applications[] =
{
    {"keeper", mainEntryClickHouseKeeper},
#if ENABLE_CLICKHOUSE_KEEPER_CONVERTER
    {"converter", mainEntryClickHouseKeeperConverter},
    {"keeper-converter", mainEntryClickHouseKeeperConverter},
#endif
#if ENABLE_CLICKHOUSE_KEEPER_CLIENT
    {"client", mainEntryClickHouseKeeperClient},
    {"keeper-client", mainEntryClickHouseKeeperClient},
#endif
};

static int mainEntryKeeperHelp(int, char **)
{
    std::cout << "Use one of the following commands:" << std::endl;
    for (const auto & application : keeper_applications)
        std::cout << "clickhouse-keeper " << application.first << " [args]" << std::endl;
    std::cout << "Without a command, clickhouse-keeper runs the Keeper server." << std::endl;
    return 0;
}

/// Returns `nullptr` if the binary is not invoked as `clickhouse-keeper`.
static MainFunc getStandaloneKeeperApp(std::vector<char *> & argv)
{
    if (argv.empty())
        return nullptr;

    std::string_view program(argv[0]);
    if (program != "clickhouse-keeper" && !program.ends_with("/clickhouse-keeper"))
        return nullptr;

    if (argv.size() >= 2)
    {
        std::string_view first_arg(argv[1]);
        /// A bare `help` must not fall through to the Keeper server, which ignores positional arguments.
        /// `--help` is passed to the Keeper server, which prints its own options.
        if (first_arg == "help")
        {
            argv.erase(argv.begin() + 1);
            return mainEntryKeeperHelp;
        }

        if (first_arg.starts_with("--"))
            first_arg.remove_prefix(2);

        for (const auto & [name, func] : keeper_applications)
        {
            if (first_arg == name)
            {
                argv.erase(argv.begin() + 1);
                return func;
            }
        }
    }

    return mainEntryClickHouseKeeper;
}
#endif

/// Don't allow dlopen in the main ClickHouse binary, because it is harmful and insecure.
/// We don't use it. But it can be used by some libraries for implementation of "plugins".
/// We absolutely discourage the ancient technique of loading
/// 3rd-party uncontrolled dangerous libraries into the process address space,
/// because it is insane.
///
/// We do allow `dlopen()` in case of OpenSSL FIPS build,
/// because it requires a FIPS provider (i.e. fips.so), which is loaded dynamically.
///
/// And in a build with the GPU engine, because CUDA has no other way to reach a device: there is
/// no static driver library to link: even `libcudart_static.a` finds the driver by
/// `dlopen("libcuda.so.1")`, and with the stub below in place it is told there is none and reports
/// that the driver is too old. So `-DENABLE_GPU=1` gives up this protection for the whole binary,
/// which is one more reason for that build to stay experimental.
///
/// Not on WebAssembly: Emscripten's libc unconditionally defines `dlerror` (its own code
/// pulls it in), so the override would be a duplicate symbol at the link - and a sandbox
/// cannot load libraries in the first place.
///
/// Not with Cosmopolitan Libc: its own `dlopen` is the same kind of stub (it always returns null),
/// so the override would be a duplicate symbol at the link.
///
/// Keep this guard identical to the one in `programs/keeper/keeper_main.cpp`.
#if !(defined(USE_MUSL) || USE_OPENSSL_FIPS || USE_GPU || defined(OS_WASM) || defined(OS_COSMOPOLITAN))
/// Exported even under `-fvisibility=hidden`: otherwise libc would use its real `dlopen`.
#pragma GCC visibility push(default)
extern "C"
{
    void * dlopen(const char *, int);
    void * dlmopen(long, const char *, int); // NOLINT
    int dlclose(void *);
    const char * dlerror();

    void * dlopen(const char *, int)
    {
        return nullptr;
    }

    void * dlmopen(long, const char *, int) // NOLINT
    {
        return nullptr;
    }

    int dlclose(void *)
    {
        return 0;
    }

    const char * dlerror()
    {
        return "ClickHouse does not allow dynamic library loading";
    }
}
#pragma GCC visibility pop
#endif

#if USE_JEMALLOC && defined(OS_LINUX) && !defined(USE_MUSL)
/// A short-lived clickhouse-local process faults in fewer pages with a few shared arenas than with per-CPU ones.
/// jemalloc reads `je_malloc_conf` at its first allocation, which comes after `.preinit_array`.
extern "C"
{
const char * je_malloc_conf = nullptr;
}

static void configureJemallocForLocal(int argc, char ** argv, char ** envp)
{
    /// NOTE: You cannot have any allocations here
    if (argc < 1 || !argv || !argv[0])
        return;

    std::string_view program(argv[0]);
    if (auto slash = program.rfind('/'); slash != std::string_view::npos)
        program.remove_prefix(slash + 1);
    std::string_view first_arg = (argc >= 2 && argv[1]) ? std::string_view(argv[1]) : std::string_view();

    bool is_local = program == "clickhouse-local" || first_arg == "local" || first_arg == "--local";
    for (const auto & [alias, name] : clickhouse_short_names)
        is_local = is_local || (name == "local" && program == alias);
    if (!is_local)
        return;

    for (char ** env = envp; env && *env; ++env)
        if (std::string_view(*env).starts_with("MALLOC_CONF="))
            return;

    /// `cpu_set_t` holds only 1024 CPUs, and `sched_getaffinity` fails with EINVAL when the kernel mask is wider.
    /// 8192 is the largest `NR_CPUS` of the supported architectures.
    UInt64 mask[8192 / 64] = {};
    auto * cpus = reinterpret_cast<cpu_set_t *>(mask);
    if (0 != sched_getaffinity(0, sizeof(mask), cpus))
        return;
    unsigned num_cpus = static_cast<unsigned>(CPU_COUNT_S(sizeof(mask), cpus));
    if (num_cpus == 0)
        return;
    unsigned num_arenas = std::min(std::max((num_cpus + 7) / 8, 2u), num_cpus);

    static char config[64] = "percpu_arena:disabled,narenas:";
    char * end = config + std::string_view(config).size();
    auto [ptr, ec] = std::to_chars(end, config + sizeof(config) - 1, num_arenas);
    if (ec != std::errc())
        return;
    *ptr = '\0';
    je_malloc_conf = config;
}

__attribute__((section(".preinit_array"), used))
static void (* const configure_jemalloc_for_local)(int, char **, char **) = configureJemallocForLocal;
#endif

/// Ignore messages which can be safely ignored, e.g. EAGAIN on pthread_create,
/// or messages that do not mean anything to the user.
#if USE_JEMALLOC
extern "C" void (*je_malloc_message)(void *, const char * s);
static __attribute__((constructor(0))) void init_je_malloc_message()
{
    je_malloc_message = [](void *, const char * str)
    {
        /// NOTE: You cannot have any allocations here

        std::string_view message_view{str};
        if (message_view == "<jemalloc>: background thread creation failed (11)\n")
            return;

#    if defined(SYS_write)
        syscall(SYS_write, STDERR_FILENO, message_view.data(), message_view.size());
#    else
        write(STDERR_FILENO, message_view.data(), message_view.size());
#    endif
    };
}
#endif

#if defined(OS_LINUX) && !defined(ADDRESS_SANITIZER) && !defined(THREAD_SANITIZER) && !defined(MEMORY_SANITIZER)
/// Linux grows the descriptor table of a multithreaded process only after an RCU grace period, and threads that open
/// files meanwhile wait. Grow it before jemalloc starts its background thread: from `.preinit_array` on glibc, from a
/// priority 0 constructor on musl, which skips it. Sanitizer runtimes would intercept these calls uninitialized.
static void reserveFileDescriptorTable(int, char **, char **)
{
    rlimit rlim{};
    if (0 != getrlimit(RLIMIT_NOFILE, &rlim))
        return;
    rlim_t count = 4096;
    if (rlim.rlim_cur != RLIM_INFINITY && rlim.rlim_cur < count)
        count = rlim.rlim_cur;
    /// The initial table has 64 entries.
    if (count <= 64)
        return;

    int fd = open("/dev/null", O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return;
    int high_fd = fcntl(fd, F_DUPFD_CLOEXEC, static_cast<int>(count - 1));
    if (high_fd >= 0)
    {
        [[maybe_unused]] int high_err = close(high_fd);
    }
    [[maybe_unused]] int err = close(fd);
}

#if defined(USE_MUSL)
static __attribute__((constructor(0))) void reserveFileDescriptorTableAtStart()
{
    reserveFileDescriptorTable(0, nullptr, nullptr);
}
#else
__attribute__((section(".preinit_array"), used))
static void (* const reserve_file_descriptor_table)(int, char **, char **) = reserveFileDescriptorTable;
#endif
#endif

/// OpenSSL early initialization.
/// See also EnvironmentChecks.cpp for other static initializers.
/// Must be ran after EnvironmentChecks.cpp, as OpenSSL uses SSE4.1 and POPCNT.
static __attribute__((constructor(202))) void init_ssl()
{
    DB::OpenSSLInitializer::instance();
}

#if defined(OS_WINDOWS)
/// The C runtime's `main` receives `argv` decoded through the active code page, so an argument
/// outside it - a non-ASCII `--query`, file name or setting value - is mangled before ClickHouse
/// sees it, while everything past this point treats strings as UTF-8. Rebuild `argv` from the
/// wide command line instead. The strings are static because `argv` has to outlive `main`.
static bool getUtf8Argv(int & argc, char **& argv)
{
    int wide_argc = 0;
    LPWSTR * wide_argv = CommandLineToArgvW(GetCommandLineW(), &wide_argc);
    if (!wide_argv)
        return false;
    SCOPE_EXIT({ LocalFree(wide_argv); });

    static std::vector<std::string> utf8_args;
    static std::vector<char *> utf8_argv;
    utf8_args.reserve(wide_argc);

    for (int i = 0; i < wide_argc; ++i)
    {
        /// With a length of `-1` the sizes include the terminating NUL.
        const int size = WideCharToMultiByte(CP_UTF8, WC_ERR_INVALID_CHARS, wide_argv[i], -1, nullptr, 0, nullptr, nullptr);
        if (size <= 0)
            return false;
        std::string & arg = utf8_args.emplace_back(size, '\0');
        if (WideCharToMultiByte(CP_UTF8, WC_ERR_INVALID_CHARS, wide_argv[i], -1, arg.data(), size, nullptr, nullptr) != size)
            return false;
        arg.resize(size - 1);
    }

    for (auto & arg : utf8_args)
        utf8_argv.push_back(arg.data());
    utf8_argv.push_back(nullptr);

    argc = wide_argc;
    argv = utf8_argv.data();
    return true;
}
#endif

#if defined(OS_WINDOWS)
/// What `main` changed in the console, to be put back on exit. Plain data, set before the function below is
/// registered and never changed after: the function runs on the console control handler's thread as well,
/// possibly while the main thread is exiting too, so it only reads them, and restoring twice is harmless.
static UINT original_console_output_code_page = 0;
static UINT original_console_input_code_page = 0;
static std::pair<HANDLE, DWORD> original_console_output_modes[2];
static size_t original_console_output_modes_size = 0;
/// The input mode as it was at startup. Raw input (no line input, no echo) is set temporarily by the
/// line editor, the keystroke interceptor of the progress table and the passphrase prompt, each of
/// which restores it on its own way out - but not on `safeExit`, which skips their cleanup.
static HANDLE original_console_input_handle = nullptr;
static DWORD original_console_input_mode = 0;

static void restoreConsoleState()
{
    if (original_console_input_handle)
        SetConsoleMode(original_console_input_handle, original_console_input_mode);
    for (size_t i = original_console_output_modes_size; i > 0; --i)
        SetConsoleMode(original_console_output_modes[i - 1].first, original_console_output_modes[i - 1].second);
    if (original_console_input_code_page != 0)
        SetConsoleCP(original_console_input_code_page);
    if (original_console_output_code_page != 0)
        SetConsoleOutputCP(original_console_output_code_page);
}

/// A self-extracting executable (see utils/self-extracting-executable/decompressor_windows.cpp) replaces
/// itself with this program on its first run, and its own file remains as `<name>.compressed`: Windows
/// does not allow deleting the file of a running program, and that first run lasts until this program has
/// finished. So this program deletes the file when it starts the next time. Usually there is no such file,
/// and it costs one failed system call.
static void removeSelfExtractingExecutable()
{
    std::wstring path(MAX_PATH, L'\0');
    while (true)
    {
        const DWORD size = GetModuleFileNameW(nullptr, path.data(), static_cast<DWORD>(path.size()));
        if (size == 0)
            return;
        if (size < path.size())
        {
            path.resize(size);
            break;
        }
        path.resize(path.size() * 2);
    }

    /// It fails while the first run is in progress, which is fine: the next start will do it.
    path += L".compressed";
    DeleteFileW(path.c_str());
}
#endif

/// This allows to implement assert to forbid initialization of a class in static constructors.
/// Usage:
///
/// extern bool inside_main;
/// class C { C() { assert(inside_main); } };
bool inside_main = false;

int main(int argc_, char ** argv_)
{
    inside_main = true;
    SCOPE_EXIT({ inside_main = false; });

#if defined(OS_WINDOWS)
    removeSelfExtractingExecutable();

    /// Winsock must be started before the first socket call. Poco does that from a static
    /// initializer in `Net.cpp`, but `_poco_net` is a static library and nothing references that
    /// translation unit, so the linker is free to drop it - and then the first socket call fails
    /// with `WSANOTINITIALISED`. Calling `initializeNetwork` here forces `Net.cpp` into the link
    /// (so its initializer runs before `main` even starts) and starts Winsock even if the
    /// initializer were compiled out. `WSAStartup` is reference-counted, so the double start is
    /// harmless; the extra reference also keeps Winsock alive through static destruction.
    Poco::Net::initializeNetwork();

    if (!getUtf8Argv(argc_, argv_))
    {
        std::cerr << "Cannot read the command line as UTF-8, error code: " << GetLastError() << std::endl;
        return 1;
    }

    /// Query results are written as UTF-8 bytes, and a console renders the bytes written to it in its
    /// output code page. Select UTF-8 for the lifetime of the process and restore the user's code page
    /// on exit. Redirected output has no console code page and receives the bytes as they are.
    const UINT console_output_code_page = GetConsoleOutputCP();
    if (console_output_code_page != 0 && console_output_code_page != CP_UTF8 && SetConsoleOutputCP(CP_UTF8))
        original_console_output_code_page = console_output_code_page;

    /// The input code page is separate. It decides the bytes that narrow reads of the console
    /// (`ReadFile` of stdin, as by a `File` table over it in `clickhouse-local`) produce from the
    /// characters typed. Redirected input has no console code page and is read as it is.
    const UINT console_input_code_page = GetConsoleCP();
    if (console_input_code_page != 0 && console_input_code_page != CP_UTF8 && SetConsoleCP(CP_UTF8))
        original_console_input_code_page = console_input_code_page;

    /// Formatting of `Pretty` formats, the progress bar and cursor control are written as ANSI escape
    /// sequences, and a console interprets them only with `ENABLE_VIRTUAL_TERMINAL_PROCESSING` set on
    /// its screen buffer - otherwise it displays them as text. Set it for the lifetime of the process
    /// and restore the original modes on exit. The line editor saves the mode it finds (already with
    /// the flag) and restores exactly that after reading a query, so the query output keeps it too.
    /// Standard output and standard error usually share one screen buffer: the second one then
    /// already has the flag. Redirected output is not a console and is skipped.
    ///
    /// The mode is remembered also when it has the flag already: while a line is edited, the line editor
    /// sets `DISABLE_NEWLINE_AUTO_RETURN` as well, and `safeExit` does not let it put the mode back itself.
    /// The modes are restored in the reverse order, so a screen buffer that is here twice gets its first mode.
    for (DWORD std_handle : {STD_OUTPUT_HANDLE, STD_ERROR_HANDLE})
    {
        HANDLE handle = GetStdHandle(std_handle);
        DWORD mode = 0;
        if (handle == nullptr || handle == INVALID_HANDLE_VALUE || !GetConsoleMode(handle, &mode))
            continue;
        if ((mode & ENABLE_VIRTUAL_TERMINAL_PROCESSING) != 0 || SetConsoleMode(handle, mode | ENABLE_VIRTUAL_TERMINAL_PROCESSING))
            original_console_output_modes[original_console_output_modes_size++] = {handle, mode};
    }

    if (HANDLE input = GetStdHandle(STD_INPUT_HANDLE); input != nullptr && input != INVALID_HANDLE_VALUE)
    {
        DWORD mode = 0;
        if (GetConsoleMode(input, &mode))
        {
            original_console_input_mode = mode;
            original_console_input_handle = input;
        }
    }

    /// The console is shared with the parent process and keeps what was set after this process is gone,
    /// so it is given back on every exit: `atexit` covers the normal one, and `safeExit`, which skips
    /// `atexit`, is how the console control handler leaves on an interrupt.
    std::atexit(restoreConsoleState);
    setSafeExitCallback(restoreConsoleState);
#endif

    /// PHDR cache is required for query profiler to work reliably
    /// It also speed up exception handling, but exceptions from dynamically loaded libraries (dlopen)
    ///  will work only after additional call of this function.
    /// Note: we forbid dlopen in our code.
    updatePHDRCache();

#if !defined(USE_MUSL)
    checkHarmfulEnvironment(argv_);
#endif

    /// This is used for testing. For example,
    /// clickhouse-local should be able to run a simple query without throw/catch.
    if (getenv("CLICKHOUSE_TERMINATE_ON_ANY_EXCEPTION")) // NOLINT(concurrency-mt-unsafe)
        DB::terminate_on_any_exception = true;

    /// Reset new handler to default (that throws std::bad_alloc)
    /// It is needed because LLVM library clobbers it.
    std::set_new_handler(nullptr);

    std::vector<char *> argv(argv_, argv_ + argc_);

    /// Print a basic help if nothing was matched
    MainFunc main_func = printHelpOnError;

#if ENABLE_CLICKHOUSE_KEEPER
    if (MainFunc keeper_func = getStandaloneKeeperApp(argv))
        return keeper_func(static_cast<int>(argv.size()), argv.data());
#endif

    for (auto & application : clickhouse_applications)
    {
        if (isClickHouseApp(application.first, argv))
        {
            main_func = application.second;
            break;
        }
    }

    /// Top-level --help / -h / -? (as the sole argument) should show the dispatcher
    /// help listing all subcommands and exit with code 0. Without this carve-out,
    /// `--help` would match the `startsWith(argv[i], "-h")` rule below and be routed
    /// into clickhouse-client, which treats anything starting with "-h" as a --host
    /// specification and fails.
    if (main_func == printHelpOnError && argv.size() == 2)
    {
        std::string_view arg(argv[1]);
        if (arg == "--help" || arg == "-h" || arg == "-?")
            main_func = mainEntryHelp;
    }

    /// If host/port arguments are passed to clickhouse/ch shortcuts,
    /// interpret it as clickhouse-client invocation for usability.
    if (main_func == printHelpOnError && argv.size() >= 2)
    {
        for (size_t i = 1, num_args = argv.size(); i < num_args; ++i)
        {
            if ((i + 1 < num_args && argv[i] == std::string_view("--host")) || startsWith(argv[i], "--host=")
                || (i + 1 < num_args && argv[i] == std::string_view("--port")) || startsWith(argv[i], "--port=")
                || startsWith(argv[i], "-h"))
            {
                main_func = mainEntryClickHouseClient;
                break;
            }
        }
    }

    /// Interpret binary without argument or with arguments starts with dash
    /// ('-') as clickhouse-local for better usability:
    ///
    ///     clickhouse help # dumps help
    ///     clickhouse -q 'select 1' # use local
    ///     clickhouse # spawn local
    ///     clickhouse local # spawn local
    ///     clickhouse "select ..." # spawn local
    ///     clickhouse /tmp/repro --enable-analyzer
    ///
    std::error_code ec;
    if (main_func == printHelpOnError && !argv.empty()
        && (argv.size() < 2 || argv[1] != std::string_view("--help"))
        && (argv.size() == 1 || argv[1][0] == '-' || std::string_view(argv[1]).contains(' ')
            || std::filesystem::is_regular_file(pathFromString(argv[1]), ec)))
    {
        main_func = mainEntryClickHouseLocal;
    }

    /// If the argument looks like a file path but doesn't exist, provide a helpful error
    /// instead of the generic "Use one of the following commands" message.
    /// The check above routes existing files to clickhouse-local, but when the file
    /// doesn't exist, we fall through to `printHelp` which is confusing:
    ///     $ clickhouse tests/queries/0_stateless/my_test.sql
    ///     Use one of the following commands: ...
    /// We detect file-like arguments by the presence of `/` (path separator)
    /// or `.` (file extension), which distinguishes them from mistyped subcommand
    /// names like "clickhouse sever" where the generic help is appropriate.
    if (main_func == printHelpOnError && argv.size() >= 2)
    {
        std::string_view arg(argv[1]);
        if (arg.contains('/') || arg.contains('.'))
        {
            std::cerr << "Error: no such file: " << arg << std::endl;
            std::cerr << "If you intended to run a script, please check the path." << std::endl;
            return 1;
        }
    }

    int exit_code = main_func(static_cast<int>(argv.size()), argv.data());

    return exit_code;
}
