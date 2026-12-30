/// clickhouse docker-init — Docker entrypoint for the ClickHouse images, server and Keeper: the ones built
/// `FROM scratch`, without a shell or coreutils, and the ones built on top of `ubuntu` and `alpine`.
/// It needs no other program than `clickhouse`. Only the `*.sh` init scripts need a shell from the image.
///
/// Usage:
///   clickhouse docker-init [--keeper] [-- <extra-server-args>...]
///
/// Environment variables:
///   CLICKHOUSE_CONFIG, CLICKHOUSE_RUN_AS_ROOT, CLICKHOUSE_DO_NOT_CHOWN,
///   CLICKHOUSE_UID, CLICKHOUSE_GID, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD,
///   CLICKHOUSE_PASSWORD_FILE, CLICKHOUSE_DB, CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT,
///   CLICKHOUSE_SKIP_USER_SETUP, CLICKHOUSE_ALWAYS_RUN_INITDB_SCRIPTS,
///   CLICKHOUSE_INIT_TIMEOUT, CLICKHOUSE_WATCHDOG_ENABLE, KEEPER_CONFIG

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <csignal>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <functional>
#include <fstream>
#include <iostream>
#include <iterator>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <Poco/AutoPtr.h>
#include <Poco/DOM/DOMParser.h>
#include <Poco/DOM/Document.h>
#include <Poco/DOM/Element.h>
#include <Poco/Exception.h>
#include <Poco/Net/HTTPClientBody.h>
#include <Poco/Net/HTTPClientSession.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/RandomStream.h>
#include <Poco/Timespan.h>
#include <Poco/Util/Application.h>
#include <Poco/Util/LayeredConfiguration.h>
#include <base/argsToConfig.h>
#include <Access/Authentication.h>
#include <Access/AuthenticationData.h>
#include <Access/UsersConfigParser.h>
#include <base/clickhouseGetEnv.h>
#include <IO/CompressionMethod.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/WriteBufferFromFileDescriptor.h>
#include <IO/copyData.h>
#include <Common/Config/ConfigProcessor.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/unsetEnvironmentVariable.h>

#include "config.h"

#if USE_SSL
#    include <Poco/Net/Context.h>
#    include <Poco/Net/HTTPSClientSession.h>
#endif

#include <fcntl.h>
#include <grp.h>
#include <pwd.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

namespace fs = std::filesystem;

namespace
{

/// Path to the clickhouse multi-tool binary, derived from argv[0].
/// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
[[clang::no_destroy]] std::string g_clickhouse_binary;

/// Set by the SIGTERM/SIGINT handler during init to request graceful shutdown.
/// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
volatile sig_atomic_t g_shutdown_requested = 0;

/// PID of the temporary init server, so the signal handler can forward SIGTERM.
/// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
volatile pid_t g_init_server_pid = 0;

void shutdownHandler(int sig)
{
    g_shutdown_requested = 1;

    /// Forward the signal to the temporary server if one is running.
    pid_t pid = g_init_server_pid;
    if (pid > 0)
        kill(pid, sig);
}

/// Get an environment variable value, returning default_value if not set.
/// An empty variable is the same as an unset one, as `${VAR:-default}` in a shell: e.g. `CLICKHOUSE_USER=`
/// is the user `default`, and `CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=` is `0`.
std::string getEnv(const char * name, const std::string & default_value = "")
{
    const char * val = clickhouseGetEnv(name);
    return (val && *val) ? std::string(val) : default_value;
}

#if defined(OS_LINUX)
/// Set a resource limit. Returns false if this process is not permitted to, e.g. it raises a hard limit without
/// the `SYS_RESOURCE` capability: then the limit stays as it is.
bool trySetResourceLimit(int resource, rlim_t soft, rlim_t hard)
{
    const struct rlimit limit{.rlim_cur = soft, .rlim_max = hard};
    return setrlimit(resource, &limit) == 0;
}
#endif

/// The server adjusts some of its resource limits by itself, but it runs as an unprivileged user, which can only raise
/// a soft limit up to the hard one. Raising a hard limit requires the `SYS_RESOURCE` capability (e.g. `docker run
/// --cap-add=SYS_RESOURCE`), and the server does not have it after `clickhouse su` switches the user, even if the
/// container does. The limits are inherited, so they are raised here, as far as this process is permitted to: without
/// the capability the hard limits stay as they are.
/// `has_max_open_files` tells if `max_open_files` is set in the configuration or in the arguments of the server.
void raiseResourceLimits(bool has_max_open_files)
{
#if defined(OS_LINUX)
    struct rlimit limit{};

    /// Pending signals (`ulimit -i`). The query profiler keeps a couple of timers for every thread of the server, and
    /// every timer takes a slot in the queue of pending signals of the user, which is shared by all the processes of
    /// the user on the host, including the ones in other containers. When the queue is full, the server cannot create
    /// the timers: it logs `CANNOT_CREATE_TIMER` and does not profile the affected threads. The server raises this
    /// limit only if `pending_signals` is configured, so the soft limit is raised here as well.
    if (!trySetResourceLimit(RLIMIT_SIGPENDING, RLIM_INFINITY, RLIM_INFINITY)
        && getrlimit(RLIMIT_SIGPENDING, &limit) == 0 && limit.rlim_cur < limit.rlim_max
        && !trySetResourceLimit(RLIMIT_SIGPENDING, limit.rlim_max, limit.rlim_max))
    {
        /// The profiler is optional: the server starts even if a sandbox does not let it change the limit.
        std::cerr << "docker-init: warning: cannot raise the limit of pending signals: " << strerror(errno) << "\n"; // NOLINT(concurrency-mt-unsafe)
    }

    /// Threads (`ulimit -u`), counted for the user on the whole host as well. The server raises the soft limit up to
    /// the hard one and warns if it is lower than 30000.
    trySetResourceLimit(RLIMIT_NPROC, RLIM_INFINITY, RLIM_INFINITY);

    /// The size of a core dump (`ulimit -c`). The server sets the soft limit to `core_dump.size_limit`, so only the
    /// hard one is lifted.
    if (getrlimit(RLIMIT_CORE, &limit) == 0)
        trySetResourceLimit(RLIMIT_CORE, limit.rlim_cur, RLIM_INFINITY);

    /// Open files (`ulimit -n`). The server raises the soft limit to `max_open_files`, or up to the hard limit if it
    /// is not set. So the hard limit is lifted only if `max_open_files` is set, and it is lifted up to the system
    /// maximum: the value is for the server to parse (e.g. `100K`). Without `max_open_files` the server would raise
    /// its soft limit up to that maximum as well, and the maximum can be two billion.
    if (has_max_open_files && getrlimit(RLIMIT_NOFILE, &limit) == 0)
    {
        rlim_t system_maximum = 0;
        std::ifstream nr_open("/proc/sys/fs/nr_open");
        if (nr_open >> system_maximum && system_maximum > limit.rlim_max)
            trySetResourceLimit(RLIMIT_NOFILE, limit.rlim_cur, system_maximum);
    }
#else
    UNUSED(has_max_open_files);
#endif
}

/// Build an execvp-compatible argv array from a vector of strings.
std::vector<char *> buildArgv(const std::vector<std::string> & args)
{
    std::vector<char *> argv;
    argv.reserve(args.size() + 1);
    for (const auto & a : args)
        argv.push_back(const_cast<char *>(a.c_str())); // NOLINT(cppcoreguidelines-pro-type-const-cast)
    argv.push_back(nullptr);
    return argv;
}

/// Run a command and wait for it. Returns the exit code (or -1 on error).
/// `environment` is set for the command only, over the environment of this process.
int runCommand(const std::vector<std::string> & args, const std::vector<std::pair<std::string, std::string>> & environment = {})
{
    pid_t pid = fork();
    if (pid < 0)
        return -1;

    if (pid == 0)
    {
        for (const auto & [name, value] : environment)
            if (setenv(name.c_str(), value.c_str(), 1) != 0) // NOLINT(concurrency-mt-unsafe)
                _exit(127);
        auto argv = buildArgv(args);
        execvp(argv[0], argv.data());
        _exit(127);
    }

    int status = 0;
    while (waitpid(pid, &status, 0) < 0)
        if (errno != EINTR)
            return -1;
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}

/// Run a command, capture its stdout, return {exit_code, output_lines}.
std::pair<int, std::vector<std::string>> captureCommand(const std::vector<std::string> & args)
{
    int pipefd[2];
    if (pipe(pipefd) < 0)
        return {-1, {}};

    pid_t pid = fork();
    if (pid < 0)
    {
        (void)close(pipefd[0]);
        (void)close(pipefd[1]);
        return {-1, {}};
    }

    if (pid == 0)
    {
        (void)close(pipefd[0]);
        if (dup2(pipefd[1], STDOUT_FILENO) < 0)
            _exit(127);
        (void)close(pipefd[1]);

        /// Suppress stderr to avoid noise from --try extractions.
        int devnull = open("/dev/null", O_WRONLY);
        if (devnull >= 0)
        {
            (void)dup2(devnull, STDERR_FILENO);
            (void)close(devnull);
        }

        auto argv = buildArgv(args);
        execvp(argv[0], argv.data());
        _exit(127);
    }

    (void)close(pipefd[1]);

    std::string output;
    char buf[4096];
    ssize_t n = 0;
    while ((n = read(pipefd[0], buf, sizeof(buf))) > 0)
        output.append(buf, static_cast<size_t>(n));
    (void)close(pipefd[0]);

    int status = 0;
    while (waitpid(pid, &status, 0) < 0)
        if (errno != EINTR)
            return {-1, {}};

    /// Split output into non-empty lines.
    std::vector<std::string> lines;
    {
        size_t pos = 0;
        while (pos < output.size())
        {
            size_t found = output.find('\n', pos);
            if (found == std::string::npos)
                found = output.size();
            std::string line = output.substr(pos, found - pos);
            if (!line.empty() && line.back() == '\r')
                line.pop_back();
            if (!line.empty())
                lines.push_back(std::move(line));
            pos = found + 1;
        }
    }

    return {WIFEXITED(status) ? WEXITSTATUS(status) : -1, std::move(lines)};
}

/// Decompress the gzip file `path` into the standard input of the command `rhs`, as `gunzip -c path | rhs`: streaming,
/// so the memory does not depend on the size of the file. Returns the exit code of `rhs`, or non-zero if the
/// decompression fails (then the input of `rhs` ends early), like a pipeline of a shell with `set -o pipefail`.
int runDecompressedGzipInto(const std::string & path, const std::vector<std::string> & rhs)
{
    /// An empty file is not gzip (`gunzip -c` fails on it), although the decompressing buffer reads it as an empty
    /// stream: running it would mark the initialization done without running anything.
    std::error_code ec;
    if (fs::file_size(path, ec) == 0 && !ec)
    {
        std::cerr << "docker-init: error: " << path << " is empty, not a gzip file\n";
        return 1;
    }

    int pipefd[2];
    if (pipe(pipefd) < 0)
        return -1;

    pid_t rhs_pid = fork();
    if (rhs_pid < 0)
    {
        (void)close(pipefd[0]);
        (void)close(pipefd[1]);
        return -1;
    }
    if (rhs_pid == 0)
    {
        (void)close(pipefd[1]);
        (void)dup2(pipefd[0], STDIN_FILENO);
        (void)close(pipefd[0]);
        auto argv = buildArgv(rhs);
        execvp(argv[0], argv.data());
        _exit(127);
    }
    (void)close(pipefd[0]);

    /// A command that exits early closes the pipe: the write fails with `EPIPE` instead of killing this process.
    struct sigaction ignore_sigpipe{};
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
    ignore_sigpipe.sa_handler = SIG_IGN;
#pragma clang diagnostic pop
    sigemptyset(&ignore_sigpipe.sa_mask);
    struct sigaction old_sigpipe{};
    (void)sigaction(SIGPIPE, &ignore_sigpipe, &old_sigpipe);

    bool decompressed = false;
    try
    {
        auto in = DB::wrapReadBufferWithCompressionMethod(std::make_unique<DB::ReadBufferFromFile>(path), DB::CompressionMethod::Gzip);
        DB::WriteBufferFromFileDescriptor out(pipefd[1]);
        DB::copyData(*in, out);
        out.finalize();
        decompressed = true;
    }
    catch (...)
    {
        std::cerr << "docker-init: error: cannot decompress " << path << ": " << DB::getCurrentExceptionMessage(false) << "\n";
    }
    (void)close(pipefd[1]);
    (void)sigaction(SIGPIPE, &old_sigpipe, nullptr);

    int rhs_status = 0;
    while (waitpid(rhs_pid, &rhs_status, 0) < 0 && errno == EINTR) {}
    if (!decompressed)
        return 1;
    return WIFEXITED(rhs_status) ? WEXITSTATUS(rhs_status) : -1;
}

/// Returns true if the string is a safe ClickHouse identifier:
/// alphanumeric + underscore, not starting with a digit.
/// Used to validate CLICKHOUSE_USER and CLICKHOUSE_DB before embedding in SQL/XML.
bool isValidIdentifier(const std::string & s)
{
    if (s.empty())
        return false;
    if (std::isdigit(static_cast<unsigned char>(s[0])))
        return false;
    for (unsigned char c : s)
        if (!std::isalnum(c) && c != '_')
            return false;
    return true;
}

/// Returns true if the string can be used as the name of an XML element, the way a user is declared in `users.d`:
/// an ASCII letter or underscore, followed by letters, digits, underscores, hyphens, and dots (e.g. `service-account`).
/// Used to validate CLICKHOUSE_USER before embedding it in XML.
bool isValidXMLName(const std::string & s)
{
    if (s.empty())
        return false;
    if (!std::isalpha(static_cast<unsigned char>(s[0])) && s[0] != '_')
        return false;
    for (unsigned char c : s)
        if (!std::isalnum(c) && c != '_' && c != '-' && c != '.')
            return false;
    return true;
}

/// The value of a configuration key overridden by the server arguments after `--` (e.g. `--tcp_port=19001`
/// or `--tcp_port 19001`), parsed the same way the server parses them. Empty if the arguments do not set it.
std::string getOverriddenConfigValue(const std::vector<std::string> & server_args, const std::string & key)
{
    Poco::AutoPtr<Poco::Util::LayeredConfiguration> config = new Poco::Util::LayeredConfiguration;
    argsToConfig(Poco::Util::Application::ArgVec(server_args.begin(), server_args.end()), *config, 0);
    return config->getString(key, "");
}

/// The names of the child elements of a configuration key overridden by the server arguments after `--`
/// (e.g. `bootstrap` for `--protocols.bootstrap.host=0.0.0.0`), parsed the same way the server parses them.
std::vector<std::string> getOverriddenConfigChildren(const std::vector<std::string> & server_args, const std::string & key)
{
    Poco::AutoPtr<Poco::Util::LayeredConfiguration> config = new Poco::Util::LayeredConfiguration;
    argsToConfig(Poco::Util::Application::ArgVec(server_args.begin(), server_args.end()), *config, 0);
    Poco::Util::AbstractConfiguration::Keys children;
    config->keys(key, children);
    return children;
}

/// Whether an element included from ZooKeeper (`from_zk`) under `element` can change the configuration under the
/// top-level elements `names`: the root, an `<include>` directly under it (its contents are spliced into the root),
/// `include_from` (the file of the `incl` substitutions), or one of `names` and anything inside it. Others, e.g.
/// `<macros from_zk="..."/>` for `protocols`, cannot.
bool hasZooKeeperIncludeAffecting(
    const Poco::XML::Element & element, bool is_root, bool in_selector, const std::vector<std::string> & names)
{
    if ((is_root || in_selector) && element.hasAttribute("from_zk"))
        return true;
    for (const Poco::XML::Node * child = element.firstChild(); child; child = child->nextSibling())
    {
        if (child->nodeType() != Poco::XML::Node::ELEMENT_NODE)
            continue;
        const Poco::XML::XMLString & name = child->nodeName();
        bool child_in_selector = in_selector
            || (is_root
                && (name == "include" || name == "include_from"
                    || std::find(names.begin(), names.end(), std::string(name.begin(), name.end())) != names.end()));
        if (hasZooKeeperIncludeAffecting(
                *static_cast<const Poco::XML::Element *>(child), /* is_root = */ false, child_in_selector, names))
            return true;
    }
    return false;
}

/// The names of the child elements of a configuration key in the configuration as the server loads it: `config_file`
/// with `config.d`, includes and substitutions applied.
/// Elements included from ZooKeeper (`from_zk`) are known only to the server, which loads them after it connects
/// to ZooKeeper and on every reload. A configuration where one of them can add or change the element is rejected:
/// the caller must not rely on an incomplete list. Others, elsewhere in the configuration, do not matter.
std::vector<std::string> getConfigChildren(const std::string & config_file, const std::string & key)
{
    DB::ConfigProcessor processor(config_file, /* throw_on_bad_incl = */ false, /* log_to_console = */ false);
    auto loaded = processor.loadConfig(/* allow_zk_includes = */ true);
    /// Without ZooKeeper, its elements are left as they are in the configuration, with the `from_zk` attribute.
    if (loaded.has_zk_includes
        && hasZooKeeperIncludeAffecting(
            *loaded.preprocessed_xml->documentElement(), /* is_root = */ true, /* in_selector = */ false,
            {key.substr(0, key.find('.'))}))
        throw Poco::Exception("`" + key + "` is affected by elements included from ZooKeeper (`from_zk`), "
            "so it cannot be read without ZooKeeper");
    Poco::Util::AbstractConfiguration::Keys children;
    loaded.configuration->keys(key, children);
    return children;
}

/// Whether `key` is `name` or one of its repeated entries (e.g. `listen_host[1]`), as `getMultipleKeysFromConfig` matches them.
bool isMultipleConfigKey(const std::string & key, const std::string & name)
{
    return key == name || (key.starts_with(name + "[") && key.ends_with("]"));
}

/// The keys of a repeated top-level element (`listen_host`, `listen_host[1]`, ...) in the configuration as the server
/// loads it: `config_file` with `config.d`, includes and substitutions applied. As in `getConfigChildren`, a configuration
/// where an element included from ZooKeeper can add or change the element is rejected.
std::vector<std::string> getMultipleConfigKeys(const std::string & config_file, const std::string & name)
{
    DB::ConfigProcessor processor(config_file, /* throw_on_bad_incl = */ false, /* log_to_console = */ false);
    auto loaded = processor.loadConfig(/* allow_zk_includes = */ true);
    if (loaded.has_zk_includes
        && hasZooKeeperIncludeAffecting(
            *loaded.preprocessed_xml->documentElement(), /* is_root = */ true, /* in_selector = */ false, {name}))
        throw Poco::Exception("`" + name + "` is affected by elements included from ZooKeeper (`from_zk`), "
            "so it cannot be read without ZooKeeper");
    Poco::Util::AbstractConfiguration::Keys children;
    loaded.configuration->keys("", children);
    std::erase_if(children, [&](const std::string & key) { return !isMultipleConfigKey(key, name); });
    return children;
}

/// The first of the given users that the server lets in with an empty password, or an empty string if there is none.
/// The users configuration file is read as the server loads it: with its `.d` directory, includes and substitutions
/// applied, and with the encrypted elements decrypted, for which the keys are in the main configuration. The answer
/// is the one of the server itself: its parser of the users configuration gives the authentication methods of a user
/// (its own fields, or the elements of `auth_methods`, any of which lets the user in), and its check of the
/// credentials tells whether a method accepts an empty password. So `no_password`, an empty `password` and the hash
/// of an empty password are no password, and a user that also needs a one-time password is protected.
/// A user that does not exist has nothing to protect.
/// Throws if a user cannot be read: the server would not load it either, or its authentication or the keys are in
/// ZooKeeper, which is not read here. An element that cannot be decrypted is never taken for a value.
std::string findUserWithoutPassword(
    const std::string & config_file, const std::string & users_file, const std::vector<std::string> & user_names)
{
    DB::ConfigProcessor config_processor(config_file, /* throw_on_bad_incl = */ false, /* log_to_console = */ false);
    auto config = config_processor.loadConfig(/* allow_zk_includes = */ true);
    DB::ConfigProcessor::decryptConfig(config, /* skip_zk_encryption_keys = */ true);

    DB::ConfigProcessor users_processor(users_file, /* throw_on_bad_incl = */ false, /* log_to_console = */ false);
    auto users = users_processor.loadConfig(/* allow_zk_includes = */ true);
    DB::ConfigProcessor::decryptConfig(users);

    for (const auto & user_name : user_names)
    {
        const auto methods = DB::UsersConfigParser::parseUserAuthenticationMethods(*users.configuration, user_name);
        if (std::ranges::any_of(methods, DB::Authentication::acceptsEmptyPassword))
            return user_name;
    }
    return {};
}

/// Append every property of `config` under `prefix` to `out` as `--key=value`, except the top-level keys rejected by `keep`.
void appendConfigProperties(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & prefix,
    const std::function<bool(const std::string &)> & keep,
    std::vector<std::string> & out)
{
    Poco::Util::AbstractConfiguration::Keys children;
    config.keys(prefix, children);
    for (const auto & child : children)
    {
        if (prefix.empty() && !keep(child))
            continue;
        std::string key = prefix.empty() ? child : prefix + "." + child;
        if (config.has(key))
            out.push_back("--" + key + "=" + config.getString(key));
        appendConfigProperties(config, key, keep, out);
    }
}

/// Extract multiple values from a ClickHouse config key (wildcard patterns return multiple lines).
std::vector<std::string> extractConfigValues(const std::string & config_file, const std::string & key)
{
    auto [code, lines] = captureCommand({
        g_clickhouse_binary, "extract-from-config",
        "--config-file", config_file,
        "--key", key,
        "--try",
    });
    return (code == 0) ? std::move(lines) : std::vector<std::string>{};
}

/// The value of a configuration key as the server takes it: from the server arguments if they set it, even to an
/// empty value (e.g. `-- --http_port=` disables the listener), else from the configuration file.
std::string getEffectiveConfigValue(
    const std::vector<std::string> & server_args, const std::string & config_file, const std::string & key)
{
    /// One configuration of both, as the server has it: the properties of the arguments in a layer over the loaded file.
    DB::ConfigProcessor processor(config_file, /* throw_on_bad_incl = */ false, /* log_to_console = */ false);
    auto loaded = processor.loadConfig(/* allow_zk_includes = */ true);
    Poco::AutoPtr<Poco::Util::LayeredConfiguration> config = new Poco::Util::LayeredConfiguration;
    config->add(loaded.configuration, /* priority = */ 0);
    argsToConfig(Poco::Util::Application::ArgVec(server_args.begin(), server_args.end()), *config, /* priority = */ -100);
    return config->getString(key, "");
}

/// Recursively chown a path. Logs warnings but does not abort on failure.
void recursiveChown(const std::string & path_str, uid_t uid, gid_t gid)
{
    if (lchown(path_str.c_str(), uid, gid) < 0)
        std::cerr << "docker-init: warning: lchown " << path_str << ": " << strerror(errno) << "\n"; // NOLINT(concurrency-mt-unsafe)

    std::error_code ec;
    if (!fs::is_directory(path_str, ec))
        return;

    for (const auto & entry : fs::recursive_directory_iterator(path_str, fs::directory_options::skip_permission_denied, ec))
    {
        if (lchown(entry.path().c_str(), uid, gid) < 0)
            std::cerr << "docker-init: warning: lchown " << entry.path() << ": " << strerror(errno) << "\n"; // NOLINT(concurrency-mt-unsafe)
    }
}

/// Create a directory (and all parents) and optionally chown it.
///
/// Three cases:
///   1. do_chown=true (root, normal mode): create with fs::create_directories, then chown.
///   2. do_chown=false, running as root (CLICKHOUSE_DO_NOT_CHOWN=1): delegate to
///      `clickhouse su UID:GID` so the directory is created as the target user.
///      This handles NFS mounts where root is mapped to nobody.
///   3. do_chown=false, running as non-root: create directly — we are already the target user.
bool createDirectoryAndChown(const std::string & dir, uid_t uid, gid_t gid, bool do_chown)
{
    if (dir.empty())
        return true;

    if (do_chown)
    {
        std::error_code ec;
        fs::create_directories(dir, ec);
        if (ec)
        {
            std::cerr << "docker-init: couldn't create directory " << dir << ": " << ec.message() << "\n";
            return false;
        }

        /// Chown only if the owner needs to change (avoids slow recursive chown on already-correct dirs).
        struct stat st{};
        if (stat(dir.c_str(), &st) == 0 && (st.st_uid != uid || st.st_gid != gid))
            recursiveChown(dir, uid, gid);

        return true;
    }

    if (getuid() == 0)
    {
        /// Running as root with CLICKHOUSE_DO_NOT_CHOWN or CLICKHOUSE_RUN_AS_ROOT.
        /// On NFS mounts root may be remapped to nobody, so create the directory as
        /// the target user. Fork a child that drops privileges before calling
        /// fs::create_directories — the image has no mkdir binary.
        pid_t pid = fork();
        if (pid < 0)
        {
            std::cerr << "docker-init: fork failed for directory creation: " << strerror(errno) << "\n"; // NOLINT(concurrency-mt-unsafe)
            return false;
        }
        if (pid == 0)
        {
            if (setgroups(0, nullptr) < 0 || setgid(gid) < 0 || setuid(uid) < 0)
                _exit(1);
            std::error_code ec;
            fs::create_directories(dir, ec);
            _exit(ec ? 1 : 0);
        }
        int status = 0;
        while (waitpid(pid, &status, 0) < 0 && errno == EINTR) {}
        if (!WIFEXITED(status) || WEXITSTATUS(status) != 0)
        {
            /// Fallback: try direct creation (works when root is not remapped).
            std::error_code ec;
            fs::create_directories(dir, ec);
            if (ec)
            {
                std::cerr << "docker-init: couldn't create directory " << dir << ": " << ec.message() << "\n";
                return false;
            }
        }
        return true;
    }

    /// Non-root: we are already running as UID:GID, so create the directory directly.
    std::error_code ec;
    fs::create_directories(dir, ec);
    if (ec)
    {
        std::cerr << "docker-init: couldn't create directory " << dir << ": " << ec.message() << "\n";
        return false;
    }
    return true;
}

/// The users configuration file the server loads the users from, as `AccessControl::addStoragesFromMainConfig`
/// finds it: `users_config`, else the main configuration itself if it has no `user_directories`, or the path of
/// the `users.xml` storage in `user_directories`. A relative path is taken from the directory of the main
/// configuration if it exists there. Empty if the configuration has no users configuration file; an exception if it
/// has several.
/// The configuration is `config_file` with the properties of the server arguments (`extra_args`) over it, e.g.
/// `-- --user_directories.users_xml.path=...`, as the server combines them.
std::string getUsersConfigFile(const std::string & config_file, const std::vector<std::string> & extra_args)
{
    const fs::path config_dir = fs::path(config_file).parent_path();
    auto resolve = [&](const std::string & path)
    {
        if (fs::path(path).is_relative() && fs::exists(config_dir / path))
            return (config_dir / path).string();
        return path;
    };

    DB::ConfigProcessor processor(config_file, /* throw_on_bad_incl = */ false, /* log_to_console = */ false);
    auto loaded = processor.loadConfig(/* allow_zk_includes = */ true);
    /// Without ZooKeeper, its elements are left as they are in the configuration, with the `from_zk` attribute.
    if (loaded.has_zk_includes
        && hasZooKeeperIncludeAffecting(
            *loaded.preprocessed_xml->documentElement(), /* is_root = */ true, /* in_selector = */ false,
            {"users_config", "user_directories"}))
        throw Poco::Exception("the users configuration file is selected by elements included from ZooKeeper (`from_zk`), "
            "so it cannot be found without ZooKeeper");

    /// The server parses its whole command line with `argsToConfig` into a layer that takes precedence over the files.
    Poco::AutoPtr<Poco::Util::LayeredConfiguration> layered = new Poco::Util::LayeredConfiguration;
    layered->add(loaded.configuration, /* priority = */ 0);
    std::vector<std::string> server_args = {"--config-file=" + config_file};
    server_args.insert(server_args.end(), extra_args.begin(), extra_args.end());
    argsToConfig(Poco::Util::Application::ArgVec(server_args.begin(), server_args.end()), *layered, /* priority = */ -100);
    const auto & config = *layered;

    /// Every users configuration file the server loads: `users_config` (or the main configuration itself without
    /// `user_directories`), and the storages of the `users_xml` type in `user_directories` under any of their names,
    /// possibly repeated (`users_xml[1]`), as `AccessControl::addStoragesFromUserDirectoriesConfig` reads them.
    std::vector<std::string> users_files;
    if (std::string path = config.getString("users_config", ""); !path.empty())
        users_files.push_back(resolve(path));
    else if (!config.has("user_directories"))
        users_files.push_back(config_file);

    Poco::Util::AbstractConfiguration::Keys storages;
    config.keys("user_directories", storages);
    for (const auto & storage : storages)
    {
        std::string type = storage.substr(0, storage.find('['));
        if (type == "users_xml" || type == "users.xml" || type == "users_config")
            users_files.push_back(resolve(config.getString("user_directories." + storage + ".path", "")));
    }

    /// The same file referenced twice (e.g. the legacy `users_config` and the `users_xml` storage both naming
    /// `users.xml`) is one storage. The rule is the server's: `UsersConfigAccessStorage::load` keeps the lexically
    /// normal path of an added storage, and `isPathEqual` skips a later path equal to it as written. The paths are
    /// kept as written: the server reads the file and finds its `.d` directory through them, and through a symbolic
    /// link followed by `..` the lexically normal path can name another directory.
    {
        std::vector<std::string> unique_files;
        for (const auto & file : users_files)
        {
            bool added = std::any_of(unique_files.begin(), unique_files.end(), [&](const std::string & unique_file)
            {
                return fs::path(unique_file).lexically_normal().string() == file;
            });
            if (!added)
                unique_files.push_back(file);
        }
        users_files = std::move(unique_files);
    }

    /// The server authenticates against every storage in turn: removing or restricting `default` in one of them would
    /// leave a `default` of another one as it is, possibly without a password and open to the network.
    if (users_files.size() > 1)
    {
        std::string list;
        for (const auto & file : users_files)
            list += (list.empty() ? "" : ", ") + file;
        throw Poco::Exception("the configuration has several users configuration files (" + list
            + "), and the user setup can manage only one");
    }

    /// A path with `..` after a symbolic link names one directory as written and another one lexically normalized.
    /// The server lists the `.d` directory through the path as written but opens the files found there through the
    /// XML parser, which normalizes the path lexically, so it cannot load a generated user there: refuse it.
    if (!users_files.empty())
    {
        const fs::path file = users_files.front();
        /// An error resolving the path (e.g. no permission) is reported by reading the file later.
        std::error_code ec_written;
        std::error_code ec_normal;
        const fs::path written = fs::weakly_canonical(file, ec_written);
        const fs::path normal = fs::weakly_canonical(file.lexically_normal(), ec_normal);
        if (!ec_written && !ec_normal && written != normal)
            throw Poco::Exception("the users configuration file " + file.string() + " is named through `..` after a symbolic link, "
                "so the server cannot load users from its `.d` directory; name it without `..` (e.g. " + written.string() + ")");
    }
    return users_files.empty() ? std::string{} : users_files.front();
}

/// Whether the elements on `path` under `element`, and everything below the last of them, have no attributes and no `<include>`.
/// A file of `config.d` is merged before the substitutions, and only into elements with the same attributes, so it can
/// extend only such elements.
bool isWrittenLiterally(const Poco::XML::Element & element, std::span<const char * const> path)
{
    if (element.hasAttributes()) /// Every `<include>` has one.
        return false;
    for (const Poco::XML::Node * child = element.firstChild(); child; child = child->nextSibling())
    {
        if (child->nodeType() != Poco::XML::Node::ELEMENT_NODE)
            continue;
        if ((path.empty() || child->nodeName() == path.front() || child->nodeName() == "include")
            && !isWrittenLiterally(*static_cast<const Poco::XML::Element *>(child), path.empty() ? path : path.subspan(1)))
            return false;
    }
    return true;
}

/// The stock `default` cluster connects to its replica as `default` without a password, which the user setup replaces.
/// If its only replica is this server, give the cluster a random secret in `default_cluster_xml`, unless configured otherwise.
/// The server reads clusters from the configuration files only, and listens on the `tcp_port` of the arguments.
void refreshDefaultCluster(
    const std::string & config_file, const std::vector<std::string> & extra_args, const std::string & default_cluster_xml)
{
    std::error_code ec;
    fs::remove(default_cluster_xml, ec);
    if (fs::exists(default_cluster_xml, ec))
    {
        std::cerr << "docker-init: cannot remove " << default_cluster_xml << ", leaving the 'default' cluster as is\n";
        return;
    }

    DB::ConfigProcessor processor(config_file, /* throw_on_bad_incl = */ false, /* log_to_console = */ false);
    auto loaded = processor.loadConfig(/* allow_zk_includes = */ true);
    const auto & config = *loaded.configuration;
    /// Only the stock shape. The server takes every key starting with `shard`/`node` as a shard and every key
    /// starting with `replica` as a replica, so the names are checked as a whole.
    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys("remote_servers.default", keys);
    if (keys != Poco::Util::AbstractConfiguration::Keys{"shard"})
        return;
    config.keys("remote_servers.default.shard", keys);
    if (keys != Poco::Util::AbstractConfiguration::Keys{"replica"})
        return;
    config.keys("remote_servers.default.shard.replica", keys);
    for (const auto & key : keys)
        if (key != "host" && key != "port")
            return;

    const std::string host = config.getString("remote_servers.default.shard.replica.host", "");
    const std::string port = config.getString("remote_servers.default.shard.replica.port", config.getString("tcp_port", ""));
    if ((host != "localhost" && host != "127.0.0.1" && host != "::1") || port.empty()
        || port != getEffectiveConfigValue(extra_args, config_file, "tcp_port"))
        return;

    Poco::XML::DOMParser dom_parser;
    auto files = DB::ConfigProcessor::getConfigMergeFiles(config_file);
    files.push_back(config_file);
    for (const auto & file : files)
    {
        if (!DB::ConfigProcessor::isBlankFile(file)
            && !isWrittenLiterally(
                *DB::ConfigProcessor::parseConfig(file, dom_parser)->documentElement(), std::array{"remote_servers", "default"}))
        {
            std::cerr << "docker-init: attributes or includes in " << file << " define the 'default' cluster, leaving it as is\n";
            return;
        }
    }

    const fs::path dir = fs::path(default_cluster_xml).parent_path();
    fs::create_directories(dir, ec);
    if (ec || access(dir.c_str(), W_OK) != 0)
    {
        std::cerr << "docker-init: cannot write " << dir.string() << ", leaving the 'default' cluster as is\n";
        return;
    }

    std::array<char, 32> random_bytes{};
    try
    {
        Poco::RandomInputStream random;
        random.read(random_bytes.data(), random_bytes.size());
    }
    catch (...)
    {
        std::cerr << "docker-init: cannot generate a secret: " << DB::getCurrentExceptionMessage(false)
                  << ", leaving the 'default' cluster as is\n";
        return;
    }

    std::cerr << "docker-init: generate a secret for the 'default' cluster\n";
    std::ofstream f(default_cluster_xml);
    f << "<clickhouse>\n"
      << "  <remote_servers>\n"
      << "    <default>\n"
      << "      <secret>" << hexString(random_bytes.data(), random_bytes.size()) << "</secret>\n"
      << "    </default>\n"
      << "  </remote_servers>\n"
      << "</clickhouse>\n";
    f.close();
    if (!f)
    {
        std::cerr << "docker-init: cannot write " << default_cluster_xml << ", leaving the 'default' cluster as is\n";
        fs::remove(default_cluster_xml, ec);
    }
}

/// Write the user management XML to `default-user.xml` in the `.d` directory of the users configuration file
/// (`/etc/clickhouse-server/users.d` for the shipped configuration).
/// Returns false if a user-requested setup (CLICKHOUSE_USER/PASSWORD/ACCESS_MANAGEMENT)
/// is invalid or the file cannot be written — caller should treat this as fatal.
///
/// Sets `listen_all` to whether the server may accept connections from other hosts: only if the access is protected.
/// That is, the user `default` has a password after the setup (or does not exist), and so does the user requested with
/// `CLICKHOUSE_USER`; or the users are managed by the configuration (`CLICKHOUSE_SKIP_USER_SETUP=1`).
/// The wildcard addresses of `docker_related_config.xml` are taken from the variables that the caller exports for
/// the final server when it is set. Without them, the server listens only on the loopback interface.
bool manageClickHouseUser(
    const std::string & config_file,
    const std::vector<std::string> & extra_args,
    const std::string & clickhouse_user,
    const std::string & clickhouse_password,
    const std::string & access_management,
    bool skip_user_setup,
    bool & listen_all)
{
    listen_all = false;

    /// In `config.d` for the shipped configuration, as `ConfigProcessor::getConfigMergeFiles` finds it.
    const std::string default_cluster_xml = (fs::path(config_file).replace_extension("d") / "docker-default-cluster.xml").string();

    if (skip_user_setup)
    {
        std::cerr << "docker-init: explicitly skip changing user 'default'\n"
                     "docker-init: the users are managed by your configuration, and the server listens on all interfaces: "
                     "make sure that no user can connect from other hosts without a password\n";
        std::error_code ec;
        if (fs::exists(default_cluster_xml, ec))
            refreshDefaultCluster(config_file, extra_args, default_cluster_xml);
        listen_all = true;
        return true;
    }

    bool has_custom_user = !clickhouse_user.empty() && clickhouse_user != "default";
    bool has_password = !clickhouse_password.empty();
    bool has_access_mgmt = access_management != "0";
    bool setup_requested = has_custom_user || has_password || has_access_mgmt;

    std::string abs_users_xml;
    try
    {
        abs_users_xml = getUsersConfigFile(config_file, extra_args);
    }
    catch (...)
    {
        std::cerr << "docker-init: error: cannot find the users configuration file of " << config_file << ": "
                  << DB::getCurrentExceptionMessage(false)
                  << "; set CLICKHOUSE_SKIP_USER_SETUP=1 to manage the users yourself\n";
        return false;
    }

    /// Without the variables too: the file is persisted together with the users of an earlier start.
    std::error_code ec;
    if (has_custom_user || has_password || fs::exists(default_cluster_xml, ec))
        refreshDefaultCluster(config_file, extra_args, default_cluster_xml);

    if (abs_users_xml.empty())
    {
        if (setup_requested)
        {
            std::cerr << "docker-init: error: " << config_file << " has no `users.xml` storage in `user_directories`, "
                         "so CLICKHOUSE_USER, CLICKHOUSE_PASSWORD, and CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT cannot be applied; "
                         "set CLICKHOUSE_SKIP_USER_SETUP=1 to manage the users yourself\n";
            return false;
        }
        std::cerr << "docker-init: " << config_file << " has no `users.xml` storage in `user_directories`, "
                     "so there is no user 'default' to restrict to local connections\n"
                     "docker-init: the users are managed by your configuration, and the server listens on all interfaces: "
                     "make sure that no user can connect from other hosts without a password\n";
        listen_all = true;
        return true;
    }

    /// The server merges `<users file without extension>.d` into the users file, as `config.d` into `config.xml`:
    /// write there, so the generated user applies to the users file the configuration selects.
    const std::string users_d_dir = fs::path(abs_users_xml).replace_extension("d").string();
    const std::string default_user_xml = users_d_dir + "/default-user.xml";

    fs::create_directories(users_d_dir, ec);

    /// Detect whether the default user was customised via a mounted config file.
    bool clickhouse_default_changed = false;
    {

        auto join = [](const std::vector<std::string> & v)
        {
            std::string s;
            for (const auto & line : v)
                s += line + "\n";
            return s;
        };

        /// Read the shipped configuration from a copy in a separate directory: in place,
        /// `extract-from-config` would merge `users.d` into it as well, and a `default` user customised there
        /// would look unchanged.
        char tmp_dir_template[] = "/tmp/docker-init-users-XXXXXX";
        if (!mkdtemp(tmp_dir_template))
        {
            std::cerr << "docker-init: error: cannot create a temporary directory in /tmp: "
                      << strerror(errno) << "\n"; // NOLINT(concurrency-mt-unsafe)
            return false;
        }
        const fs::path tmp_dir = tmp_dir_template;
        const fs::path users_xml_copy = tmp_dir / fs::path(abs_users_xml).filename();
        fs::copy_file(abs_users_xml, users_xml_copy, ec);
        if (ec)
        {
            std::cerr << "docker-init: error: cannot copy " << abs_users_xml << " to " << users_xml_copy
                      << ": " << ec.message() << "\n";
            fs::remove_all(tmp_dir, ec);
            return false;
        }

        auto [c1, original] = captureCommand({
            g_clickhouse_binary, "extract-from-config",
            "--config-file", users_xml_copy.string(),
            "--key", "users.default", "--try",
        });
        fs::remove_all(tmp_dir, ec);
        auto [c2, processed] = captureCommand({
            g_clickhouse_binary, "extract-from-config",
            "--config-file", abs_users_xml,
            "--key", "users.default", "--try",
        });

        if (c1 == 0 && c2 == 0 && join(original) != join(processed))
            clickhouse_default_changed = true;
    }

    if (setup_requested)
    {
        if (access_management != "0" && access_management != "1")
        {
            std::cerr << "docker-init: error: CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT must be '0' or '1', got '"
                      << access_management << "'\n";
            return false;
        }

        if (!isValidXMLName(clickhouse_user))
        {
            std::cerr << "docker-init: error: CLICKHOUSE_USER '" << clickhouse_user
                      << "' is not allowed as an XML element name; "
                         "use letters, digits, underscores, hyphens, and dots, starting with a letter or an underscore\n";
            return false;
        }

        std::cerr << "docker-init: create new user '" << clickhouse_user << "' instead 'default'\n";

        /// Escape CDATA end marker: ]]> → ]]]]><![CDATA[>
        std::string escaped_password;
        {
            std::string_view src = clickhouse_password;
            const std::string_view needle = "]]>";
            const std::string_view replacement = "]]]]><![CDATA[>";
            size_t pos = 0;
            size_t found = 0;
            while ((found = src.find(needle, pos)) != std::string_view::npos)
            {
                escaped_password.append(src, pos, found - pos);
                escaped_password += replacement;
                pos = found + needle.size();
            }
            escaped_password.append(src, pos, src.size() - pos);
        }

        {
            std::ofstream f(default_user_xml);
            f << "<clickhouse>\n"
              << "  <!-- Docs: <https://clickhouse.com/docs/operations/settings/settings_users/> -->\n"
              << "  <users>\n"
              << "    <!-- Remove default user -->\n"
              << "    <default remove=\"remove\">\n"
              << "    </default>\n"
              << "\n"
              << "    <" << clickhouse_user << ">\n"
              << "      <profile>default</profile>\n"
              << "      <networks>\n"
              << (has_password ? "        <ip>::/0</ip>\n" : "        <ip>::1</ip>\n        <ip>127.0.0.1</ip>\n")
              << "      </networks>\n"
              << "      <password><![CDATA[" << escaped_password << "]]></password>\n"
              << "      <quota>default</quota>\n"
              << "      <access_management>" << access_management << "</access_management>\n"
              << "    </" << clickhouse_user << ">\n"
              << "  </users>\n"
              << "</clickhouse>\n";
            f.close();
            if (!f)
            {
                /// Fail closed: starting without this file would leave
                /// the shipped `default` user without the requested password or network restriction.
                std::cerr << "docker-init: error: failed to write " << default_user_xml
                          << "; set CLICKHOUSE_SKIP_USER_SETUP=1 to manage the users yourself\n";
                return false;
            }
        }

        if (!has_custom_user && !has_password)
            fs::remove(default_cluster_xml, ec);

        if (!has_password)
        {
            /// A user without a password is not available from other hosts, the same as `default` when nothing is set.
            std::cerr << "docker-init: CLICKHOUSE_PASSWORD is not set: user '" << clickhouse_user
                      << "' can connect only from localhost, and the server listens only on localhost. "
                         "Set CLICKHOUSE_PASSWORD to accept connections from other hosts\n";
            return true;
        }
    }
    else if (clickhouse_default_changed)
    {
        /// A mounted config already customised the user — leave it as-is.
    }
    else
    {
        std::cerr << "docker-init: neither CLICKHOUSE_USER nor CLICKHOUSE_PASSWORD is set, "
                     "disabling network access for user 'default'\n";
        {
            std::ofstream f(default_user_xml);
            f << "<clickhouse>\n"
              << "  <!-- Docs: <https://clickhouse.com/docs/operations/settings/settings_users/> -->\n"
              << "  <users>\n"
              << "    <default>\n"
              << "      <!-- User default is available only locally -->\n"
              << "      <networks>\n"
              << "        <ip>::1</ip>\n"
              << "        <ip>127.0.0.1</ip>\n"
              << "      </networks>\n"
              << "    </default>\n"
              << "  </users>\n"
              << "</clickhouse>\n";
            f.close();
            if (!f)
            {
                /// Fail closed: starting without this file would leave
                /// the shipped `default` user without the requested password or network restriction.
                std::cerr << "docker-init: error: failed to write " << default_user_xml
                          << "; set CLICKHOUSE_SKIP_USER_SETUP=1 to manage the users yourself\n";
                return false;
            }
        }
        fs::remove(default_cluster_xml, ec);
    }

    /// The server accepts connections from other hosts only if `default` has a password after the setup above, with
    /// the mounted files merged, or does not exist, and the same holds for the user requested with CLICKHOUSE_USER.
    /// It is checked in the configuration as the server reads it, not assumed from the environment: a mounted file
    /// can define a user again, after the user written above.
    std::string user_without_password;
    try
    {
        std::vector<std::string> checked_users = {"default"};
        if (has_custom_user)
            checked_users.push_back(clickhouse_user);
        user_without_password = findUserWithoutPassword(config_file, abs_users_xml, checked_users);
    }
    catch (...)
    {
        /// Without the answer, the server is not opened to other hosts. It is not a reason to stop: the server may
        /// load these users with what is not read here, such as the values included from ZooKeeper.
        std::cerr << "docker-init: the users in " << abs_users_xml << " cannot be checked: "
                  << DB::getCurrentExceptionMessage(false) << ". The server listens only on localhost. "
                     "Set CLICKHOUSE_SKIP_USER_SETUP=1 if your configuration protects the users\n";
        return true;
    }
    if (!user_without_password.empty() && has_password)
        std::cerr << "docker-init: user '" << user_without_password << "' has no password, although CLICKHOUSE_PASSWORD is set: "
                     "the configuration overrides the user written to " << default_user_xml << ". The server listens only on localhost\n";
    else if (!user_without_password.empty())
        std::cerr << "docker-init: user '" << user_without_password << "' has no password: the server listens only on localhost. "
                     "Set CLICKHOUSE_PASSWORD to accept connections from other hosts, "
                     "or CLICKHOUSE_SKIP_USER_SETUP=1 if your configuration protects the users\n";
    else
        listen_all = true;
    return true;
}

/// Returns false on first error (fail-fast, matches shell `set -e`).
bool createClickHouseDatabase(
    const std::vector<std::string> & client_base,
    const std::string & clickhouse_db)
{
    if (clickhouse_db.empty())
        return true;
    if (!isValidIdentifier(clickhouse_db))
    {
        std::cerr << "docker-init: error: CLICKHOUSE_DB '" << clickhouse_db
                  << "' contains characters not safe for use in SQL; "
                     "use only alphanumeric characters and underscores\n";
        return false;
    }
    std::cerr << "docker-init: create database '" << clickhouse_db << "'\n";
    std::vector<std::string> args = client_base;
    args.insert(args.end(), {"-q", "CREATE DATABASE IF NOT EXISTS " + clickhouse_db});
    if (runCommand(args) != 0)
    {
        std::cerr << "docker-init: error: failed to create database '" << clickhouse_db << "'\n";
        return false;
    }
    return true;
}

/// Sends a request without a body, and reads the response with its body to the end.
std::string exchangeWithServer(Poco::Net::HTTPClientSession & session, Poco::Net::HTTPRequest & request, Poco::Net::HTTPResponse & response)
{
    session.sendRequestHeaders(request);
    Poco::Net::HTTPResponseBodyReader body(session, session.receiveResponseHeaders(response));

    std::string text;
    char buffer[4096];
    while (size_t size = body.read(buffer, sizeof(buffer)))
        text.append(buffer, size);
    return text;
}

/// Whether the server on 127.0.0.1:`port` answers `/ping`. It is polled while the server is starting,
/// so failing to connect means "not ready yet". The certificate of HTTPS is not verified:
/// the server is local, and the check sends nothing secret.
bool pingServer(Poco::UInt16 port_number, [[maybe_unused]] bool secure)
{
    try
    {
        std::unique_ptr<Poco::Net::HTTPClientSession> session;
#if USE_SSL
        if (secure)
        {
            Poco::Net::Context::Ptr context = new Poco::Net::Context(
                Poco::Net::Context::CLIENT_USE, "", Poco::Net::Context::VERIFY_NONE);
            session = std::make_unique<Poco::Net::HTTPSClientSession>("127.0.0.1", port_number, context);
        }
        else
#endif
            session = std::make_unique<Poco::Net::HTTPClientSession>("127.0.0.1", port_number);
        session->setTimeout(Poco::Timespan(1, 0));

        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_GET, "/ping", Poco::Net::HTTPMessage::HTTP_1_1);
        Poco::Net::HTTPResponse response;
        exchangeWithServer(*session, request, response);
        return response.getStatus() == Poco::Net::HTTPResponse::HTTP_OK;
    }
    catch (const Poco::Exception &)
    {
        return false;
    }
}

/// Whether the server on 127.0.0.1:`port` of the native interface answers. It is polled while the server is starting,
/// so failing to connect means "not ready yet". Like `/ping`, the check needs no credentials: the server answers
/// an HTTP request on the native port with `HTTP/1.0 400 Bad Request` and a hint to use `clickhouse-client`
/// (see `formatHTTPErrorResponseWhenUserIsConnectedToWrongPort` in `TCPHandler`). It does that only once
/// it handles connections, the same as `/ping` on the HTTP port.
bool pingNativeServer(Poco::UInt16 port_number)
{
    try
    {
        Poco::Net::HTTPClientSession session("127.0.0.1", port_number);
        session.setTimeout(Poco::Timespan(1, 0));

        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_GET, "/ping", Poco::Net::HTTPMessage::HTTP_1_0);
        Poco::Net::HTTPResponse response;
        const std::string text = exchangeWithServer(session, request, response);
        return response.getStatus() == Poco::Net::HTTPResponse::HTTP_BAD_REQUEST
            && text.contains("is for clickhouse-client program");
    }
    catch (const Poco::Exception &)
    {
        return false;
    }
}

/// The path of a program as `execvp` finds it by name, in the directories of `PATH`, or an empty string if there is none.
std::string findProgram(const std::string & name)
{
    const std::string search_path = getEnv("PATH", "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin");
    size_t pos = 0;
    while (pos <= search_path.size())
    {
        size_t end = search_path.find(':', pos);
        if (end == std::string::npos)
            end = search_path.size();
        /// An empty entry of `PATH` is the current directory.
        const fs::path candidate = fs::path(pos == end ? "." : search_path.substr(pos, end - pos)) / name;
        std::error_code ec;
        if (fs::is_regular_file(candidate, ec) && access(candidate.c_str(), X_OK) == 0)
            return candidate.string();
        pos = end + 1;
    }
    return {};
}

/// The init scripts in `/docker-entrypoint-initdb.d`, in the order they run: sorted by name, byte by byte.
/// Hidden files are not init scripts, as with the shell pattern `/docker-entrypoint-initdb.d/*`: e.g. the `..data`
/// link of a Kubernetes volume, or a file that an editor keeps next to the one being edited.
std::vector<fs::path> listInitScripts()
{
    std::vector<fs::path> init_files;
    std::error_code ec;
    if (!fs::is_directory("/docker-entrypoint-initdb.d", ec))
        return init_files;
    for (const auto & entry : fs::directory_iterator("/docker-entrypoint-initdb.d", ec))
        if (!entry.path().filename().string().starts_with('.'))
            init_files.push_back(entry.path());
    std::sort(init_files.begin(), init_files.end());
    return init_files;
}

/// Returns false on first script failure (fail-fast, matches shell `set -e`).
/// `clickhouse_user` and `clickhouse_password` are the user of the initialization, the one of `client_base`.
bool runInitScripts(
    const std::vector<std::string> & client_base,
    const std::string & clickhouse_user,
    const std::string & clickhouse_password)
{
    /// A non-executable `*.sh` script is run by `bash` if the image has it (the images built on top of `ubuntu`
    /// and `alpine`), else by `sh` (e.g. a busybox mounted into the image built `FROM scratch`): `sh` can be a shell
    /// that such a script was not written for, or one without `pipefail`, like `dash` of Ubuntu.
    const std::string bash = findProgram("bash");

    for (const auto & path : listInitScripts())
    {
        std::string filename = path.filename().string();

        if (filename.ends_with(".sql") && !filename.ends_with(".sql.gz"))
        {
            std::cerr << "docker-init: running " << path << "\n";
            std::vector<std::string> args = client_base;
            args.emplace_back("--queries-file");
            args.push_back(path.string());
            if (runCommand(args) != 0)
            {
                std::cerr << "docker-init: error: init script " << path << " failed\n";
                return false;
            }
        }
        else if (filename.ends_with(".sql.gz"))
        {
            std::cerr << "docker-init: running " << path << " (decompressing)\n";
            /// Streaming: the decompressed script can be larger than the memory.
            if (runDecompressedGzipInto(path.string(), client_base) != 0)
            {
                std::cerr << "docker-init: error: init script " << path << " failed\n";
                return false;
            }
        }
        else if (filename.ends_with(".sh"))
        {
            /// An executable script is run directly, so the kernel starts the interpreter from its `#!` line.
            /// A non-executable one is given to a shell. It is a process of its own, the script is not sourced:
            /// the variables it sets do not reach the scripts that follow.
            /// The image may have no shell at all. Then the script cannot run, and the initialization fails
            /// instead of starting the server without it.
            const bool executable = access(path.c_str(), X_OK) == 0;
            std::vector<std::string> args;
            if (executable)
                args = {path.string()};
            else if (!bash.empty())
                /// Fail on the first failed command, including one in a pipeline. And `nullglob`: the shell script
                /// that used to be the entrypoint of the images with `bash` sourced these scripts with all three set.
                args = {bash, "-e", "-o", "pipefail", "-O", "nullglob", path.string()};
            else
                /// A shell without `pipefail` rejects the option and exits with an error, so the script does not run.
                args = {"sh", "-e", "-o", "pipefail", path.string()};

            std::cerr << "docker-init: running " << path;
            if (!executable)
                std::cerr << " with " << (bash.empty() ? "sh -e -o pipefail" : "bash -e -o pipefail -O nullglob");
            std::cerr << "\n";
            /// The script gets the user of the initialization and its password, with which it can connect to
            /// the server: `clickhouse-client` takes them from these variables. In the environment of the container,
            /// the user may be unset (it is `default` then), and the password may be in `CLICKHOUSE_PASSWORD_FILE`.
            const int code = runCommand(args, {{"CLICKHOUSE_USER", clickhouse_user}, {"CLICKHOUSE_PASSWORD", clickhouse_password}});
            if (code != 0)
            {
                std::cerr << "docker-init: error: init script " << path << " failed with exit code " << code << "\n";
                if (code == 127)
                    std::cerr << "docker-init: the image may have no shell to run it; mount one into the container "
                                 "(for example, a statically linked busybox as /bin/sh), "
                                 "or use the `*.sql` and `*.sql.gz` init scripts\n";
                else if (code == 2 && !executable && bash.empty())
                    std::cerr << "docker-init: if the shell does not support `-o pipefail`, mount one that does "
                                 "(for example, a statically linked busybox as /bin/sh), or make the script executable "
                                 "so that it runs with the interpreter from its `#!` line\n";
                return false;
            }
        }
        else
        {
            std::cerr << "docker-init: ignoring " << path << "\n";
        }
    }
    return true;
}

/// Start a temporary ClickHouse server, run init scripts, then stop it.
bool initClickHouseDB(
    const std::string & config_file,
    const std::string & data_dir,
    const std::string & clickhouse_user,
    const std::string & clickhouse_password,
    uid_t run_uid,
    gid_t run_gid,
    const std::vector<std::string> & extra_server_args,
    bool always_run_initdb)
{
    /// Skip if data directory is already initialised and CLICKHOUSE_ALWAYS_RUN_INITDB_SCRIPTS is unset.
    bool database_exists = fs::is_directory(data_dir + "/data");
    if (!always_run_initdb && database_exists)
    {
        std::cerr << "docker-init: ClickHouse data directory appears to contain a database; "
                     "skipping initialization\n";
        return true;
    }

    std::string clickhouse_db = getEnv("CLICKHOUSE_DB");

    if (listInitScripts().empty() && clickhouse_db.empty())
        return true;

    /// The temporary server gets the same arguments as the final one (e.g. `--path`), so the port of its clients
    /// is the one the arguments set, if any, the same as the server takes it.
    std::string native_port = getEffectiveConfigValue(extra_server_args, config_file, "tcp_port");
    if (native_port.empty())
        native_port = "9000";

    /// The readiness check is `/ping` over HTTP (or HTTPS). It needs no credentials:
    /// the user from the environment may be unable to log in, e.g. when a mounted `users.d` sets the password
    /// of `default` and an init script passes that password itself.
    /// A configuration with only the native interface has nothing to ping, so then the check is the answer of
    /// the native port to an HTTP request, which needs no credentials either.
    /// A port set to an empty value in the server arguments (`-- --http_port=`) opens no listener, so it is not taken
    /// from the configuration file then.
    std::string ping_port = getEffectiveConfigValue(extra_server_args, config_file, "http_port");
    bool ping_secure = false;
#if USE_SSL
    if (ping_port.empty())
    {
        ping_port = getEffectiveConfigValue(extra_server_args, config_file, "https_port");
        ping_secure = true;
    }
#endif
    auto parse_port = [](const std::string & port, std::string_view setting, Poco::UInt16 & port_number)
    {
        const char * port_end = port.data() + port.size();
        auto [ptr, error] = std::from_chars(port.data(), port_end, port_number);
        if (error != std::errc() || ptr != port_end || port_number == 0)
        {
            std::cerr << "docker-init: error: invalid `" << setting << "` '" << port << "'\n";
            return false;
        }
        return true;
    };
    Poco::UInt16 ping_port_number = 0;
    if (!ping_port.empty() && !parse_port(ping_port, ping_secure ? "https_port" : "http_port", ping_port_number))
        return false;
    Poco::UInt16 native_port_number = 0;
    if (ping_port.empty() && !parse_port(native_port, "tcp_port", native_port_number))
        return false;

    std::string run_as = std::to_string(run_uid) + ":" + std::to_string(run_gid);

    /// Start a temporary server bound only to localhost.
    /// The "--" separator is required: positional arguments after "--" override config.xml
    /// properties (e.g. --listen_host=127.0.0.1), while options before "--" are parsed by
    /// Poco and must be registered. Without "--", Poco rejects "--listen_host" as unknown.
    /// `extra_server_args` already starts with "--" when it has properties to override.
    std::vector<std::string> server_args = {
        g_clickhouse_binary, "su", run_as, "clickhouse-server",
        "--config-file=" + config_file,
    };
    /// The options before "--" are passed as is, the properties after it are passed parsed the same way the server
    /// parses them, without any listen address: the server must not accept remote connections until the initialization
    /// (e.g. setting the password) is done, even with `-- --listen_host=0.0.0.0` or `-- --listen_host[1]=0.0.0.0`.
    auto properties_begin = std::find(extra_server_args.begin(), extra_server_args.end(), "--");
    server_args.insert(server_args.end(), extra_server_args.begin(), properties_begin);
    server_args.emplace_back("--");
    if (properties_begin != extra_server_args.end())
    {
        Poco::AutoPtr<Poco::Util::LayeredConfiguration> properties = new Poco::Util::LayeredConfiguration;
        argsToConfig(Poco::Util::Application::ArgVec(std::next(properties_begin), extra_server_args.end()), *properties, 0);
        appendConfigProperties(*properties, "", [](const std::string & key)
        {
            return !isMultipleConfigKey(key, "listen_host") && !isMultipleConfigKey(key, "interserver_listen_host");
        }, server_args);
    }
    /// A `listen_host` from the command line replaces only the entry of the configuration files with the same key
    /// (`listen_host`, `listen_host[1]`, ...), and the others stay. So every entry of the configuration files is
    /// replaced, each with its own loopback address (every address of 127.0.0.0/8 is one): the same address twice
    /// would fail to bind.
    for (const char * name : {"listen_host", "interserver_listen_host"})
    {
        std::vector<std::string> keys;
        try
        {
            keys = getMultipleConfigKeys(config_file, name);
        }
        catch (...)
        {
            /// Do not start a server whose listeners are not known to be bound to localhost.
            std::cerr << "docker-init: error: cannot read `" << name << "` from " << config_file << ": "
                      << DB::getCurrentExceptionMessage(false)
                      << "; the temporary server of the initialization (init scripts or `CLICKHOUSE_DB`) is not started, "
                         "because its listeners cannot be restricted to localhost\n";
            return false;
        }
        if (keys.empty())
            keys.emplace_back(name);
        size_t address = 0;
        for (const auto & key : keys)
        {
            ++address;
            server_args.push_back("--" + key + "=127.0.0." + std::to_string(address));
        }
    }
    /// The streaming exchange of distributed queries has its own `streaming_exchange_listen_host`, not `listen_host`:
    /// no listener for it during the initialization (port 0 disables it), whatever the configuration or the arguments
    /// above request; the final server gets the requested one.
    server_args.emplace_back("--distributed_query.streaming_exchange_port=0");
    /// A protocol with its own `host` does not use `listen_host`, e.g. `<protocols><bootstrap><host>0.0.0.0</host>...`
    /// in a mounted configuration file or `-- --protocols.bootstrap.host=0.0.0.0`. Every protocol, wherever it is
    /// defined, gets `127.0.0.1` as its host. A protocol without a port opens no listener, so the host does not affect it.
    std::vector<std::string> protocols;
    try
    {
        protocols = getConfigChildren(config_file, "protocols");
    }
    catch (...)
    {
        /// Do not start a server whose listeners are not known to be bound to localhost.
        std::cerr << "docker-init: error: cannot read the protocols from " << config_file << ": "
                  << DB::getCurrentExceptionMessage(false)
                  << "; the temporary server of the initialization (init scripts or `CLICKHOUSE_DB`) is not started, "
                     "because its listeners cannot be restricted to localhost\n";
        return false;
    }
    for (auto & protocol : getOverriddenConfigChildren(extra_server_args, "protocols"))
        if (std::find(protocols.begin(), protocols.end(), protocol) == protocols.end())
            protocols.push_back(std::move(protocol));
    for (const auto & protocol : protocols)
        server_args.push_back("--protocols." + protocol + ".host=127.0.0.1");

    if (g_shutdown_requested)
        return true;

    pid_t server_pid = fork();
    if (server_pid < 0)
    {
        std::cerr << "docker-init: failed to fork temporary server\n";
        return false;
    }

    if (server_pid == 0)
    {
        auto argv = buildArgv(server_args);
        execvp(argv[0], argv.data());
        _exit(127);
    }

    /// Allow the signal handler to forward SIGTERM to the temp server.
    g_init_server_pid = server_pid;

    /// Poll until the server accepts connections.
    /// This is a service-readiness wait, not a race condition workaround.
    int tries = 1000;
    {
        std::string timeout_str = getEnv("CLICKHOUSE_INIT_TIMEOUT", "1000");
        try
        {
            tries = std::stoi(timeout_str);
        }
        catch (const std::exception &)
        {
            std::cerr << "docker-init: warning: invalid CLICKHOUSE_INIT_TIMEOUT '"
                      << timeout_str << "', using default 1000\n";
        }
    }
    bool server_ready = false;

    while (tries > 0 && !server_ready && !g_shutdown_requested)
    {
        const bool ready = ping_port_number != 0
            ? pingServer(ping_port_number, ping_secure)
            : pingNativeServer(native_port_number);
        if (ready)
        {
            server_ready = true;
        }
        else
        {
            --tries;
            /// Wait between health-check retries (not a race condition fix). It is a single call, so that
            /// a signal interrupts the wait and the loop notices `g_shutdown_requested` right away.
            const timespec retry_interval{.tv_sec = 1, .tv_nsec = 0};
            nanosleep(&retry_interval, nullptr);
        }
    }

    if (!server_ready)
    {
        if (g_shutdown_requested)
            std::cerr << "docker-init: shutdown requested, stopping init server\n";
        else
            std::cerr << "docker-init: ClickHouse init process timed out\n";
        kill(server_pid, SIGTERM);
        while (waitpid(server_pid, nullptr, 0) < 0 && errno == EINTR) {}
        g_init_server_pid = 0;
        return false;
    }

    std::vector<std::string> client_base = {
        g_clickhouse_binary, "client",
        "--multiquery",
        "--host", "127.0.0.1",
        "--port", native_port,
        "-u", clickhouse_user,
        "--password", clickhouse_password,
    };

    const bool ok = createClickHouseDatabase(client_base, clickhouse_db)
                 && runInitScripts(client_base, clickhouse_user, clickhouse_password);

    /// Always stop the temporary server regardless of init result.
    kill(server_pid, SIGTERM);
    int server_status = 0;
    while (waitpid(server_pid, &server_status, 0) < 0 && errno == EINTR) {}
    g_init_server_pid = 0;
    if (!WIFEXITED(server_status) || WEXITSTATUS(server_status) != 0)
        std::cerr << "docker-init: warning: init server did not exit cleanly\n";
    return ok;
}

} // anonymous namespace

namespace
{

int mainImpl(int argc, char ** argv)
{
    g_clickhouse_binary = (argc > 0 && argv[0][0] != '\0') ? argv[0] : "clickhouse";

    bool keeper_mode = false;
    bool show_help = false;
    std::vector<std::string> extra_args;

    /// Our own options come first. The first other argument and everything after it are passed on unchanged:
    /// a command to run with its own arguments (see the passthrough mode below), e.g. `clickhouse-client -h host`
    /// or `clickhouse-local --help`, or the arguments of the server, including the `--` that separates
    /// the configuration overrides, e.g. `-- --logger.level=warning`.
    for (int i = 1; i < argc; ++i)
    {
        std::string_view arg = argv[i];

        if (extra_args.empty() && (arg == "--help" || arg == "-h"))
        {
            show_help = true;
            break;
        }
        if (extra_args.empty() && arg == "--keeper")
            keeper_mode = true;
        else
            extra_args.emplace_back(arg);
    }

    /// `-- <command> ...` runs the command, as `<command> ...` does.
    if (extra_args.size() >= 2 && extra_args[0] == "--" && !extra_args[1].starts_with("-"))
        extra_args.erase(extra_args.begin());

    if (show_help)
    {
        std::cout
            << "Usage: clickhouse docker-init [--keeper] [-- <extra-args>...]\n"
               "Docker entrypoint for the ClickHouse server and ClickHouse Keeper images.\n"
               "\nOptions:\n"
               "  --keeper   Start ClickHouse Keeper instead of server\n"
               "  --help     Show this help message\n"
               "\nEnvironment variables (server mode):\n"
               "  CLICKHOUSE_CONFIG                   Path to config file "
               "(default: /etc/clickhouse-server/config.xml)\n"
               "  CLICKHOUSE_RUN_AS_ROOT              Run as root (0/1)\n"
               "  CLICKHOUSE_DO_NOT_CHOWN             Skip chown operations (0/1)\n"
               "  CLICKHOUSE_UID                      Override UID to run as\n"
               "  CLICKHOUSE_GID                      Override GID to run as\n"
               "  CLICKHOUSE_USER                     Default user name (default: default)\n"
               "  CLICKHOUSE_PASSWORD                 Default user password\n"
               "  CLICKHOUSE_PASSWORD_FILE            File containing password\n"
               "  CLICKHOUSE_DB                       Database to create on init\n"
               "  CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT  Enable access management (0/1)\n"
               "  CLICKHOUSE_SKIP_USER_SETUP          Skip user setup (0/1)\n"
               "  CLICKHOUSE_ALWAYS_RUN_INITDB_SCRIPTS  Always run init scripts\n"
               "  CLICKHOUSE_INIT_TIMEOUT             Max retries for server readiness (default: 1000)\n"
               "  CLICKHOUSE_WATCHDOG_ENABLE          Enable watchdog (default: 0)\n"
               "\nEnvironment variables (keeper mode):\n"
               "  KEEPER_CONFIG                       Path to keeper config file "
               "(default: the first existing of /etc/clickhouse-keeper/keeper_config.{xml,yaml,yml})\n"
               "  CLICKHOUSE_DATA_DIR                 Data directory (default: /var/lib/clickhouse)\n"
               "  LOG_DIR                             Log directory (default: /var/log/clickhouse-keeper)\n";
        return 0;
    }

    /// --- Passthrough mode ---
    /// If the first extra argument does not start with '-', treat it as a command to exec
    /// directly without server startup, as the entrypoints of the docker official images do
    /// (`docker run <image> bash`). An argument that starts with '-' is an argument of the server,
    /// a short option (`-L <file>`) as well as a long one.
    ///
    /// For recognized ClickHouse subcommand names (client, local, etc.) resolve the path
    /// via bin_dir so that multi-tool dispatch (by argv[0] basename) works correctly.
    /// For everything else (echo, date, bash, ...) let PATH resolution handle it.
    if (!extra_args.empty() && !extra_args[0].starts_with("-"))
    {
        static constexpr std::array clickhouse_tools = {
            "clickhouse-client",
            "clickhouse-local",
            "clickhouse-keeper-client",
            "clickhouse-benchmark",
            "clickhouse-format",
            "clickhouse-compressor",
            "clickhouse-obfuscator",
            "clickhouse-extract-from-config",
            "clickhouse-disks",
            "client",
            "local",
            "keeper-client",
            "benchmark",
            "format",
            "compressor",
            "obfuscator",
            "extract-from-config",
            "disks",
        };

        std::string cmd = extra_args[0];
        if (std::find(clickhouse_tools.begin(), clickhouse_tools.end(), extra_args[0]) != clickhouse_tools.end())
        {
            /// Build the full path to the symlink (e.g. /usr/bin/clickhouse-client).
            /// The symlink points to the clickhouse binary; dispatching is done by argv[0].
            /// Short names like "client" must be resolved to "clickhouse-client" since the
            /// image only has "clickhouse-*" symlinks (not bare "client", "local", etc.).
            fs::path bin_dir = fs::path(g_clickhouse_binary).parent_path();
            std::string link_name = extra_args[0];
            if (!link_name.starts_with("clickhouse-"))
                link_name = "clickhouse-" + link_name;
            cmd = (bin_dir / link_name).string();
        }

        std::vector<std::string> exec_cmd = {cmd};
        for (std::size_t i = 1; i < extra_args.size(); ++i)
            exec_cmd.push_back(extra_args[i]);

        auto exec_argv = buildArgv(exec_cmd);
        execvp(exec_argv[0], exec_argv.data());
        const int exec_errno = errno;
        std::cerr << "docker-init: failed to exec '" << extra_args[0] << "': " << strerror(exec_errno) << "\n"; // NOLINT(concurrency-mt-unsafe)
        /// Only in an image without a shell: in the others the program is simply not there.
        if (exec_errno == ENOENT && findProgram("sh").empty())
            std::cerr << "docker-init: the image contains only ClickHouse, without a shell or other programs; "
                         "mount the program you need into the container\n";
        return 1;
    }

    /// --- Resolve identity ---
    uid_t current_uid = getuid();
    uid_t run_uid = 0;
    gid_t run_gid = 0;
    bool do_chown = true;

    if (getEnv("CLICKHOUSE_RUN_AS_ROOT") == "1" || getEnv("CLICKHOUSE_DO_NOT_CHOWN") == "1")
        do_chown = false;

    if (current_uid == 0)
    {
        if (getEnv("CLICKHOUSE_RUN_AS_ROOT") == "1")
        {
            run_uid = 0;
            run_gid = 0;
        }
        else
        {
            /// Default to the `clickhouse` system user if it exists, otherwise fall back to UID 101.
            uid_t default_uid = 101;
            gid_t default_gid = 101;
            passwd pw_storage{};
            char pw_buffer[4096];
            passwd * pw = nullptr;
            if (0 != getpwnam_r("clickhouse", &pw_storage, pw_buffer, sizeof(pw_buffer), &pw))
                pw = nullptr;
            if (pw)
            {
                default_uid = pw->pw_uid;
                default_gid = pw->pw_gid;
            }

            std::string uid_str = getEnv("CLICKHOUSE_UID");
            std::string gid_str = getEnv("CLICKHOUSE_GID");
            run_uid = default_uid;
            run_gid = default_gid;
            try
            {
                if (!uid_str.empty())
                    run_uid = static_cast<uid_t>(std::stoul(uid_str));
                if (!gid_str.empty())
                    run_gid = static_cast<gid_t>(std::stoul(gid_str));
            }
            catch (const std::exception &)
            {
                std::cerr << "docker-init: warning: invalid CLICKHOUSE_UID/GID values, "
                             "using defaults\n";
            }
        }
    }
    else
    {
        /// Non-root: cannot chown, run as current user.
        run_uid = current_uid;
        run_gid = getgid();
        do_chown = false;
    }

    std::string run_as = std::to_string(run_uid) + ":" + std::to_string(run_gid);

    /// --- Keeper mode ---
    if (keeper_mode)
    {
        /// A path set explicitly with `KEEPER_CONFIG` is used as is. Otherwise, the configuration file can be
        /// written in any of the supported formats, the same as the default one looked up by `clickhouse-keeper`.
        std::string keeper_config = getEnv("KEEPER_CONFIG");
        if (keeper_config.empty())
        {
            keeper_config = "/etc/clickhouse-keeper/keeper_config.xml";
            for (const char * extension : {".xml", ".yaml", ".yml"})
            {
                std::string candidate = std::string("/etc/clickhouse-keeper/keeper_config") + extension;
                std::error_code exists_ec;
                if (fs::exists(candidate, exists_ec))
                {
                    keeper_config = candidate;
                    break;
                }
            }
        }
        std::string data_dir = getEnv("CLICKHOUSE_DATA_DIR", "/var/lib/clickhouse");
        std::string log_dir = getEnv("LOG_DIR", "/var/log/clickhouse-keeper");

        for (const auto & dir : {data_dir, log_dir,
                                  data_dir + "/coordination",
                                  data_dir + "/coordination/log",
                                  data_dir + "/coordination/snapshots"})
        {
            if (!createDirectoryAndChown(dir, run_uid, run_gid, do_chown))
                return 1;
        }

        /// Default to disabled so Ctrl+C works in Docker. Don't override if already set.
        setenv("CLICKHOUSE_WATCHDOG_ENABLE", "0", 0); // NOLINT(concurrency-mt-unsafe)

        chdir(data_dir.c_str()); // NOLINT(bugprone-unused-return-value)

        std::vector<std::string> exec_args = {
            g_clickhouse_binary, "su", run_as, "clickhouse-keeper",
        };

        std::error_code ec;
        if (!keeper_config.empty() && fs::exists(keeper_config, ec))
            exec_args.push_back("--config-file=" + keeper_config);

        for (const auto & arg : extra_args)
            exec_args.push_back(arg);

        auto exec_argv = buildArgv(exec_args);
        execvp(exec_argv[0], exec_argv.data());
        std::cerr << "docker-init: failed to exec clickhouse keeper: " << strerror(errno) << "\n"; // NOLINT(concurrency-mt-unsafe)
        return 1;
    }

    /// --- Server mode ---
    std::string config_file = getEnv("CLICKHOUSE_CONFIG", "/etc/clickhouse-server/config.xml");

    /// Only this program decides whether the server listens on the wildcard addresses (see `docker_related_config.xml`
    /// and `manageClickHouseUser`), and the temporary server of the initialization never does.
    unsetEnvironmentVariable("CLICKHOUSE_DOCKER_LISTEN_HOST_IPV6");
    unsetEnvironmentVariable("CLICKHOUSE_DOCKER_LISTEN_HOST_IPV4");

    /// The server arguments can select another configuration file, e.g. `-- --config-file=/etc/clickhouse-server/other.xml`:
    /// the server parses its whole command line with `argsToConfig`, where the last `config-file` wins over the one
    /// passed below. Everything here (the paths, the users, the listeners of the temporary server) must be read
    /// from the file the server is going to load, so it is resolved the same way.
    {
        std::vector<std::string> server_args = {"--config-file=" + config_file};
        server_args.insert(server_args.end(), extra_args.begin(), extra_args.end());
        config_file = getOverriddenConfigValue(server_args, "config-file");
    }

    /// First of all: everything started below inherits the limits, including the temporary server of the initialization.
    raiseResourceLimits(!getEffectiveConfigValue(extra_args, config_file, "max_open_files").empty());

    /// Extract all relevant paths as the server takes them: from the server arguments if they set them (e.g.
    /// `-- --path=/mnt/clickhouse/`), else from the configuration file. The data path also decides whether the
    /// initialization has already been done.
    std::string data_dir = getEffectiveConfigValue(extra_args, config_file, "path");
    std::string tmp_dir = getEffectiveConfigValue(extra_args, config_file, "tmp_path");
    std::string user_files_path = getEffectiveConfigValue(extra_args, config_file, "user_files_path");
    std::string format_schema_path = getEffectiveConfigValue(extra_args, config_file, "format_schema_path");

    std::string log_dir;
    std::string log_path = getEffectiveConfigValue(extra_args, config_file, "logger.log");
    if (!log_path.empty())
        log_dir = fs::path(log_path).parent_path().string();

    std::string error_log_dir;
    std::string error_log_path = getEffectiveConfigValue(extra_args, config_file, "logger.errorlog");
    if (!error_log_path.empty())
        error_log_dir = fs::path(error_log_path).parent_path().string();

    auto disk_paths = extractConfigValues(config_file, "storage_configuration.disks.*.path");
    auto disk_metadata_paths = extractConfigValues(config_file, "storage_configuration.disks.*.metadata_path");

    /// A `filesystem_caches` entry is not a `storage_configuration` disk, so the paths above do not cover it,
    /// and `FileCache::initialize` cannot create one under a directory the server does not own.
    /// Absolute entries only: those are used verbatim, while a relative one is resolved by the server against
    /// a prefix (`filesystem_caches_path`, or `<path>/caches` when unset), and preparing it as written would
    /// create a directory that nothing opens.
    auto filesystem_caches_paths = extractConfigValues(config_file, "filesystem_caches.*.path");
    std::erase_if(filesystem_caches_paths, [](const std::string & cache_path) { return !cache_path.starts_with('/'); });

    /// Create and chown data directory first, then cd into it.
    if (!data_dir.empty() && !createDirectoryAndChown(data_dir, run_uid, run_gid, do_chown))
        return 1;

    chdir(data_dir.empty() ? "/" : data_dir.c_str()); // NOLINT(bugprone-unused-return-value)

    for (const auto & dir : {error_log_dir, log_dir, tmp_dir, user_files_path, format_schema_path})
    {
        if (!dir.empty() && !createDirectoryAndChown(dir, run_uid, run_gid, do_chown))
            return 1;
    }
    for (const auto & dir : disk_paths)
        if (!createDirectoryAndChown(dir, run_uid, run_gid, do_chown))
            return 1;
    for (const auto & dir : disk_metadata_paths)
        if (!createDirectoryAndChown(dir, run_uid, run_gid, do_chown))
            return 1;
    for (const auto & dir : filesystem_caches_paths)
        if (!createDirectoryAndChown(dir, run_uid, run_gid, do_chown))
            return 1;

    /// Resolve password (from env or file).
    std::string clickhouse_user = getEnv("CLICKHOUSE_USER", "default");
    std::string clickhouse_password = getEnv("CLICKHOUSE_PASSWORD");
    std::string password_file = getEnv("CLICKHOUSE_PASSWORD_FILE");
    if (!password_file.empty())
    {
        /// Fail closed: continuing with an empty password would create the requested user
        /// without a password and open to the network.
        std::ifstream pf(password_file);
        if (!pf.is_open())
        {
            std::cerr << "docker-init: error: cannot open CLICKHOUSE_PASSWORD_FILE '"
                      << password_file << "': " << strerror(errno) << "\n"; // NOLINT(concurrency-mt-unsafe)
            return 1;
        }
        /// The whole file without the trailing newlines, like `$(cat file)` in a shell: reading only the first line
        /// would make an empty password of a secret that starts with an empty line.
        clickhouse_password.assign(std::istreambuf_iterator<char>(pf), std::istreambuf_iterator<char>());
        while (!clickhouse_password.empty() && clickhouse_password.back() == '\n')
            clickhouse_password.pop_back();
        if (pf.bad())
        {
            std::cerr << "docker-init: error: cannot read CLICKHOUSE_PASSWORD_FILE '"
                      << password_file << "': " << strerror(errno) << "\n"; // NOLINT(concurrency-mt-unsafe)
            return 1;
        }
    }

    /// `clickhouse-client` rejects a password with ASCII control characters (e.g. a line break inside a password file),
    /// so neither the initialization nor the users could log in with it. Fail instead of creating such a user.
    if (std::any_of(clickhouse_password.begin(), clickhouse_password.end(),
            [](unsigned char c) { return c < 0x20 || c == 0x7F; }))
    {
        std::cerr << "docker-init: error: the password from "
                  << (password_file.empty() ? "CLICKHOUSE_PASSWORD" : "CLICKHOUSE_PASSWORD_FILE '" + password_file + "'")
                  << " contains ASCII control characters, such as a line break other than at the end of the file\n";
        return 1;
    }

    std::string access_management = getEnv("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "0");
    bool skip_user_setup = (getEnv("CLICKHOUSE_SKIP_USER_SETUP") == "1");

    bool listen_all = false;
    if (!manageClickHouseUser(config_file, extra_args, clickhouse_user, clickhouse_password, access_management, skip_user_setup, listen_all))
        return 1;

    /// Install signal handlers so `docker stop` during init triggers graceful shutdown.
    /// As PID 1, signals without a handler are silently dropped by the kernel.
    {
        struct sigaction sa{};
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
        sa.sa_handler = shutdownHandler;
#pragma clang diagnostic pop
        sigemptyset(&sa.sa_mask);
        sa.sa_flags = SA_RESTART;
        sigaction(SIGTERM, &sa, nullptr);
        sigaction(SIGINT, &sa, nullptr);
    }

    bool always_run_initdb = !getEnv("CLICKHOUSE_ALWAYS_RUN_INITDB_SCRIPTS").empty();
    if (!initClickHouseDB(config_file, data_dir, clickhouse_user, clickhouse_password,
                          run_uid, run_gid, extra_args, always_run_initdb))
        return 1;

    if (g_shutdown_requested)
    {
        std::cerr << "docker-init: shutdown requested during initialization, exiting\n";
        return 1;
    }

    /// Reset signal handlers before exec — the server handles its own signals.
    signal(SIGTERM, SIG_DFL); // NOLINT(cert-err33-c)
    signal(SIGINT, SIG_DFL); // NOLINT(cert-err33-c)

    /// Set watchdog env — default to disabled so Ctrl+C works in Docker.
    if (clickhouseGetEnv("CLICKHOUSE_WATCHDOG_ENABLE") == nullptr)
        setenv("CLICKHOUSE_WATCHDOG_ENABLE", "0", 0); // NOLINT(concurrency-mt-unsafe)

    /// The wildcard addresses of `docker_related_config.xml`: the access is protected, see `manageClickHouseUser`.
    if (listen_all)
    {
        setenv("CLICKHOUSE_DOCKER_LISTEN_HOST_IPV6", "::", 1); // NOLINT(concurrency-mt-unsafe)
        setenv("CLICKHOUSE_DOCKER_LISTEN_HOST_IPV4", "0.0.0.0", 1); // NOLINT(concurrency-mt-unsafe)
    }

    /// Replace this process with clickhouse-server via `clickhouse su`.
    std::vector<std::string> exec_args = {
        g_clickhouse_binary, "su", run_as, "clickhouse-server",
        "--config-file=" + config_file,
    };
    for (const auto & arg : extra_args)
        exec_args.push_back(arg);

    auto exec_argv = buildArgv(exec_args);
    execvp(exec_argv[0], exec_argv.data());
    std::cerr << "docker-init: failed to exec clickhouse server: " << strerror(errno) << "\n"; // NOLINT(concurrency-mt-unsafe)
    return 1;
}

}

int mainEntryClickHouseDockerInit(int argc, char ** argv);
int mainEntryClickHouseDockerInit(int argc, char ** argv)
{
    /// Fail closed on any error reading the configuration: a server must not start with the requested setup undone.
    try
    {
        return mainImpl(argc, argv);
    }
    catch (...)
    {
        std::cerr << "docker-init: error: " << DB::getCurrentExceptionMessage(false) << "\n";
        return 1;
    }
}
