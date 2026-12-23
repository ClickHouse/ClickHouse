#include <Storages/ObjectStorage/HDFS/HDFSCommon.h>
#include <Poco/URI.h>
#include <boost/algorithm/string/replace.hpp>
#include <Common/re2.h>

#if USE_HDFS
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <IO/parseURI.h>
#include <Interpreters/Context.h>
#include <Common/logger_useful.h>

#include <filesystem>
#include <pwd.h>
#include <unistd.h>

#if USE_SSL
    #include <Access/KerberosInit.h>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int FAILED_TO_GETPWUID;
    #if USE_SSL
    extern const int EXCESSIVE_ELEMENT_IN_CONFIG;
    extern const int KERBEROS_ERROR;
    #endif // USE_SSL
}

namespace fs = std::filesystem;

static constexpr std::string_view CONFIG_PREFIX = "hdfs";
static constexpr std::string_view HDFS_URL_REGEXP = "^hdfs://[^/]*/.*";

namespace
{

using KerberosParameters = HDFSKerberosParameters;

void loadFromConfig(
    const Poco::Util::AbstractConfiguration & config,
    const String & prefix,
    [[maybe_unused]] bool is_user,
    HDFS::Configuration & configuration,
    [[maybe_unused]] KerberosParameters & kerberos)
{
    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys(prefix, keys);
    for (const auto & key : keys)
    {
        const String key_path = prefix + "." + key;

        if (key == "hadoop_kerberos_keytab")
        {
            #if USE_SSL
            kerberos.need_kinit = true;
            kerberos.keytab = config.getString(key_path);
            #else // USE_SSL
            LOG_WARNING(getLogger("HDFSClient"), "hadoop_kerberos_keytab parameter is ignored because ClickHouse was built without SSL.");
            #endif // USE_SSL
            continue;
        }
        if (key == "hadoop_kerberos_principal")
        {
            #if USE_SSL
            kerberos.need_kinit = true;
            kerberos.principal = config.getString(key_path);
            #else // USE_SSL
            LOG_WARNING(
                getLogger("HDFSClient"),
                "hadoop_kerberos_principal parameter is ignored because ClickHouse was built without SSL.");
            #endif // USE_SSL
            continue;
        }
        if (key == "hadoop_security_kerberos_ticket_cache_path")
        {
            #if USE_SSL
            if (is_user)
            {
                throw Exception(
                    ErrorCodes::EXCESSIVE_ELEMENT_IN_CONFIG, "hadoop.security.kerberos.ticket.cache.path cannot be set per user");
            }
            /// Read only by the connections without `hadoop_kerberos_principal`; a login never writes it.
            #else // USE_SSL
            LOG_WARNING(
                getLogger("HDFSClient"),
                "hadoop.security.kerberos.ticket.cache.path parameter is ignored because ClickHouse was built without SSL.");
            #endif // USE_SSL
        }

        configuration.set(boost::replace_all_copy(key, "_", "."), config.getString(key_path));
    }
}

#if USE_SSL
/// The login goes into the cache of the principal in memory, which only the connections configured with this principal
/// use: it never creates or changes a cache that other connections or other processes read, also not the
/// `hadoop_security_kerberos_ticket_cache_path` of the same section.
void runKinit(const KerberosParameters & kerberos, const String & login_cache)
{
    LOG_DEBUG(getLogger("HDFSClient"), "Running KerberosInit");
    try
    {
        kerberosInit(kerberos.keytab, kerberos.principal, login_cache);
    }
    catch (const DB::Exception & e)
    {
        throw Exception(ErrorCodes::KERBEROS_ERROR, "KerberosInit failure: {}", getExceptionMessage(e, false));
    }
    LOG_DEBUG(getLogger("HDFSClient"), "Finished KerberosInit");
}
#endif // USE_SSL

/// The user of the process, which is the user of HDFS with the simple authentication if the URI has no user.
String getProcessUserName()
{
    auto buffer_size = sysconf(_SC_GETPW_R_SIZE_MAX);
    if (buffer_size <= 0)
        buffer_size = 1024;
    String buffer(buffer_size, '\0');
    passwd entry{};
    passwd * result = nullptr;
    const int error = getpwuid_r(geteuid(), &entry, buffer.data(), buffer.size(), &result);
    if (error || !result)
        ErrnoException::throwWithErrno(ErrorCodes::FAILED_TO_GETPWUID, error ? error : ENOENT,
            "Cannot get the name of the user {} of the process for HDFS, specify the user in the URI: hdfs://user@host:port/path", geteuid());
    return result->pw_name;
}

}


/// The user of the user info `user[:password]` of a URI.
static String getUserName(std::string_view user_info)
{
    if (user_info.empty() || user_info.front() == ':')
        return {};
    return String(user_info.substr(0, user_info.find(':')));
}

HDFSClientParameters loadHDFSClientParameters(
    const String & uri_str, const Poco::Util::AbstractConfiguration & config, HDFSDatanodeCheck datanode_check)
{
    Poco::URI uri = parseURI(uri_str);
    if (uri.getHost().empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Illegal HDFS URI: {}", uri.toString());
    const String uri_host = uri.getHost();
    const UInt16 uri_port = uri.getPort();

    HDFS::Configuration configuration;
    /// `libhdfs3_conf` is a setting of the server, also for the disks defined in SQL, whose configuration has only their arguments:
    /// the server exported it to libhdfs3 for all clients. A relative path is relative to the working directory, or, if there is
    /// no such file, to the directory of the main configuration file.
    const auto global_context = Context::getGlobalContextInstance();
    const Poco::Util::AbstractConfiguration & server_config = global_context ? global_context->getConfigRefSlow() : config;
    if (String file = server_config.getString("hdfs.libhdfs3_conf", ""); !file.empty())
    {
        if (fs::path(file).is_relative() && !fs::exists(file))
        {
            const auto next_to_config = fs::path(server_config.getString("config-file", "config.xml")).parent_path() / file;
            if (fs::exists(next_to_config))
                file = fs::absolute(next_to_config);
        }
        configuration.loadXML(file);
    }
    /// The default read and connect timeouts are an hour, which is too much.
    configuration.set("input.read.timeout", "60000");
    configuration.set("input.write.timeout", "60000");
    configuration.set("input.connect.timeout", "60000");

    KerberosParameters kerberos;
    loadFromConfig(config, std::string(CONFIG_PREFIX), false, configuration, kerberos);

    auto load_user_config = [&](const String & name)
    {
        String user_config_prefix = std::string(CONFIG_PREFIX) + "_" + name;
        if (!name.empty() && config.has(user_config_prefix))
            loadFromConfig(config, user_config_prefix, true, configuration, kerberos);
    };

    String user = getUserName(uri.getUserInfo());
    load_user_config(user);

    /// The same as in libhdfs3: the namenode `default` is the one of `dfs.default.uri` (which the configuration
    /// of the user can override), also with its user, if the URI has none.
    if (uri.getHost() == "default")
    {
        const Poco::URI default_uri(configuration.getString("dfs.default.uri", "hdfs://localhost:9000"));
        uri.setHost(default_uri.getHost());
        uri.setPort(default_uri.getPort());
        if (user.empty())
        {
            user = getUserName(default_uri.getUserInfo());
            load_user_config(user);
        }
    }

    return HDFSClientParameters{
        .host = uri.getHost(),
        .port = uri.getPort(),
        .uri_host = uri_host,
        .uri_port = uri_port,
        .datanode_check = datanode_check,
        .user = std::move(user),
        .configuration = std::move(configuration),
        .kerberos = std::move(kerberos),
    };
}

HDFS::ClientPtr createHDFSClient(const HDFSClientParameters & parameters)
{
    const auto & configuration = parameters.configuration;
    const auto & kerberos = parameters.kerberos;
    const auto & user = parameters.user;

    const HDFS::ClientSettings settings(configuration);
    HDFS::Credentials credentials;
    credentials.use_kerberos = settings.use_kerberos;
    credentials.kerberos_ticket_cache_path = settings.kerberos_ticket_cache_path;

    String kerberos_principal = kerberos.principal;
    #if USE_SSL
    if (kerberos.need_kinit)
    {
        /// Resolved once from one snapshot of `default_realm`: the login, its cache, the refreshes and the connections of
        /// this client all use the same full name, also after a reload of the settings.
        KerberosParameters login = kerberos;
        login.principal = resolveKeytabLoginPrincipal(kerberos.principal);
        kerberos_principal = login.principal;
        /// The connections with a principal and a keytab use only the cache of its login, connections without them use
        /// only the configured cache, as they find it (there is no default cache).
        const String login_cache = getKeytabLoginCacheName(login.principal);
        runKinit(login, login_cache);
        credentials.kerberos_ticket_cache_path = login_cache;
        credentials.kerberos_ticket_cache_is_login = true;
        /// A failed authentication renews the ticket granting ticket if it is due, so that a ticket that expired since
        /// the client was created is replaced. A fresh one is kept: the refusal may come from anybody on the network.
        credentials.refresh_kerberos_ticket = [login, login_cache] { runKinit(login, login_cache); };
    }
    #endif // USE_SSL

    if (credentials.use_kerberos)
    {
        credentials.kerberos_principal = kerberos_principal;
        /// The full name, as the namenode authenticates it: a configured name without the realm would be a different user.
        credentials.user = HDFS::getKerberosPrincipalFromCache(
            kerberos_principal, credentials.kerberos_ticket_cache_path, credentials.kerberos_ticket_cache_is_login);
    }
    else
    {
        /// The same as libhdfs3 (`FileSystemKey`): the configured principal is the user also without Kerberos, then the user of the URI.
        if (!kerberos.principal.empty())
            credentials.user = kerberos.principal;
        else
            credentials.user = user.empty() ? getProcessUserName() : user;
    }

    /// The client connects to the datanodes that the namenode returns, and they are checked with `remote_url_allow_hosts`,
    /// see `HDFS::DatanodeHostFilter`. There is no global context without the server, for example, in the examples.
    HDFS::DatanodeHostFilter datanode_host_filter;
    const auto global_context = Context::getGlobalContextInstance();
    if (global_context && parameters.datanode_check != HDFSDatanodeCheck::Never)
    {
        datanode_host_filter.filter = &global_context->getRemoteHostFilter();
        if (parameters.datanode_check == HDFSDatanodeCheck::WhileEndpointIsAllowed)
            datanode_host_filter.disk_endpoint.emplace(parameters.uri_host, parameters.uri_port);
    }
    return HDFS::Client::create(parameters.host, parameters.port, std::move(credentials), configuration, std::move(datanode_host_filter));
}

HDFS::ClientPtr createHDFSClient(const String & uri_str, const Poco::Util::AbstractConfiguration & config)
{
    return createHDFSClient(loadHDFSClientParameters(uri_str, config));
}

String getNameNodeUrl(const String & hdfs_url)
{
    const size_t pos = hdfs_url.find('/', hdfs_url.find("//") + 2);
    String namenode_url = hdfs_url.substr(0, pos) + "/";
    return namenode_url;
}

String getNameNodeCluster(const String &hdfs_url)
{
    auto pos1 = hdfs_url.find("//") + 2;
    auto pos2 = hdfs_url.find('/', pos1);

    return hdfs_url.substr(pos1, pos2 - pos1);
}

void checkHDFSURL(const String & url)
{
    if (!re2::RE2::FullMatch(url, std::string(HDFS_URL_REGEXP)))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Bad HDFS URL: {}. It should have structure 'hdfs://<host_name>:<port>/<path>'", url);
}

}

#endif
