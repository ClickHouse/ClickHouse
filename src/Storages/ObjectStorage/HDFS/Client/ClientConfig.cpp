#include <Storages/ObjectStorage/HDFS/Client/ClientConfig.h>

#include <Common/Exception.h>
#include <Common/RemoteHostFilter.h>
#include <Poco/AutoPtr.h>
#include <Poco/String.h>
#include <Poco/URI.h>
#include <Poco/Util/XMLConfiguration.h>

#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/trim.hpp>

#include <cstdlib>
#include <limits>


/// The keys and the defaults are of libhdfs3, the namenode HA is read as by `DFSUtilClient` in Hadoop.
namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_LOAD_CONFIG;
}

namespace HDFS
{

void Configuration::loadXML(const String & path)
{
    /// The format of `hdfs-site.xml`: <configuration><property><name>...</name><value>...</value></property>...</configuration>.
    Poco::AutoPtr<Poco::Util::XMLConfiguration> xml;
    try
    {
        xml = new Poco::Util::XMLConfiguration(path);
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::CANNOT_LOAD_CONFIG, "Cannot load the HDFS configuration file {}: {}", path, e.displayText());
    }

    Poco::Util::AbstractConfiguration::Keys keys;
    xml->keys(keys);
    for (const auto & key : keys)
    {
        if (key != "property" && !key.starts_with("property["))
            continue;
        if (!xml->has(key + ".name"))
            continue;
        values[xml->getString(key + ".name")] = xml->getString(key + ".value", "");
    }
}

String Configuration::getString(const String & key, const String & default_value) const
{
    auto it = values.find(key);
    return it == values.end() ? default_value : it->second;
}

Int64 Configuration::getInt(const String & key, Int64 default_value) const
{
    auto it = values.find(key);
    if (it == values.end())
        return default_value;

    /// The same as `strtol` with the base 0 in libhdfs3: `0x` is hexadecimal.
    const String & value = it->second;
    char * end = nullptr;
    errno = 0;
    Int64 result = std::strtoll(value.c_str(), &end, 0);
    if (value.empty() || errno != 0 || *end != '\0')
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid integer value '{}' of the HDFS configuration parameter {}", value, key);
    return result;
}

bool Configuration::getBool(const String & key, bool default_value) const
{
    auto it = values.find(key);
    if (it == values.end())
        return default_value;

    const String & value = it->second;
    if (value == "1" || Poco::icompare(value, "true") == 0)
        return true;
    if (value == "0" || Poco::icompare(value, "false") == 0)
        return false;
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid boolean value '{}' of the HDFS configuration parameter {}", value, key);
}

Poco::Timespan Configuration::getMilliseconds(const String & key, Int64 default_milliseconds) const
{
    Int64 milliseconds = getInt(key, default_milliseconds);
    if (milliseconds < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid timeout {} of the HDFS configuration parameter {}", milliseconds, key);
    return Poco::Timespan(milliseconds * 1000);
}

Poco::Timespan Configuration::getTimeout(const String & key, Int64 default_milliseconds) const
{
    /// A negative value is no timeout, as in libhdfs3.
    Int64 milliseconds = getInt(key, default_milliseconds);
    return Poco::Timespan(std::max<Int64>(milliseconds, 0) * 1000);
}

/// A positive value that fits into `T`.
template <typename T = size_t>
static T getPositive(const Configuration & config, const String & key, Int64 default_value)
{
    Int64 value = config.getInt(key, default_value);
    if (value <= 0 || static_cast<UInt64>(value) > std::numeric_limits<T>::max())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The HDFS configuration parameter {} must be positive and at most {}, got {}",
            key, std::numeric_limits<T>::max(), value);
    return static_cast<T>(value);
}

ClientSettings::ClientSettings(const Configuration & config_, DatanodeHostFilter datanode_host_filter_)
    : config(config_)
    , datanode_host_filter(std::move(datanode_host_filter_))
{
    const String authentication = config.getString("hadoop.security.authentication", "simple");
    if (Poco::icompare(authentication, "kerberos") == 0)
        use_kerberos = true;
    else if (Poco::icompare(authentication, "simple") != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported value '{}' of hadoop.security.authentication, expected 'simple' or 'kerberos'", authentication);
    kerberos_ticket_cache_path = config.getString("hadoop.security.kerberos.ticket.cache.path", "");
    /// Set but empty is an error, as for `KRB5CCNAME`: else the environment or `krb5.conf` would choose another cache.
    if (use_kerberos && kerberos_ticket_cache_path.empty() && config.has("hadoop.security.kerberos.ticket.cache.path"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "hadoop.security.kerberos.ticket.cache.path is set but empty");
    fallback_to_simple_auth_allowed = config.getBool("ipc.client.fallback-to-simple-auth-allowed", false);
    namenode_kerberos_principal = config.getString("dfs.namenode.kerberos.principal", "");
    datanode_kerberos_principal = config.getString("dfs.datanode.kerberos.principal", "");

    rpc_connect_timeout = config.getTimeout("rpc.client.connect.timeout", 600 * 1000);
    /// `rpc.client.timeout` limits the wait for a response. Zero is no timeout.
    const auto read_timeout = config.getTimeout("rpc.client.read.timeout", 3600 * 1000);
    const auto call_timeout = config.getTimeout("rpc.client.timeout", 3600 * 1000);
    rpc_read_timeout = read_timeout == 0 || call_timeout == 0 ? std::max(read_timeout, call_timeout) : std::min(read_timeout, call_timeout);
    rpc_write_timeout = config.getTimeout("rpc.client.write.timeout", 3600 * 1000);
    rpc_connect_attempts = getPositive(config, "rpc.client.connect.retry", 10);
    rpc_tcp_nodelay = config.getBool("rpc.client.connect.tcpnodelay", true);
    /// The key is misspelled in libhdfs3, and the configurations use this spelling.
    rpc_socket_linger_timeout_seconds = config.getInt("rpc.client.socekt.linger.timeout", config.getInt("rpc.client.socket.linger.timeout", -1));
    rpc_max_idle = config.getMilliseconds("rpc.client.max.idle", 10 * 1000);
    Int64 failover_attempts = config.getInt("dfs.client.failover.max.attempts", 15);
    if (failover_attempts < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "dfs.client.failover.max.attempts must not be negative, got {}", failover_attempts);
    failover_max_attempts = static_cast<size_t>(failover_attempts);

    input_connect_timeout = config.getTimeout("input.connect.timeout", 600 * 1000);
    input_read_timeout = config.getTimeout("input.read.timeout", 3600 * 1000);
    input_write_timeout = config.getTimeout("input.write.timeout", 3600 * 1000);
    read_block_info_attempts = getPositive(config, "input.read.getblockinfo.retry", 3);
    read_max_attempts = getPositive(config, "input.read.max.retry", 60);
    not_retry_another_node = config.getBool("input.notretry-another-node", false);
    prefetch_size = getPositive(config, "dfs.prefetchsize", 10);
    use_datanode_hostname = config.getBool("dfs.client.use.datanode.hostname", false);
    short_circuit_read = config.getBool("dfs.client.read.shortcircuit", true);
    domain_socket_path = config.getString("dfs.domain.socket.path", "");
    use_legacy_local_block_reader = config.getBool("dfs.client.use.legacy.blockreader.local", false);

    default_replication = getPositive<UInt32>(config, "dfs.default.replica", 3);
    default_block_size = getPositive(config, "dfs.default.blocksize", 64 * 1024 * 1024);
    chunk_size = getPositive<UInt32>(config, "output.default.chunksize", 512);
    if (chunk_size % 512 != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "output.default.chunksize must be a multiple of 512, got {}", chunk_size);
    if (default_block_size % chunk_size != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "dfs.default.blocksize ({}) must be a multiple of output.default.chunksize ({})", default_block_size, chunk_size);
    packet_size = getPositive<UInt32>(config, "output.default.packetsize", 64 * 1024);
    write_attempts = getPositive(config, "output.default.write.retry", 10);
    replace_datanode_on_failure = config.getBool("output.replace-datanode-on-failure", true);
    output_connect_timeout = config.getTimeout("output.connect.timeout", 600 * 1000);
    output_read_timeout = config.getTimeout("output.read.timeout", 3600 * 1000);
    output_write_timeout = config.getTimeout("output.write.timeout", 3600 * 1000);
    output_close_timeout = config.getTimeout("output.close.timeout", 3600 * 1000);
    /// The key is misspelled in libhdfs3, and the configurations use this spelling.
    heartbeat_interval = config.getMilliseconds("output.heeartbeat.interval", config.getInt("output.heartbeat.interval", 10 * 1000));

    /// The other keys of libhdfs3 tune its internal caches, thread pools and logging, which this client does not have,
    /// so they are accepted and ignored: `dfs.client.socketcache.*`, `dfs.client.read.shortcircuit.streams.cache.size`,
    /// `input.localread.*`, `output.packetpool.size`, `rpc.client.ping.interval`,
    /// `dfs.client.read.striped.thread-pool.size`, `dfs.client.slow.*`, `dfs.client.read.write.metric.enable`,
    /// `dfs.client.log.severity`.
}

void ClientSettings::checkDatanodeAddress(const String & host, UInt32 port) const
{
    const RemoteHostFilter * filter = datanode_host_filter.filter;
    if (!filter)
        return;

    if (const auto & disk_endpoint = datanode_host_filter.disk_endpoint)
    {
        /// The question that was asked when the disk was created. It is asked every time, and not once,
        /// because the list can be changed while the disk is in use.
        Poco::URI endpoint_uri;
        endpoint_uri.setScheme("hdfs");
        endpoint_uri.setHost(disk_endpoint->first);
        endpoint_uri.setPort(disk_endpoint->second);
        if (!filter->checkURL(endpoint_uri, /* throw_on_error= */ false))
            return;
    }

    try
    {
        filter->checkHostAndPort(host, std::to_string(port));
    }
    catch (Exception & e)
    {
        e.addMessage("The address of an HDFS datanode, which the namenode returned");
        throw;
    }
}

/// The same as `DFSUtilClient.getNameNodeIds` and `DFSUtilClient.getAddressesForNameserviceId` in Hadoop.
VectorWithMemoryTracking<String> ClientSettings::getNameNodesOfNameService(const String & name) const
{
    VectorWithMemoryTracking<String> result;
    const String namenodes = config.getString("dfs.ha.namenodes." + name, "");
    if (namenodes.empty())
        return result;

    VectorWithMemoryTracking<String> ids;
    boost::split(ids, namenodes, [](char c) { return c == ','; });
    for (auto & id : ids)
    {
        boost::trim(id);
        if (id.empty())
            continue;
        const String key = fmt::format("dfs.namenode.rpc-address.{}.{}", name, id);
        String address = config.getString(key, "");
        boost::trim(address);
        if (address.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The HDFS nameservice {} has the namenode {} without the address in {}", name, id, key);
        result.push_back(std::move(address));
    }
    return result;
}

}

}
