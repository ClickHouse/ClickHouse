#pragma once

#include <base/types.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Poco/Timespan.h>


namespace DB
{
class RemoteHostFilter;
}

namespace DB::HDFS
{

/// Key-value configuration of the client. The keys are the ones of libhdfs3, which was used before,
/// with dots, for example `rpc.client.connect.timeout`. They are read from the XML file in the format
/// of `hdfs-site.xml` from `hdfs.libhdfs3_conf` in the server configuration, and then from the `hdfs` and
/// `hdfs_<user>` sections of the server configuration, which override the file.
class Configuration
{
public:
    void loadXML(const String & path);
    void set(const String & key, const String & value) { values[key] = value; }

    [[nodiscard]] String getString(const String & key, const String & default_value) const;
    [[nodiscard]] Int64 getInt(const String & key, Int64 default_value) const;
    [[nodiscard]] bool getBool(const String & key, bool default_value) const;
    /// A timeout in milliseconds.
    [[nodiscard]] Poco::Timespan getMilliseconds(const String & key, Int64 default_milliseconds) const;
    /// Zero is no timeout.
    [[nodiscard]] Poco::Timespan getTimeout(const String & key, Int64 default_milliseconds) const;

private:
    MapWithMemoryTracking<String, String> values;
};

/// The settings of the client, parsed from the configuration once.
/// The defaults are the ones of libhdfs3.
struct ClientSettings
{
    /// `remote_host_filter_` can be null if there is no configuration of the server, for example, in the tools.
    /// `namenode_host_` and `namenode_port_` are the host and the port of the URI of the client (the port is 0
    /// for a nameservice), which is what `remote_url_allow_hosts` is asked about when a table or a disk is created.
    ClientSettings(
        const Configuration & config, const RemoteHostFilter * remote_host_filter_, const String & namenode_host_, UInt16 namenode_port_);

    /// The addresses of the datanodes come from the namenode, and the client connects to them, so they are held to
    /// `remote_url_allow_hosts` whenever the namenode is: if the list allows the namenode, it has to allow the datanode
    /// as well, or `UNACCEPTABLE_URL` is thrown. If the list does not allow the namenode, the client is of a disk
    /// that the server uses nevertheless (a disk of the server configuration, or a disk from before the list excluded it,
    /// see `RemoteHostFilterCheck`), and the list is not applied to its datanodes either, so that its tables can be read.
    void checkDatanodeAddress(const String & host, UInt32 port) const;

    /// `hadoop.security.authentication`: `simple` or `kerberos`.
    bool use_kerberos = false;
    String kerberos_ticket_cache_path;
    /// `ipc.client.fallback-to-simple-auth-allowed`: with Kerberos, whether a server without security is accepted.
    bool fallback_to_simple_auth_allowed = false;
    /// `dfs.namenode.kerberos.principal` and `dfs.datanode.kerberos.principal`: the expected principals of the servers,
    /// `_HOST` is replaced with the canonical name of the host. Required with Kerberos.
    String namenode_kerberos_principal;
    String datanode_kerberos_principal;

    /// Hadoop IPC to the namenodes and the datanodes.
    Poco::Timespan rpc_connect_timeout;
    Poco::Timespan rpc_read_timeout;
    Poco::Timespan rpc_write_timeout;
    size_t rpc_connect_attempts = 10;
    bool rpc_tcp_nodelay = true;
    Int64 rpc_socket_linger_timeout_seconds = -1;
    /// An idle connection is closed after this time.
    Poco::Timespan rpc_max_idle;
    size_t failover_max_attempts = 15;

    /// Reading.
    Poco::Timespan input_connect_timeout;
    Poco::Timespan input_read_timeout;
    Poco::Timespan input_write_timeout;
    size_t read_block_info_attempts = 3;
    size_t read_max_attempts = 60;
    bool not_retry_another_node = false;
    /// The number of blocks to request the locations of at once.
    size_t prefetch_size = 10;
    bool use_datanode_hostname = false;
    bool short_circuit_read = true;
    String domain_socket_path;
    bool use_legacy_local_block_reader = false;

    /// Writing.
    UInt32 default_replication = 3;
    UInt64 default_block_size = 64 * 1024 * 1024;
    UInt32 chunk_size = 512;
    UInt32 packet_size = 64 * 1024;
    size_t write_attempts = 10;
    bool replace_datanode_on_failure = true;
    Poco::Timespan output_connect_timeout;
    Poco::Timespan output_read_timeout;
    Poco::Timespan output_write_timeout;
    Poco::Timespan output_close_timeout;
    /// An idle pipeline gets a heartbeat after this time.
    Poco::Timespan heartbeat_interval;

    /// The `hdfs.libhdfs3_conf` file can define namenode HA: `dfs.ha.namenodes.<nameservice>`
    /// is the list of the namenodes of a nameservice, and `dfs.namenode.rpc-address.<nameservice>.<namenode>`
    /// is the address of each. Returns the addresses as `host:port`, or an empty list if `name` is not a nameservice.
    [[nodiscard]] VectorWithMemoryTracking<String> getNameNodesOfNameService(const String & name) const;

    const Configuration config;
    const RemoteHostFilter * const remote_host_filter;
    const String namenode_host;
    const UInt16 namenode_port;
};

}
