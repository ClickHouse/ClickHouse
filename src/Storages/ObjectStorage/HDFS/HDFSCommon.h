#pragma once

#include "config.h"

#if USE_HDFS
#include <Storages/ObjectStorage/HDFS/Client/Client.h>
#include <base/types.h>

#include <Poco/Util/AbstractConfiguration.h>


namespace DB
{

/// Creates a client of HDFS for the URI `hdfs://[user@]host[:port]/...`. Without the port, `host` is a nameservice
/// of the namenode HA, defined in the file `hdfs.libhdfs3_conf`. The configuration of the client is taken from that file,
/// then from the `hdfs` section of the server configuration, then from the `hdfs_<user>` section, with `_` instead of `.`
/// in the names of the parameters, for example `<rpc_client_connect_timeout>`.
/// With Kerberos, obtains a ticket with `hadoop_kerberos_keytab` and `hadoop_kerberos_principal`.
HDFS::ClientPtr createHDFSClient(const String & uri_str, const Poco::Util::AbstractConfiguration & config);

struct HDFSKerberosParameters
{
    String keytab;
    String principal;
    String ticket_cache_path;
    bool need_kinit = false;
    /// The configuration sections that set `principal` and `ticket_cache_path`. The cache is the own cache of the
    /// principal only if one section sets both; `kinit` replaces a cache of another principal only then.
    String principal_section;
    String ticket_cache_path_section;
};

/// How a client checks the addresses of the datanodes, which the namenode returns, with `remote_url_allow_hosts`.
/// See `HDFS::DatanodeHostFilter`.
enum class HDFSDatanodeCheck : uint8_t
{
    /// A table, a table function, a database: every datanode is checked.
    Always,
    /// A disk that was created with SQL: the datanodes are checked while the list allows the endpoint of the disk.
    WhileEndpointIsAllowed,
    /// A disk of the server configuration, whose endpoint is not checked with the list: the datanodes are not checked either.
    Never,
};

/// The parameters of a client of HDFS, as `createHDFSClient` reads them from the configuration.
/// Reading them does not connect anywhere, does not run `kinit` and does not read the cache of the Kerberos tickets,
/// so a disk can read them when it is created, while its configuration is available, and create the client at the first use.
struct HDFSClientParameters
{
    String host;
    UInt16 port = 0;
    /// The host and the port of the URI as it was given, where the namenode `default` is not replaced:
    /// `remote_url_allow_hosts` is asked about them when a table or a disk with this URI is created.
    String uri_host;
    UInt16 uri_port = 0;
    HDFSDatanodeCheck datanode_check = HDFSDatanodeCheck::Always;
    /// The user of the URI, or of `dfs.default.uri`.
    String user;
    HDFS::Configuration configuration;
    HDFSKerberosParameters kerberos;
};

HDFSClientParameters loadHDFSClientParameters(
    const String & uri_str, const Poco::Util::AbstractConfiguration & config, HDFSDatanodeCheck datanode_check = HDFSDatanodeCheck::Always);

/// Runs `kinit` if it is needed, and creates the client. The client connects to the namenode at the first request.
HDFS::ClientPtr createHDFSClient(const HDFSClientParameters & parameters);

String getNameNodeUrl(const String & hdfs_url);
String getNameNodeCluster(const String & hdfs_url);

/// Check that url satisfy structure 'hdfs://<host_name>:<port>/<path>'
/// and throw exception if it doesn't;
void checkHDFSURL(const String & url);

}
#endif
