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
};

/// The parameters of a client of HDFS, as `createHDFSClient` reads them from the configuration.
/// Reading them does not connect anywhere, does not run `kinit` and does not read the cache of the Kerberos tickets,
/// so a disk can read them when it is created, while its configuration is available, and create the client at the first use.
struct HDFSClientParameters
{
    String host;
    UInt16 port = 0;
    /// The user of the URI, or of `dfs.default.uri`.
    String user;
    HDFS::Configuration configuration;
    HDFSKerberosParameters kerberos;
};

HDFSClientParameters loadHDFSClientParameters(const String & uri_str, const Poco::Util::AbstractConfiguration & config);

/// Runs `kinit` if it is needed, and creates the client. The client connects to the namenode at the first request.
HDFS::ClientPtr createHDFSClient(const HDFSClientParameters & parameters);

String getNameNodeUrl(const String & hdfs_url);
String getNameNodeCluster(const String & hdfs_url);

/// Check that url satisfy structure 'hdfs://<host_name>:<port>/<path>'
/// and throw exception if it doesn't;
void checkHDFSURL(const String & url);

}
#endif
