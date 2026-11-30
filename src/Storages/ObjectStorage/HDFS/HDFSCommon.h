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

String getNameNodeUrl(const String & hdfs_url);
String getNameNodeCluster(const String & hdfs_url);

/// Check that url satisfy structure 'hdfs://<host_name>:<port>/<path>'
/// and throw exception if it doesn't;
void checkHDFSURL(const String & url);

}
#endif
