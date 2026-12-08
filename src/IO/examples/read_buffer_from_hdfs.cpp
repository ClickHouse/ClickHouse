#include <IO/ReadSettings.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/copyData.h>
#include <Storages/ObjectStorage/HDFS/HDFSCommon.h>
#include <Storages/ObjectStorage/HDFS/ReadBufferFromHDFS.h>
#include <base/types.h>
#include <Common/Config/ConfigProcessor.h>

#include <Poco/Util/MapConfiguration.h>
#include <Examples/clickhouse_examples.h>

using namespace DB;

int mainEntryExampleReadBufferFromHdfs(int, char **)
{
    String hdfs_uri = "hdfs://cluster_name";
    String hdfs_file_path = "/path/to/hdfs/file";
    Poco::AutoPtr<Poco::Util::MapConfiguration> config(new Poco::Util::MapConfiguration());
    config->setString("hdfs.libhdfs3_conf", "/path/to/hdfs-site.xml");
    ReadSettings read_settings;
    ReadBufferFromHDFS read_buffer(createHDFSClient(hdfs_uri, *config), hdfs_uri, hdfs_file_path, read_settings, 2097152UL, false);

    String download_path = "./download";
    WriteBufferFromFile write_buffer(download_path);
    copyData(read_buffer, write_buffer);
    return 0;
}
