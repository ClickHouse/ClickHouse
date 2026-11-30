#pragma once

#include "config.h"

#if USE_HDFS
#include <IO/WriteBuffer.h>
#include <IO/WriteSettings.h>
#include <IO/WriteBufferFromFileBase.h>
#include <Common/BlobStorageLogWriter.h>
#include <Storages/ObjectStorage/HDFS/Client/Client.h>
#include <string>
#include <memory>


namespace DB
{
/** Accepts HDFS path to file and opens it.
 * Closes file by himself (thus "owns" a file descriptor).
 */
class WriteBufferFromHDFS final : public WriteBufferFromFileBase
{

public:
    /// Creates or replaces the file, or appends to it if `append`.
    WriteBufferFromHDFS(
        HDFS::ClientPtr client_,
        const String & hdfs_uri_,
        const String & hdfs_file_path_,
        int replication_,
        const WriteSettings & write_settings_ = {},
        size_t buf_size_ = DBMS_DEFAULT_BUFFER_SIZE,
        bool append = false,
        BlobStorageLogWriterPtr blob_log_ = {});

    ~WriteBufferFromHDFS() override;

    void nextImpl() override;

    void sync() override;

    std::string getFileName() const override { return filename; }

private:
    void finalizeImpl() override;
    void cancelImpl() noexcept override;

    struct WriteBufferFromHDFSImpl;
    std::unique_ptr<WriteBufferFromHDFSImpl> impl;
    const std::string hdfs_uri;
    const std::string filename;
    BlobStorageLogWriterPtr blob_log;
    size_t total_bytes_written = 0;
    UInt64 total_time_microseconds = 0;
};

}
#endif
