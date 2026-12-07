#pragma once

#include "config.h"

#if USE_SSH

#include <IO/ReadBufferFromFileBase.h>
#include <Common/IThrottler.h>
#include <Disks/DiskObjectStorage/ObjectStorages/SFTP/SFTPSession.h>

namespace DB
{

/// Reads a file from an SFTP server. The file is opened on the first read.
class ReadBufferFromSFTP : public ReadBufferFromFileBase
{
public:
    ReadBufferFromSFTP(
        SFTPSessionPoolPtr session_pool_,
        const String & path_,
        size_t buf_size,
        bool use_external_buffer_,
        std::optional<size_t> file_size_,
        ThrottlerPtr throttler_);

    ~ReadBufferFromSFTP() override;

    bool nextImpl() override;

    off_t seek(off_t offset, int whence) override;

    off_t getPosition() override;

    size_t getFileOffsetOfBufferEnd() const override { return file_offset_of_buffer_end; }

    String getFileName() const override { return path; }

    /// Asks the server if the size was not passed to the constructor.
    std::optional<size_t> tryGetFileSize() override;

    bool supportsExternalBufferMode() const override { return use_external_buffer; }

private:
    void openIfNeeded();

    SFTPSessionPoolPtr session_pool;
    String path;
    bool use_external_buffer;
    /// `ReadSettings::remote_throttler`: the limits of the network bandwidth of the query, the user and the server.
    ThrottlerPtr throttler;

    std::unique_ptr<SFTPFile> file;
    size_t file_offset_of_buffer_end = 0;
    /// The offset of `file`, which differs from `file_offset_of_buffer_end` after a seek outside of the buffer.
    size_t file_offset = 0;
};

}

#endif
