#pragma once

#include "config.h"

#if USE_SSH

#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadSettings.h>
#include <Storages/ObjectStorage/SFTP/SFTPClient.h>


namespace DB
{

/** Reads a file from an SFTP server.
  *
  * Every read of the SFTP protocol names its offset, so a seek costs nothing,
  * and the buffer can also be read at arbitrary offsets by several threads at once (`readBigAt`),
  * which is what the readers of the columnar formats do.
  */
class ReadBufferFromSFTP : public ReadBufferFromFileBase
{
public:
    /// `path` is the path as the server sees it, and `file_name` is what the buffer is called in messages.
    ReadBufferFromSFTP(
        SFTPClientPtr client_,
        const String & path_,
        const String & file_name_,
        const ReadSettings & read_settings_,
        bool use_external_buffer_,
        std::optional<size_t> file_size_);

    bool nextImpl() override;

    off_t seek(off_t offset_, int whence) override;

    off_t getPosition() override;

    size_t getFileOffsetOfBufferEnd() const override { return offset; }

    String getFileName() const override { return file_name; }

    void setReadUntilPosition(size_t position) override;
    void setReadUntilEnd() override;

    bool supportsRightBoundedReads() const override { return true; }

    std::optional<size_t> tryGetFileSize() override;

    size_t readBigAt(char * to, size_t n, size_t range_begin, const std::function<bool(size_t)> & progress_callback) const override;

    bool supportsReadAt() override { return true; }

    /// `nextImpl` fills the buffer given by `set` only when built for it.
    bool supportsExternalBufferMode() const override { return use_external_buffer; }

    void setIOSchedulingSettings(const IOSchedulingSettings & io_scheduling) override { read_settings.io_scheduling = io_scheduling; }

private:
    const std::unique_ptr<SFTPFile> file;
    const String file_name;
    ReadSettings read_settings;
    const bool use_external_buffer;

    /// The offset in the file of the end of the working buffer.
    off_t offset = 0;
    std::optional<size_t> read_until_position;
};

}

#endif
