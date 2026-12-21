#pragma once

#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadSettings.h>
#include <atomic>

namespace DB
{

class ReadWriteBufferFromHTTP;

/// Presents a sequence of HTTP range requests as one seekable file. The derived
/// class selects the URL and configures the request each time the file is opened.
class ReadBufferFromHTTPFileBase : public ReadBufferFromFileBase
{
public:
    ~ReadBufferFromHTTPFileBase() override;

    off_t seek(off_t off, int whence) final;
    [[nodiscard]] off_t getPosition() final;
    void setReadUntilPosition(size_t position) override;
    void setReadUntilEnd() override;
    [[nodiscard]] bool supportsRightBoundedReads() const final { return true; }
    [[nodiscard]] bool supportsExternalBufferMode() const final { return use_external_buffer; }
    [[nodiscard]] size_t getFileOffsetOfBufferEnd() const final { return end_offset.load(std::memory_order_relaxed); }

protected:
    ReadBufferFromHTTPFileBase(
        std::optional<size_t> file_size_, const ReadSettings & settings_, bool use_external_buffer_, std::optional<size_t> read_until_position_);

    [[nodiscard]] bool nextImpl() override;
    void restartAt(size_t position);

    /// Call `startReading` with a lazily initialized HTTP buffer. The first read
    /// happens here so a mirror can be selected using the actual requested range.
    [[nodiscard]] virtual bool openAndReadFirstBlock() = 0;
    [[nodiscard]] bool startReading(std::unique_ptr<ReadWriteBufferFromHTTP> reader, bool require_exact_range = false);

    const ReadSettings read_settings;
    const bool use_external_buffer;
    std::optional<size_t> read_until_position;
    std::unique_ptr<ReadWriteBufferFromHTTP> impl;

private:
    [[nodiscard]] bool readNext(ReadWriteBufferFromHTTP & reader);

    /// `CachedOnDiskReadBufferFromFile` can inspect the offset concurrently with a seek.
    std::atomic<size_t> end_offset = 0;
};

}
