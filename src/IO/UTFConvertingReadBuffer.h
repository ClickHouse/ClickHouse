#pragma once
#include <memory>
#include <IO/BufferWithOwnMemory.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadBufferWrapperBase.h>

namespace DB
{

/// ReadBuffer wrapper that detects UTF-16/UTF-32 BOM (Byte Order Mark) and converts non-UTF-8 encodings to UTF-8.
/// Supports:
/// - UTF-8 (including UTF-8 BOM): passed through unchanged in zero-copy fashion
/// - UTF-16 LE/BE: converted to UTF-8 on the fly
/// - UTF-32 LE/BE: converted to UTF-8 on the fly
/// Invalid sequences are replaced with U+FFFD ().
class UTFConvertingReadBuffer : public ReadBuffer, public ReadBufferWrapperBase
{
public:
    enum class Encoding
    {
        UTF8, /// No UTF-16/UTF-32 BOM detected (passthrough mode)
        UTF16_LE, /// UTF-16 Little Endian
        UTF16_BE, /// UTF-16 Big Endian
        UTF32_LE, /// UTF-32 Little Endian
        UTF32_BE /// UTF-32 Big Endian
    };

    explicit UTFConvertingReadBuffer(std::unique_ptr<ReadBuffer> impl_, bool replace_invalid_sequences_ = true);
    explicit UTFConvertingReadBuffer(ReadBuffer & impl_, bool replace_invalid_sequences_ = true);
    ~UTFConvertingReadBuffer() override;

    [[nodiscard]] const ReadBuffer & getWrappedReadBuffer() const override { return *impl; }

    /// Returns the wrapped buffer with its position matching the data consumed from this buffer.
    /// In the UTF-8 passthrough mode this buffer shares the working buffer of the wrapped one without copying,
    /// so the position of the wrapped buffer is only advanced lazily; this advances it to the current position.
    /// Used to measure the number of source bytes read, e.g. for `input_format_max_bytes_to_read_for_schema_inference`.
    [[nodiscard]] const ReadBuffer & getWrappedReadBufferWithSyncedPosition() const;

    [[nodiscard]] Encoding getEncoding() const { return encoding; }

    bool poll(size_t timeout_microseconds) override;

private:
    bool nextImpl() override;

    /// Detect BOM and determine encoding
    void detectBOM();

    /// Read a single UTF-16 code unit (2 bytes) with proper endianness
    bool readUTF16CodeUnit(uint16_t & code_unit);

    /// Read a single UTF-32 code point (4 bytes) with proper endianness
    bool readUTF32CodePoint(uint32_t & code_point);

    /// Encode a Unicode code point to UTF-8 (1-4 bytes)
    /// Returns the number of bytes written
    size_t encodeUTF8(uint32_t code_point, char * output) const;

    /// Convert from UTF-16 to UTF-8
    /// Returns true if any bytes were written
    bool convertFromUTF16();

    /// Convert from UTF-32 to UTF-8
    /// Returns true if any bytes were written
    bool convertFromUTF32();

    /// Declared before `impl`, so that `impl` can be initialized from it.
    std::unique_ptr<ReadBuffer> owned_impl;
    ReadBuffer * impl;
    bool replace_invalid_sequences = true;
    bool bom_detected = false;
    Encoding encoding = Encoding::UTF8;

    /// Fixed size array for holding bytes that were read during BOM detection
    char pending_bytes[4] = {};
    size_t pending_bytes_count = 0;

    /// Memory buffer used only for UTF-16/32 conversion
    Memory<> memory;

    /// High surrogate from UTF-16 waiting for low surrogate
    uint16_t pending_high_surrogate = 0;

    /// Track if we've reached EOF on the underlying buffer
    bool eof_reached = false;
};

}
