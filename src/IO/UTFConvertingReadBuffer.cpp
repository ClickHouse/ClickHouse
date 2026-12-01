#include <IO/ParallelReadBuffer.h>
#include <IO/PeekableReadBuffer.h>
#include <IO/UTFConvertingReadBuffer.h>
#include <Common/Exception.h>
#include <bit>

#include "config.h"

#if USE_SIMDUTF
#    include <simdutf.h>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace
{
/// BOM (Byte Order Mark) signatures
constexpr uint8_t UTF8_BOM[] = {0xEF, 0xBB, 0xBF};
constexpr uint8_t UTF16_LE_BOM[] = {0xFF, 0xFE};
constexpr uint8_t UTF16_BE_BOM[] = {0xFE, 0xFF};
constexpr uint8_t UTF32_LE_BOM[] = {0xFF, 0xFE, 0x00, 0x00};
constexpr uint8_t UTF32_BE_BOM[] = {0x00, 0x00, 0xFE, 0xFF};

/// Unicode replacement character for invalid sequences
constexpr uint32_t REPLACEMENT_CHARACTER = 0xFFFD;

/// UTF-16 surrogate ranges
constexpr uint32_t HIGH_SURROGATE_START = 0xD800;
constexpr uint32_t HIGH_SURROGATE_END = 0xDBFF;
constexpr uint32_t LOW_SURROGATE_START = 0xDC00;
constexpr uint32_t LOW_SURROGATE_END = 0xDFFF;

/// Maximum valid Unicode code point
constexpr uint32_t MAX_UNICODE = 0x10FFFF;

bool isHighSurrogate(uint16_t code_unit)
{
    return code_unit >= HIGH_SURROGATE_START && code_unit <= HIGH_SURROGATE_END;
}

bool isLowSurrogate(uint16_t code_unit)
{
    return code_unit >= LOW_SURROGATE_START && code_unit <= LOW_SURROGATE_END;
}

/// Combine UTF-16 surrogate pair into a code point
uint32_t combineSurrogates(uint16_t high, uint16_t low)
{
    return 0x10000 + ((static_cast<uint32_t>(high) & 0x3FF) << 10) + (static_cast<uint32_t>(low) & 0x3FF);
}

bool isBOMPrefix(const uint8_t * prefix, size_t len)
{
    if (len == 0)
    {
        return true;
    }
    if (len == 1)
    {
        return prefix[0] == 0xEF || prefix[0] == 0xFF || prefix[0] == 0xFE || prefix[0] == 0x00;
    }
    if (len == 2)
    {
        if (prefix[0] == 0xEF)
        {
            return prefix[1] == 0xBB;
        }
        if (prefix[0] == 0xFF)
        {
            return prefix[1] == 0xFE;
        }
        if (prefix[0] == 0xFE)
        {
            return prefix[1] == 0xFF;
        }
        if (prefix[0] == 0x00)
        {
            return prefix[1] == 0x00;
        }
        return false;
    }
    if (len == 3)
    {
        if (prefix[0] == 0xEF && prefix[1] == 0xBB)
        {
            return prefix[2] == 0xBF;
        }
        if (prefix[0] == 0xFF && prefix[1] == 0xFE)
        {
            return prefix[2] == 0x00;
        }
        if (prefix[0] == 0x00 && prefix[1] == 0x00)
        {
            return prefix[2] == 0xFE;
        }
        return false;
    }
    if (len == 4)
    {
        if (prefix[0] == 0xFF && prefix[1] == 0xFE && prefix[2] == 0x00)
        {
            return prefix[3] == 0x00;
        }
        if (prefix[0] == 0x00 && prefix[1] == 0x00 && prefix[2] == 0xFE)
        {
            return prefix[3] == 0xFF;
        }
        return false;
    }
    return false;
}

bool isDefinitiveBOM(const uint8_t * prefix, size_t len)
{
    if (len == 2)
    {
        if (prefix[0] == 0xFE && prefix[1] == 0xFF)
        {
            return true;
        }
    }
    if (len == 3)
    {
        if (prefix[0] == 0xEF && prefix[1] == 0xBB && prefix[2] == 0xBF)
        {
            return true;
        }
    }
    return false;
}
}

UTFConvertingReadBuffer::UTFConvertingReadBuffer(std::unique_ptr<ReadBuffer> impl_, bool replace_invalid_sequences_)
    : ReadBuffer(nullptr, 0)
    , owned_impl(std::move(impl_))
    , impl(owned_impl.get())
    , replace_invalid_sequences(replace_invalid_sequences_)
    , pending_bytes{}
{
}

UTFConvertingReadBuffer::UTFConvertingReadBuffer(ReadBuffer & impl_, bool replace_invalid_sequences_)
    : ReadBuffer(nullptr, 0)
    , impl(&impl_)
    , replace_invalid_sequences(replace_invalid_sequences_)
    , pending_bytes{}
{
}

UTFConvertingReadBuffer::~UTFConvertingReadBuffer() = default;

void UTFConvertingReadBuffer::detectBOM()
{
    uint8_t bom_buffer[4] = {};
    size_t bytes_read = 0;
    bool called_next = false;

    while (bytes_read < 4)
    {
        if (!impl->hasPendingData())
        {
            if (bytes_read > 0 && !isBOMPrefix(bom_buffer, bytes_read))
            {
                break;
            }
            if (isDefinitiveBOM(bom_buffer, bytes_read))
            {
                break;
            }
            if (!impl->next())
            {
                break;
            }
            called_next = true;
        }

        size_t available = impl->available();
        size_t to_copy = std::min(available, 4 - bytes_read);
        memcpy(bom_buffer + bytes_read, impl->position(), to_copy);
        impl->position() += to_copy;
        bytes_read += to_copy;

        if (!isBOMPrefix(bom_buffer, bytes_read))
        {
            break;
        }
        if (isDefinitiveBOM(bom_buffer, bytes_read))
        {
            break;
        }
    }

    /// Check for BOMs (order matters: check UTF-32 before UTF-16)
    if (bytes_read >= 4 && memcmp(bom_buffer, UTF32_LE_BOM, 4) == 0)
    {
        encoding = Encoding::UTF32_LE;
        return;
    }

    if (bytes_read >= 4 && memcmp(bom_buffer, UTF32_BE_BOM, 4) == 0)
    {
        encoding = Encoding::UTF32_BE;
        return;
    }

    if (bytes_read >= 3 && memcmp(bom_buffer, UTF8_BOM, 3) == 0)
    {
        encoding = Encoding::UTF8;
        if (bytes_read > 3)
        {
            if (!called_next)
            {
                impl->position() -= (bytes_read - 3);
            }
            else
            {
                memcpy(pending_bytes, bom_buffer + 3, bytes_read - 3);
                pending_bytes_count = bytes_read - 3;
            }
        }
        return;
    }

    if (bytes_read >= 2 && memcmp(bom_buffer, UTF16_LE_BOM, 2) == 0)
    {
        encoding = Encoding::UTF16_LE;
        if (bytes_read > 2)
        {
            memcpy(pending_bytes, bom_buffer + 2, bytes_read - 2);
            pending_bytes_count = bytes_read - 2;
        }
        return;
    }

    if (bytes_read >= 2 && memcmp(bom_buffer, UTF16_BE_BOM, 2) == 0)
    {
        encoding = Encoding::UTF16_BE;
        if (bytes_read > 2)
        {
            memcpy(pending_bytes, bom_buffer + 2, bytes_read - 2);
            pending_bytes_count = bytes_read - 2;
        }
        return;
    }

    /// No BOM detected, assume UTF-8 and put back all bytes into our pending buffer
    encoding = Encoding::UTF8;
    if (bytes_read > 0)
    {
        if (!called_next)
        {
            impl->position() -= bytes_read;
        }
        else
        {
            memcpy(pending_bytes, bom_buffer, bytes_read);
            pending_bytes_count = bytes_read;
        }
    }
}

bool UTFConvertingReadBuffer::readUTF16CodeUnit(uint16_t & code_unit)
{
    uint8_t bytes[2];
    size_t bytes_got = 0;

    /// Try to get from pending bytes first
    while (bytes_got < 2 && pending_bytes_count > 0)
    {
        bytes[bytes_got++] = static_cast<uint8_t>(pending_bytes[0]);
        memmove(pending_bytes, pending_bytes + 1, pending_bytes_count - 1);
        pending_bytes_count--;
    }

    /// Read remaining bytes from underlying buffer
    while (bytes_got < 2)
    {
        if (!impl->hasPendingData())
        {
            if (!impl->next())
            {
                /// Incomplete sequence at EOF - save what we have for next call
                if (bytes_got > 0)
                {
                    memcpy(pending_bytes, bytes, bytes_got);
                    pending_bytes_count = bytes_got;
                }
                return false;
            }
        }
        bytes[bytes_got++] = static_cast<uint8_t>(*impl->position());
        impl->ignore(1);
    }

    /// Decode based on endianness
    if (encoding == Encoding::UTF16_LE)
    {
        code_unit = static_cast<uint16_t>(static_cast<uint16_t>(bytes[0]) | (static_cast<uint16_t>(bytes[1]) << 8));
    }
    else
    {
        code_unit = static_cast<uint16_t>((static_cast<uint16_t>(bytes[0]) << 8) | static_cast<uint16_t>(bytes[1]));
    }

    return true;
}

bool UTFConvertingReadBuffer::readUTF32CodePoint(uint32_t & code_point)
{
    uint8_t bytes[4];
    size_t bytes_got = 0;

    /// Try to get from pending bytes first
    while (bytes_got < 4 && pending_bytes_count > 0)
    {
        bytes[bytes_got++] = static_cast<uint8_t>(pending_bytes[0]);
        memmove(pending_bytes, pending_bytes + 1, pending_bytes_count - 1);
        pending_bytes_count--;
    }

    /// Read remaining bytes from underlying buffer
    while (bytes_got < 4)
    {
        if (!impl->hasPendingData())
        {
            if (!impl->next())
            {
                /// Incomplete sequence at EOF - save what we have for next call
                if (bytes_got > 0)
                {
                    memcpy(pending_bytes, bytes, bytes_got);
                    pending_bytes_count = bytes_got;
                }
                return false;
            }
        }
        bytes[bytes_got++] = static_cast<uint8_t>(*impl->position());
        impl->ignore(1);
    }

    /// Decode based on endianness
    if (encoding == Encoding::UTF32_LE)
    {
        code_point = static_cast<uint32_t>(bytes[0]) | (static_cast<uint32_t>(bytes[1]) << 8) | (static_cast<uint32_t>(bytes[2]) << 16)
            | (static_cast<uint32_t>(bytes[3]) << 24);
    }
    else
    {
        code_point = (static_cast<uint32_t>(bytes[0]) << 24) | (static_cast<uint32_t>(bytes[1]) << 16)
            | (static_cast<uint32_t>(bytes[2]) << 8) | static_cast<uint32_t>(bytes[3]);
    }

    return true;
}

size_t UTFConvertingReadBuffer::encodeUTF8(uint32_t code_point, char * output) const
{
    /// Validate code point
    if (code_point > MAX_UNICODE || (code_point >= HIGH_SURROGATE_START && code_point <= LOW_SURROGATE_END))
    {
        if (replace_invalid_sequences)
        {
            code_point = REPLACEMENT_CHARACTER;
        }
        else
        {
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid Unicode code point: 0x{:04X}", code_point);
        }
    }

    if (code_point <= 0x7F)
    {
        output[0] = static_cast<char>(code_point);
        return 1;
    }
    else if (code_point <= 0x7FF)
    {
        output[0] = static_cast<char>(0xC0 | (code_point >> 6));
        output[1] = static_cast<char>(0x80 | (code_point & 0x3F));
        return 2;
    }
    else if (code_point <= 0xFFFF)
    {
        output[0] = static_cast<char>(0xE0 | (code_point >> 12));
        output[1] = static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
        output[2] = static_cast<char>(0x80 | (code_point & 0x3F));
        return 3;
    }
    else
    {
        output[0] = static_cast<char>(0xF0 | (code_point >> 18));
        output[1] = static_cast<char>(0x80 | ((code_point >> 12) & 0x3F));
        output[2] = static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
        output[3] = static_cast<char>(0x80 | (code_point & 0x3F));
        return 4;
    }
}

bool UTFConvertingReadBuffer::convertFromUTF16()
{
    if (memory.size() == 0)
    {
        memory.resize(DBMS_DEFAULT_BUFFER_SIZE);
    }

    char * output_ptr = memory.data();
    char * output_end = memory.data() + memory.size();

    /// Set only when the underlying buffer is exhausted; the loop also stops when the output buffer is full,
    /// or when some output is already produced and the next code unit is not available without a blocking read.
    bool at_eof = false;

    /// Once some output is produced, return it instead of waiting for more input: in streaming inserts
    /// (`input_format_connection_handling`) the parser must see the rows already received.
    auto can_read_without_blocking = [&](size_t bytes)
    {
        return output_ptr == memory.data() || pending_bytes_count + impl->available() >= bytes;
    };

    while (output_ptr + 6 <= output_end)
    {
        /// Handle pending high surrogate first
        if (pending_high_surrogate != 0)
        {
            if (!can_read_without_blocking(2))
            {
                break;
            }

            uint16_t low_surrogate = 0;
            if (!readUTF16CodeUnit(low_surrogate))
            {
                at_eof = true;
                break;
            }

            if (isLowSurrogate(low_surrogate))
            {
                uint32_t code_point = combineSurrogates(pending_high_surrogate, low_surrogate);
                output_ptr += encodeUTF8(code_point, output_ptr);
                pending_high_surrogate = 0;
            }
            else
            {
                if (replace_invalid_sequences)
                {
                    output_ptr += encodeUTF8(REPLACEMENT_CHARACTER, output_ptr);
                    if (isHighSurrogate(low_surrogate))
                    {
                        pending_high_surrogate = low_surrogate;
                    }
                    else if (isLowSurrogate(low_surrogate))
                    {
                        output_ptr += encodeUTF8(REPLACEMENT_CHARACTER, output_ptr);
                        pending_high_surrogate = 0;
                    }
                    else
                    {
                        output_ptr += encodeUTF8(low_surrogate, output_ptr);
                        pending_high_surrogate = 0;
                    }
                }
                else
                {
                    throw Exception(
                        ErrorCodes::INCORRECT_DATA,
                        "Invalid UTF-16 surrogate pair: high 0x{:04X}, low 0x{:04X}",
                        pending_high_surrogate,
                        low_surrogate);
                }
            }
            continue;
        }

        if (!impl->hasPendingData() && pending_bytes_count < 2)
        {
            if (output_ptr != memory.data())
            {
                break;
            }

            if (!impl->next())
            {
                at_eof = true;
                break;
            }
        }

        if (pending_bytes_count >= 2 || (pending_bytes_count > 0 && impl->hasPendingData()))
        {
            uint16_t code_unit = 0;
            if (readUTF16CodeUnit(code_unit))
            {
                if (isHighSurrogate(code_unit))
                {
                    pending_high_surrogate = code_unit;
                    continue;
                }
                else if (isLowSurrogate(code_unit))
                {
                    if (replace_invalid_sequences)
                    {
                        output_ptr += encodeUTF8(REPLACEMENT_CHARACTER, output_ptr);
                    }
                    else
                    {
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Orphaned UTF-16 low surrogate: 0x{:04X}", code_unit);
                    }
                    continue;
                }
                else
                {
                    output_ptr += encodeUTF8(code_unit, output_ptr);
                    continue;
                }
            }
        }

        size_t raw_available = impl->available();
        if (raw_available < 2)
        {
            if (raw_available == 1)
            {
                pending_bytes[0] = *impl->position();
                pending_bytes_count = 1;
                impl->ignore(1);
            }
            continue;
        }

        size_t num_units = raw_available / 2;
        size_t max_units_for_capacity = (output_end - output_ptr) / 3;
        num_units = std::min(num_units, max_units_for_capacity);

        if (num_units == 0)
        {
            break;
        }

#if USE_SIMDUTF
        /// Check 2-byte alignment of impl->position()
        if (reinterpret_cast<uintptr_t>(impl->position()) % alignof(char16_t) == 0)
        {
            const char16_t * u16_ptr = reinterpret_cast<const char16_t *>(impl->position());

            char16_t last_unit = u16_ptr[num_units - 1];
            if (encoding == Encoding::UTF16_BE)
            {
                last_unit = std::byteswap(static_cast<uint16_t>(last_unit));
            }

            if (isHighSurrogate(static_cast<uint16_t>(last_unit)))
            {
                if (num_units == 1)
                {
                    pending_high_surrogate = static_cast<uint16_t>(last_unit);
                    impl->ignore(2);
                    continue;
                }
                --num_units;
            }

            size_t written = 0;
            if (encoding == Encoding::UTF16_LE)
            {
                if (replace_invalid_sequences)
                {
                    written = simdutf::convert_utf16le_to_utf8_with_replacement(u16_ptr, num_units, output_ptr);
                }
                else
                {
                    auto res = simdutf::convert_utf16le_to_utf8_with_errors(u16_ptr, num_units, output_ptr);
                    if (res.error != simdutf::SUCCESS)
                    {
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid UTF-16LE sequence at offset {}", res.count);
                    }
                    written = res.count;
                }
            }
            else
            {
                if (replace_invalid_sequences)
                {
                    written = simdutf::convert_utf16be_to_utf8_with_replacement(u16_ptr, num_units, output_ptr);
                }
                else
                {
                    auto res = simdutf::convert_utf16be_to_utf8_with_errors(u16_ptr, num_units, output_ptr);
                    if (res.error != simdutf::SUCCESS)
                    {
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid UTF-16BE sequence at offset {}", res.count);
                    }
                    written = res.count;
                }
            }

            output_ptr += written;
            impl->ignore(num_units * 2);
        }
        else
#endif
        {
            /// Fallback for unaligned source buffer (or a build without `simdutf`): one code unit at a time.
            uint16_t code_unit = 0;
            if (!readUTF16CodeUnit(code_unit))
            {
                at_eof = true;
                break;
            }

            if (isHighSurrogate(code_unit))
            {
                pending_high_surrogate = code_unit;
            }
            else if (isLowSurrogate(code_unit))
            {
                if (replace_invalid_sequences)
                {
                    output_ptr += encodeUTF8(REPLACEMENT_CHARACTER, output_ptr);
                }
                else
                {
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Orphaned UTF-16 low surrogate: 0x{:04X}", code_unit);
                }
            }
            else
            {
                output_ptr += encodeUTF8(code_unit, output_ptr);
            }
        }

        if (!impl->hasPendingData() && impl->available() == 1)
        {
            pending_bytes[0] = *impl->position();
            pending_bytes_count = 1;
            impl->ignore(1);
        }
    }

    /// Handle incomplete sequences at EOF
    if (at_eof && output_ptr + 4 <= output_end)
    {
        if (pending_high_surrogate != 0)
        {
            if (replace_invalid_sequences)
            {
                output_ptr += encodeUTF8(REPLACEMENT_CHARACTER, output_ptr);
            }
            else
            {
                throw Exception(ErrorCodes::INCORRECT_DATA, "Orphaned UTF-16 high surrogate at EOF: 0x{:04X}", pending_high_surrogate);
            }
            pending_high_surrogate = 0;
        }

        if (pending_bytes_count > 0)
        {
            if (replace_invalid_sequences)
            {
                output_ptr += encodeUTF8(REPLACEMENT_CHARACTER, output_ptr);
            }
            else
            {
                throw Exception(ErrorCodes::INCORRECT_DATA, "Truncated UTF-16 code unit at EOF");
            }
            pending_bytes_count = 0;
        }
    }

    size_t total_written = output_ptr - memory.data();
    if (total_written > 0)
    {
        working_buffer = Buffer(memory.data(), memory.data() + total_written);
        pos = working_buffer.begin();
        return true;
    }

    return false;
}

bool UTFConvertingReadBuffer::convertFromUTF32()
{
    if (memory.size() == 0)
    {
        memory.resize(DBMS_DEFAULT_BUFFER_SIZE);
    }

    char * output_ptr = memory.data();
    char * output_end = memory.data() + memory.size();

    /// See `convertFromUTF16`.
    bool at_eof = false;

    while (output_ptr + 4 <= output_end)
    {
        /// Once some output is produced, return it instead of waiting for more input.
        if (output_ptr != memory.data() && pending_bytes_count + impl->available() < 4)
        {
            break;
        }

        uint32_t code_point = 0;
        if (!readUTF32CodePoint(code_point))
        {
            at_eof = true;
            break;
        }

        output_ptr += encodeUTF8(code_point, output_ptr);
    }

    if (at_eof && output_ptr + 4 <= output_end && pending_bytes_count > 0)
    {
        if (replace_invalid_sequences)
        {
            output_ptr += encodeUTF8(REPLACEMENT_CHARACTER, output_ptr);
        }
        else
        {
            throw Exception(ErrorCodes::INCORRECT_DATA, "Truncated UTF-32 code point at EOF");
        }
        pending_bytes_count = 0;
    }

    size_t total_written = output_ptr - memory.data();
    if (total_written > 0)
    {
        working_buffer = Buffer(memory.data(), memory.data() + total_written);
        pos = working_buffer.begin();
        return true;
    }

    return false;
}

bool UTFConvertingReadBuffer::nextImpl()
{
    if (eof_reached)
    {
        return false;
    }

    if (!bom_detected)
    {
        detectBOM();
        bom_detected = true;
    }

    if (encoding == Encoding::UTF8)
    {
        if (pending_bytes_count > 0)
        {
            working_buffer = Buffer(pending_bytes, pending_bytes + pending_bytes_count);
            pos = working_buffer.begin();
            nextimpl_working_buffer_offset = 0;
            pending_bytes_count = 0;
            return true;
        }

        if (!working_buffer.empty() && working_buffer.begin() != pending_bytes)
        {
            impl->position() = pos;
        }

        if (impl->hasPendingData() || impl->next())
        {
            working_buffer = impl->buffer();
            pos = impl->position();
            nextimpl_working_buffer_offset = impl->offset();
            return true;
        }

        eof_reached = true;
        return false;
    }

    if (encoding == Encoding::UTF16_LE || encoding == Encoding::UTF16_BE)
    {
        if (convertFromUTF16())
        {
            return true;
        }

        eof_reached = true;
        return false;
    }

    if (encoding == Encoding::UTF32_LE || encoding == Encoding::UTF32_BE)
    {
        if (convertFromUTF32())
        {
            return true;
        }

        eof_reached = true;
        return false;
    }

    eof_reached = true;
    return false;
}

const ReadBuffer & UTFConvertingReadBuffer::getWrappedReadBufferWithSyncedPosition() const
{
    if (encoding == Encoding::UTF8 && !working_buffer.empty() && working_buffer.begin() == impl->buffer().begin()
        && pos >= impl->buffer().begin() && pos <= impl->buffer().end())
    {
        impl->position() = pos;
    }
    return *impl;
}

bool UTFConvertingReadBuffer::poll(size_t timeout_microseconds)
{
    if (hasPendingData())
    {
        return true;
    }

    if (!impl)
    {
        return false;
    }

    if (encoding == Encoding::UTF8)
    {
        if (pending_bytes_count > 0)
        {
            return true;
        }

        if (!working_buffer.empty() && working_buffer.begin() != pending_bytes)
        {
            impl->position() = const_cast<char *>(pos);
        }

        return impl->poll(timeout_microseconds);
    }

    /// The number of raw bytes that must be buffered to produce at least one UTF-8 character
    /// without another (possibly blocking) read from the underlying buffer.
    auto min_bytes_needed = [&]() -> size_t
    {
        if (encoding == Encoding::UTF32_LE || encoding == Encoding::UTF32_BE)
            return 4;

        /// A pending high surrogate is completed (or replaced) by the next code unit.
        if (pending_high_surrogate != 0)
            return 2;

        /// Peek at the next code unit: a high surrogate needs the following code unit as well.
        uint8_t bytes[2];
        size_t bytes_got = 0;
        for (size_t i = 0; i < pending_bytes_count && bytes_got < 2; ++i)
            bytes[bytes_got++] = static_cast<uint8_t>(pending_bytes[i]);
        for (const char * it = impl->position(); it < impl->buffer().end() && bytes_got < 2; ++it)
            bytes[bytes_got++] = static_cast<uint8_t>(*it);
        if (bytes_got < 2)
            return 2;

        uint16_t code_unit = encoding == Encoding::UTF16_LE
            ? static_cast<uint16_t>(bytes[0] | (bytes[1] << 8))
            : static_cast<uint16_t>((bytes[0] << 8) | bytes[1]);
        return isHighSurrogate(code_unit) ? 4 : 2;
    };

    if (pending_bytes_count + impl->available() >= min_bytes_needed())
    {
        return true;
    }

    if (!impl->poll(timeout_microseconds))
    {
        return false;
    }

    return pending_bytes_count + impl->available() >= min_bytes_needed() || impl->eof();
}

}
