#include <Common/XML/InputDecoder.h>

#include <algorithm>
#include <cstring>


namespace DB::XML
{

namespace
{

/// See the comment of `InputDecoder`.
constexpr char invalid_byte = '\xFF';
constexpr char incomplete_character_byte = '\xF0';

constexpr size_t raw_portion_size = 4096;

}

size_t MemoryInput::read(char * to, size_t size)
{
    size_t count = std::min(size, data.size());
    if (count)
        memcpy(to, data.data(), count);
    data.remove_prefix(count);
    return count;
}

bool InputDecoder::detectEncoding()
{
    /// Three bytes are enough: the longest byte order mark is the one of UTF-8.
    char head[3];
    size_t size = 0;
    while (size < sizeof(head))
    {
        size_t count = input.read(head + size, sizeof(head) - size);
        if (!count)
            break;
        size += count;
    }

    size_t skip = 0;
    if (size >= 2)
    {
        auto first = static_cast<uint8_t>(head[0]);
        auto second = static_cast<uint8_t>(head[1]);

        if (first == 0xFE && second == 0xFF)
        {
            encoding = Encoding::UTF16BigEndian;
            skip = 2;
        }
        else if (first == 0xFF && second == 0xFE)
        {
            encoding = Encoding::UTF16LittleEndian;
            skip = 2;
        }
        else if (first == 0xEF && second == 0xBB && size == 3 && static_cast<uint8_t>(head[2]) == 0xBF)
        {
            skip = 3;
        }
        else if (first == 0)
        {
            /// A document starts with an ASCII character, and a zero byte is not a character,
            /// so this is the high byte of the first code unit.
            encoding = Encoding::UTF16BigEndian;
        }
        else if (second == 0)
        {
            encoding = Encoding::UTF16LittleEndian;
        }
    }

    pushed_back.assign(head + skip, size - skip);
    pushed_back_pos = 0;
    return skip != 0;
}

void InputDecoder::setSingleByteEncoding(const SingleByteEncoding & table, std::string_view unread)
{
    /// In UTF-8 the bytes are passed as they are, so what is pushed back is always read first, and nothing of it is left by now.
    pushed_back.assign(unread);
    pushed_back_pos = 0;
    single_byte_table = table;
    encoding = Encoding::SingleByte;
}

size_t InputDecoder::read(char * to, size_t size)
{
    switch (encoding)
    {
        case Encoding::UTF8:
            return readRaw(to, size);
        case Encoding::UTF16LittleEndian:
        case Encoding::UTF16BigEndian:
            return readUTF16(to, size);
        case Encoding::SingleByte:
            return readSingleByte(to, size);
    }
}

size_t InputDecoder::readRaw(char * to, size_t size)
{
    if (pushed_back_pos < pushed_back.size())
    {
        size_t count = std::min(size, pushed_back.size() - pushed_back_pos);
        memcpy(to, pushed_back.data() + pushed_back_pos, count);
        pushed_back_pos += count;
        return count;
    }
    return input.read(to, size);
}

size_t InputDecoder::readUTF16(char * to, size_t size)
{
    char raw[raw_portion_size];
    /// A code unit of two bytes becomes at most four bytes: three of a character and one that marks an error before it.
    size_t max_raw_size = std::min(sizeof(raw), size / 2) & ~static_cast<size_t>(1);

    while (true)
    {
        size_t raw_size = 0;
        if (has_pending_byte)
        {
            raw[0] = pending_byte;
            raw_size = 1;
            has_pending_byte = false;
        }

        size_t count = readRaw(raw + raw_size, max_raw_size - raw_size);
        if (!count)
        {
            /// The input ends with a half of a surrogate pair.
            if (pending_high_surrogate && !reported_incomplete_character)
            {
                reported_incomplete_character = true;
                *to = incomplete_character_byte;
                return 1;
            }
            /// Or with a half of a code unit, which is not a part of any character: it is dropped,
            /// and the parser reports it when it gets to the end.
            has_incomplete_code_unit = raw_size != 0;
            return 0;
        }
        raw_size += count;

        char * out = to;
        size_t i = 0;
        for (; i + 1 < raw_size; i += 2)
        {
            auto first = static_cast<uint8_t>(raw[i]);
            auto second = static_cast<uint8_t>(raw[i + 1]);
            char32_t unit = encoding == Encoding::UTF16BigEndian
                ? (static_cast<char32_t>(first) << 8) | second
                : (static_cast<char32_t>(second) << 8) | first;

            bool is_low_surrogate = unit >= 0xDC00 && unit <= 0xDFFF;
            if (pending_high_surrogate)
            {
                char32_t high = pending_high_surrogate;
                pending_high_surrogate = 0;
                if (is_low_surrogate)
                {
                    out += writeUTF8(0x10000 + ((high - 0xD800) << 10) + (unit - 0xDC00), out);
                    continue;
                }
                *out = invalid_byte;
                ++out;
            }

            if (unit >= 0xD800 && unit <= 0xDBFF)
            {
                pending_high_surrogate = unit;
            }
            else if (is_low_surrogate)
            {
                *out = invalid_byte;
                ++out;
            }
            else
                out += writeUTF8(unit, out);
        }

        if (i < raw_size)
        {
            pending_byte = raw[i];
            has_pending_byte = true;
        }

        if (out != to)
            return out - to;
    }
}

size_t InputDecoder::readSingleByte(char * to, size_t size)
{
    char raw[raw_portion_size];
    /// A byte becomes at most four bytes.
    size_t count = readRaw(raw, std::min(sizeof(raw), size / 4));

    char * out = to;
    for (size_t i = 0; i < count; ++i)
    {
        char32_t code_point = single_byte_table[static_cast<uint8_t>(raw[i])];
        if (code_point < 0x80)
        {
            *out = static_cast<char>(code_point);
            ++out;
        }
        else if (code_point > 0x10FFFF || (code_point >= 0xD800 && code_point <= 0xDFFF))
        {
            *out = invalid_byte;
            ++out;
        }
        else
            out += writeUTF8(code_point, out);
    }
    return out - to;
}

}
