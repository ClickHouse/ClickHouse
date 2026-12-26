#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>


namespace DB::XML
{

/// The source of the bytes of a document.
class IInput
{
public:
    virtual ~IInput() = default;

    /// Reads up to `size` bytes and returns the number of the bytes read. It returns zero only at the end of the input.
    virtual size_t read(char * to, size_t size) = 0;
};

/// A document that is in memory as a whole.
class MemoryInput final : public IInput
{
public:
    explicit MemoryInput(std::string_view data_) : data(data_) {}

    size_t read(char * to, size_t size) override;

private:
    std::string_view data;
};

/// The code points of the 256 bytes of a single-byte encoding.
using SingleByteEncoding = std::array<char32_t, 256>;

/// The value in `SingleByteEncoding` for a byte that is not a character of the encoding.
inline constexpr char32_t invalid_code_point = 0xFFFFFFFF;

/// Writes the UTF-8 encoding of a code point, which is not checked, and returns the number of the bytes written: at most four.
inline size_t writeUTF8(char32_t code_point, char * to)
{
    if (code_point < 0x80)
    {
        to[0] = static_cast<char>(code_point);
        return 1;
    }
    if (code_point < 0x800)
    {
        to[0] = static_cast<char>(0xC0 | (code_point >> 6));
        to[1] = static_cast<char>(0x80 | (code_point & 0x3F));
        return 2;
    }
    if (code_point < 0x10000)
    {
        to[0] = static_cast<char>(0xE0 | (code_point >> 12));
        to[1] = static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
        to[2] = static_cast<char>(0x80 | (code_point & 0x3F));
        return 3;
    }
    to[0] = static_cast<char>(0xF0 | (code_point >> 18));
    to[1] = static_cast<char>(0x80 | ((code_point >> 12) & 0x3F));
    to[2] = static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
    to[3] = static_cast<char>(0x80 | (code_point & 0x3F));
    return 4;
}

/** Converts the input to UTF-8, which is the only encoding that the parser works with.
  *
  * The decoder does not report errors by itself. What cannot be converted becomes a byte that is not valid in UTF-8,
  * and the parser reports it as an error when it gets to that place, with the right position:
  * - `0xFF` for a byte or a code unit that is not a character of the encoding;
  * - `0xF0`, the first byte of a sequence that never ends, for a surrogate pair of UTF-16 that the end of the input cuts in the middle.
  */
class InputDecoder
{
public:
    explicit InputDecoder(IInput & input_) : input(input_) {}

    /// Tells UTF-16 from the encodings where the ASCII characters are single bytes, by the first bytes of the input,
    /// and skips the byte order mark. Returns whether there was one.
    bool detectEncoding();

    [[nodiscard]] bool isUTF16() const { return encoding == Encoding::UTF16LittleEndian || encoding == Encoding::UTF16BigEndian; }
    [[nodiscard]] bool isBigEndian() const { return encoding == Encoding::UTF16BigEndian; }

    /// The input in UTF-16 has ended with a half of a code unit.
    [[nodiscard]] bool hasIncompleteCodeUnit() const { return has_incomplete_code_unit; }

    /// Switches from UTF-8 to a single-byte encoding. `unread` is the end of what `read` has returned,
    /// which is not parsed yet: it is decoded again.
    void setSingleByteEncoding(const SingleByteEncoding & table, std::string_view unread);

    /// The smallest `size` that `read` accepts.
    static constexpr size_t min_read_size = 16;

    /// Reads the next portion of the document in UTF-8. It returns zero only at the end of the input.
    size_t read(char * to, size_t size);

private:
    enum class Encoding : uint8_t
    {
        UTF8,
        UTF16LittleEndian,
        UTF16BigEndian,
        SingleByte,
    };

    IInput & input;
    Encoding encoding = Encoding::UTF8;
    SingleByteEncoding single_byte_table{};

    /// The bytes to decode before the rest of the input.
    std::string pushed_back;
    size_t pushed_back_pos = 0;

    /// The state of UTF-16 between the portions.
    bool has_pending_byte = false;
    char pending_byte = 0;
    char32_t pending_high_surrogate = 0;
    bool reported_incomplete_character = false;
    bool has_incomplete_code_unit = false;

    size_t readRaw(char * to, size_t size);
    size_t readUTF16(char * to, size_t size);
    size_t readSingleByte(char * to, size_t size);
};

}
