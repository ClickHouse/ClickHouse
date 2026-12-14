#include <Formats/DelimitedTextFieldIndex.h>

#include <base/defines.h>
#include <base/sanitizer_defs.h>
#include <base/simd.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>


namespace DB
{

namespace
{

/// A block of 64 bytes of text that answers which of its bytes are equal to a character, as a bit mask:
/// the bit `i` is for the byte `i`.
#if defined(__aarch64__) && defined(__ARM_NEON)

struct TextBlock
{
    SimdUInt8x16 parts[4];

    explicit TextBlock(const char * p)
        : parts{simdLoad16(p), simdLoad16(p + 16), simdLoad16(p + 32), simdLoad16(p + 48)}
    {
    }

    static ALWAYS_INLINE SimdUInt8x16 broadcast(char c)
    {
        return SimdUInt8x16{} + static_cast<UInt8>(c);
    }

    /// The masks are all-ones or all-zeros bytes. Leave one distinct bit in every byte of a half of the vector
    /// and add the bytes up pairwise three times: every half becomes one byte.
    static ALWAYS_INLINE UInt64 toBitMask(SimdUInt8x16 m0, SimdUInt8x16 m1, SimdUInt8x16 m2, SimdUInt8x16 m3)
    {
        const SimdUInt8x16 bits = {0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80, 0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80};
        SimdUInt8x16 sum0 = simdPairwiseAdd(m0 & bits, m1 & bits);
        SimdUInt8x16 sum1 = simdPairwiseAdd(m2 & bits, m3 & bits);
        sum0 = simdPairwiseAdd(sum0, sum1);
        sum0 = simdPairwiseAdd(sum0, sum0);
        return simdLow64(sum0);
    }

    [[nodiscard]] ALWAYS_INLINE UInt64 equal(char c) const
    {
        const SimdUInt8x16 pattern = broadcast(c);
        return toBitMask(
            simdEqual(parts[0], pattern), simdEqual(parts[1], pattern), simdEqual(parts[2], pattern), simdEqual(parts[3], pattern));
    }
};

#elif __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__

struct TextBlock
{
    using Bytes = UInt8 __attribute__((vector_size(64)));
    using Bits = bool __attribute__((ext_vector_type(64)));

    Bytes bytes;

    explicit TextBlock(const char * p)
    {
        memcpy(&bytes, p, sizeof(bytes));
    }

    /// The vectors are not compared with `==`: it is an error of the AltiVec dialect of some targets.
    /// The pattern is not made by a conversion of the character to a vector: it is a warning for `char8_t`.
    [[nodiscard]] ALWAYS_INLINE UInt64 equal(char c) const
    {
        Bytes pattern;
        memset(&pattern, c, sizeof(pattern));
        return ~__builtin_bit_cast(UInt64, __builtin_convertvector(bytes ^ pattern, Bits));
    }
};

#else

struct TextBlock
{
    const char * data;

    explicit TextBlock(const char * p)
        : data(p)
    {
    }

    [[nodiscard]] UInt64 equal(char c) const
    {
        UInt64 res = 0;
        for (size_t i = 0; i < 64; ++i)
            res |= static_cast<UInt64>(data[i] == c) << i;
        return res;
    }
};

#endif

/// The bit `i` of the result is the XOR of the bits from 0 to `i` of `x`.
ALWAYS_INLINE UInt64 prefixXor(UInt64 x)
{
    x ^= x << 1;
    x ^= x << 2;
    x ^= x << 4;
    x ^= x << 8;
    x ^= x << 16;
    x ^= x << 32;
    return x;
}

/// Wraps around for zero, and the result is zero.
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 clearLowestBit(UInt64 x)
{
    return x & (x - 1);
}

/// The bits of the lower positions than `bit`.
ALWAYS_INLINE UInt64 bitsBelow(int bit)
{
    return (1ULL << bit) - 1;
}

struct BlockMasks
{
    /// The delimiters of fields and rows.
    UInt64 structural = 0;
    /// The delimiters of rows, a subset of `structural`.
    UInt64 newlines = 0;
    /// The characters whose fields get a flag.
    UInt64 special = 0;
    /// The characters after which the text is not what the index can describe.
    UInt64 anomalies = 0;
};

/** TSV: tabs and line feeds are the delimiters, unless escaped with a backslash.
  * A backslash escapes the next character, whatever it is, so the characters preceded by a run of backslashes
  * of odd length are escaped. They are found for the whole block at once by the method of simdjson:
  * adding the mask of the starts of the runs to the mask of backslashes carries a bit through every run,
  * and the parity of the position where the carry stops, relative to the parity of the start, tells the length.
  */
struct ScannerTSV
{
    static constexpr size_t max_extra_fields = 0;

    explicit ScannerTSV(bool escaped_) : escaped(escaped_) {}

    const bool escaped;
    /// Whether the first character of the block is escaped by the last one of the previous block.
    UInt64 prev_escaped = 0;

    ALWAYS_INLINE BlockMasks scan(const char * p)
    {
        const TextBlock block(p);
        BlockMasks res;
        res.newlines = block.equal('\n');
        res.structural = block.equal('\t') | res.newlines;

        if (escaped)
        {
            UInt64 backslashes = block.equal('\\');
            if (backslashes | prev_escaped) [[unlikely]]
            {
                res.special = backslashes;

                backslashes &= ~prev_escaped;
                const UInt64 follows_escape = (backslashes << 1) | prev_escaped;
                const UInt64 even_bits = 0x5555555555555555ULL;
                const UInt64 odd_sequence_starts = backslashes & ~even_bits & ~follows_escape;
                UInt64 sequences_starting_on_even_bits = 0;
                prev_escaped = __builtin_add_overflow(odd_sequence_starts, backslashes, &sequences_starting_on_even_bits);
                const UInt64 invert_mask = sequences_starting_on_even_bits << 1;
                const UInt64 escaped_characters = (even_bits ^ invert_mask) & follows_escape;

                res.structural &= ~escaped_characters;
                res.newlines &= ~escaped_characters;
            }
        }

        return res;
    }

    static ALWAYS_INLINE bool finishRow(const char *, UInt32 *, size_t, size_t, UInt32)
    {
        return true;
    }

    /// A line feed ends a row whatever follows it.
    static constexpr bool row_end_depends_on_next_character = false;
};

/** CSV: the delimiters and line feeds outside of quotes are the delimiters.
  * A quote at the start of a field opens a quoted value, the next quote closes it, and the quote written as two
  * inside a quoted value closes it and opens it again at once. So the characters inside quotes are those
  * preceded by an odd number of quotes - if every quote is where the format expects it:
  * an opening quote is the first character of a field, and a closing quote is the last one.
  * Otherwise the reader of the field decides what a quote means (it is an ordinary character in the middle
  * of an unquoted value, and it can follow whitespace that is skipped before a value), and it is an anomaly here.
  * So is a carriage return outside of quotes that is not a part of `\r\n`, and `\n\r` as the end of a row.
  */
struct ScannerCSV
{
    static constexpr size_t max_extra_fields = 1;

    explicit ScannerCSV(char delimiter_) : delimiter(delimiter_) {}

    const char delimiter;
    /// All ones if the block starts inside quotes.
    UInt64 in_quote = 0;
    /// What the last character of the previous block was. A batch starts at the start of a row.
    UInt64 prev_structural_or_closer = 1;
    UInt64 prev_closer = 0;
    UInt64 prev_carriage_return = 0;
    UInt64 prev_newline = 0;

    ALWAYS_INLINE BlockMasks scan(const char * p)
    {
        const TextBlock block(p);
        const UInt64 quotes = block.equal('"');
        const UInt64 delimiters = block.equal(delimiter);
        UInt64 newlines = block.equal('\n');
        UInt64 carriage_returns = block.equal('\r');

        /// An opening quote is inside, a closing one is not.
        const UInt64 inside = in_quote ^ prefixXor(quotes);
        in_quote = static_cast<UInt64>(static_cast<Int64>(inside) >> 63);

        const UInt64 openers = quotes & inside;
        const UInt64 closers = quotes & ~inside;
        newlines &= ~inside;
        carriage_returns &= ~inside;

        BlockMasks res;
        res.structural = (delimiters & ~inside) | newlines;
        res.newlines = newlines;

        const UInt64 structural_or_closer = res.structural | closers;
        const UInt64 after_structural_or_closer = (structural_or_closer << 1) | prev_structural_or_closer;
        const UInt64 after_closer = (closers << 1) | prev_closer;
        const UInt64 after_carriage_return = (carriage_returns << 1) | prev_carriage_return;
        const UInt64 after_newline = (newlines << 1) | prev_newline;

        prev_structural_or_closer = structural_or_closer >> 63;
        prev_closer = closers >> 63;
        prev_carriage_return = carriage_returns >> 63;
        prev_newline = newlines >> 63;

        /// A closing quote followed by an opening one is the quote written as two.
        res.special = after_closer & openers;

        res.anomalies = (openers & ~after_structural_or_closer)
            | (after_closer & ~(res.structural | openers | carriage_returns))
            | (after_carriage_return & ~newlines)
            | (after_newline & carriage_returns);

        return res;
    }

    /// The `\r` of `\r\n` is not a part of the last field. If the row has a delimiter after the last field,
    /// there must be nothing between it and the end of the row.
    static ALWAYS_INLINE bool finishRow(const char * begin, UInt32 * ends, size_t last_field, size_t extra_fields, UInt32 row_start)
    {
        UInt32 end = ends[last_field];
        if (end > row_start && begin[end - 1] == '\r')
        {
            --end;
            ends[last_field] = end;
        }

        return extra_fields == 0 || end == ends[last_field - 1] + 1;
    }

    /// `\n\r` is the end of a row too, and it is an anomaly here (see above). It is found when the `\r` is scanned,
    /// so a row whose line feed is the last scanned character is valid only if the next character is not `\r`.
    static constexpr bool row_end_depends_on_next_character = true;
};

}


void DelimitedTextFieldIndex::prepare(size_t max_fields)
{
    /// A block adds up to `BLOCK_SIZE` positions after the limit is checked,
    /// and the positions are written eight at a time.
    const size_t capacity = max_fields + 2 * BLOCK_SIZE;
    if (field_ends.size() < capacity)
    {
        field_ends.resize(capacity);
        row_end_fields.resize(capacity);
        field_flags.resize_fill(capacity);
        row_starts.resize(capacity + 1);
    }
}

template <typename Scanner>
size_t DelimitedTextFieldIndex::build(Scanner & scanner, const char * begin, const char * end, size_t fields_per_row, size_t max_rows)
{
    for (UInt32 field : flagged_fields)
        field_flags[field] = 0;
    flagged_fields.clear();

    rows = 0;
    stride = fields_per_row;
    has_flags = false;

    /// The offsets are 32-bit.
    static constexpr size_t max_bytes = std::numeric_limits<UInt32>::max() - BLOCK_SIZE;
    if (static_cast<size_t>(end - begin) > max_bytes)
        end = begin + max_bytes;

    const size_t max_fields = max_rows * (fields_per_row + Scanner::max_extra_fields);
    prepare(max_fields);

    UInt32 * ends = field_ends.data();
    UInt32 * row_ends = row_end_fields.data();
    UInt8 * flags = field_flags.data();
    size_t num_fields = 0;
    size_t num_row_ends = 0;
    /// The rows must end before this offset.
    UInt32 anomaly_offset = std::numeric_limits<UInt32>::max();

    const char * pos = begin;
    for (; pos + BLOCK_SIZE <= end && num_fields < max_fields; pos += BLOCK_SIZE)
    {
        const BlockMasks masks = scanner.scan(pos);
        const UInt32 offset = static_cast<UInt32>(pos - begin);

        if (masks.special) [[unlikely]]
        {
            for (UInt64 special = masks.special; special; special = clearLowestBit(special))
            {
                const size_t field = num_fields + std::popcount(masks.structural & bitsBelow(std::countr_zero(special)));
                if (!flags[field])
                {
                    flags[field] = 1;
                    flagged_fields.push_back(static_cast<UInt32>(field));
                }
            }
        }

        /// Write eight positions at a time, without an exit that depends on the data in the usual case.
        /// The values written for the absent bits are garbage after the last position.
        const size_t count = std::popcount(masks.structural);
        UInt64 structural = masks.structural;
        for (size_t i = 0; i < 8; ++i)
        {
            ends[num_fields + i] = offset + std::countr_zero(structural);
            structural = clearLowestBit(structural);
        }
        if (count > 8) [[unlikely]]
        {
            for (size_t i = 8; i < 16; ++i)
            {
                ends[num_fields + i] = offset + std::countr_zero(structural);
                structural = clearLowestBit(structural);
            }
            for (size_t i = 16; i < count; ++i)
            {
                ends[num_fields + i] = offset + std::countr_zero(structural);
                structural = clearLowestBit(structural);
            }
        }

        for (UInt64 newlines = masks.newlines; newlines; newlines = clearLowestBit(newlines))
            row_ends[num_row_ends++] = static_cast<UInt32>(num_fields + std::popcount(masks.structural & bitsBelow(std::countr_zero(newlines))));

        num_fields += count;

        if (masks.anomalies) [[unlikely]]
        {
            /// The mask has the character after the offending one.
            const UInt32 anomaly = offset + std::countr_zero(masks.anomalies);
            anomaly_offset = anomaly ? anomaly - 1 : 0;
            pos += BLOCK_SIZE;
            break;
        }
    }

    /// The offset of the first character that was not scanned.
    const UInt32 scanned_end = static_cast<UInt32>(pos - begin);

    /// The first row decides if the rows of the batch have a delimiter after the last field.
    size_t extra_fields = 0;
    if (Scanner::max_extra_fields && num_row_ends && row_ends[0] == fields_per_row)
        extra_fields = 1;
    stride = fields_per_row + extra_fields;

    /// A row is valid if its line feed ends the last of its fields: then the delimiters before it,
    /// after the line feed of the previous row, are not line feeds, and there is the right number of them.
    UInt32 * starts = row_starts.data();
    starts[0] = 0;
    size_t num_rows = 0;
    for (; num_rows < num_row_ends && num_rows < max_rows; ++num_rows)
    {
        const size_t last_field = (num_rows + 1) * stride - 1;
        if (row_ends[num_rows] != last_field)
            break;

        const UInt32 newline = ends[last_field];
        if (newline >= anomaly_offset)
            break;

        if (Scanner::row_end_depends_on_next_character && newline + 1 == scanned_end
            && (begin + scanned_end == end || begin[scanned_end] == '\r'))
            break;

        if (!Scanner::finishRow(begin, ends, last_field, extra_fields, starts[num_rows]))
            break;

        starts[num_rows + 1] = newline + 1;
    }

    rows = num_rows;
    has_flags = !flagged_fields.empty() && flagged_fields[0] < rows * stride;
    return rows;
}

size_t DelimitedTextFieldIndex::buildTSV(const char * begin, const char * end, size_t fields_per_row, size_t max_rows, bool escaped)
{
    ScannerTSV scanner(escaped);
    return build(scanner, begin, end, fields_per_row, max_rows);
}

size_t DelimitedTextFieldIndex::buildCSV(const char * begin, const char * end, size_t fields_per_row, size_t max_rows, char delimiter)
{
    ScannerCSV scanner(delimiter);
    return build(scanner, begin, end, fields_per_row, max_rows);
}

}
