#include <algorithm>

#include <Common/SipHash.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/Serializations/SerializationString.h>

#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Field.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/SerializationNumber.h>
#include <DataTypes/Serializations/SerializationStringSize.h>
#include <Formats/FormatSettings.h>
#include <Formats/ParseError.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <IO/WriteHelpers.h>
#include <base/unit.h>
#include <Common/StringValueFilter.h>
#include <Common/assert_cast.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int INCORRECT_DATA;
    extern const int TOO_LARGE_STRING_SIZE;
}

/// Guards a size stream against requesting an unbounded String data allocation.
static constexpr UInt64 MAX_TOTAL_STRING_SIZE = 1ULL << 48;

void SerializationString::checkStringSize(UInt64 size, const FormatSettings & settings)
{
    if (settings.binary.max_binary_string_size && size > settings.binary.max_binary_string_size)
        throw Exception(
            ErrorCodes::TOO_LARGE_STRING_SIZE,
            "Too large string size: {}. The maximum is: {}. To increase the maximum, use setting "
            "format_binary_max_string_size",
            size,
            settings.binary.max_binary_string_size);

    if (size > SerializationString::MAX_STRING_SIZE)
        throw Exception(
            ErrorCodes::TOO_LARGE_STRING_SIZE,
            "Too large string size: {}. The maximum is: {}.",
            size,
            SerializationString::MAX_STRING_SIZE);
}

UInt128 SerializationString::getHash(MergeTreeStringSerializationVersion version_)
{
    SipHash hash;
    hash.update("String");
    hash.update(static_cast<int>(version_));
    return hash.get128();
}

SerializationPtr SerializationString::create(MergeTreeStringSerializationVersion version_)
{
    return ISerialization::pooled(getHash(version_), [=] { return new SerializationString(version_); });
}

bool SerializationString::isStringSizesSubcolumn(const SubstreamPath & path)
{
    return !path.empty() && (path.back().type == Substream::StringSizes || path.back().type == Substream::InlinedStringSizes);
}

void SerializationString::serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const String & s = field.safeGet<String>();
    if (settings.binary.max_binary_string_size && s.size() > settings.binary.max_binary_string_size)
        throw Exception(
            ErrorCodes::TOO_LARGE_STRING_SIZE,
            "Too large string size: {}. The maximum is: {}. To increase the maximum, use setting "
            "format_binary_max_string_size",
            s.size(),
            settings.binary.max_binary_string_size);

    writeVarUInt(s.size(), ostr);
    writeString(s, ostr);
}


void SerializationString::deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings & settings) const
{
    UInt64 size = 0;
    readVarUInt(size, istr);
    checkStringSize(size, settings);

    field = String();
    String & s = field.safeGet<String>();
    if (size <= istr.available())
    {
        s.resize(size);
        istr.readStrict(s.data(), size);
        return;
    }
    readStringGrowing(s, size, istr);
}


namespace
{

ALWAYS_INLINE void serializeStringBinary(std::string_view s, WriteBuffer & ostr, const FormatSettings & settings)
{
    if (settings.binary.max_binary_string_size && s.size() > settings.binary.max_binary_string_size)
        throw Exception(
            ErrorCodes::TOO_LARGE_STRING_SIZE,
            "Too large string size: {}. The maximum is: {}. To increase the maximum, use setting "
            "format_binary_max_string_size",
            s.size(),
            settings.binary.max_binary_string_size);

    writeVarUInt(s.size(), ostr);
    writeString(s, ostr);
}

}

void SerializationString::serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeStringBinary(assert_cast<const ColumnString &>(column).getDataAt(row_num), ostr, settings);
}

void SerializationString::serializeBinaryRange(const IColumn & column, size_t begin, size_t end, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const auto & column_string = assert_cast<const ColumnString &>(column);
    for (size_t row = begin; row < end; ++row)
        serializeStringBinary(column_string.getDataAt(row), ostr, settings);
}

bool SerializationString::hasFastSerializeBinaryRange() const
{
    return true;
}


void SerializationString::deserializeBinary(std::string_view & value, std::string_view & input, const FormatSettings & settings) const
{
    UInt64 size = 0;
    const char * data = readVarUInt(size, input.data(), input.size());
    checkStringSize(size, settings);

    const size_t remaining = input.size() - (data - input.data());
    if (size > remaining)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Cannot read a string of {} bytes, only {} bytes are left", size, remaining);

    value = std::string_view(data, size);
    input.remove_prefix(input.size() - remaining + size);
}

void SerializationString::deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    ColumnString & column_string = assert_cast<ColumnString &>(column);
    ColumnString::Chars & data = column_string.getChars();
    ColumnString::Offsets & offsets = column_string.getOffsets();

    UInt64 size = 0;
    readVarUInt(size, istr);
    checkStringSize(size, settings);

    size_t old_chars_size = data.size();
    size_t offset = old_chars_size + size;
    offsets.push_back(offset);

    try
    {
        data.resize(offset);
        istr.readStrict(reinterpret_cast<char*>(&data[offset - size]), size);
    }
    catch (...)
    {
        offsets.pop_back();
        data.resize_assume_reserved(old_chars_size);
        throw;
    }
}


void SerializationString::serializeBinaryBulk(const IColumn & column, WriteBuffer & ostr, size_t offset, size_t limit) const
{
    const ColumnString & column_string = typeid_cast<const ColumnString &>(column);
    ColumnString::CharsView data = column_string.getChars();
    ColumnString::OffsetsView offsets = column_string.getOffsets();

    size_t size = column_string.size();
    if (!size)
        return;

    size_t end = limit && offset + limit < size
        ? offset + limit
        : size;

    if (offset >= end)
        return;

    /// The offsets are walked with a pointer, and the offset of the previous string is read from the array for every
    /// string instead of being carried over from the previous iteration. `writeVarUInt` and `WriteBuffer::write` can
    /// call `WriteBuffer::next`, so whatever the loop keeps has to survive a call, and x86-64 has six registers
    /// for that. A carried offset does not fit into them: the loop stores it into a stack slot and loads it back
    /// for every string.
    const UInt8 * data_begin = data.data();
    const UInt64 * offsets_pos = offsets.data() + offset;
    const UInt64 * const offsets_end = offsets.data() + end;
    for (; offsets_pos != offsets_end; ++offsets_pos)
    {
        /// For the first string of the column it is the element before the array of the offsets, which is zero.
        const UInt64 prev_string_offset = offsets_pos[-1];
        const UInt64 str_size = *offsets_pos - prev_string_offset;
        writeVarUInt(str_size, ostr);
        ostr.write(reinterpret_cast<const char *>(data_begin + prev_string_offset), str_size);
    }
}

template <size_t copy_size>
static NO_INLINE void deserializeBinaryImpl(ColumnString::Chars & data, ColumnString::Offsets & offsets, ReadBuffer & istr, size_t limit)
try
{
    size_t offset = data.size();
    size_t next_probe = 0;
    /// Avoiding calling resize in a loop improves the performance.
    data.resize(std::max(data.capacity(), static_cast<size_t>(4096)));

    for (size_t i = 0; i < limit; ++i)
    {
        if (istr.eof())
            break;

        if (i >= next_probe && istr.available() >= 17 && data.size() - offset >= 16)
        {
            char * pos = istr.position();
            auto * chars = data.data();
            const auto old_count = offsets.size();

            /// Each iteration reads one length and copies 16 bytes, but advances by at most 16.
            size_t cap = std::min({(istr.available() - 1) / 16, (data.size() - offset) / 16, limit - i, size_t{4096}});
            /// `deserializeBinaryBulk` reserved space for all rows. Make the batch writable before
            /// filling it, then shrink to the actual count before reading the next long string.
            offsets.resize_assume_reserved(old_count + cap);
            auto * ends = offsets.data() + old_count;
            size_t n = 0;
            size_t previous = 16;
            size_t changes = 0;
            size_t before_previous = 16;
            size_t mismatches = 0;

            enum class Mode
            {
                Probe,
                Predict,
                Direct
            };
            auto decode = [&]<Mode mode>(size_t end)
            {
                while (n < end)
                {
                    const auto tag = static_cast<UInt8>(*pos);
                    if (tag >= 16)
                        break;

                    size_t step = tag;
                    if constexpr (mode == Mode::Probe)
                    {
                        mismatches += before_previous != tag;
                        before_previous = previous;
                        changes += previous != tag;
                        previous = tag;
                    }
                    else if constexpr (mode == Mode::Predict)
                    {
                        /// Each jump-table target supplies its own step. Keep LLVM from
                        /// replacing the dispatch with the just-loaded length.
                        switch (tag)
                        {
                            case  0: step =  0; asm volatile("" : "+r"(step) : "i"(0)); break;
                            case  1: step =  1; asm volatile("" : "+r"(step) : "i"(1)); break;
                            case  2: step =  2; asm volatile("" : "+r"(step) : "i"(2)); break;
                            case  3: step =  3; asm volatile("" : "+r"(step) : "i"(3)); break;
                            case  4: step =  4; asm volatile("" : "+r"(step) : "i"(4)); break;
                            case  5: step =  5; asm volatile("" : "+r"(step) : "i"(5)); break;
                            case  6: step =  6; asm volatile("" : "+r"(step) : "i"(6)); break;
                            case  7: step =  7; asm volatile("" : "+r"(step) : "i"(7)); break;
                            case  8: step =  8; asm volatile("" : "+r"(step) : "i"(8)); break;
                            case  9: step =  9; asm volatile("" : "+r"(step) : "i"(9)); break;
                            case 10: step = 10; asm volatile("" : "+r"(step) : "i"(10)); break;
                            case 11: step = 11; asm volatile("" : "+r"(step) : "i"(11)); break;
                            case 12: step = 12; asm volatile("" : "+r"(step) : "i"(12)); break;
                            case 13: step = 13; asm volatile("" : "+r"(step) : "i"(13)); break;
                            case 14: step = 14; asm volatile("" : "+r"(step) : "i"(14)); break;
                            case 15: step = 15; asm volatile("" : "+r"(step) : "i"(15)); break;
                        }
                    }

                    __builtin_memcpy(chars + offset, pos + 1, 16);
                    pos += 1 + step;
                    offset += step;
                    ends[n++] = offset;
                }
            };

            /// Count changes while decoding, without revisiting input. The sentinels add one to
            /// the one-step count and two to the two-step count. Allow one further mismatch for either pattern.
            /// Re-evaluate sooner when predicting: a wrong prediction on irregular data is expensive.
            const size_t probe = std::min<size_t>(cap, 32);
            decode.template operator()<Mode::Probe>(probe);
            if (n == probe && n < cap)
            {
                if (changes <= 2 || mismatches <= 3)
                {
                    cap = std::min<size_t>(cap, 1024);
                    decode.template operator()<Mode::Predict>(cap);
                }
                else
                    decode.template operator()<Mode::Direct>(cap);
            }

            /// Give the ordinary reader a run when the first row is outside the predictor's domain.
            if (n == 0)
                next_probe = i + 128;
            istr.position() = pos;
            offsets.resize_assume_reserved(old_count + n);
            i += n;
            if (n == cap)
            {
                --i;
                continue;
            }
        }

        UInt64 size = 0;
        readVarUInt(size, istr);

        if (size > SerializationString::MAX_STRING_SIZE)
            throw Exception(
                ErrorCodes::TOO_LARGE_STRING_SIZE,
                "Too large string size: {}. The maximum is: {}.",
                size,
                SerializationString::MAX_STRING_SIZE);

        offset += size;
        if (unlikely(offset > data.size()))
            data.resize_exact(roundUpToPowerOfTwoOrZero(std::max(offset, data.size() * 2)));

        if (size)
        {
            /// An optimistic branch in which more efficient copying is possible.
            if (offset + copy_size <= data.capacity() && istr.available() >= size + copy_size)
            {
                const char * src_pos = istr.position();
                const char * src_end = src_pos + size;
                auto * dst_pos = &data[offset - size];

                while (src_pos < src_end)
                {
                    __builtin_memcpy(dst_pos, src_pos, copy_size);

                    src_pos += copy_size;
                    dst_pos += copy_size;
                }

                istr.position() += size;
            }
            else
            {
                istr.readStrict(reinterpret_cast<char*>(&data[offset - size]), size);
            }
        }

        offsets.push_back(offset);
    }

    data.resize_exact(offset);
}
catch (...)
{
    /// We are doing resize_exact() of bigger values than we have, let's make sure that it will be correct (even in case of exceptions)
    data.resize_exact(offsets.back());
    throw;
}

/// Reads one string value of a known size from the buffer and appends it to `data` (updating `offset`)
/// if it matches the filter; a non-matching value is consumed from the buffer but not appended.
/// Returns true if the value matched.
static ALWAYS_INLINE bool readFilteredStringValue(
    ColumnString::Chars & data, size_t & offset, ReadBuffer & istr, size_t size, const StringValueFilter & filter)
{
    /// Note: `istr.available()` instead of `istr.position() + size <= istr.buffer().end()`,
    /// because the buffer may be empty and its pointers null, and offsetting a null pointer is UB.
    if (size <= istr.available())
    {
        /// The value is fully in the buffer: check it in place and copy only if it matches.
        bool matched = filter.match(istr.position(), size);
        if (matched)
        {
            if (unlikely(offset + size > data.size()))
                data.resize_exact(roundUpToPowerOfTwoOrZero(std::max(offset + size, data.size() * 2)));
            memcpy(&data[offset], istr.position(), size);
            offset += size;
        }
        istr.position() += size;
        return matched;
    }

    /// The value crosses the buffer boundary: read it into the column and roll back if it does not match.
    if (unlikely(offset + size > data.size()))
        data.resize_exact(roundUpToPowerOfTwoOrZero(std::max(offset + size, data.size() * 2)));
    istr.readStrict(reinterpret_cast<char *>(&data[offset]), size);

    bool matched = filter.match(reinterpret_cast<const char *>(&data[offset]), size);
    if (matched)
        offset += size;
    return matched;
}

/// Filtered deserialization of the data stream when the value sizes are already known:
/// `offsets[first_row .. offsets.size())` contain the original cumulative offsets of the values,
/// and this function rewrites them to the filtered ones. Values that do not match the filter
/// are replaced with empty strings without copying their data (see `StringValueFilter`).
///
/// When the filter has a substring condition, the values are checked in bulk: each contiguous
/// buffer of concatenated values is scanned for the needle only once, and the found occurrences
/// are mapped to values. This is much faster than a search per value, and together with the
/// skipped copying it is faster than reading all the values.
static NO_INLINE void deserializeBinaryFilteredWithKnownSizes(
    ColumnString::Chars & data,
    ColumnString::Offsets & offsets,
    ReadBuffer & istr,
    size_t first_row,
    const StringValueFilter & filter)
{
    const size_t num_rows = offsets.size();
    size_t offset = data.size();

    size_t values_checked = 0;
    size_t values_replaced = 0;
    size_t bytes_skipped = 0;

    /// The values decided by the bulk scan are accounted separately: they are not checked one by one,
    /// so filtering them pays off even when they are short. Only the found candidates are checked
    /// one by one against the other conditions of the filter, if there are any.
    size_t bulk_values_checked = 0;
    size_t bulk_values_replaced = 0;
    size_t bulk_bytes_skipped = 0;
    size_t bulk_values_checked_individually = 0;

    const bool use_bulk_scan = filter.hasBulkScanCondition();
    const bool has_other_conditions = filter.hasOtherConditions();

    /// The original (unfiltered) cumulative offset of the current stream position.
    /// The invariant `chars.size() == offsets.back()` held before the new offsets were appended.
    size_t original_pos = offset;
    /// Values in the current buffer that contain the bulk-scanned needle.
    std::vector<size_t> matched_values;

    size_t i = first_row;
    try
    {
        while (i < num_rows)
        {
            /// Find the values that fit into the current buffer entirely.
            /// (Note that `eof` refills the buffer when it is exhausted.)
            size_t j = i;
            const char * buffer_begin = nullptr;
            if (use_bulk_scan && !istr.eof())
            {
                buffer_begin = istr.position();
                size_t buffer_original_end = original_pos + (istr.buffer().end() - istr.position());
                j = std::upper_bound(offsets.begin() + i, offsets.begin() + num_rows, buffer_original_end) - offsets.begin();
            }

            if (j == i)
            {
                /// Either there is no substring condition to scan for in bulk, or the current value
                /// crosses the buffer boundary: check this one value directly.
                size_t value_size = offsets[i] - original_pos;

                ++values_checked;

                /// An empty string never matches the filter.
                if (value_size == 0 || !readFilteredStringValue(data, offset, istr, value_size, filter))
                {
                    ++values_replaced;
                    bytes_skipped += value_size;
                }

                original_pos += value_size;
                offsets[i] = offset;
                ++i;
                continue;
            }

            /// Scan the buffer once and map the found occurrences of the needle to values.
            const size_t scan_original_start = original_pos;
            const char * scan_end = buffer_begin + (offsets[j - 1] - scan_original_start);

            matched_values.clear();
            filter.findBulkScanMatches(buffer_begin, scan_original_start, offsets.data(), i, j, matched_values);

            /// Materialize the values: copy the matched ones (checking the remaining conditions
            /// of the filter), replace the rest with empty strings. The values between the matched
            /// ones become empty all at once: their offsets are all equal to the current `offset`.
            const size_t scan_first_row = i;
            const size_t scan_first_offset = offset;
            size_t values_copied = 0;
            for (const size_t matched : matched_values)
            {
                size_t value_original_start = matched == i ? original_pos : offsets[matched - 1];
                std::fill(offsets.begin() + i, offsets.begin() + matched, offset);
                i = matched;

                size_t value_size = offsets[i] - value_original_start;
                const char * value_data = buffer_begin + (value_original_start - scan_original_start);
                original_pos = offsets[i];

                bulk_values_checked_individually += has_other_conditions;
                if (filter.matchOtherConditions(value_data, value_size))
                {
                    if (unlikely(offset + value_size > data.size()))
                        data.resize_exact(roundUpToPowerOfTwoOrZero(std::max(offset + value_size, data.size() * 2)));
                    memcpy(&data[offset], value_data, value_size);
                    offset += value_size;
                    ++values_copied;
                }

                offsets[i] = offset;
                ++i;
            }

            if (i < j)
            {
                original_pos = offsets[j - 1];
                std::fill(offsets.begin() + i, offsets.begin() + j, offset);
                i = j;
            }

            bulk_values_checked += j - scan_first_row;
            bulk_values_replaced += j - scan_first_row - values_copied;
            bulk_bytes_skipped += (original_pos - scan_original_start) - (offset - scan_first_offset);

            istr.position() += scan_end - buffer_begin;
        }
    }
    catch (...)
    {
        /// Drop the rows whose values were not fully read to keep the column consistent.
        offsets.resize(i);
        data.resize_exact(offset);
        throw;
    }

    data.resize_exact(offset);
    filter.updateStats(values_checked, values_replaced, bytes_skipped);
    filter.updateStatsOfBulkScan(bulk_values_checked, bulk_values_replaced, bulk_bytes_skipped, bulk_values_checked_individually);
}

/// Deserialization which checks every value against the filter and reads non-matching values as empty strings.
/// See the comment for `StringValueFilter`: it is only correct because the rows with non-matching values
/// are guaranteed to be filtered out later by PREWHERE.
static NO_INLINE void deserializeBinaryFiltered(
    ColumnString::Chars & data, ColumnString::Offsets & offsets, ReadBuffer & istr, size_t limit, const StringValueFilter & filter)
try
{
    size_t offset = data.size();
    size_t values_checked = 0;
    size_t values_replaced = 0;
    size_t bytes_skipped = 0;

    for (size_t i = 0; i < limit; ++i)
    {
        if (istr.eof())
            break;

        UInt64 size = 0;
        readVarUInt(size, istr);

        if (size > SerializationString::MAX_STRING_SIZE)
            throw Exception(
                ErrorCodes::TOO_LARGE_STRING_SIZE,
                "Too large string size: {}. The maximum is: {}.",
                size,
                SerializationString::MAX_STRING_SIZE);

        ++values_checked;

        /// An empty string never matches the filter.
        if (size == 0 || !readFilteredStringValue(data, offset, istr, size, filter))
        {
            ++values_replaced;
            bytes_skipped += size;
        }

        offsets.push_back(offset);
    }

    data.resize_exact(offset);
    filter.updateStats(values_checked, values_replaced, bytes_skipped);
}
catch (...)
{
    /// We could have resized `data` beyond the last complete value, restore consistency (even in case of exceptions).
    /// `offsets` can be empty if an exception was thrown before the first value was fully read.
    data.resize_exact(offsets.empty() ? 0 : offsets.back());
    throw;
}


void SerializationString::deserializeBinaryBulk(IColumn & column, ReadBuffer & istr, size_t limit, double avg_value_size_hint) const
{
    ColumnString & column_string = typeid_cast<ColumnString &>(column);
    ColumnString::Chars & data = column_string.getChars();
    ColumnString::Offsets & offsets = column_string.getOffsets();

    double avg_chars_size = 0; /// By default, do not reserve (as for empty strings).

    if (avg_value_size_hint > 0.0 && avg_value_size_hint > sizeof(offsets[0]))
    {
        /// Randomly selected.
        constexpr auto avg_value_size_hint_reserve_multiplier = 1.2;
        avg_chars_size = (avg_value_size_hint - sizeof(offsets[0])) * avg_value_size_hint_reserve_multiplier;
    }

    size_t size_to_reserve = data.size() + static_cast<size_t>(std::ceil(static_cast<double>(limit) * avg_chars_size));

    /// Never reserve for too big size.
    if (size_to_reserve < 256 * 1024 * 1024)
    {
        try
        {
            data.reserve(size_to_reserve);
        }
        catch (Exception & e)
        {
            e.addMessage(
                "(avg_value_size_hint = " + toString(avg_value_size_hint)
                + ", avg_chars_size = " + toString(avg_chars_size)
                + ", limit = " + toString(limit) + ")");
            throw;
        }
    }

    offsets.reserve(offsets.size() + limit);

    if (avg_chars_size >= 64)
        deserializeBinaryImpl<64>(data, offsets, istr, limit);
    else if (avg_chars_size >= 48)
        deserializeBinaryImpl<48>(data, offsets, istr, limit);
    else if (avg_chars_size >= 32)
        deserializeBinaryImpl<32>(data, offsets, istr, limit);
    else
        deserializeBinaryImpl<16>(data, offsets, istr, limit);
}

void SerializationString::enumerateStreams(
    EnumerateStreamsSettings & settings, const StreamCallback & callback, const SubstreamData & data) const
{
    switch (version)
    {
        case MergeTreeStringSerializationVersion::SINGLE_STREAM:
            enumerateStreamsWithoutSize(settings, callback, data);
            break;
        case MergeTreeStringSerializationVersion::WITH_SIZE_STREAM:
            enumerateStreamsWithSize(settings, callback, data);
            break;
    }
}

void SerializationString::serializeBinaryBulkWithMultipleStreams(
    const IColumn & column,
    size_t offset,
    size_t limit,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    switch (version)
    {
        case MergeTreeStringSerializationVersion::SINGLE_STREAM:
            ISerialization::serializeBinaryBulkWithMultipleStreams(column, offset, limit, settings, state);
            break;
        case MergeTreeStringSerializationVersion::WITH_SIZE_STREAM:
            serializeBinaryBulkWithSizeStream(column, offset, limit, settings, state);
            break;
    }
}

void SerializationString::deserializeBinaryBulkWithMultipleStreams(
    IColumn & column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsCache * cache) const
{
    switch (version)
    {
        case MergeTreeStringSerializationVersion::SINGLE_STREAM:
            deserializeBinaryBulkWithoutSizeStream(column, limit, settings, state, cache);
            break;
        case MergeTreeStringSerializationVersion::WITH_SIZE_STREAM:
            deserializeBinaryBulkWithSizeStream(column, limit, settings, cache);
            break;
    }
}

void SerializationString::enumerateStreamsWithoutSize(
    EnumerateStreamsSettings & settings,
    const StreamCallback & callback,
    const SubstreamData & data) const
{
    if (settings.enumerate_virtual_streams)
    {
        const auto * type_string = data.type ? &assert_cast<const DataTypeString &>(*data.type) : nullptr;

        auto sizes_serialization = SerializationStringSize::create(version);

        /// Inlined size stream. The column is not computed eagerly; instead a
        /// lazy column creator is attached so that `createFromPath` can derive it
        /// on demand when the `.size` subcolumn is actually requested.
        settings.path.push_back(Substream::InlinedStringSizes);

        auto substream_data = SubstreamData(sizes_serialization)
                                  .withType(type_string ? make_intrusive<DataTypeUInt64>() : nullptr)
                                  .withColumn(nullptr)
                                  .withSerializationInfo(data.serialization_info);

        if (data.column)
        {
            substream_data.withLazyColumnCreator([parent_col = data.column]() -> ColumnPtr
            {
                return assert_cast<const ColumnString &>(*parent_col).createSizeSubcolumn();
            });
        }

        settings.path.back().data = std::move(substream_data);

        callback(settings.path);
        settings.path.pop_back();
    }

    /// Regular stream
    settings.path.push_back(Substream::Regular);
    settings.path.back().data = data;
    callback(settings.path);
    settings.path.pop_back();
}

ISerialization::DeserializeBinaryBulkStatePtr DeserializeBinaryBulkStateStringWithoutSizeStream::cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext &) const
{
    auto res = std::make_shared<DeserializeBinaryBulkStateStringWithoutSizeStream>();
    res->need_string_data = need_string_data;
    return res;
}

void SerializationString::deserializeBinaryBulkWithoutSizeStream(
    IColumn & column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsCache * cache) const
{
    if (!settings.string_value_filter || !settings.string_value_filter->isEnabled())
    {
        ISerialization::deserializeBinaryBulkWithMultipleStreams(column, limit, settings, state, cache);
        return;
    }

    /// The same as the default implementation above, but values that do not match the filter
    /// are replaced with empty strings without copying their data into the column.
    settings.path.push_back(Substream::Regular);

    if (insertDataFromSubstreamsCacheIfAny(cache, settings, column))
    {
        /// Data was inserted from substreams cache.
    }
    else if (ReadBuffer * stream = settings.getter(settings.path))
    {
        size_t prev_size = column.size();
        auto & column_string = assert_cast<ColumnString &>(column);

        column_string.getOffsets().reserve(column_string.getOffsets().size() + limit);
        deserializeBinaryFiltered(column_string.getChars(), column_string.getOffsets(), *stream, limit, *settings.string_value_filter);

        addColumnWithNumReadRowsToSubstreamsCache(cache, settings.path, column.getPtr(), column.size() - prev_size);
        /// Note: we intentionally do not update the average value size hint from a filtered column.
    }

    settings.path.pop_back();
}

void SerializationString::serializeTextHive(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const
{
    writeString(assert_cast<const ColumnString &>(column).getDataAt(row_num), ostr);
}

void SerializationString::serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const
{
    writeString(assert_cast<const ColumnString &>(column).getDataAt(row_num), ostr);
}


void SerializationString::serializeTextEscaped(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const
{
    writeEscapedString(assert_cast<const ColumnString &>(column).getDataAt(row_num), ostr);
}


template <typename ReturnType, typename Reader>
static inline ReturnType read(IColumn & column, Reader && reader)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;
    ColumnString & column_string = assert_cast<ColumnString &>(column);
    ColumnString::Chars & data = column_string.getChars();
    ColumnString::Offsets & offsets = column_string.getOffsets();
    size_t old_chars_size = data.size();
    size_t old_offsets_size = offsets.size();
    auto restore_column = [&]()
    {
        offsets.resize_assume_reserved(old_offsets_size);
        data.resize_assume_reserved(old_chars_size);
    };

    try
    {
        if constexpr (throw_exception)
        {
            reader(data);
        }
        else if (!reader(data))
        {
            restore_column();
            return false;
        }

        offsets.push_back(data.size());
        return ReturnType(true);
    }
    catch (...)
    {
        restore_column();
        if constexpr (throw_exception)
            throw;
        /// Other errors (e.g. MEMORY_LIMIT_EXCEEDED) must propagate, not be reported as a failed parse.
        rethrowIfNotParseError();
        if constexpr (!throw_exception)
            return false;
    }
}


void SerializationString::deserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings &) const
{
    read<void>(column, [&](ColumnString::Chars & data) { readStringUntilEOFInto(data, istr); });
}

bool SerializationString::tryDeserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings &) const
{
    return read<bool>(column, [&](ColumnString::Chars & data) { readStringUntilEOFInto(data, istr); return true; });
}

void SerializationString::deserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    read<void>(column, [&](ColumnString::Chars & data)
    {
        settings.tsv.crlf_end_of_line_input ? readEscapedStringInto<PaddedPODArray<UInt8>,true>(data, istr) : readEscapedStringInto<PaddedPODArray<UInt8>,false>(data, istr);
    });
}

bool SerializationString::tryDeserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings &) const
{
    return read<bool>(column, [&](ColumnString::Chars & data) { readEscapedStringInto<PaddedPODArray<UInt8>,true>(data, istr); return true; });
}

void SerializationString::serializeTextQuoted(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    if (settings.values.mysql_string_literals)
        writeQuotedStringMySQL(assert_cast<const ColumnString &>(column).getDataAt(row_num), ostr);
    else if (settings.values.escape_quote_with_quote)
        writeQuotedStringPostgreSQL(assert_cast<const ColumnString &>(column).getDataAt(row_num), ostr);
    else
        writeQuotedString(assert_cast<const ColumnString &>(column).getDataAt(row_num), ostr);
}


void SerializationString::deserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings &) const
{
    read<void>(column, [&](ColumnString::Chars & data) { readQuotedStringInto<true>(data, istr); });
}

bool SerializationString::tryDeserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings &) const
{
    return read<bool>(column, [&](ColumnString::Chars & data) { return tryReadQuotedStringInto<true>(data, istr); });
}


void SerializationString::serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    writeJSONString(assert_cast<const ColumnString &>(column).getDataAt(row_num), ostr, settings);
}


void SerializationString::deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    if (settings.json.read_objects_as_strings && !istr.eof() && *istr.position() == '{')
    {
        read<void>(column, [&](ColumnString::Chars & data) { readJSONObjectPossiblyInvalid(data, istr); });
    }
    else if (settings.json.read_arrays_as_strings && !istr.eof() && *istr.position() == '[')
    {
        read<void>(column, [&](ColumnString::Chars & data) { readJSONArrayInto(data, istr); });
    }
    else if (settings.json.read_bools_as_strings && !istr.eof() && (*istr.position() == 't' || *istr.position() == 'f'))
    {
        String str_value;
        if (*istr.position() == 't')
        {
            assertString("true", istr);
            str_value = "true";
        }
        else if (*istr.position() == 'f')
        {
            assertString("false", istr);
            str_value = "false";
        }

        read<void>(column, [&](ColumnString::Chars & data) { data.insert(str_value.begin(), str_value.end()); });
    }
    else if (settings.json.read_numbers_as_strings && !istr.eof() && *istr.position() != '"')
    {
        String field;
        readJSONField(field, istr, settings.json);
        Float64 tmp = 0;
        ReadBufferFromString buf(field);
        if (tryReadFloatTextPrecise(tmp, buf) && buf.eof())
            read<void>(column, [&](ColumnString::Chars & data) { data.insert(field.begin(), field.end()); });
        else
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot parse JSON String value here: {}", field);
    }
    else
        read<void>(column, [&](ColumnString::Chars & data) { readJSONStringInto(data, istr, settings.json); });
}

bool SerializationString::tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    if (settings.json.read_objects_as_strings && !istr.eof() && *istr.position() == '{')
        return read<bool>(column, [&](ColumnString::Chars & data) { return readJSONObjectPossiblyInvalid<ColumnString::Chars, bool>(data, istr); });

    if (settings.json.read_arrays_as_strings && !istr.eof() && *istr.position() == '[')
        return read<bool>(column, [&](ColumnString::Chars & data) { return readJSONArrayInto<ColumnString::Chars, bool>(data, istr); });

    if (settings.json.read_bools_as_strings && !istr.eof() && (*istr.position() == 't' || *istr.position() == 'f'))
    {
        String str_value;
        if (*istr.position() == 't')
        {
            if (!checkString("true", istr))
                return false;
            str_value = "true";
        }
        else if (*istr.position() == 'f')
        {
            if (!checkString("false", istr))
                return false;
            str_value = "false";
        }

        read<void>(column, [&](ColumnString::Chars & data) { data.insert(str_value.begin(), str_value.end()); });
        return true;
    }

    if (settings.json.read_numbers_as_strings && !istr.eof() && *istr.position() != '"')
    {
        String field;
        if (!tryReadJSONField(field, istr, settings.json))
            return false;

        Float64 tmp = 0;
        ReadBufferFromString buf(field);
        if (tryReadFloatTextPrecise(tmp, buf) && buf.eof())
        {
            read<void>(column, [&](ColumnString::Chars & data) { data.insert(field.begin(), field.end()); });
            return true;
        }

        return false;
    }

    return read<bool>(column, [&](ColumnString::Chars & data) { return tryReadJSONStringInto(data, istr, settings.json); });
}


void SerializationString::serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const
{
    writeXMLStringForTextElement(assert_cast<const ColumnString &>(column).getDataAt(row_num), ostr);
}


void SerializationString::serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const
{
    writeCSVString<>(assert_cast<const ColumnString &>(column).getDataAt(row_num), ostr);
}


void SerializationString::deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    read<void>(column, [&](ColumnString::Chars & data) { readCSVStringInto(data, istr, settings.csv); });
}

bool SerializationString::tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    return read<bool>(column, [&](ColumnString::Chars & data) { readCSVStringInto<ColumnString::Chars, false, false>(data, istr, settings.csv); return true; });
}

void SerializationString::serializeTextMarkdown(
    const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    if (settings.markdown.escape_special_characters)
        writeMarkdownEscapedString(assert_cast<const ColumnString &>(column).getDataAt(row_num), ostr);
    else
        serializeTextEscaped(column, row_num, ostr, settings);
}

SerializationString::SerializationString(MergeTreeStringSerializationVersion version_)
    : version(version_)
{
}

namespace
{

void serializeStringSizes(const IColumn & column, WriteBuffer & ostr, UInt64 offset, UInt64 limit)
{
    const auto & column_string = typeid_cast<const ColumnString &>(column);
    const auto & offset_values = column_string.getOffsets();
    size_t size = offset_values.size();

    if (!size)
        return;

    size_t end = limit && (offset + limit < size) ? offset + limit : size;
    UInt64 prev_offset = offset_values[static_cast<ssize_t>(offset) - 1];
    if constexpr (std::endian::native == std::endian::big)
    {
        for (size_t i = offset; i < end; ++i)
        {
            UInt64 current_offset = offset_values[i];
            writeBinaryLittleEndian(current_offset - prev_offset, ostr);
            prev_offset = current_offset;
        }
    }
    else
    {
        size_t count = end - offset;
        PaddedPODArray<UInt64> sizes;
        sizes.resize(count);

        for (size_t i = 0; i < count; ++i)
        {
            UInt64 current_offset = offset_values[offset + i];
            sizes[i] = current_offset - prev_offset;
            prev_offset = current_offset;
        }

        ostr.write(reinterpret_cast<const char *>(sizes.data()), sizeof(UInt64) * count);
    }
}

void serializeStringOffsets(ColumnString::OffsetsView offsets, WriteBuffer & ostr, size_t offset, size_t limit)
{
    const ColumnString::Offset base = offsets[static_cast<ssize_t>(offset) - 1];
    if (base == 0)
    {
        SerializationNumber<ColumnString::Offset>::serializeBinaryBulk(offsets, ostr, offset, limit);
        return;
    }

    if (limit == 0)
        return;

    if constexpr (std::endian::native == std::endian::big)
    {
        for (size_t i = offset; i < offset + limit; ++i)
            writeBinaryLittleEndian(offsets[i] - base, ostr);
    }
    else
    {
        PaddedPODArray<ColumnString::Offset> rebased;
        rebased.resize(limit);

        for (size_t i = 0; i < limit; ++i)
            rebased[i] = offsets[offset + i] - base;

        ostr.write(reinterpret_cast<const char *>(rebased.data()), sizeof(ColumnString::Offset) * limit);
    }
}

void appendStringSizesToColumnStringOffsets(ColumnString & column_string, const UInt64 * sizes, size_t start, size_t rows)
{
    auto & offsets = column_string.getOffsets();

    /// The sizes come from a separate stream, so nothing bounds them by the data that follows them and
    /// their sum can overflow the offsets. A 128-bit accumulator cannot overflow, so one check of the
    /// total is enough: below it every offset is exact.
    unsigned __int128 offset = offsets.empty() ? 0 : offsets.back();

    /// Resize once and write through a pointer: `push_back` checks the capacity on every row.
    const size_t old_size = offsets.size();
    offsets.resize(old_size + rows);
    IColumn::Offset * out = offsets.data() + old_size;
    const UInt64 * in = sizes + start;
    for (size_t i = 0; i < rows; ++i)
    {
        offset += in[i];
        out[i] = static_cast<IColumn::Offset>(offset);
    }

    if (unlikely(offset > MAX_TOTAL_STRING_SIZE))
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Total size of String column is too large: the sizes stream declares more than {} bytes, "
            "most likely the data is corrupted",
            MAX_TOTAL_STRING_SIZE);
}

}

void SerializationString::enumerateStreamsWithSize(
    EnumerateStreamsSettings & settings,
    const StreamCallback & callback,
    const SubstreamData & data) const
{
    const auto * type_string = data.type ? &assert_cast<const DataTypeString &>(*data.type) : nullptr;

    auto sizes_serialization = SerializationStringSize::create(version);

    /// Size stream. Same lazy pattern as in `enumerateStreamsWithoutSize`.
    settings.path.push_back(Substream::StringSizes);

    auto substream_data = SubstreamData(sizes_serialization)
                              .withType(type_string ? make_intrusive<DataTypeUInt64>() : nullptr)
                              .withColumn(nullptr)
                              .withSerializationInfo(data.serialization_info);

    if (data.column)
    {
        substream_data.withLazyColumnCreator([parent_col = data.column]() -> ColumnPtr
        {
            return assert_cast<const ColumnString &>(*parent_col).createSizeSubcolumn();
        });
    }

    settings.path.back().data = std::move(substream_data);
    callback(settings.path);

    /// Regular stream
    settings.path.back() = Substream::Regular;
    settings.path.back().data = data;
    callback(settings.path);
    settings.path.pop_back();
}

void SerializationString::serializeBinaryBulkWithSizeStream(
    const IColumn & column,
    size_t offset,
    size_t limit,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & /* state */) const
{
    if (const size_t size = column.size(); limit == 0 || offset + limit > size)
        limit = size - offset;

    settings.path.push_back(Substream::StringSizes);
    auto * size_stream = settings.getter(settings.path);
    if (!size_stream)
    {
        settings.path.pop_back();
        return;
    }

    const auto & column_string = typeid_cast<const ColumnString &>(column);
    const auto & offsets = column_string.getOffsets();

    /// On disk (position independent) the stream carries per-row sizes so a granule reads on its own.
    /// Over the network it carries cumulative offsets counted from the first written row, for exact reader preallocation.
    if (settings.position_independent_encoding)
        serializeStringSizes(column, *size_stream, offset, limit);
    else
        serializeStringOffsets(offsets, *size_stream, offset, limit);

    settings.path.back() = Substream::Regular;
    auto * stream = settings.getter(settings.path);
    if (!stream)
        throw Exception(ErrorCodes::INCORRECT_DATA, "String stream is missing when try to serialize string with separate size stream");

    /// Serialize string data
    size_t begin = (offset == 0) ? 0 : offsets[static_cast<ssize_t>(offset) - 1];
    size_t end = offsets[static_cast<ssize_t>(offset + limit) - 1];
    size_t bytes = end - begin;
    stream->write(reinterpret_cast<const char *>(&column_string.getChars()[begin]), bytes);
    settings.path.pop_back();
}

void SerializationString::deserializeBinaryBulkStatePrefix(
    DeserializeBinaryBulkSettings & settings, DeserializeBinaryBulkStatePtr & state, SubstreamsDeserializeStatesCache * cache) const
{
    /// Only SINGLE_STREAM serialization keeps a deserialize state; WITH_SIZE_STREAM is stateless.
    if (version != MergeTreeStringSerializationVersion::SINGLE_STREAM)
        return;

    settings.path.push_back(Substream::Regular);
    if (auto cached_state = getFromSubstreamsDeserializeStatesCache(cache, settings.path))
    {
        state = cached_state;
        auto * string_state = checkAndGetState<DeserializeBinaryBulkStateStringWithoutSizeStream>(state);
        string_state->need_string_data = true;
    }
    else
    {
        auto string_state = std::make_shared<DeserializeBinaryBulkStateStringWithoutSizeStream>();
        string_state->need_string_data = true;
        state = string_state;
        addToSubstreamsDeserializeStatesCache(cache, settings.path, state);
    }
    settings.path.pop_back();
}

size_t SerializationString::deserializeStringOffsetsAndGetDataSize(
    ColumnString & column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    SubstreamsCache * cache) const
{
    auto & offsets = column.getOffsets();
    const size_t prev_last_offset = offsets.back();

    /// Over the network the stream carries cumulative byte offsets (the same layout Array uses):
    /// read them straight into the column's offsets for exact preallocation and a single bulk copy.
    if (!settings.position_independent_encoding)
    {
        ReadBuffer * offsets_stream = settings.getter(settings.path);
        if (!offsets_stream)
            return 0;

        const size_t prev_num_rows = offsets.size();
        SerializationNumber<ColumnString::Offset>::deserializeBinaryBulk(offsets, *offsets_stream, limit);

        /// The offsets come from untrusted input and address the characters of the column, so they have to
        /// increase monotonically; their total is checked by the caller. Everything below `prev_num_rows`
        /// was verified by the previous call, and starting one element earlier covers the pair across the
        /// boundary.
        auto * const scan_begin = offsets.begin() + (prev_num_rows ? prev_num_rows - 1 : 0);
        auto * const it = std::adjacent_find(scan_begin, offsets.end(), std::greater<>());
        if (it != offsets.end())
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "String offsets are not monotonically increasing (starting at {}, value {})",
                std::distance(offsets.begin(), it),
                *it);

        return offsets.back() - prev_last_offset;
    }

    /// On disk the stream carries per-row sizes; read them into a sizes column reused via the substreams
    /// cache (so the `.size` subcolumn reader can reuse it), then turn them into offsets.
    size_t num_read_rows = 0;
    ColumnPtr size_column;
    if (auto cached_column_with_num_read_rows = getColumnWithNumReadRowsFromSubstreamsCache(cache, settings.path))
    {
        std::tie(size_column, num_read_rows) = *cached_column_with_num_read_rows;
    }
    else if (ReadBuffer * size_stream = settings.getter(settings.path))
    {
        auto mutable_size_column = ColumnUInt64::create();
        SerializationNumber<UInt64>::create()->deserializeBinaryBulk(*mutable_size_column, *size_stream, limit, 0);
        num_read_rows = mutable_size_column->size();
        size_column = std::move(mutable_size_column);
        addColumnWithNumReadRowsToSubstreamsCache(cache, settings.path, size_column, num_read_rows);
    }
    else
    {
        return 0;
    }

    const auto & sizes_data = assert_cast<const ColumnUInt64 &>(*size_column).getData();
    const size_t prev_size = sizes_data.size() - num_read_rows;
    appendStringSizesToColumnStringOffsets(column, sizes_data.data(), prev_size, num_read_rows);
    return offsets.back() - prev_last_offset;
}

void SerializationString::deserializeBinaryBulkWithSizeStream(
    IColumn & column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    SubstreamsCache * cache) const
{
    /// Check if the whole String column is already deserialized and we have it in the cache.
    settings.path.push_back(Substream::Regular);

    if (insertDataFromSubstreamsCacheIfAny(cache, settings, column))
    {
        settings.path.pop_back();
        return;
    }

    auto & string_column = assert_cast<ColumnString &>(column);
    const size_t prev_num_rows = string_column.size();

    settings.path.back() = Substream::StringSizes;
    const size_t bytes_to_read = deserializeStringOffsetsAndGetDataSize(string_column, limit, settings, cache);

    settings.path.back() = Substream::Regular;
    auto * stream = settings.getter(settings.path);
    /// A null getter means the data substream is absent; the size stream above then read nothing
    /// either, so leave the column empty.
    if (!stream)
    {
        settings.path.pop_back();
        return;
    }

    if (bytes_to_read > MAX_TOTAL_STRING_SIZE)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Total size of String column is too large ({}): most likely the data is corrupted", bytes_to_read);

    auto & data = string_column.getChars();
    const size_t initial_size = data.size();

    if (settings.string_value_filter && settings.string_value_filter->isEnabled())
    {
        /// Check every value against the filter and read non-matching values as empty strings,
        /// rewriting the just-appended offsets accordingly. See the comment for `StringValueFilter`.
        deserializeBinaryFilteredWithKnownSizes(data, string_column.getOffsets(), *stream, prev_num_rows, *settings.string_value_filter);
    }
    else
    {
        data.resize(initial_size + bytes_to_read);
        stream->readBigStrict(
            reinterpret_cast<char*>(&data[initial_size]), bytes_to_read, data.capacity() - data.size() + ColumnString::Chars::pad_right);
    }

    /// Nothing is shared across reads, so the rows read equal the growth of the offsets column.
    addColumnWithNumReadRowsToSubstreamsCache(cache, settings.path, column.getPtr(), string_column.size() - prev_num_rows);
    settings.path.pop_back();
}

}
