#include <Processors/Formats/DelimitedTextBatchReader.h>

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/assert_cast.h>
#include <Common/memcpySmall.h>
#include <Common/typeid_cast.h>
#include <Core/BlockMissingValues.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/Serializations/SerializationDate.h>
#include <DataTypes/Serializations/SerializationDateTime.h>
#include <DataTypes/Serializations/SerializationNullable.h>
#include <DataTypes/Serializations/SerializationNumber.h>
#include <DataTypes/Serializations/SerializationString.h>
#include <Formats/ColumnMapping.h>
#include <base/find_symbols.h>
#include <base/sanitizer_defs.h>
#include <base/unaligned.h>

#include <algorithm>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace
{

/// An exception of the reader of the format that is not about the text of the field.
bool isMemoryException(const Exception & e)
{
    return e.code() == ErrorCodes::MEMORY_LIMIT_EXCEEDED || e.code() == ErrorCodes::CANNOT_ALLOCATE_MEMORY;
}

/// The loops for the types read and write a few bytes after the end of a field, so the rows
/// of a batch end at least this number of bytes before the end of the buffer.
constexpr size_t BUFFER_SLACK = 64;

/// The index and the text of a batch should fit the L1 cache: the text is read twice,
/// when the index is built and when the values are converted.
constexpr size_t TARGET_FIELDS_IN_BATCH = 4096;
constexpr size_t MIN_ROWS_IN_BATCH = 8;
constexpr size_t MAX_ROWS_IN_BATCH = 1024;

/// The most rows that are read one by one between two attempts to read a batch, see `next_rows_to_read_one_by_one`.
constexpr size_t MAX_ROWS_TO_READ_ONE_BY_ONE = 1024;

/// An exception of the reader of a field costs as much as the conversion of hundreds of fields, and the row is then read
/// by the reader of rows, which throws it once more. The batches have paid for such an exception if they have read
/// this number of fields since the previous one.
constexpr size_t MIN_FIELDS_BETWEEN_EXCEPTIONS = 512;

constexpr size_t MIN_LINE_FEEDS_FOR_READER = 3;

/// The strings are copied in windows of this number of rows: the size of the text of a window is found first.
constexpr size_t STRINGS_WINDOW = 64;

/// Whether all eight bytes are decimal digits.
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW bool areEightDigits(UInt64 chars)
{
    return (((chars + 0x4646464646464646ULL) | (chars - 0x3030303030303030ULL)) & 0x8080808080808080ULL) == 0;
}

/// The number written with eight decimal digits, the first one in the lowest byte.
/// The products of the last step keep only their low halves, the rest wraps around.
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 eightDigitsToNumber(UInt64 chars)
{
    chars -= 0x3030303030303030ULL;
    chars = (chars * 10) + (chars >> 8);
    return (((chars & 0x000000FF000000FFULL) * 0x000F424000000064ULL) + (((chars >> 16) & 0x000000FF000000FFULL) * 0x0000271000000001ULL)) >> 32;
}

/// Parses `length` decimal digits, from 1 to 8. Reads eight bytes.
ALWAYS_INLINE bool parseUpToEightDigits(const char * begin, size_t length, UInt64 & res)
{
    UInt64 chars = unalignedLoadLittleEndian<UInt64>(begin);
    /// Move the digits to the high bytes, where the last digits of a number of eight digits are,
    /// and put zeros before them instead of what follows the field.
    chars <<= (8 - length) * 8;
    chars |= (0x3030303030303030ULL >> 1) >> (length * 8 - 1);
    if (!areEightDigits(chars))
        return false;
    res = eightDigitsToNumber(chars);
    return true;
}

ALWAYS_INLINE bool parseEightDigits(const char * begin, UInt64 & res)
{
    const UInt64 chars = unalignedLoadLittleEndian<UInt64>(begin);
    if (!areEightDigits(chars))
        return false;
    res = eightDigitsToNumber(chars);
    return true;
}

/** Parses a field that is entirely a decimal number: an optional minus, if `is_signed`, and from 1 to 20 digits.
  * The value wraps around on overflow, as it does in `readIntText` and `readIntTextUnsafe` without the check of overflow.
  * Everything else that these functions accept (a plus, more digits) is left to them.
  */
template <bool is_signed>
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW bool parseInteger(const char * begin, const char * end, UInt64 & res)
{
    bool negative = false;
    if constexpr (is_signed)
    {
        negative = *begin == '-';
        begin += negative;
    }

    const size_t length = end - begin;
    UInt64 value = 0;
    if (length - 1 < 8) [[likely]]
    {
        if (!parseUpToEightDigits(begin, length, value)) [[unlikely]]
            return false;
    }
    else if (length - 9 < 8)
    {
        UInt64 high = 0;
        UInt64 low = 0;
        if (!parseUpToEightDigits(begin, length - 8, high) || !parseEightDigits(end - 8, low))
            return false;
        value = high * 100000000ULL + low;
    }
    else if (length - 17 < 4)
    {
        UInt64 high = 0;
        UInt64 middle = 0;
        UInt64 low = 0;
        if (!parseUpToEightDigits(begin, length - 16, high) || !parseEightDigits(end - 16, middle) || !parseEightDigits(end - 8, low))
            return false;
        value = (high * 100000000ULL + middle) * 100000000ULL + low;
    }
    else
        return false;

    res = negative ? 0 - value : value;
    return true;
}

/// The eight characters as a number, the first one in the lowest byte.
constexpr UInt64 eightChars(const char (&text)[9])
{
    UInt64 res = 0;
    for (size_t i = 0; i < 8; ++i)
        res |= static_cast<UInt64>(static_cast<UInt8>(text[i])) << (i * 8);
    return res;
}

/// For every character of the pattern, the number that sets the high bit of a byte when it is added
/// to a byte greater than what the pattern allows there: 9 where the pattern has `0`, and 0 elsewhere.
constexpr UInt64 eightLimits(const char (&pattern)[9])
{
    UInt64 res = 0;
    for (size_t i = 0; i < 8; ++i)
        res |= static_cast<UInt64>(pattern[i] == '0' ? 0x7F - 9 : 0x7F) << (i * 8);
    return res;
}

/** Whether the eight bytes are decimal digits where the pattern has `0` and the characters of the pattern elsewhere.
  * Then the bytes of `digits` are the values of the digits.
  */
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW bool matchDigits(const char * pos, UInt64 pattern, UInt64 limits, UInt64 & digits)
{
    digits = unalignedLoadLittleEndian<UInt64>(pos) ^ pattern;
    return (((digits + limits) | digits) & 0x8080808080808080ULL) == 0;
}

/// The number of two digits whose values are in the bytes `index` and `index + 1`.
ALWAYS_INLINE UInt32 twoDigits(UInt64 digits, size_t index)
{
    return static_cast<UInt32>((digits >> (index * 8)) & 0xFF) * 10 + static_cast<UInt32>((digits >> ((index + 1) * 8)) & 0xFF);
}

/// A field in double quotes without quotes inside it, of the size of the value: the text of the value is inside the quotes.
ALWAYS_INLINE void skipQuotesAroundValue(const char *& begin, const char *& end, size_t value_size)
{
    if (static_cast<size_t>(end - begin) == value_size + 2 && *begin == '"' && end[-1] == '"')
    {
        ++begin;
        --end;
    }
}

/** Parses a field that is entirely a date in the form of `YYYY-MM-DD`, with the digits of every component.
  * The other forms that `readDateText` accepts (other delimiters, a month or a day of one digit, `YYYYMMDD`) are left to it.
  */
ALWAYS_INLINE bool parseDate(const char * begin, const char * end, UInt32 & year, UInt32 & month, UInt32 & day)
{
    static constexpr char pattern[] = "0000-00-";
    UInt64 digits = 0;
    if (end - begin != 10 || !matchDigits(begin, eightChars(pattern), eightLimits(pattern), digits)
        || !isNumericASCII(begin[8]) || !isNumericASCII(begin[9]))
        return false;

    year = twoDigits(digits, 0) * 100 + twoDigits(digits, 2);
    month = twoDigits(digits, 5);
    day = static_cast<UInt32>(begin[8] - '0') * 10 + static_cast<UInt32>(begin[9] - '0');
    return true;
}

struct DateTimeComponents
{
    UInt32 year = 0;
    UInt32 month = 0;
    UInt32 day = 0;
    UInt32 hour = 0;
    UInt32 minute = 0;
    UInt32 second = 0;
};

/** Parses a field that is entirely a date with time in the form of `YYYY-MM-DD hh:mm:ss`.
  * Everything else that the readers of `DateTime` accept (other delimiters, a date without time,
  * a Unix timestamp, and what not for the best effort one) is left to them.
  */
ALWAYS_INLINE bool parseDateTime(const char * begin, const char * end, DateTimeComponents & res)
{
    static constexpr char date_pattern[] = "0000-00-";
    static constexpr char day_pattern[] = "00 00:00";
    static constexpr char time_pattern[] = "00:00:00";
    UInt64 date_digits = 0;
    UInt64 day_digits = 0;
    UInt64 time_digits = 0;
    if (end - begin != 19
        || !matchDigits(begin, eightChars(date_pattern), eightLimits(date_pattern), date_digits)
        || !matchDigits(begin + 8, eightChars(day_pattern), eightLimits(day_pattern), day_digits)
        || !matchDigits(begin + 11, eightChars(time_pattern), eightLimits(time_pattern), time_digits))
        return false;

    res.year = twoDigits(date_digits, 0) * 100 + twoDigits(date_digits, 2);
    res.month = twoDigits(date_digits, 5);
    res.day = twoDigits(day_digits, 0);
    res.hour = twoDigits(time_digits, 0);
    res.minute = twoDigits(time_digits, 3);
    res.second = twoDigits(time_digits, 6);
    return true;
}

/// The same check of a date as the one of `parseDateTimeBestEffort`.
ALWAYS_INLINE bool isDateOfCalendar(UInt32 year, UInt32 month, UInt32 day)
{
    static constexpr UInt8 days_in_month[] = {0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31, 0, 0, 0};
    if (month == 0 || month > 12 || day == 0)
        return false;
    const bool is_leap_year = (year % 400 == 0) || (year % 100 != 0 && year % 4 == 0);
    return day <= days_in_month[month] + static_cast<UInt32>(month == 2 && is_leap_year);
}

template <typename T>
bool isNumber(const ISerialization & serialization, const IDataType & type)
{
    return typeid(serialization) == typeid(SerializationNumber<T>) && WhichDataType(type).idx == TypeToTypeIndex<T>;
}

/// An upper bound of `byteSizeAt` of a value of the type in addition to the size of its text, if there is one.
std::optional<size_t> getValueBytesOverhead(const DataTypePtr & type)
{
    static constexpr size_t offset_and_flags = 16;
    const DataTypePtr nested = removeNullable(removeLowCardinality(type));
    if (nested->haveMaximumSizeOfValue())
        return nested->getMaximumSizeOfValueInMemory() + offset_and_flags;
    if (isString(nested))
        return offset_and_flags;
    return {};
}

}


struct DelimitedTextBatchReader::Fields
{
    const char * base = nullptr;
    /// The begin of the field of the row is the end of the previous field of the row plus one, or the start of the row.
    const UInt32 * begins = nullptr;
    size_t begins_stride = 0;
    UInt32 begins_shift = 0;
    const UInt32 * ends = nullptr;
    size_t stride = 0;
    const UInt8 * flags = nullptr;

    [[nodiscard]] ALWAYS_INLINE const char * begin(size_t row) const { return base + begins[row * begins_stride] + begins_shift; }
    [[nodiscard]] ALWAYS_INLINE const char * end(size_t row) const { return base + ends[row * stride]; }
    [[nodiscard]] ALWAYS_INLINE bool hasFlag(size_t row) const { return flags && flags[row * stride]; }

    /// Goes through the fields starting from a row. It is a local object of a loop, so that the loop keeps
    /// the pointers in registers instead of reading them again after every write to a column.
    struct Cursor
    {
        const char * base;
        const UInt32 * begins;
        const UInt32 * ends;
        const UInt8 * flags;
        size_t begins_stride;
        size_t stride;
        size_t flags_stride;
        UInt32 begins_shift;

        Cursor(const Fields & fields, size_t row)
            : base(fields.base)
            , begins(fields.begins + row * fields.begins_stride)
            , ends(fields.ends + row * fields.stride)
            , flags(fields.flags ? fields.flags + row * fields.stride : &no_flag)
            , begins_stride(fields.begins_stride)
            , stride(fields.stride)
            , flags_stride(fields.flags ? fields.stride : 0)
            , begins_shift(fields.begins_shift)
        {
        }

        [[nodiscard]] ALWAYS_INLINE const char * begin() const { return base + (*begins + begins_shift); }
        [[nodiscard]] ALWAYS_INLINE const char * end() const { return base + *ends; }
        [[nodiscard]] ALWAYS_INLINE bool hasFlag() const { return *flags; }

        ALWAYS_INLINE void next()
        {
            begins += begins_stride;
            ends += stride;
            flags += flags_stride;
        }

        static constexpr UInt8 no_flag = 0;
    };
};


DelimitedTextBatchReader::DelimitedTextBatchReader(
    const Settings & settings_,
    std::unique_ptr<FieldReader> field_reader_,
    const DataTypes & data_types_,
    const Serializations & serializations_,
    const ColumnMapping & column_mapping_,
    const VectorWithMemoryTracking<ColumnSettings> & column_settings_)
    : settings(settings_)
    , field_reader(std::move(field_reader_))
    , data_types(data_types_)
    , serializations(serializations_)
    , not_presented_columns(column_mapping_.not_presented_columns)
{
    const String & null_representation = settings.null_representation;
    /// The loop for integers takes a field for a number before it is compared with the representation of NULL.
    const bool null_can_be_number = !null_representation.empty() && (isNumericASCII(null_representation[0]) || null_representation[0] == '-');

    row_bytes_overhead = 0;
    file_columns.resize(column_mapping_.column_indexes_for_input_fields.size());
    checked_columns.resize(file_columns.size());
    for (size_t i = 0; i < file_columns.size(); ++i)
    {
        FileColumn & file_column = file_columns[i];
        file_column.column_index = column_mapping_.column_indexes_for_input_fields[i];
        if (!file_column.column_index)
            continue;

        const size_t column_index = *file_column.column_index;
        const DataTypePtr & type = data_types[column_index];

        if (auto overhead = getValueBytesOverhead(type); overhead && row_bytes_overhead)
            *row_bytes_overhead += *overhead;
        else
            row_bytes_overhead.reset();

        const ISerialization * serialization = serializations[column_index].get();
        const IDataType * nested_type = type.get();
        if (typeid(*serialization) == typeid(SerializationNullable) && typeid(*nested_type) == typeid(DataTypeNullable))
        {
            file_column.is_nullable = true;
            serialization = assert_cast<const SerializationNullable &>(*serialization).getNested().get();
            nested_type = assert_cast<const DataTypeNullable &>(*nested_type).getNestedType().get();
        }

        file_column.check_null = file_column.is_nullable || column_settings_[column_index].null_as_default;
        file_column.null_is_missing = !file_column.is_nullable;
        file_column.empty_is_default = settings.empty_as_default && !column_settings_[column_index].keep_empty_value;
        file_column.empty_is_special = file_column.empty_is_default || (file_column.check_null && null_representation.empty());

        const bool integers_allowed = !settings.check_integer_overflow && !(file_column.check_null && null_can_be_number);
        const bool dates_allowed = settings.saturate_date_time_overflow && !(file_column.check_null && null_can_be_number);

        if (typeid(*serialization) == typeid(SerializationString) && isString(*nested_type))
            file_column.kind = Kind::String;
        else if (typeid(*serialization) == typeid(SerializationDate) && isDate(*nested_type))
        {
            if (dates_allowed)
            {
                file_column.kind = Kind::Date;
                file_column.time_zone = &assert_cast<const SerializationDate &>(*serialization).getTimeZone();
            }
        }
        else if (typeid(*serialization) == typeid(SerializationDateTime) && isDateTime(*nested_type))
        {
            if (dates_allowed)
            {
                file_column.kind = Kind::DateTime;
                file_column.time_zone = &assert_cast<const SerializationDateTime &>(*serialization).getTimeZone();
            }
        }
        else if (!integers_allowed)
            file_column.kind = Kind::Generic;
        else if (isNumber<Int8>(*serialization, *nested_type))
            file_column.kind = Kind::Int8;
        else if (isNumber<Int16>(*serialization, *nested_type))
            file_column.kind = Kind::Int16;
        else if (isNumber<Int32>(*serialization, *nested_type))
            file_column.kind = Kind::Int32;
        else if (isNumber<Int64>(*serialization, *nested_type))
            file_column.kind = Kind::Int64;
        else if (isNumber<UInt8>(*serialization, *nested_type))
            file_column.kind = Kind::UInt8;
        else if (isNumber<UInt16>(*serialization, *nested_type))
            file_column.kind = Kind::UInt16;
        else if (isNumber<UInt32>(*serialization, *nested_type))
            file_column.kind = Kind::UInt32;
        else if (isNumber<UInt64>(*serialization, *nested_type))
            file_column.kind = Kind::UInt64;

        if (file_column.kind == Kind::Generic)
            file_column.is_nullable = false;
    }

    /// The columns that are not in the file get the default values.
    for (size_t column_index : not_presented_columns)
    {
        if (auto overhead = getValueBytesOverhead(data_types[column_index]); overhead && row_bytes_overhead)
            *row_bytes_overhead += *overhead;
        else
            row_bytes_overhead.reset();
    }

    batch_rows = std::clamp(TARGET_FIELDS_IN_BATCH / std::max<size_t>(file_columns.size(), 1), MIN_ROWS_IN_BATCH, MAX_ROWS_IN_BATCH);
    next_batch_rows = batch_rows;
}

bool DelimitedTextBatchReader::hasRowsForBatches(ReadBuffer & in)
{
    /// The next data is read if the buffer has none, as `read` does: the rows are looked for in the data they are read from.
    /// A buffer has no data before the first read, and its position can be a null pointer then (the buffer of a file
    /// in an object storage), which is not a range to look for a line feed in.
    if (in.eof())
        return false;

    const char * pos = in.position();
    const char * end = in.buffer().end();
    for (size_t i = 0; i < MIN_LINE_FEEDS_FOR_READER; ++i)
    {
        pos = find_first_symbols<'\n'>(pos, end);
        if (pos == end)
            return false;
        ++pos;
    }
    return true;
}

size_t DelimitedTextBatchReader::rowsToReadOneByOne(size_t & next_rows)
{
    const size_t res = next_rows;
    next_rows = std::min(next_rows * 2, MAX_ROWS_TO_READ_ONE_BY_ONE);
    return res;
}

bool DelimitedTextBatchReader::isNull(const char * begin, const char * end) const
{
    const String & null_representation = settings.null_representation;
    return static_cast<size_t>(end - begin) == null_representation.size()
        && 0 == memcmp(begin, null_representation.data(), null_representation.size());
}

void DelimitedTextBatchReader::addMissing(const FileColumn & file_column, size_t row)
{
    if (collect_missing)
        missing.emplace_back(static_cast<UInt32>(*file_column.column_index), static_cast<UInt32>(row));
}

ReadBuffer & DelimitedTextBatchReader::getFieldBuffer(const char * pos)
{
    /// A buffer that has been read to the end is empty.
    if (!field_buffer || field_buffer->buffer().begin() != batch_begin || field_buffer->buffer().end() != buffer_end)
        field_buffer.emplace(const_cast<char *>(batch_begin), buffer_end - batch_begin, 0);
    field_buffer->position() = const_cast<char *>(pos);
    return *field_buffer;
}

bool DelimitedTextBatchReader::readGeneric(IColumn & column, const FileColumn & file_column, const char * begin, const char * end, size_t row)
{
    const size_t old_size = column.size();
    ReadBuffer & in = getFieldBuffer(begin);

    bool is_value = false;
    bool ok = false;
    try
    {
        is_value = field_reader->readField(in, column, *file_column.column_index);
        /// The reader of an unquoted CSV string takes the `\r` of `\r\n` after the last field of a row, and the field
        /// ends before it in the index. Both are followed by the line feed of the row, so the row ends in the same place.
        ok = in.position() == end || (settings.format == Format::CSV && in.position() == end + 1 && *end == '\r');
    }
    catch (const Exception & e)
    {
        /// The row is read again in the usual way, which reports the error if it is the first one of the data,
        /// see the comment of the class.
        if (isMemoryException(e))
            throw;
        field_reader_threw = true;
    }

    if (!ok)
    {
        if (column.size() > old_size)
            column.popBack(column.size() - old_size);
        return false;
    }

    chassert(column.size() == old_size + 1);
    if (!is_value)
        addMissing(file_column, row);
    return true;
}

template <typename T, typename Parse>
ALWAYS_INLINE size_t DelimitedTextBatchReader::readValues(
    IColumn & column, const FileColumn & file_column, const Fields & fields, size_t from, size_t to, Parse && parse)
{
    IColumn * nested_column = &column;
    NullMap * null_map = nullptr;
    if (file_column.is_nullable)
    {
        auto & nullable_column = assert_cast<ColumnNullable &>(column);
        nested_column = &nullable_column.getNestedColumn();
        null_map = &nullable_column.getNullMapData();
    }

    auto & data = assert_cast<ColumnVector<T> &>(*nested_column).getData();
    const size_t old_size = data.size();
    data.resize(old_size + (to - from));
    if (null_map)
        null_map->resize_fill(old_size + (to - from));
    T * out = data.data() + old_size;

    Fields::Cursor cursor(fields, from);
    size_t row = from;
    while (true)
    {
        /// The loop for the values has no calls of functions, so that it keeps everything in registers.
        while (row < to && parse(cursor.begin(), cursor.end(), out[row - from])) [[likely]]
        {
            ++row;
            cursor.next();
        }

        if (row == to)
            break;

        const char * begin = cursor.begin();
        const char * end = cursor.end();

        /// The default value instead of an empty field or of NULL.
        if (begin == end && file_column.empty_is_default)
        {
            addMissing(file_column, row);
        }
        else if (file_column.check_null && isNull(begin, end))
        {
            if (file_column.null_is_missing)
                addMissing(file_column, row);
        }
        else
            break;

        out[row - from] = 0;
        if (null_map)
            (*null_map)[old_size + (row - from)] = 1;
        ++row;
        cursor.next();
    }

    data.resize_assume_reserved(old_size + (row - from));
    if (null_map)
        null_map->resize_assume_reserved(old_size + (row - from));
    return row;
}

template <typename T>
size_t DelimitedTextBatchReader::readIntegers(IColumn & column, const FileColumn & file_column, const Fields & fields, size_t from, size_t to)
{
    return readValues<T>(column, file_column, fields, from, to, [](const char * begin, const char * end, T & res) ALWAYS_INLINE
    {
        UInt64 value = 0;
        if (!parseInteger<is_signed_v<T>>(begin, end, value))
            return false;
        res = static_cast<T>(value);
        return true;
    });
}

size_t DelimitedTextBatchReader::readDates(IColumn & column, const FileColumn & file_column, const Fields & fields, size_t from, size_t to)
{
    const DateLUTImpl & time_zone = *file_column.time_zone;
    const bool is_csv = settings.format == Format::CSV;

    return readValues<UInt16>(column, file_column, fields, from, to, [&time_zone, is_csv](const char * begin, const char * end, UInt16 & res) ALWAYS_INLINE
    {
        if (is_csv)
            skipQuotesAroundValue(begin, end, 10);

        UInt32 year = 0;
        UInt32 month = 0;
        UInt32 day = 0;
        if (!parseDate(begin, end, year, month, day))
            return false;

        /// What `readDateText` does with the date, when the values out of range are saturated.
        const Int32 day_num = time_zone.makeDayNum(static_cast<Int16>(year), static_cast<UInt8>(month), static_cast<UInt8>(day)).toUnderType();
        res = static_cast<UInt16>(std::clamp(day_num, 0, 0xFFFF));
        return true;
    });
}

size_t DelimitedTextBatchReader::readDateTimes(IColumn & column, const FileColumn & file_column, const Fields & fields, size_t from, size_t to)
{
    const DateLUTImpl & time_zone = *file_column.time_zone;
    const bool is_csv = settings.format == Format::CSV;
    const bool is_best_effort = settings.date_time_best_effort;

    return readValues<UInt32>(column, file_column, fields, from, to, [&time_zone, is_csv, is_best_effort](const char * begin, const char * end, UInt32 & res) ALWAYS_INLINE
    {
        if (is_csv)
            skipQuotesAroundValue(begin, end, 19);

        DateTimeComponents value;
        if (!parseDateTime(begin, end, value))
            return false;

        Int64 time = 0;
        if (is_best_effort)
        {
            /// The best effort parser takes the year 0 for no year, and a date that is not in the calendar is an error.
            if (value.year == 0 || !isDateOfCalendar(value.year, value.month, value.day))
                return false;
        }

        /// What `readDateTimeText` and `parseDateTimeBestEffort` do with the components, when the values out of range are saturated.
        if (value.year != 0)
            time = time_zone.makeDateTime(
                static_cast<Int16>(value.year),
                static_cast<UInt8>(value.month),
                static_cast<UInt8>(value.day),
                static_cast<UInt8>(value.hour),
                static_cast<UInt8>(value.minute),
                static_cast<UInt8>(value.second));

        res = static_cast<UInt32>(std::clamp<Int64>(time, 0, 0xFFFFFFFF));
        return true;
    });
}

size_t DelimitedTextBatchReader::readStrings(IColumn & column, const FileColumn & file_column, const Fields & fields, size_t from, size_t to)
{
    IColumn * nested_column = &column;
    NullMap * null_map = nullptr;
    if (file_column.is_nullable)
    {
        auto & nullable_column = assert_cast<ColumnNullable &>(column);
        nested_column = &nullable_column.getNestedColumn();
        null_map = &nullable_column.getNullMapData();
    }

    auto & string_column = assert_cast<ColumnString &>(*nested_column);
    auto & chars = string_column.getChars();
    auto & offsets = string_column.getOffsets();

    const bool is_csv = settings.format == Format::CSV;
    const bool check_null_char = file_column.check_null && !settings.null_representation.empty();
    const char null_char = check_null_char ? settings.null_representation[0] : '\0';

    Fields::Cursor cursor(fields, from);
    size_t row = from;
    while (row < to)
    {
        const size_t window_end = std::min(to, row + STRINGS_WINDOW);
        const size_t window_rows = window_end - row;

        const size_t old_rows = offsets.size();
        offsets.resize(old_rows + window_rows);
        if (null_map)
            null_map->resize_fill(old_rows + window_rows);

        /// The values are copied 16 bytes at a time: the text has `BUFFER_SLACK` after a field, and the array has padding.
        /// The memory is reserved for a value when there is not enough of it, as `insertData` does. It is not reserved for
        /// the window at once: a bound that does not need a pass over the fields is the size of the text from the first
        /// of the fields to the last one, which has the other fields of the rows as well, and every column would reserve it.
        /// The array is sized to its capacity while the values are written (ASan reports writes past the size of
        /// a `PODArray`) and shrunk to the values after the window.
        char * out = reinterpret_cast<char *>(chars.data()) + chars.size();
        chars.resize_assume_reserved(chars.capacity());
        const char * out_capacity_end = reinterpret_cast<char *>(chars.data()) + chars.capacity();
        auto * out_offsets = offsets.data() + old_rows;

        size_t i = row;
        for (; i < window_end; ++i, cursor.next())
        {
            const char * begin = cursor.begin();
            const char * end = cursor.end();

            /// Whether the field is the text of the value, maybe in quotes.
            bool is_plain = !cursor.hasFlag();
            if (begin == end)
            {
                is_plain &= !file_column.empty_is_special;
            }
            else if (is_csv)
            {
                const char first = *begin;
                if (first == '"')
                {
                    /// There are no other quotes in a field without a flag.
                    ++begin;
                    --end;
                }
                else
                {
                    /// The whitespace around an unquoted value is trimmed, depending on the settings.
                    const char last = end[-1];
                    is_plain &= first != ' ' && first != '\t' && last != ' ' && last != '\t' && !(check_null_char && first == null_char);
                }
            }
            else
            {
                is_plain &= !(check_null_char && *begin == null_char);
            }

            if (is_plain) [[likely]]
            {
                const size_t size = end - begin;
                if (size > static_cast<size_t>(out_capacity_end - out)) [[unlikely]]
                {
                    chars.resize_assume_reserved(out - reinterpret_cast<char *>(chars.data()));
                    chars.reserve(chars.size() + size);
                    out = reinterpret_cast<char *>(chars.data()) + chars.size();
                    chars.resize_assume_reserved(chars.capacity());
                    out_capacity_end = reinterpret_cast<char *>(chars.data()) + chars.capacity();
                }
                memcpySmallAllowReadWriteOverflow15(out, begin, size);
                out += size;
                out_offsets[i - row] = out - reinterpret_cast<char *>(chars.data());
                continue;
            }

            begin = cursor.begin();
            end = cursor.end();

            /// The default value, an empty string, instead of an empty field or of NULL.
            if (begin == end && file_column.empty_is_default)
            {
                addMissing(file_column, i);
            }
            else if (file_column.check_null && isNull(begin, end))
            {
                if (file_column.null_is_missing)
                    addMissing(file_column, i);
            }
            else
                break;

            out_offsets[i - row] = out - reinterpret_cast<char *>(chars.data());
            if (null_map)
                (*null_map)[old_rows + (i - row)] = 1;
        }

        chars.resize_assume_reserved(out - reinterpret_cast<char *>(chars.data()));
        offsets.resize_assume_reserved(old_rows + (i - row));
        if (null_map)
            null_map->resize_assume_reserved(old_rows + (i - row));

        const bool stopped = i < window_end;
        row = i;
        if (stopped)
            break;
    }

    return row;
}

bool DelimitedTextBatchReader::isColumnForKind(const IColumn & column, const FileColumn & file_column)
{
    const IColumn * nested_column = &column;
    if (file_column.is_nullable)
    {
        const auto * nullable_column = typeid_cast<const ColumnNullable *>(&column);
        if (!nullable_column)
            return false;
        nested_column = &nullable_column->getNestedColumn();
    }

    switch (file_column.kind)
    {
        case Kind::Generic: return true;
        case Kind::Int8: return typeid_cast<const ColumnVector<Int8> *>(nested_column);
        case Kind::Int16: return typeid_cast<const ColumnVector<Int16> *>(nested_column);
        case Kind::Int32: return typeid_cast<const ColumnVector<Int32> *>(nested_column);
        case Kind::Int64: return typeid_cast<const ColumnVector<Int64> *>(nested_column);
        case Kind::UInt8: return typeid_cast<const ColumnVector<UInt8> *>(nested_column);
        case Kind::UInt16: return typeid_cast<const ColumnVector<UInt16> *>(nested_column);
        case Kind::UInt32: return typeid_cast<const ColumnVector<UInt32> *>(nested_column);
        case Kind::UInt64: return typeid_cast<const ColumnVector<UInt64> *>(nested_column);
        case Kind::Date: return typeid_cast<const ColumnVector<UInt16> *>(nested_column);
        case Kind::DateTime: return typeid_cast<const ColumnVector<UInt32> *>(nested_column);
        case Kind::String: return typeid_cast<const ColumnString *>(nested_column);
    }
}

size_t DelimitedTextBatchReader::readColumn(IColumn & column, const FileColumn & file_column, const Fields & fields, size_t rows)
{
    size_t row = 0;
    while (row < rows)
    {
        switch (file_column.kind)
        {
            case Kind::Generic: break;
            case Kind::Int8: row = readIntegers<Int8>(column, file_column, fields, row, rows); break;
            case Kind::Int16: row = readIntegers<Int16>(column, file_column, fields, row, rows); break;
            case Kind::Int32: row = readIntegers<Int32>(column, file_column, fields, row, rows); break;
            case Kind::Int64: row = readIntegers<Int64>(column, file_column, fields, row, rows); break;
            case Kind::UInt8: row = readIntegers<UInt8>(column, file_column, fields, row, rows); break;
            case Kind::UInt16: row = readIntegers<UInt16>(column, file_column, fields, row, rows); break;
            case Kind::UInt32: row = readIntegers<UInt32>(column, file_column, fields, row, rows); break;
            case Kind::UInt64: row = readIntegers<UInt64>(column, file_column, fields, row, rows); break;
            case Kind::Date: row = readDates(column, file_column, fields, row, rows); break;
            case Kind::DateTime: row = readDateTimes(column, file_column, fields, row, rows); break;
            case Kind::String: row = readStrings(column, file_column, fields, row, rows); break;
        }

        if (row == rows)
            break;

        /// A field that is not for the loop of the type.
        if (!readGeneric(column, file_column, fields.begin(row), fields.end(row), row))
            break;
        ++row;
    }
    return row;
}

size_t DelimitedTextBatchReader::checkSkippedColumn(const Fields & fields, size_t rows)
{
    /// A field with a backslash ends where the index says only if the reader of the format agrees with it
    /// on the escape sequences. The one of several characters, `\xHH`, takes any characters, even a tab.
    for (size_t row = 0; row < rows; ++row)
    {
        if (!fields.hasFlag(row))
            continue;

        ReadBuffer & in = getFieldBuffer(fields.begin(row));
        bool ok = false;
        try
        {
            field_reader->skipField(in);
            ok = in.position() == fields.end(row);
        }
        catch (const Exception & e)
        {
            if (isMemoryException(e))
                throw;
            field_reader_threw = true;
        }

        if (!ok)
            return row;
    }
    return rows;
}

DelimitedTextBatchReader::Result DelimitedTextBatchReader::read(
    ReadBuffer & in, MutableColumns & columns, size_t max_rows, size_t max_bytes, BlockMissingValues * missing_values)
{
    Result result;

    /// No batch can be read with a limit in bytes if the size of a value has no bound, and without fields.
    /// The limit can be only for some of the rows of a block, so it is checked again later.
    const bool has_max_bytes = max_bytes != std::numeric_limits<size_t>::max();
    if ((has_max_bytes && !row_bytes_overhead) || file_columns.empty())
    {
        result.rows_to_read_one_by_one = MAX_ROWS_TO_READ_ONE_BY_ONE;
        return result;
    }

    if (in.eof())
        return result;

    const char * begin = in.position();
    buffer_end = in.buffer().end();
    if (static_cast<size_t>(buffer_end - begin) < BUFFER_SLACK + DelimitedTextFieldIndex::BLOCK_SIZE)
        return result;
    const char * end = buffer_end - BUFFER_SLACK;

    const size_t num_file_columns = file_columns.size();
    max_rows = std::min(max_rows, next_batch_rows);

    size_t rows = 0;
    switch (settings.format)
    {
        case Format::TSV: rows = index.buildTSV(begin, end, num_file_columns, max_rows, true); break;
        case Format::TSVRaw: rows = index.buildTSV(begin, end, num_file_columns, max_rows, false); break;
        case Format::CSV: rows = index.buildCSV(begin, end, num_file_columns, max_rows, settings.csv_delimiter); break;
    }

    const UInt32 * row_starts = index.getRowStarts();
    if (has_max_bytes)
    {
        while (rows && row_starts[rows] + rows * *row_bytes_overhead >= max_bytes)
            --rows;
    }

    /// The next row is not entirely in the buffer, or it is not what the index describes.
    /// The index of the following rows was built in vain, so it is not built for every one of such rows.
    if (!rows)
    {
        result.rows_to_read_one_by_one = rowsToReadOneByOne(next_rows_to_read_one_by_one);
        return result;
    }

    batch_begin = begin;
    field_buffer.reset();
    field_reader_threw = false;
    missing.clear();
    collect_missing = missing_values != nullptr;

    const size_t rows_before = columns.front()->size();
    const size_t stride = index.getFieldsPerRow();

    Fields fields;
    fields.base = begin;
    fields.stride = stride;

    size_t rows_read = rows;
    for (size_t i = 0; i < num_file_columns && rows_read; ++i)
    {
        const FileColumn & file_column = file_columns[i];
        fields.ends = index.getFieldEnds() + i;
        fields.flags = index.hasFlags() ? index.getFieldFlags() + i : nullptr;
        if (i == 0)
        {
            fields.begins = row_starts;
            fields.begins_stride = 1;
            fields.begins_shift = 0;
        }
        else
        {
            fields.begins = index.getFieldEnds() + i - 1;
            fields.begins_stride = stride;
            fields.begins_shift = 1;
        }

        if (file_column.column_index)
        {
            IColumn & column = *columns[*file_column.column_index];

            /// The columns of a block are the same objects for all its batches.
            bool is_column_for_kind = checked_columns[i] == &column;
            if (!is_column_for_kind && isColumnForKind(column, file_column))
            {
                checked_columns[i] = &column;
                is_column_for_kind = true;
            }

            if (is_column_for_kind) [[likely]]
            {
                rows_read = readColumn(column, file_column, fields, rows_read);
            }
            else
            {
                /// The column is not the one that the type usually has: it is filled only through its serialization.
                FileColumn generic_column = file_column;
                generic_column.kind = Kind::Generic;
                generic_column.is_nullable = false;
                rows_read = readColumn(column, generic_column, fields, rows_read);
            }
        }
        else if (settings.format == Format::TSV && fields.flags)
            rows_read = checkSkippedColumn(fields, rows_read);
    }

    /// A batch was worth trying if it has read enough rows, or all the rows it was asked for. A batch of a few rows
    /// before a row that cannot be in a batch is not: if every batch is like that, most of the rows are read one by one.
    if (rows_read >= MIN_ROWS_IN_BATCH || rows_read == max_rows)
        next_rows_to_read_one_by_one = 1;

    fields_since_exception += rows_read * num_file_columns;

    if (rows_read < rows)
    {
        /// The columns before the one with the field that ended the batch have more values.
        for (const FileColumn & file_column : file_columns)
        {
            if (!file_column.column_index)
                continue;
            IColumn & column = *columns[*file_column.column_index];
            if (column.size() > rows_before + rows_read)
                column.popBack(column.size() - (rows_before + rows_read));
        }

        if (field_reader_threw)
        {
            /// The same for the exceptions: if the batches do not read enough between them, most of the rows
            /// are read one by one, so that most of the exceptions are thrown once, by the reader of rows.
            if (fields_since_exception >= MIN_FIELDS_BETWEEN_EXCEPTIONS)
                next_rows_to_read_one_by_one_after_exception = 1;
            fields_since_exception = 0;
            result.rows_to_read_one_by_one = rowsToReadOneByOne(next_rows_to_read_one_by_one_after_exception);
        }
        else
            result.rows_to_read_one_by_one = rowsToReadOneByOne(next_rows_to_read_one_by_one);

        next_batch_rows = std::max(rows_read, MIN_ROWS_IN_BATCH);
    }
    else
        next_batch_rows = std::min(next_batch_rows * 2, batch_rows);

    if (!rows_read)
        return result;

    for (size_t column_index : not_presented_columns)
    {
        IColumn & column = *columns[column_index];
        const IDataType & type = *data_types[column_index];
        if (type.isDefaultInsertTrivial())
            column.insertManyDefaults(rows_read);
        else
            for (size_t row = 0; row < rows_read; ++row)
                type.insertDefaultInto(column);

        if (missing_values)
            for (size_t row = 0; row < rows_read; ++row)
                missing_values->setBit(column_index, rows_before + row);
    }

    /// The rows of a column are in ascending order, as `setBit` needs.
    if (missing_values)
        for (const auto & [column_index, row] : missing)
            if (row < rows_read)
                missing_values->setBit(column_index, rows_before + row);

    in.position() = const_cast<char *>(begin) + row_starts[rows_read];

    result.rows = rows_read;
    const size_t offset_of_batch = begin - in.buffer().begin();
    result.offset_of_last_row = offset_of_batch + row_starts[rows_read - 1];
    if (rows_read > 1)
        result.offset_of_previous_row = offset_of_batch + row_starts[rows_read - 2];
    return result;
}

}
