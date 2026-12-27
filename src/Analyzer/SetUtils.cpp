#include <Analyzer/SetUtils.h>

#include <Core/Block.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatSettings.h>

#include <Interpreters/Set.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/convertColumnToType.h>

#include <base/arithmeticOverflow.h>

#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/StringUtils.h>
#include <Common/assert_cast.h>
#include <Common/Exception.h>

#include <algorithm>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
extern const int INCORRECT_ELEMENT_OF_SET;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int UNKNOWN_ELEMENT_OF_ENUM;
}

namespace
{

/// Unwrap Nullable to get to the underlying Tuple type.
/// Also unwrap LowCardinality for robustness, even though LowCardinality(Tuple) is not supported.
const DataTypeTuple * getTupleType(const DataTypePtr & type)
{
    const IDataType * current = type.get();

    if (const auto * lc_type = typeid_cast<const DataTypeLowCardinality *>(current))
        current = lc_type->getDictionaryType().get();

    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(current))
        current = nullable_type->getNestedType().get();

    return typeid_cast<const DataTypeTuple *>(current);
}

size_t getCompoundTypeDepth(const IDataType & type)
{
    size_t depth = 0;

    const IDataType * current_type = &type;

    while (true)
    {
        if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(current_type))
        {
            current_type = nullable_type->getNestedType().get();
            continue;
        }

        WhichDataType which_type(*current_type);

        if (which_type.isArray())
        {
            current_type = assert_cast<const DataTypeArray &>(*current_type).getNestedType().get();
            ++depth;
        }
        else if (which_type.isTuple())
        {
            const auto & tuple_elements = assert_cast<const DataTypeTuple &>(*current_type).getElements();
            ++depth;
            if (tuple_elements.empty())
                break;
            current_type = tuple_elements.front().get();
        }
        else
        {
            break;
        }
    }

    return depth;
}

/// A date and time in the format `YYYY-MM-DD hh:mm:ss[.fraction]` (or with `T` between the date and the time),
/// with each component validated: a calendar date of a year from 0 to 9999 and a time of day.
struct DateAndTime
{
    Int16 year = 0;
    UInt8 month = 0;
    UInt8 day = 0;
    UInt8 hour = 0;
    UInt8 minute = 0;
    UInt8 second = 0;
    /// Whether the fractional part of the second is not zero.
    bool has_fraction = false;
};

std::optional<DateAndTime> parseDateAndTime(std::string_view text)
{
    static constexpr std::string_view pattern = "dddd-dd-dd dd:dd:dd";
    if (text.size() < pattern.size())
        return std::nullopt;

    for (size_t i = 0; i < pattern.size(); ++i)
    {
        const char c = text[i];
        const char expected = pattern[i];
        const bool matches = expected == 'd' ? isNumericASCII(c) : (expected == ' ' ? (c == ' ' || c == 'T') : c == expected);
        if (!matches)
            return std::nullopt;
    }

    auto number = [&](size_t pos, size_t length)
    {
        UInt32 res = 0;
        for (size_t i = pos; i < pos + length; ++i)
            res = res * 10 + (text[i] - '0');
        return res;
    };

    DateAndTime res;
    res.year = static_cast<Int16>(number(0, 4));
    res.month = static_cast<UInt8>(number(5, 2));
    res.day = static_cast<UInt8>(number(8, 2));
    res.hour = static_cast<UInt8>(number(11, 2));
    res.minute = static_cast<UInt8>(number(14, 2));
    res.second = static_cast<UInt8>(number(17, 2));

    std::string_view rest = text.substr(pattern.size());
    if (!rest.empty())
    {
        if (rest.size() < 2 || rest[0] != '.')
            return std::nullopt;
        for (char c : rest.substr(1))
        {
            if (!isNumericASCII(c))
                return std::nullopt;
            res.has_fraction = res.has_fraction || c != '0';
        }
    }

    if (res.month < 1 || res.month > 12 || res.day < 1 || res.hour > 23 || res.minute > 59 || res.second > 59)
        return std::nullopt;

    static constexpr UInt8 days_in_month[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    const bool is_leap_year = (res.year % 4 == 0 && res.year % 100 != 0) || res.year % 400 == 0;
    if (res.day > days_in_month[res.month - 1] + (res.month == 2 && is_leap_year))
        return std::nullopt;

    return res;
}

/// A `Date`/`Date32` element of a set can also be specified as a string containing a date and time,
/// consistently with the comparison of a `Date`/`Date32` with a `DateTime64` (see `compareDateOrDateTimeColumnWithConstantDateTime64`
/// in `FunctionsComparison.h`): a date is equal to a time point if the start of the date in the time zone is that time point.
/// The default time zone is used, as for a `DateTime64` literal.
///
/// Returns `std::nullopt` if `text` is not a date and time. Otherwise, returns all the values of `to_type` equal to the time point.
/// There can be none (e.g. for `'2026-01-01 12:00:00'`), then the element is excluded from the set, like other values that do not
/// represent any possible value of the type of the filtered column (see `convertColumnToTypeCheckEnum`). There can be more than one,
/// because the conversion of a date to the start of the day is not injective: a day skipped in a time zone starts at the same time point
/// as the next day, and a `Date` before the start of the Unix epoch in the time zone is saturated.
std::optional<ColumnPtr> convertDateAndTimeStringToDates(std::string_view text, const DataTypePtr & to_type, const IDataType & to_type_not_null)
{
    const auto date_and_time = parseDateAndTime(text);
    if (!date_and_time)
        return std::nullopt;

    MutableColumnPtr dates = to_type->createColumn();

    /// The start of a date is always a whole second.
    if (date_and_time->has_fraction)
        return ColumnPtr(std::move(dates));

    const DateLUTImpl & time_zone = DateLUT::instance();
    const auto time_point = time_zone.tryToMakeDateTime(
        date_and_time->year, date_and_time->month, date_and_time->day, date_and_time->hour, date_and_time->minute, date_and_time->second);
    if (!time_point)
        return ColumnPtr(std::move(dates));

    const Int64 seconds = *time_point;

    /// The start of a date does not decrease with the date, so the dates equal to the time point are a range.
    /// Finds the first date in [begin, end) whose start satisfies the condition, which is false up to some date and true for the rest.
    auto first_date_satisfying = [](Int64 begin, Int64 end, auto && condition)
    {
        while (begin < end)
        {
            const Int64 middle = begin + (end - begin) / 2;
            if (condition(middle))
                end = middle;
            else
                begin = middle + 1;
        }
        return begin;
    };

    auto insert_dates = [&](Int64 begin, Int64 end, auto && start_of_date)
    {
        const Int64 equal_begin = first_date_satisfying(begin, end, [&](Int64 date) { return start_of_date(date) >= seconds; });
        const Int64 equal_end = first_date_satisfying(equal_begin, end, [&](Int64 date) { return start_of_date(date) > seconds; });
        for (Int64 date = equal_begin; date < equal_end; ++date)
            dates->insert(WhichDataType(to_type_not_null).isDate32() ? Field(date) : Field(static_cast<UInt64>(date)));
    };

    /// The same conversions of a date to the start of the day as in `ToDateTime64Transform`, both ends of the ranges are inclusive.
    if (WhichDataType(to_type_not_null).isDate32())
        insert_dates(DATE_LUT_MIN_EXTEND_DAY_NUM, Int64{DATE_LUT_MAX_EXTEND_DAY_NUM} + 1, [&](Int64 date)
        {
            return static_cast<Int64>(time_zone.fromDayNum(ExtendedDayNum(static_cast<Int32>(date))));
        });
    else
        insert_dates(0, Int64{std::numeric_limits<UInt16>::max()} + 1, [&](Int64 date)
        {
            return static_cast<Int64>(time_zone.fromDayNum(DayNum(static_cast<UInt16>(date))));
        });

    return ColumnPtr(std::move(dates));
}

/// A single set member as a size-1 column of `type` (its value is at row 0).
struct SetMember
{
    ColumnPtr column;
    DataTypePtr type;
};
using SetMembers = std::vector<SetMember>;

/// Column-native twin of the previous `convertFieldToTypeCheckEnum`. Converts row 0 of the size-1
/// `member` column of type `from_type` into `to_type` with `strict=true` (so values not exactly
/// representable in `to_type` are excluded from the set - e.g. `33.33 :: Decimal(9,2)` for a
/// `Decimal(9,1)` column). Returns:
///   - `std::nullopt` to SKIP the member: not representable (`convertColumnToTypeOrNull` returned {}),
///     or an unknown enum literal when `forbid_unknown_enum_values` is false;
///   - otherwise a column of `to_type` with the values equal to the member: one value, which may be NULL
///     for a genuine NULL member, or several values for a string with a date and time converted
///     to `Date`/`Date32` (see `convertDateAndTimeStringToDates`).
std::optional<ColumnPtr> convertColumnToTypeCheckEnum(
    const IColumn & member, const DataTypePtr & from_type, const DataTypePtr & to_type, bool forbid_unknown_enum_values)
{
    if (isString(removeNullable(from_type)) && !member.isNullAt(0))
    {
        const IDataType * to_type_not_null = to_type.get();
        if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(to_type_not_null))
            to_type_not_null = nullable_type->getNestedType().get();

        if (WhichDataType(*to_type_not_null).isDateOrDate32())
        {
            ColumnPtr result = tryConvertColumnToTypeOrNull(member, from_type, to_type, {}, /*strict=*/ true);
            if (result)
                return result;

            /// The string cannot be parsed as `Date`/`Date32`, e.g. it contains a date with a time: '2026-01-01 00:00:00'.
            if (auto dates = convertDateAndTimeStringToDates(member.getDataAt(0), to_type, *to_type_not_null))
            {
                if ((*dates)->empty())
                    return std::nullopt;
                return dates;
            }

            /// Not a date and time either: the conversion below reports the original error.
        }
    }

    try
    {
        ColumnPtr result = convertColumnToTypeOrNull(member, from_type, to_type, {}, /*strict=*/true);
        if (!result)
            return std::nullopt;
        return result;
    }
    catch (const Exception & e)
    {
        if (!forbid_unknown_enum_values && isEnum(to_type) && e.code() == ErrorCodes::UNKNOWN_ELEMENT_OF_ENUM)
            return std::nullopt;
        throw;
    }
}

/// The converted elements of a tuple member (see `convertColumnToTypeCheckEnum`) can have several values each.
/// Returns the columns of all combinations of the values, one per element, and their number.
size_t expandCombinations(Columns & elements)
{
    size_t total = 1;
    for (const auto & element : elements)
    {
        if (common::mulOverflow(total, element->size(), total))
            throw Exception(ErrorCodes::INCORRECT_ELEMENT_OF_SET,
                "Too many combinations of the values of the elements of a tuple in the set: the product of their numbers overflows");
    }

    if (total == 1)
        return total;

    /// Each value of an element is repeated `repeat` times, then the sequence is repeated for the values of the previous elements.
    size_t repeat = total;
    for (auto & element : elements)
    {
        const size_t size = element->size();
        repeat /= size;
        MutableColumnPtr expanded = element->cloneEmpty();
        expanded->reserve(total);
        for (size_t i = 0; i < total; ++i)
            expanded->insertFrom(*element, (i / repeat) % size);
        element = std::move(expanded);
    }
    return total;
}

/// Whether a whole `source`-typed column can be converted to `lhs_type` with one accurate batch cast
/// instead of per-element conversion: both must be plain native numbers (no
/// `Bool`/`Decimal`/`Enum`/`Nullable`/wide-int). This is exactly the case where
/// `castColumnAccurateOrNull` provably matches the strict per-element `convertColumnToType` (pinned by
/// `gtest_convert_column_to_type`).
bool nativeBatchApplicable(const DataTypePtr & source_type, const DataTypePtr & lhs_type)
{
    return isNativeNumber(source_type) && isNativeNumber(lhs_type) && !isBool(source_type) && !isBool(lhs_type)
        && !isSimpleAggregateFunctionOfBool(*lhs_type);
}

/// Build an `IColumn::filter` (1 = keep) that drops the NULL rows of `null_map` (keeps row `i` where
/// `null_map[i] == 0`); `kept` receives the number of kept rows.
IColumn::Filter keepNotNullFilter(NullMapView null_map, size_t & kept)
{
    IColumn::Filter filter(null_map.size());
    kept = 0;
    for (size_t i = 0, n = null_map.size(); i < n; ++i)
    {
        filter[i] = null_map[i] ? 0 : 1;
        kept += filter[i];
    }
    return filter;
}

/// Fast path for a single native-number key whose members are separate size-1 columns (e.g. a `Tuple`
/// collection): gather them into one column, cast once, and drop the not-representable rows with a
/// single `IColumn::filter`. Returns nullopt (caller uses the per-member loop) unless the target and
/// every member are plain native numbers and the members share one type or are integers that `UInt64`
/// or `Int64` holds exactly, so no reordering or behavior change can leak in. For an `Array` collection
/// the elements are already contiguous, so `build_from_array` converts the data column directly and
/// never reaches here.
std::optional<ColumnPtr> tryConvertNativeNumberMembersBatch(const SetMembers & members, const DataTypePtr & lhs_type)
{
    if (!isNativeNumber(lhs_type) || isBool(lhs_type))
        return std::nullopt;

    if (members.empty())
        return ColumnPtr(lhs_type->createColumn());

    DataTypePtr source_type = members.front().type;
    bool same_type = true;
    bool all_unsigned = true;
    bool all_fit_int64 = true;
    for (const auto & member : members)
    {
        if (!nativeBatchApplicable(member.type, lhs_type))
            return std::nullopt;
        WhichDataType which(member.type);
        same_type = same_type && member.type->equals(*source_type);
        all_unsigned = all_unsigned && which.isNativeUInt();
        all_fit_int64 = all_fit_int64 && (which.isNativeInt() || (which.isNativeUInt() && !which.isUInt64()));
    }

    MutableColumnPtr gathered;
    if (same_type)
    {
        /// Gather the size-1 member columns into one column of the (homogeneous) source type. This is a
        /// plain copy - no conversion - so the single accurate cast carries all the per-element cost.
        gathered = source_type->createColumn();
        gathered->reserve(members.size());
        for (const auto & member : members)
            gathered->insertRangeFrom(*member.column, 0, 1);
    }
    else if (all_unsigned)
    {
        auto column = ColumnUInt64::create();
        column->reserve(members.size());
        for (const auto & member : members)
            column->insertValue(member.column->getUInt(0));
        gathered = std::move(column);
        source_type = make_intrusive<DataTypeUInt64>();
    }
    else if (all_fit_int64)
    {
        auto column = ColumnInt64::create();
        column->reserve(members.size());
        for (const auto & member : members)
            column->insertValue(member.column->getInt(0));
        gathered = std::move(column);
        source_type = make_intrusive<DataTypeInt64>();
    }
    else
        return std::nullopt;

    ColumnPtr casted = castColumnAccurateOrNull({std::move(gathered), source_type, ""}, lhs_type);
    casted = casted->convertToFullColumnIfConst();
    const auto & nullable = assert_cast<const ColumnNullable &>(*casted);

    auto null_map = nullable.tryGetNullMapData();
    if (!null_map)
        return nullable.getNestedColumnPtr();

    size_t kept = 0;
    IColumn::Filter filter = keepNotNullFilter(*null_map, kept);
    return nullable.getNestedColumn().filter(filter, kept);
}

/// Unwrap a non-NULL member column down to its `ColumnTuple` (the member holds a Tuple value at row 0).
const ColumnTuple & getMemberTuple(const ColumnPtr & member_column, ColumnPtr & holder)
{
    holder = member_column->convertToFullColumnIfConst();
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(holder.get()))
        holder = nullable->getNestedColumnPtr();
    return assert_cast<const ColumnTuple &>(*holder);
}

/// Build the converted set columns from the set members (each a size-1 column). Column-native
/// counterpart of the previous `Field`-based `createBlockFromCollection`.
///
/// members can be:
/// - single-key: [1], [2], [3] (each member a scalar), or Tuple members for a `Nullable(Tuple)` LHS;
/// - multi-key: each member a Tuple that is unpacked into `lhs_unpacked_types.size()` columns.
ColumnsWithTypeAndName createBlockFromCollection(
    const SetMembers & members, const DataTypes & lhs_unpacked_types, GetSetElementParams params)
{
    size_t num_elements = lhs_unpacked_types.size();

    /// Fast path: single key column (lhs_unpacked_types.size() == 1)
    /// Special-case `Nullable(Tuple(...))`; otherwise generic scalar conversion.
    if (num_elements == 1)
    {
        const auto & lhs_type = lhs_unpacked_types[0];

        /// For `Nullable(Tuple(...))` we process tuple members element-by-element:
        /// - to correctly skip unknown enum literals when `validate_enum_literals_in_operators = 0`
        /// - to skip members with a NULL field that the key's non-nullable field cannot hold; a NULL field
        ///   that the key can hold is part of the key value in either `transform_null_in` mode, as in `Set`
        const auto * lhs_nullable = typeid_cast<const DataTypeNullable *>(lhs_type.get());
        const auto * lhs_tuple = lhs_nullable ? typeid_cast<const DataTypeTuple *>(lhs_nullable->getNestedType().get()) : nullptr;

        /// Nullable(Tuple(...)) case
        if (lhs_tuple)
        {
            const auto & lhs_tuple_element_types = lhs_tuple->getElements();
            MutableColumnPtr column = lhs_type->createColumn();
            column->reserve(members.size());
            auto & nullable_column = assert_cast<ColumnNullable &>(*column);

            for (const auto & member : members)
            {
                /// The NULL can be of any type but that's okay
                if (member.column->isNullAt(0))
                {
                    if (params.transform_null_in)
                        column->insert(Null{});
                    continue;
                }

                const DataTypeTuple * rhs_tuple_type = getTupleType(member.type);
                if (!rhs_tuple_type)
                    throw Exception(ErrorCodes::INCORRECT_ELEMENT_OF_SET,
                        "Invalid element type in set. Expected Tuple, got {}", member.type->getName());

                const DataTypes & rhs_tuple_element_types = rhs_tuple_type->getElements();

                if (rhs_tuple_element_types.size() != lhs_tuple_element_types.size())
                    throw Exception(
                        ErrorCodes::INCORRECT_ELEMENT_OF_SET,
                        "Incorrect size of tuple in set: {} instead of {}",
                        rhs_tuple_element_types.size(),
                        lhs_tuple_element_types.size());

                ColumnPtr member_holder;
                const ColumnTuple & member_tuple = getMemberTuple(member.column, member_holder);

                Columns converted_elements;
                converted_elements.reserve(rhs_tuple_element_types.size());

                bool skip_tuple_value = false;
                for (size_t i = 0; i < rhs_tuple_element_types.size(); ++i)
                {
                    auto converted = convertColumnToTypeCheckEnum(
                        *member_tuple.getColumnPtr(i),
                        rhs_tuple_element_types[i],
                        lhs_tuple_element_types[i],
                        params.forbid_unknown_enum_values);

                    /// `convertColumnToTypeCheckEnum` reports a value that the field cannot hold,
                    /// including a NULL in a non-nullable field, as not representable.
                    if (!converted)
                    {
                        skip_tuple_value = true;
                        break;
                    }

                    converted_elements.push_back(std::move(*converted));
                }

                if (skip_tuple_value)
                    continue;

                /// `ColumnTuple::create` rejects a zero-column tuple, so an empty `Nullable(Tuple())`
                /// element is inserted as a default (empty) tuple row directly.
                if (converted_elements.empty())
                {
                    nullable_column.getNestedColumn().insertDefault();
                    nullable_column.getNullMapData().push_back(UInt8(0));
                }
                else
                {
                    const size_t num_values = expandCombinations(converted_elements);
                    auto tuple_column = ColumnTuple::create(std::move(converted_elements));
                    nullable_column.getNestedColumn().insertRangeFrom(*tuple_column, 0, num_values);
                    nullable_column.getNullMapData().resize_fill(nullable_column.getNullMapData().size() + num_values, UInt8(0));
                }
            }

            ColumnsWithTypeAndName res(1);
            res[0].type = lhs_type;
            res[0].column = std::move(column);
            return res;
        }

        /// Generic single-key column (all cases except `Nullable(Tuple(...))`, e.g. T / Nullable(T) / Tuple() / Tuple(T))
        /// Fast path: native-number members -> one batch cast + a single filter.
        if (auto fast = tryConvertNativeNumberMembersBatch(members, lhs_type))
        {
            ColumnsWithTypeAndName res(1);
            res[0].type = lhs_type;
            res[0].column = std::move(*fast);
            return res;
        }

        MutableColumnPtr column = lhs_type->createColumn();
        column->reserve(members.size());
        for (const auto & member : members)
        {
            auto converted = convertColumnToTypeCheckEnum(*member.column, member.type, lhs_type, params.forbid_unknown_enum_values);

            bool need_insert_null = params.transform_null_in && canContainNull(*lhs_type);
            if (converted && (!(*converted)->isNullAt(0) || need_insert_null))
                column->insertRangeFrom(**converted, 0, (*converted)->size());
        }

        ColumnsWithTypeAndName res(1);
        res[0].type = lhs_type;
        res[0].column = std::move(column);
        return res;
    }

    MutableColumns columns(num_elements);
    for (size_t i = 0; i < num_elements; ++i)
    {
        columns[i] = lhs_unpacked_types[i]->createColumn();
        columns[i]->reserve(members.size());
    }

    Columns converted_row(num_elements);

    for (const auto & member : members)
    {
        if (member.column->isNullAt(0))
            continue;

        const DataTypeTuple * tuple_type = getTupleType(member.type);
        if (!tuple_type)
            throw Exception(ErrorCodes::INCORRECT_ELEMENT_OF_SET,
                "Invalid element type in set. Expected Tuple, got {}", member.type->getName());

        const DataTypes & rhs_element_unpacked_types = tuple_type->getElements();

        if (rhs_element_unpacked_types.size() != num_elements)
            throw Exception(
                ErrorCodes::INCORRECT_ELEMENT_OF_SET,
                "Incorrect size of tuple in set: {} instead of {}", rhs_element_unpacked_types.size(), num_elements);

        ColumnPtr member_holder;
        const ColumnTuple & member_tuple = getMemberTuple(member.column, member_holder);

        size_t i = 0;
        for (; i < num_elements; ++i)
        {
            auto converted = convertColumnToTypeCheckEnum(
                *member_tuple.getColumnPtr(i), rhs_element_unpacked_types[i], lhs_unpacked_types[i], params.forbid_unknown_enum_values);
            if (!converted)
                break;

            bool need_insert_null = params.transform_null_in && canContainNull(*lhs_unpacked_types[i]);
            if ((*converted)->isNullAt(0) && !need_insert_null)
                break;

            converted_row[i] = std::move(*converted);
        }

        if (i == num_elements)
        {
            const size_t num_values = expandCombinations(converted_row);
            for (i = 0; i < num_elements; ++i)
                columns[i]->insertRangeFrom(*converted_row[i], 0, num_values);
        }
    }

    ColumnsWithTypeAndName res(num_elements);
    for (size_t i = 0; i < num_elements; ++i)
    {
        res[i].type = lhs_unpacked_types[i];
        res[i].column = std::move(columns[i]);
    }

    return res;
}

/// Build set members from an `Array` collection column (size-1, holds one array): the members are the
/// array's elements, all of the array's nested type.
SetMembers membersFromArray(const ColumnPtr & rhs_column, const DataTypePtr & array_type)
{
    const auto & nested_type = assert_cast<const DataTypeArray &>(*array_type).getNestedType();
    ColumnPtr full = rhs_column->convertToFullColumnIfConst();
    const auto & array_column = assert_cast<const ColumnArray &>(*full);
    const ColumnPtr & elements = array_column.getDataPtr();

    SetMembers members;
    size_t size = elements->size();
    members.reserve(size);
    for (size_t i = 0; i < size; ++i)
        members.push_back({elements->cut(i, 1), nested_type});
    return members;
}

/// Single native key (`x IN [...]`): batch-convert the whole key column with one accurate cast, then
/// emit the set column honoring NULLs. `source` is the (non-nullable) native value column and
/// `element_null` (may be null) marks genuine NULL array elements - i.e. a `Nullable(native)` element
/// type. `source_type`/`lhs_type` may be `Nullable`; only their inner native types matter for the cast.
///
/// Per row, matching the general per-element single-key loop exactly:
///   - genuine NULL element -> insert NULL iff `transform_null_in` and the target is nullable, else skip;
///   - not-representable value (NULL in the accurate-cast result) -> skip;
///   - otherwise -> insert the converted value.
ColumnPtr buildSingleNativeKey(
    const ColumnPtr & source, const DataTypePtr & source_type, const DataTypePtr & lhs_type,
    const std::optional<NullMapView> & element_null, bool transform_null_in)
{
    ColumnPtr casted = castColumnAccurateOrNull({source, removeNullable(source_type), ""}, removeNullable(lhs_type));
    casted = casted->convertToFullColumnIfConst();
    const auto & casted_nullable = assert_cast<const ColumnNullable &>(*casted);
    const UInt8 * casted_null = casted_nullable.getNullMapRawDataOrZeros();

    const size_t n = source->size();
    const bool lhs_nullable = lhs_type->isNullable();

    /// Build the keep filter (and, for a nullable target, the result null-map) in one pass, then apply a
    /// single vectorized `filter`. This mirrors the general per-element loop: a genuine NULL element is
    /// kept as NULL iff `transform_null_in` and the target is nullable (else dropped); a not-representable
    /// value (NULL in the accurate cast) is dropped; otherwise the converted value is kept.
    IColumn::Filter keep(n);
    auto result_null_map = lhs_nullable ? ColumnUInt8::create() : ColumnUInt8::MutablePtr{};
    NullMap * result_null_data = result_null_map ? &result_null_map->getData() : nullptr;
    size_t kept = 0;
    for (size_t row = 0; row < n; ++row)
    {
        const bool genuine_null = element_null && (*element_null)[row];
        UInt8 k = genuine_null ? static_cast<UInt8>(transform_null_in && lhs_nullable) : static_cast<UInt8>(!casted_null[row]);
        keep[row] = k;
        if (k)
        {
            ++kept;
            if (result_null_data)
                result_null_data->push_back(static_cast<UInt8>(genuine_null));
        }
    }

    ColumnPtr nested_kept = casted_nullable.getNestedColumn().filter(keep, kept);
    if (!lhs_nullable)
        return nested_kept;
    return ColumnNullable::create(nested_kept, std::move(result_null_map));
}

/// Batch-convert `k > 1` parallel source key columns (each `n` rows) into `target_types` with one
/// accurate cast per key, then keep only the rows where every key converts. Precondition: every
/// `nativeBatchApplicable(source_types[j], target_types[j])` (in particular every target is a
/// non-nullable native number).
///
/// A set row (one key tuple) is kept iff it is not an array-element NULL (`element_null`, for an
/// `Array(Nullable(Tuple))` RHS; may be null) and every key value is exactly representable in its target
/// (a NULL in the accurate-cast result means not-representable; native targets are non-nullable so
/// `transform_null_in` never keeps a NULL). This matches the general per-element multi-key loop exactly,
/// but converts each key column as a whole instead of cutting per element.
ColumnsWithTypeAndName buildNativeKeysBatch(
    const Columns & sources, const DataTypes & source_types, const DataTypes & target_types,
    const std::optional<NullMapView> & element_null)
{
    const size_t k = sources.size();
    const size_t n = sources.empty() ? 0 : sources[0]->size();

    std::vector<const ColumnNullable *> casted(k);
    Columns casted_holder(k);
    for (size_t j = 0; j < k; ++j)
    {
        ColumnPtr c = castColumnAccurateOrNull({sources[j], source_types[j], ""}, target_types[j]);
        casted_holder[j] = c->convertToFullColumnIfConst();
        casted[j] = &assert_cast<const ColumnNullable &>(*casted_holder[j]);
    }

    /// Build one shared keep filter (a row/tuple is kept iff it is not an array-element NULL and every
    /// key is representable), then apply a single vectorized `filter` per key column.
    IColumn::Filter keep(n);
    size_t kept = 0;
    for (size_t row = 0; row < n; ++row)
    {
        bool drop = element_null && (*element_null)[row];
        for (size_t j = 0; !drop && j < k; ++j)
            drop = casted[j]->isNullAt(row);
        keep[row] = drop ? 0 : 1;
        kept += keep[row];
    }

    ColumnsWithTypeAndName res(k);
    for (size_t j = 0; j < k; ++j)
    {
        res[j].type = target_types[j];
        res[j].column = casted[j]->getNestedColumn().filter(keep, kept);
    }
    return res;
}

/// Columnar fast path for an `Array` RHS whose key columns are all native numbers - single scalar key
/// (`x IN [...]`, including a `Nullable` element type and/or a `Nullable` key) or a multi-column key over
/// an array of tuples (`(a, b) IN [(1, 2), (3, 4)]`). Because an `Array` is homogeneous, every element
/// shares one nested type, so the `k` key values are already laid out as `k` contiguous columns (the
/// array's data column, or the sub-columns of its data `Tuple`) - converted directly, without
/// `membersFromArray` cutting each element into a size-1 column. Returns nullopt (caller uses the general
/// per-element path, preserving its exact errors) unless every target key column is native (ignoring an
/// outer `Nullable`) and the RHS shape lines up.
std::optional<ColumnsWithTypeAndName> tryBuildFromNativeArray(
    const ColumnPtr & rhs_column, const DataTypePtr & nested_type, const DataTypes & lhs_unpacked_types,
    GetSetElementParams params)
{
    const size_t k = lhs_unpacked_types.size();

    ColumnPtr full = rhs_column->convertToFullColumnIfConst();
    const ColumnPtr & data = assert_cast<const ColumnArray &>(*full).getDataPtr();

    if (k == 1)
    {
        /// Single scalar key: the array's data column is the only key column. Multi-key handling below
        /// requires non-nullable native keys, but a single key can be `Nullable` on either side - the
        /// per-row NULL policy is handled by `buildSingleNativeKey`.
        const DataTypePtr & lhs_type = lhs_unpacked_types[0];
        if (!nativeBatchApplicable(removeNullable(nested_type), removeNullable(lhs_type)))
            return std::nullopt;

        /// Unwrap a `Nullable` element type into the inner native column + the element null-map.
        ColumnPtr source = data;
        std::optional<NullMapView> element_null;
        if (const auto * nullable = typeid_cast<const ColumnNullable *>(data.get()))
        {
            element_null = nullable->tryGetNullMapData();
            source = nullable->getNestedColumnPtr();
        }

        return ColumnsWithTypeAndName{{buildSingleNativeKey(source, nested_type, lhs_type, element_null, params.transform_null_in), lhs_type, ""}};
    }

    {
        Columns sources;
        DataTypes source_types;
        std::optional<NullMapView> element_null;
        /// Multi-column key: the elements must be tuples of matching arity, all key columns native.
        DataTypePtr inner = nested_type;
        if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(inner.get()))
            inner = nullable_type->getNestedType();
        const auto * tuple_type = typeid_cast<const DataTypeTuple *>(inner.get());
        if (!tuple_type)
            return std::nullopt;

        const auto & element_types = tuple_type->getElements();
        if (element_types.size() != k)
            return std::nullopt;
        for (size_t j = 0; j < k; ++j)
            if (!nativeBatchApplicable(element_types[j], lhs_unpacked_types[j]))
                return std::nullopt;

        const IColumn * data_col = data.get();
        if (const auto * nullable = typeid_cast<const ColumnNullable *>(data_col))
        {
            element_null = nullable->tryGetNullMapData();
            data_col = &nullable->getNestedColumn();
        }
        const auto & tuple_column = assert_cast<const ColumnTuple &>(*data_col);

        sources.reserve(k);
        source_types.reserve(k);
        for (size_t j = 0; j < k; ++j)
        {
            sources.push_back(tuple_column.getColumnPtr(j));
            source_types.push_back(element_types[j]);
        }

        return buildNativeKeysBatch(sources, source_types, lhs_unpacked_types, element_null);
    }
}

/// Build set members from a `Tuple` collection column (size-1, holds one tuple): the members are the
/// tuple's elements (each a size-1 column), with the tuple element types.
SetMembers membersFromTuple(const ColumnPtr & rhs_column, const DataTypePtr & tuple_type)
{
    const auto & element_types = assert_cast<const DataTypeTuple &>(*tuple_type).getElements();
    ColumnPtr full = rhs_column->convertToFullColumnIfConst();
    const auto & tuple_column = assert_cast<const ColumnTuple &>(*full);

    SetMembers members;
    members.reserve(element_types.size());
    for (size_t i = 0; i < element_types.size(); ++i)
        members.push_back({tuple_column.getColumnPtr(i), element_types[i]});
    return members;
}

/// A single-value collection: the RHS itself is the only member.
SetMembers membersFromSingleValue(const ColumnPtr & rhs_column, const DataTypePtr & rhs_type)
{
    return {{rhs_column->convertToFullColumnIfConst(), rhs_type}};
}

/// Whether any element of the collection column (Array or Tuple) is NULL.
bool columnCollectionHasNull(const ColumnPtr & rhs_column, WhichDataType rhs_which_type)
{
    ColumnPtr full = rhs_column->convertToFullColumnIfConst();
    if (rhs_which_type.isArray())
    {
        const auto & elements = assert_cast<const ColumnArray &>(*full).getData();
        for (size_t i = 0, size = elements.size(); i < size; ++i)
            if (elements.isNullAt(i))
                return true;
        return false;
    }
    if (rhs_which_type.isTuple())
    {
        const auto & tuple = assert_cast<const ColumnTuple &>(*full);
        for (size_t i = 0, size = tuple.tupleSize(); i < size; ++i)
            if (tuple.getColumn(i).isNullAt(0))
                return true;
        return false;
    }
    return false;
}

/// Whether any non-NULL element of the collection (Array or Tuple) holds a Tuple value.
/// A column's elements are homogeneously typed, so "is a Tuple" is a type check on the element type;
/// but the value must also be non-NULL to match the `Field`-based version, where a NULL value has
/// `Field::Types::Null` (not `Tuple`) regardless of the declared element type.
bool columnCollectionHasTuple(const ColumnPtr & rhs_column, const DataTypePtr & rhs_type, WhichDataType rhs_which_type)
{
    ColumnPtr full = rhs_column->convertToFullColumnIfConst();
    if (rhs_which_type.isArray())
    {
        if (getTupleType(assert_cast<const DataTypeArray &>(*rhs_type).getNestedType()) == nullptr)
            return false;
        const auto & elements = assert_cast<const ColumnArray &>(*full).getData();
        for (size_t i = 0, size = elements.size(); i < size; ++i)
            if (!elements.isNullAt(i))
                return true;
        return false;
    }
    if (rhs_which_type.isTuple())
    {
        const auto & element_types = assert_cast<const DataTypeTuple &>(*rhs_type).getElements();
        const auto & tuple = assert_cast<const ColumnTuple &>(*full);
        for (size_t i = 0, size = tuple.tupleSize(); i < size; ++i)
            if (getTupleType(element_types[i]) != nullptr && !tuple.getColumn(i).isNullAt(0))
                return true;
    }
    return false;
}

}

DataTypes getInKeyColumnTypes(const DataTypePtr & lhs_type)
{
    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(lhs_type.get()); tuple_type && tuple_type->getElements().size() > 1)
        return tuple_type->getElements();
    return {lhs_type};
}

bool nullableTupleKeyCanHoldAllNullTuple(const DataTypeTuple & key_tuple_type, size_t rhs_tuple_size)
{
    const auto & elements = key_tuple_type.getElements();
    return elements.size() == rhs_tuple_size
        && std::ranges::all_of(elements, [](const auto & element) { return canContainNull(*element); });
}

/// Format: lhs IN rhs
/// Explanation of the setting: `transform_null_in`. First of all, it is only applicable if the lhs is nullable.
/// Then if lhs is nullable and `transform_null_in` is true, then NULLs from rhs are inserted into the result set as well.
/// Whereas, if `transform_null_in` is false, we pretend NULLs are not present in rhs at all: a NULL member,
/// or a NULL element of a member of a multi-column key (a plain `Tuple` lhs with several elements is
/// unpacked into one key column per element). A NULL field of a `Nullable(Tuple)` or single-element tuple
/// key is part of the key value.
/// If `transform_null_in` is false, then `SELECT NULL IN (NULL, 1)` returns NULL, otherwise it returns true.

ColumnsWithTypeAndName getSetElementsForConstantValue(
    const DataTypePtr & lhs_expression_type, const ColumnPtr & rhs_column, const DataTypePtr & rhs_type, GetSetElementParams params)
{
    /// A `Nullable(Tuple(...))` stays a single value and is handled in the createBlockFromCollection() fast
    /// path.
    DataTypes lhs_unpacked_types = getInKeyColumnTypes(lhs_expression_type);

    const auto * lhs_nullable_type = typeid_cast<const DataTypeNullable *>(lhs_expression_type.get());
    const auto * lhs_tuple_type
        = typeid_cast<const DataTypeTuple *>(lhs_nullable_type ? lhs_nullable_type->getNestedType().get() : lhs_expression_type.get());
    const bool lhs_is_tuple = lhs_tuple_type != nullptr;
    const bool lhs_is_nullable = lhs_nullable_type != nullptr;

    for (auto & lhs_element_type : lhs_unpacked_types)
    {
        if (const auto * set_element_low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(lhs_element_type.get()))
            lhs_element_type = set_element_low_cardinality_type->getDictionaryType();
    }

    /// If we didn't unpack `Nullable(Tuple(...))`, we still need to remove `LowCardinality` from tuple elements
    /// to match the behavior of the unpacked path.
    if (lhs_tuple_type && lhs_nullable_type && lhs_tuple_type->getElements().size() > 1)
    {
        DataTypes nested_tuple_element_types = lhs_tuple_type->getElements();
        for (auto & element_type : nested_tuple_element_types)
        {
            if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(element_type.get()))
                element_type = low_cardinality_type->getDictionaryType();
        }

        DataTypePtr nested_tuple_type = lhs_tuple_type->hasExplicitNames()
            ? make_intrusive<DataTypeTuple>(nested_tuple_element_types, lhs_tuple_type->getElementNames())
            : make_intrusive<DataTypeTuple>(nested_tuple_element_types);
        lhs_unpacked_types = {make_intrusive<DataTypeNullable>(nested_tuple_type)};
    }

    auto build_from_array = [&](const DataTypePtr & type)
    {
        /// Hot path: an `Array` RHS whose key columns are all native numbers (single scalar key, or a
        /// multi-column key over an array of tuples). The array is homogeneous, so its elements are
        /// already contiguous key columns - convert them directly, without `membersFromArray` cutting
        /// each element into a size-1 column. Everything else keeps the general per-element path.
        const auto & nested_type = assert_cast<const DataTypeArray &>(*type).getNestedType();
        if (auto fast = tryBuildFromNativeArray(rhs_column, nested_type, lhs_unpacked_types, params))
            return std::move(*fast);
        return createBlockFromCollection(membersFromArray(rhs_column, type), lhs_unpacked_types, params);
    };

    auto build_from_tuple = [&](const DataTypePtr & type)
    {
        return createBlockFromCollection(membersFromTuple(rhs_column, type), lhs_unpacked_types, params);
    };

    auto build_from_single_value = [&](const DataTypePtr & type)
    {
        return createBlockFromCollection(membersFromSingleValue(rhs_column, type), lhs_unpacked_types, params);
    };

    auto append_set_elements = [](ColumnsWithTypeAndName & destination, const ColumnsWithTypeAndName & source)
    {
        chassert(destination.size() == source.size());

        for (size_t i = 0; i < destination.size(); ++i)
        {
            chassert(source[i].column);
            chassert(destination[i].column);

            if (source[i].column->empty())
                continue;

            if (destination[i].column->empty())
            {
                destination[i].column = source[i].column;
                continue;
            }

            MutableColumnPtr merged = IColumn::mutate(std::move(destination[i].column));
            merged->reserve(merged->size() + source[i].column->size());
            merged->insertRangeFrom(*source[i].column, 0, source[i].column->size());
            destination[i].column = std::move(merged);
        }
    };


    size_t lhs_type_depth = getCompoundTypeDepth(*lhs_expression_type);
    size_t rhs_type_depth = getCompoundTypeDepth(*rhs_type);

    /// CAST(NULL, `Nullable(Tuple(...))`) IN NULL
    if (lhs_type_depth == rhs_type_depth + 1)
    {
        if (rhs_column->isNullAt(0))
            return build_from_single_value(rhs_type);
    }
    else if (lhs_type_depth == rhs_type_depth)
    {
        WhichDataType rhs_which_type(rhs_type);

        bool is_null_in_rhs = columnCollectionHasNull(rhs_column, rhs_which_type);
        bool has_tuple_in_rhs = columnCollectionHasTuple(rhs_column, rhs_type, rhs_which_type);

        if (lhs_is_tuple && rhs_which_type.isArray() && is_null_in_rhs)
        {
            /// CAST(NULL, `Nullable(Tuple(...))`) IN [NULL, NULL, (...)]
            /// Tuple(...) IN [NULL, NULL, (...)]
            return build_from_array(rhs_type);
        }

        if (lhs_is_tuple && rhs_which_type.isTuple() && is_null_in_rhs && (lhs_is_nullable || has_tuple_in_rhs))
        {
            /// RHS tuple can represent either:
            /// - a set of elements (NULLs and/or tuples): (NULL, NULL, (1, 2), ...)
            /// - a tuple literal (not a set): (NULL, 42) for `Tuple(Nullable(...), ...)`
            ///
            /// If RHS contains a non-null non-tuple element, it cannot be a set of tuples.
            ColumnPtr rhs_full = rhs_column->convertToFullColumnIfConst();
            const auto & rhs_tuple = assert_cast<const ColumnTuple &>(*rhs_full);
            const auto & rhs_tuple_element_types = assert_cast<const DataTypeTuple &>(*rhs_type).getElements();

            bool rhs_tuple_all_null = true;
            bool rhs_tuple_has_non_null_non_tuple = false;
            for (size_t i = 0, size = rhs_tuple.tupleSize(); i < size; ++i)
            {
                if (rhs_tuple.getColumn(i).isNullAt(0))
                    continue;

                rhs_tuple_all_null = false;

                if (getTupleType(rhs_tuple_element_types[i]) == nullptr)
                {
                    rhs_tuple_has_non_null_non_tuple = true;
                    break;
                }
            }

            /// Treat as a set of elements:
            /// - Tuple(...) IN (NULL, (1, 2), (3, 4))
            /// - CAST(NULL, `Nullable(Tuple(...))`) IN (NULL, NULL, (1, 2), ...)
            if (!rhs_tuple_has_non_null_non_tuple)
            {
                auto res = build_from_tuple(rhs_type);

                /// Additionally, for `Nullable(Tuple(...)) IN (NULL, NULL)` also treat RHS as a tuple literal `(NULL, NULL)`
                /// when the key can hold it (so both interpretations are supported).
                if (lhs_is_nullable && rhs_tuple_all_null
                    && nullableTupleKeyCanHoldAllNullTuple(*lhs_tuple_type, rhs_tuple.tupleSize()))
                    append_set_elements(res, build_from_single_value(rhs_type));

                return res;
            }
        }

        /// 1 in 1; (1, 2) in (1, 2); identity(tuple(tuple(tuple(1)))) in tuple(tuple(tuple(1))); etc.
        return build_from_single_value(rhs_type);
    }
    else if (lhs_type_depth + 1 == rhs_type_depth)
    {
        /// 1 in (1, 2); (1, 2) in ((1, 2), (3, 4))
        WhichDataType rhs_which_type(rhs_type);

        if (rhs_which_type.isArray())
            return build_from_array(rhs_type);

        if (rhs_which_type.isTuple())
            return build_from_tuple(rhs_type);

        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Unsupported type at the right-side of IN. Expected Array or Tuple or Nullable(Tuple). Actual {}",
            rhs_type->getName());
    }

    throw Exception(
        ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
        "Unsupported types for IN. First argument type {}. Second argument type {}",
        lhs_expression_type->getName(),
        rhs_type->getName());
}

std::optional<ColumnsWithTypeAndName> tryGetSetElementsForTupleOfPlainValues(
    const DataTypePtr & lhs_expression_type, const Tuple & rhs_elements, GetSetElementParams params)
{
    /// A scalar key reads the tuple as a set of members (`build_from_tuple`), converted to the key type without `LowCardinality`.
    DataTypePtr lhs_type = lhs_expression_type;
    if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(lhs_type.get()))
        lhs_type = low_cardinality_type->getDictionaryType();

    if (rhs_elements.empty())
        return std::nullopt;

    if (rhs_elements.front().getType() == Field::Types::String)
    {
        /// A `String` member converts to a `String` key unchanged.
        if (!isString(lhs_type) || lhs_type->hasCustomName())
            return std::nullopt;

        size_t total_size = 0;
        for (const auto & element : rhs_elements)
        {
            if (element.getType() != Field::Types::String)
                return std::nullopt;
            total_size += element.safeGet<String>().size();
        }

        auto column = ColumnString::create();
        column->getOffsets().reserve(rhs_elements.size());
        column->getChars().reserve(total_size);
        for (const auto & element : rhs_elements)
        {
            const auto & value = element.safeGet<String>();
            column->insertData(value.data(), value.size());
        }

        return ColumnsWithTypeAndName{{std::move(column), lhs_type, ""}};
    }

    /// Integer members hold the same values as `UInt64` (or `Int64` if one is an `Int64` and all fit), so one accurate
    /// cast keeps exactly the members the per-member conversion keeps, as `tryConvertNativeNumberMembersBatch` does.
    bool has_int64 = false;
    for (const auto & element : rhs_elements)
    {
        if (element.getType() == Field::Types::Int64)
            has_int64 = true;
        else if (element.getType() != Field::Types::UInt64)
            return std::nullopt;
    }

    DataTypePtr source_type = has_int64 ? DataTypePtr(make_intrusive<DataTypeInt64>()) : DataTypePtr(make_intrusive<DataTypeUInt64>());
    if (!nativeBatchApplicable(source_type, lhs_type))
        return std::nullopt;

    ColumnPtr gathered;
    if (!has_int64)
    {
        auto column = ColumnUInt64::create();
        auto & data = column->getData();
        data.reserve(rhs_elements.size());
        for (const auto & element : rhs_elements)
            data.push_back(element.safeGet<UInt64>());
        gathered = std::move(column);
    }
    else
    {
        auto column = ColumnInt64::create();
        auto & data = column->getData();
        data.reserve(rhs_elements.size());
        for (const auto & element : rhs_elements)
        {
            if (element.getType() == Field::Types::Int64)
                data.push_back(element.safeGet<Int64>());
            else if (element.safeGet<UInt64>() <= static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                data.push_back(static_cast<Int64>(element.safeGet<UInt64>()));
            else
                return std::nullopt;
        }
        gathered = std::move(column);
    }

    return ColumnsWithTypeAndName{
        {buildSingleNativeKey(gathered, source_type, lhs_type, /*element_null=*/std::nullopt, params.transform_null_in), lhs_type, ""}};
}

}
