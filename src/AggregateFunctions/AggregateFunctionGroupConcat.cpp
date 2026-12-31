#include <AggregateFunctions/AggregateFunctionGroupConcat.h>
#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <Formats/FormatSettings.h>
#include <DataTypes/DataTypeString.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnString.h>
#include <Common/StringWithMemoryTracking.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <IO/WriteBufferFromStringWithMemoryTracking.h>
#include <IO/VarInt.h>

namespace DB
{
struct Settings;

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int LOGICAL_ERROR;
extern const int TOO_MANY_ARGUMENTS_FOR_FUNCTION;
}

void GroupConcatData::checkAndUpdateSize(UInt64 add, Arena * arena)
{
    if (data_size + add >= allocated_size)
    {
        auto old_size = allocated_size;
        allocated_size = std::max(2 * allocated_size, data_size + add);
        data = arena->realloc(data, old_size, allocated_size);
    }
}

void GroupConcatData::insertChar(const char * str, UInt64 str_size, Arena * arena)
{
    if (!str_size)
        return;
    checkAndUpdateSize(str_size, arena);
    memcpy(data + data_size, str, str_size);
    data_size += str_size;
}

UInt64 GroupConcatData::getSize(size_t i) const
{
    return offsets[i * 2 + 1] - offsets[i * 2];
}

UInt64 GroupConcatData::getString(size_t i) const
{
    return offsets[i * 2];
}

template <bool has_limit>
void GroupConcatData::insertString(std::string_view str, Arena * arena)
{
    if constexpr (has_limit)
        offsets.push_back(data_size, arena);

    insertChar(str.data(), str.size(), arena);

    if constexpr (has_limit)
        offsets.push_back(data_size, arena);
    ++num_rows;
}

template <bool has_limit>
void GroupConcatData::insert(const IColumn * column, const SerializationPtr & serialization, size_t row_num, Arena * arena)
{
    /// The text can be far larger than the value, so its memory must be refusable at the memory limit.
    StringWithMemoryTracking text;
    WriteBufferFromStringWithMemoryTracking buf(text);
    serialization->serializeText(*column, row_num, buf, getDefaultFormatSettings());
    buf.finalize();
    insertString<has_limit>(text, arena);
}

template <bool has_limit>
GroupConcatImpl<has_limit>::GroupConcatImpl(
    const DataTypePtr & data_type_, const Array & parameters_, UInt64 limit_, const String & delimiter_)
    : IAggregateFunctionDataHelper<GroupConcatData, GroupConcatImpl<has_limit>>(
        {data_type_}, parameters_, make_intrusive<DataTypeString>())
    , limit(limit_)
    , delimiter(delimiter_)
    , is_string(isString(data_type_))
    , is_fixed_string(isFixedString(data_type_))
{
    serialization = this->argument_types[0]->getDefaultSerialization();
}

template <bool has_limit>
String GroupConcatImpl<has_limit>::getName() const
{
    return name;
}

template <bool has_limit>
DataTypePtr GroupConcatImpl<has_limit>::getStateType() const
{
    if (isVersioned())
        return make_intrusive<DataTypeAggregateFunction>(this->shared_from_this(), this->argument_types, this->parameters, 1);
    return IAggregateFunction::getStateType();
}

template <bool has_limit>
size_t GroupConcatImpl<has_limit>::getVersionFromRevision(size_t revision) const
{
    return isVersioned() && revision >= DBMS_MIN_REVISION_WITH_GROUP_CONCAT_EMPTY_STRING ? 1 : 0;
}

template <bool has_limit>
void GroupConcatImpl<has_limit>::add(
    AggregateDataPtr __restrict place,
    const IColumn ** columns,
    size_t row_num,
    Arena * arena) const
{
    auto & cur_data = this->data(place);

    if constexpr (has_limit)
        if (cur_data.num_rows >= limit)
            return;

    if (cur_data.num_rows != 0)
        cur_data.insertChar(delimiter.c_str(), delimiter.size(), arena);

    if (is_string)
    {
        /// The text serialization of `String` is the value itself, so it is appended without a temporary copy.
        cur_data.template insertString<has_limit>(assert_cast<const ColumnString &>(*columns[0]).getDataAt(row_num), arena);
    }
    else if (is_fixed_string)
    {
        /// Trailing zero bytes are cut, matching `CAST(FixedString AS String)`.
        std::string_view ref = assert_cast<const ColumnFixedString &>(*columns[0]).getDataAt(row_num);
        while (!ref.empty() && ref.back() == 0)
            ref.remove_suffix(1);
        cur_data.template insertString<has_limit>(ref, arena);
    }
    else
        cur_data.template insert<has_limit>(columns[0], serialization, row_num, arena);
}

template <bool has_limit>
void GroupConcatImpl<has_limit>::mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const
{
    auto & cur_data = this->data(place);
    auto & rhs_data = this->data(rhs);

    if (rhs_data.num_rows == 0)
        return;

    if constexpr (has_limit)
    {
        UInt64 new_elems_count = std::min(rhs_data.num_rows, limit - cur_data.num_rows);
        for (UInt64 i = 0; i < new_elems_count; ++i)
        {
            if (cur_data.num_rows != 0)
                cur_data.insertChar(delimiter.c_str(), delimiter.size(), arena);

            const auto size = rhs_data.getSize(i);
            const auto * value = size ? rhs_data.data + rhs_data.getString(i) : "";
            cur_data.template insertString<true>({value, size}, arena);
        }
    }
    else
    {
        if (cur_data.num_rows != 0)
            cur_data.insertChar(delimiter.c_str(), delimiter.size(), arena);

        cur_data.insertChar(rhs_data.data, rhs_data.data_size, arena);
        cur_data.num_rows = 1;
    }
}

template <bool has_limit>
void GroupConcatImpl<has_limit>::serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> version) const
{
    auto & cur_data = this->data(place);

    /// Version 1 reserves the two-byte encoding of zero for a present, empty value.
    /// Older readers consume both bytes as one length, keeping the next state aligned.
    if (cur_data.data_size == 0 && cur_data.num_rows != 0 && isVersioned() && version.value_or(0) >= 1)
    {
        buf.write("\x80\x00", 2);
        return;
    }

    writeVarUInt(cur_data.data_size, buf);
    buf.write(cur_data.data, cur_data.data_size);

    if constexpr (has_limit)
    {
        writeVarUInt(cur_data.num_rows, buf);
        for (const auto & offset : cur_data.offsets)
            writeVarUInt(offset, buf);
    }
}

template <bool has_limit>
void GroupConcatImpl<has_limit>::deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> version, Arena * arena) const
{
    auto & cur_data = this->data(place);

    /// IAggregateFunction::deserialize() must be called only for an empty (just created) state.
    if (cur_data.data_size != 0 || cur_data.num_rows != 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "groupConcat deserialize() expects an empty state");

    const auto start = buf.count();
    UInt64 temp_size = 0;
    readVarUInt(temp_size, buf);

    if constexpr (!has_limit)
    {
        /// A non-empty legacy payload proves row presence. The old single-byte zero is ambiguous.
        cur_data.num_rows = temp_size != 0 || (isVersioned() && version.value_or(0) >= 1 && buf.count() - start == 2);
    }

    /// Prevent the allocator's "Too large size passed to allocator" `LOGICAL_ERROR`.
    static constexpr UInt64 max_data_size = UInt64{1} << 48;
    if (temp_size > max_data_size)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Invalid groupConcat state: data size {} is too large (maximum: {})",
            temp_size,
            max_data_size);

    /// Grown as the payload arrives (the buffer doubles), so that a huge size in a malformed state does not allocate
    /// before the data proves it.
    static constexpr UInt64 max_chunk_size = UInt64{1} << 20;
    cur_data.data_size = 0;
    while (cur_data.data_size < temp_size)
    {
        const UInt64 chunk_size = std::min(max_chunk_size, temp_size - cur_data.data_size);
        cur_data.checkAndUpdateSize(chunk_size, arena);
        buf.readStrict(cur_data.data + cur_data.data_size, chunk_size);
        cur_data.data_size += chunk_size;
    }

    if constexpr (has_limit)
    {
        readVarUInt(cur_data.num_rows, buf);

        if (cur_data.num_rows > std::numeric_limits<UInt64>::max() / 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid groupConcat state: num_rows ({}) is too large and would overflow the offsets array.", cur_data.num_rows);

        /// The offsets are appended as they are read, so that a huge `num_rows` in a malformed state does not allocate
        /// before the payload proves it.
        cur_data.offsets.clear();
        const size_t num_offsets = cur_data.num_rows * 2;
        for (size_t i = 0; i < num_offsets; ++i)
        {
            UInt64 offset = 0;
            readVarUInt(offset, buf);
            cur_data.offsets.push_back(offset, arena);

            if (cur_data.offsets[i] > cur_data.data_size)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid offset {} in groupConcat state: exceeds data size {}", cur_data.offsets[i], cur_data.data_size);

            if (i != 0 && cur_data.offsets[i] < cur_data.offsets[static_cast<ssize_t>(i) - 1])
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid offsets in groupConcat state: end offset {} is less than start offset {}", cur_data.offsets[i], cur_data.offsets[static_cast<ssize_t>(i) - 1]);
        }

        if (cur_data.num_rows != 0 && cur_data.offsets.back() != cur_data.data_size)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid offsets in groupConcat state: last offset {} is not equal to data size {}", cur_data.offsets.back(), cur_data.data_size);
    }
}

template <bool has_limit>
void GroupConcatImpl<has_limit>::insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const
{
    auto & cur_data = this->data(place);

    if (cur_data.data_size == 0)
    {
        to.insertDefault();
        return;
    }

    auto & column_string = assert_cast<ColumnString &>(to);
    column_string.insertData(cur_data.data, cur_data.data_size);
}

template <bool has_limit>
bool GroupConcatImpl<has_limit>::allocatesMemoryInArena() const { return true; }

static AggregateFunctionPtr createAggregateFunctionGroupConcat(
    const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings *)
{
    assertUnary(name, argument_types);

    bool has_limit = false;
    UInt64 limit = 0;
    String delimiter;

    if (parameters.size() > 2)
        throw Exception(ErrorCodes::TOO_MANY_ARGUMENTS_FOR_FUNCTION,
            "Incorrect number of parameters for aggregate function {}, should be 0, 1 or 2, got: {}", name, parameters.size());

    if (!parameters.empty())
    {
        auto type = parameters[0].getType();
        if (type != Field::Types::String)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "First parameter for aggregate function {} should be string", name);

        delimiter = parameters[0].safeGet<String>();
    }
    if (parameters.size() == 2)
    {
        auto type = parameters[1].getType();

        if (type != Field::Types::Int64 && type != Field::Types::UInt64)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Second parameter for aggregate function {} should be a positive number", name);

        if ((type == Field::Types::Int64 && parameters[1].safeGet<Int64>() <= 0) ||
            (type == Field::Types::UInt64 && parameters[1].safeGet<UInt64>() == 0))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Second parameter for aggregate function {} should be a positive number, got: {}", name, parameters[1].safeGet<Int64>());

        has_limit = true;
        limit = parameters[1].safeGet<UInt64>();
    }

    if (has_limit)
        return std::make_shared<GroupConcatImpl</* has_limit= */ true>>(argument_types[0], parameters, limit, delimiter);
    return std::make_shared<GroupConcatImpl</* has_limit= */ false>>(argument_types[0], parameters, limit, delimiter);
}

void registerAggregateFunctionGroupConcat(AggregateFunctionFactory & factory);
void registerAggregateFunctionGroupConcat(AggregateFunctionFactory & factory)
{
    AggregateFunctionProperties properties = { .returns_default_when_only_null = false, .is_order_dependent = true };

    /// groupConcat documentation
    FunctionDocumentation::Description description_groupConcat = R"(
Calculates a concatenated string from a group of strings, optionally separated by a delimiter, and optionally limited by a maximum number of elements.

<Note>
If delimiter is specified without limit, it must be the first parameter. If both delimiter and limit are specified, delimiter must precede limit.

Also, if different delimiters are specified as parameters and arguments, the delimiter from arguments will be used only.
</Note>
    )";
    FunctionDocumentation::Syntax syntax_groupConcat = R"(
groupConcat[(delimiter [, limit])](expression)
    )";
    FunctionDocumentation::Parameters parameters_groupConcat = {
        {"delimiter", "A string that will be used to separate concatenated values. This parameter is optional and defaults to an empty string if not specified.", {"String"}},
        {"limit", "A positive integer specifying the maximum number of elements to concatenate. If more elements are present, excess elements are ignored. This parameter is optional.", {"UInt*"}}
    };
    FunctionDocumentation::Arguments arguments_groupConcat = {
        {"expression", "The expression or column name that outputs strings to be concatenated.", {"String"}},
        {"delimiter", "A string that will be used to separate concatenated values. This parameter is optional and defaults to an empty string or delimiter from parameters if not specified.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_groupConcat = {"Returns a string consisting of the concatenated values of the column or expression. If the group has no elements or only null elements, and the function does not specify a handling for only null values, the result is a nullable string with a null value.", {"String"}};
    FunctionDocumentation::Examples examples_groupConcat = {
    {
        "Basic usage without a delimiter",
        R"(
CREATE TABLE Employees (Name String) ENGINE = Memory;
INSERT INTO Employees VALUES ('John'), ('Jane'), ('Bob');

SELECT groupConcat(Name) FROM Employees;
        )",
        R"(
JohnJaneBob
        )"
    },
    {
        "Using comma as a delimiter (parameter syntax)",
        R"(
SELECT groupConcat(', ')(Name) FROM Employees;
        )",
        R"(
John, Jane, Bob
        )"
    },
    {
        "Using comma as a delimiter (argument syntax)",
        R"(
SELECT groupConcat(Name, ', ') FROM Employees;
        )",
        R"(
John, Jane, Bob
        )"
    },
    {
        "Limiting the number of concatenated elements",
        R"(
SELECT groupConcat(', ', 2)(Name) FROM Employees;
        )",
        R"(
John, Jane
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_groupConcat = {24, 8};
    FunctionDocumentation::Category category_groupConcat = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_groupConcat = {description_groupConcat, syntax_groupConcat, arguments_groupConcat, parameters_groupConcat, returned_value_groupConcat, examples_groupConcat, introduced_in_groupConcat, category_groupConcat};

    factory.registerFunction("groupConcat", { createAggregateFunctionGroupConcat, documentation_groupConcat, properties });
    /// Register every alias from `getNameAndAliases` (index 0 is the canonical name).
    /// `string_agg` is the PostgreSQL/SQL-standard alias; its argument order matches `groupConcat(expr, sep)`.
    /// The alias names must also be present in `getNameAndAliases` so the analyzer rewrites
    /// the 2-argument form into the parameterized form (see `getGroupConcatArgumentsCountWithSeparator`).
    const auto & aliases = GroupConcatImpl<false>::getNameAndAliases();
    for (size_t i = 1; i < aliases.size(); ++i)
        factory.registerAlias(aliases.at(i), aliases.at(0), AggregateFunctionFactory::Case::Insensitive);
}

}
