#include <Functions/TimeSeries/TimeSeriesTagsFunctionHelpers.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNothing.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Common/assert_cast.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionHelpers.h>
#include <Interpreters/Context.h>
#include <base/insertAtEnd.h>


namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}


namespace DB::TimeSeriesTagsFunctionHelpers
{

std::shared_ptr<ContextTimeSeriesTagsCollector> getQueryTagsCollector(const ContextPtr & context)
{
    auto tags_collector = context->getQueryContext()->getTimeSeriesTagsCollector();
    /// Not the record of the query context: a child of a `Merge` read decides `make_distributed_plan` on a record of its own.
    context->addDistributedPlanLocalObject(DistributedPlanLocalObject::Kind::TimeSeriesTagsCollector, "");
    return tags_collector;
}

namespace
{
    /// Checks if a type is Array(Tuple(String, String)) or Map(String, String).
    bool isTypeOfTagsArray(const DataTypePtr & type)
    {
        auto nested_type = removeNullableOrLowCardinalityNullable(type);

        if (const auto * map_type = typeid_cast<const DataTypeMap *>(nested_type.get()))
            nested_type = map_type->getNestedType();

        if (const auto * array_type = typeid_cast<const DataTypeArray *>(nested_type.get()))
        {
            if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(array_type->getNestedType().get()))
            {
                if (tuple_type->getElements().size() == 2)
                {
                    auto first_type = removeNullableOrLowCardinalityNullable(tuple_type->getElements()[0]);
                    auto second_type = removeNullableOrLowCardinalityNullable(tuple_type->getElements()[1]);
                    if (isStringOrFixedString(first_type) && isStringOrFixedString(second_type))
                        return true;
                }
            }

            if (isNothing(array_type->getNestedType()))
                return true;
        }

        return isNothing(nested_type);
    }

    /// Checks that the type is Array(Tuple(String, String)) or Map(String, String).
    void checkTypeOfTagsArrayArgument(std::string_view function_name, const DataTypePtr & type, size_t argument_index)
    {
        if (isTypeOfTagsArray(type))
            return;

        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Argument #{} of function {} has wrong type {}, it must be {}",
            argument_index + 1,
            function_name,
            type,
            "Array(Tuple(String, String))");
    }

    /// Checks if a column keeps its values as FixedString, possibly wrapped in Const, Nullable or LowCardinality.
    bool isFixedStringColumn(const IColumn & column)
    {
        if (const auto * const_column = checkAndGetColumn<ColumnConst>(&column))
            return isFixedStringColumn(const_column->getDataColumn());

        if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(&column))
            return isFixedStringColumn(nullable_column->getNestedColumn());

        if (const auto * low_cardinality_column = checkAndGetColumn<ColumnLowCardinality>(&column))
            return isFixedStringColumn(*low_cardinality_column->getDictionary().getNestedColumn());

        return checkColumn<ColumnFixedString>(&column);
    }

    /// Extracts a string from a column. `is_fixed_string` must be the result of `isFixedStringColumn` for this column.
    std::string_view extractStringViewAt(const IColumn & column, size_t row, bool is_fixed_string)
    {
        if (column.isNullAt(row))
            return {};

        auto value = std::string_view{column.getDataAt(row)};

        /// FixedString pads its values with zero bytes, they are not a part of a tag name or a tag value.
        if (is_fixed_string)
            trimRight(value, '\0');

        return value;
    }

    /// Returns the column of type Array(Tuple(String, String)) containing pairs (tag_name, tag_value) for a tags array argument,
    /// or nullptr if the argument contains no tags. Converted columns are added to `columns_holder` to keep them alive.
    const ColumnArray * getTagsArrayColumn(
        std::string_view function_name,
        size_t argument_index,
        const IColumn & column_tags_array,
        Columns & columns_holder)
    {
        /// The argument can be Array(Tuple(String, String)) or Array(Nothing).
        if (const auto * array_column = checkAndGetColumn<ColumnArray>(&column_tags_array))
        {
            const auto * tuple_column = checkAndGetColumn<ColumnTuple>(&array_column->getData());
            if (tuple_column && (tuple_column->tupleSize() == 2))
                return array_column;

            /// [] is of type Array(Nothing).
            if (checkColumn<ColumnNothing>(&array_column->getData()))
                return nullptr;
        }

        /// The argument can be literal NULL.
        if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(&column_tags_array))
        {
            if (checkColumn<ColumnNothing>(&nullable_column->getNestedColumn()))
                return nullptr;
        }

        /// The argument can be wrapped in a ColumnMap.
        if (const auto * map_column = checkAndGetColumn<ColumnMap>(&column_tags_array))
            return getTagsArrayColumn(function_name, argument_index, map_column->getNestedColumn(), columns_holder);

        /// The argument can be wrapped in ColumnConst or ColumnLowCardinality.
        if (auto full_column = column_tags_array.convertToFullIfWrapped()->convertToFullColumnIfLowCardinality(); full_column.get() != &column_tags_array)
        {
            columns_holder.push_back(full_column);
            return getTagsArrayColumn(function_name, argument_index, *full_column, columns_holder);
        }

        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN,
            "Illegal column {} of argument #{} of function {}, it must be {}",
            column_tags_array.getName(), argument_index + 1, function_name, "Array(Tuple(String, String))");
    }

    /// Checks that the column's type is String or FixedString.
    void checkTypeOfTagNameArgument(std::string_view function_name, const DataTypePtr & type, size_t argument_index)
    {
        auto nested_type = removeNullableOrLowCardinalityNullable(type);

        if (isStringOrFixedString(nested_type) || isNothing(nested_type))
            return;

        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument #{} of function {} has wrong type {}, it must be {}",
                        argument_index + 1, function_name, type, "String or FixedString");
    }

    void checkTypeOfTagValueArgument(std::string_view function_name, const DataTypePtr & type, size_t argument_index)
    {
        checkTypeOfTagNameArgument(function_name, type, argument_index);
    }

    /// Extracts strings from a column.
    VectorWithMemoryTracking<std::string_view> extractStringViewFromArgument(const IColumn & column)
    {
        size_t num_rows = column.size();
        VectorWithMemoryTracking<std::string_view> res{num_rows, ""};
        bool is_fixed_string = isFixedStringColumn(column);
        for (size_t i = 0; i != res.size(); ++i)
        {
            res[i] = extractStringViewAt(column, i, is_fixed_string);
        }
        return res;
    }

    /// Sorts a set of tags and removes duplicate tags, returns the new end of the range.
    /// The function also removes tags with empty values.
    template <typename Iterator>
    Iterator sortTagsAndRemoveDuplicates(std::string_view function_name, Iterator begin, Iterator end)
    {
        if (std::find_if(begin, end, [](const auto & x) { return x.first.empty(); }) != end)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function {} must not be called with an empty tag name", function_name);

        std::sort(begin, end);
        end = std::unique(begin, end);

        /// A tag with an empty value means the tag is absent, so drop such tags before checking for
        /// conflicts. This lets a caller pass an empty value for a tag that is also present (with a
        /// non-empty value) in the tags array - e.g. an empty `metric_name` column when `__name__` is
        /// already in the tags - without it being treated as a conflict.
        end = std::remove_if(begin, end, [](const auto & x) { return x.second.empty(); });

        auto adjacent = std::adjacent_find(begin, end, [](const auto & left, const auto & right) { return left.first == right.first; });
        if (adjacent != end)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Found two tags with the same name {} but different values {} and {} while executing function {}",
                quoteString(adjacent->first), quoteString(adjacent->second), quoteString(std::next(adjacent)->second), function_name);
        }

        return end;
    }

    VectorWithMemoryTracking<TagNamesAndValuesPtr> makeTagsVector(const TagNamesAndValuesRefs & tags_refs)
    {
        VectorWithMemoryTracking<TagNamesAndValuesPtr> res;
        res.reserve(tags_refs.size());
        for (size_t row = 0; row != tags_refs.size(); ++row)
            res.push_back(tags_refs.getTags(row));
        return res;
    }

    /// Extracts a group from a column.
    VectorWithMemoryTracking<Group> extractGroupFromColumn(std::string_view function_name, size_t argument_index, const IColumn & column, bool return_single_element_if_const_column)
    {
        /// Group must be UInt64.
        if (checkColumn<ColumnUInt64>(&column))
        {
            std::string_view data = column.getRawData();
            chassert(data.size() == column.size() * sizeof(UInt64));
            const UInt64 * begin = reinterpret_cast<const UInt64 *>(data.data());
            return VectorWithMemoryTracking<Group>(begin, begin + column.size());
        }

        /// The argument can be wrapped in ColumnConst.
        if (return_single_element_if_const_column)
        {
            if (const auto * data_column = checkAndGetColumnConstData<ColumnUInt64>(&column))
            {
                chassert(data_column->size() == 1);
                return extractGroupFromColumn(function_name, argument_index, *data_column, false);
            }
        }

        /// The argument can be wrapped in ColumnLowCardinality.
        if (auto full_column = column.convertToFullIfWrapped()->convertToFullColumnIfLowCardinality(); full_column.get() != &column)
        {
            return extractGroupFromColumn(function_name, argument_index, *full_column, false);
        }

        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN,
            "Illegal column {} of argument #{} of function {}, it must be {}",
            column.getName(), argument_index + 1, function_name, "UInt64");
    }

}


void checkArgumentTypesForTagNamesAndValues(
    std::string_view function_name,
    const ColumnsWithTypeAndName & arguments,
    size_t start_argument_index)
{
    if (start_argument_index >= arguments.size())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} should be called with at least {} arguments", function_name, start_argument_index + 1);

    checkTypeOfTagsArrayArgument(function_name, arguments[start_argument_index].type, start_argument_index);

    if (start_argument_index + 1 < arguments.size())
    {
        bool nargs_should_be_odd = (start_argument_index % 2) == 0;
        if ((arguments.size() % 2) != nargs_should_be_odd)
        {
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Expected {} number of arguments of function {}",
                            nargs_should_be_odd ? "odd" : "even",
                            function_name);
        }

        for (size_t i = start_argument_index + 1; i < arguments.size(); i += 2)
        {
            checkTypeOfTagNameArgument(function_name, arguments[i].type, i);
            checkTypeOfTagValueArgument(function_name, arguments[i + 1].type, i + 1);
        }
    }
}

TagNamesAndValuesRefs::TagNamesAndValuesRefs(
    std::string_view function_name,
    const ColumnsWithTypeAndName & arguments,
    size_t start_argument_index,
    bool with_separate_tags)
{
    chassert(start_argument_index < arguments.size());
    const auto & column_tags_array = *arguments[start_argument_index].column;
    size_t num_rows = column_tags_array.size();

    const ColumnArray * array_column = getTagsArrayColumn(function_name, start_argument_index, column_tags_array, columns_holder);
    const IColumn * tag_names = nullptr;
    const IColumn * tag_values = nullptr;
    bool tag_names_are_fixed_strings = false;
    bool tag_values_are_fixed_strings = false;
    if (array_column)
    {
        const auto & tuple_column = assert_cast<const ColumnTuple &>(array_column->getData());
        tag_names = &tuple_column.getColumn(0);
        tag_values = &tuple_column.getColumn(1);
        tag_names_are_fixed_strings = isFixedStringColumn(*tag_names);
        tag_values_are_fixed_strings = isFixedStringColumn(*tag_values);
    }

    /// Separate pairs: 'tag_name_2', 'tag_value_2', ...
    VectorWithMemoryTracking<std::pair<VectorWithMemoryTracking<std::string_view>, VectorWithMemoryTracking<std::string_view>>> separate_tags;
    if (with_separate_tags && (start_argument_index + 1 < arguments.size()))
    {
        bool nargs_should_be_odd = (start_argument_index % 2) == 0;
        chassert((arguments.size() % 2) == nargs_should_be_odd);
        for (size_t i = start_argument_index + 1; i < arguments.size(); i += 2)
            separate_tags.emplace_back(extractStringViewFromArgument(*arguments[i].column), extractStringViewFromArgument(*arguments[i + 1].column));
    }

    offsets.resize(num_rows);
    tags.reserve((array_column ? tag_names->size() : 0) + num_rows * separate_tags.size());
    for (size_t row = 0; row != num_rows; ++row)
    {
        size_t row_begin = tags.size();

        if (array_column)
        {
            IColumn::OffsetsView array_offsets = array_column->getOffsets();
            auto end_offset = array_offsets[row];
            for (auto j = array_offsets[static_cast<ssize_t>(row) - 1]; j != end_offset; ++j)
            {
                tags.emplace_back(
                    extractStringViewAt(*tag_names, j, tag_names_are_fixed_strings),
                    extractStringViewAt(*tag_values, j, tag_values_are_fixed_strings));
            }
        }

        for (const auto & [separate_tag_names, separate_tag_values] : separate_tags)
            tags.emplace_back(separate_tag_names[row], separate_tag_values[row]);

        tags.erase(sortTagsAndRemoveDuplicates(function_name, tags.begin() + row_begin, tags.end()), tags.end());
        offsets[row] = tags.size();
    }
}

TagNamesAndValuesRefs::~TagNamesAndValuesRefs() = default;

std::span<const TagNamesAndValuesRefs::TagRef> TagNamesAndValuesRefs::getRow(size_t row) const
{
    size_t begin = row ? offsets[row - 1] : 0;
    return {tags.data() + begin, offsets[row] - begin};
}

TagNamesAndValuesPtr TagNamesAndValuesRefs::getTags(size_t row) const
{
    auto row_tags = getRow(row);
    auto res = std::make_shared<TagNamesAndValues>();
    res->reserve(row_tags.size());
    for (const auto & [tag_name, tag_value] : row_tags)
        res->emplace_back(tag_name, tag_value);
    return res;
}

bool TagNamesAndValuesRefs::hasTags(size_t row, const TagNamesAndValues & other_tags) const
{
    auto row_tags = getRow(row);
    return std::equal(
        row_tags.begin(), row_tags.end(), other_tags.begin(), other_tags.end(),
        [](const TagRef & left, const std::pair<String, String> & right) { return (left.first == right.first) && (left.second == right.second); });
}

VectorWithMemoryTracking<TagNamesAndValuesPtr> extractTagNamesAndValuesFromArguments(
    std::string_view function_name,
    const ColumnsWithTypeAndName & arguments,
    size_t start_argument_index)
{
    return makeTagsVector(TagNamesAndValuesRefs{function_name, arguments, start_argument_index});
}


void checkArgumentTypeForGroup(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    if (argument_index >= arguments.size())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} can't be called with {} arguments", function_name, arguments.size());

    auto type = arguments[argument_index].type;
    auto nested_type = removeLowCardinality(type);

    if (!isUInt64(nested_type))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument #{} of function {} has wrong type {}, it must be {}",
                        argument_index + 1, function_name, type, "UInt64");
}


VectorWithMemoryTracking<Group> extractGroupFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index, bool return_single_element_if_const_column)
{
    chassert(argument_index < arguments.size());
    const auto & column = *arguments[argument_index].column;
    return extractGroupFromColumn(function_name, argument_index, column, return_single_element_if_const_column);
}


void checkArgumentTypeForTagsArrayOrGroup(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    if (argument_index >= arguments.size())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} can't be called with {} arguments", function_name, arguments.size());

    auto type = arguments[argument_index].type;

    if (isUInt64(removeLowCardinality(type)) || isTypeOfTagsArray(type))
        return;

    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument #{} of function {} has wrong type {}, it must be {}",
                    argument_index + 1, function_name, type, "UInt64, Map(String, String) or Array(Tuple(String, String))");
}


void checkArgumentTypesForTagsArrayOrGroup(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t first_argument_index, size_t second_argument_index)
{
    checkArgumentTypeForTagsArrayOrGroup(function_name, arguments, first_argument_index);
    checkArgumentTypeForTagsArrayOrGroup(function_name, arguments, second_argument_index);

    bool is_first_group = isUInt64(removeLowCardinality(arguments[first_argument_index].type));
    bool is_second_group = isUInt64(removeLowCardinality(arguments[second_argument_index].type));
    if (is_first_group == is_second_group)
        return;

    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Arguments #{} and #{} of function {} have types {} and {}, they must be either both groups or both sets of tags",
                    first_argument_index + 1, second_argument_index + 1, function_name,
                    arguments[first_argument_index].type, arguments[second_argument_index].type);
}


VectorWithMemoryTracking<TagNamesAndValuesPtr> extractTagsArrayFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    return makeTagsVector(TagNamesAndValuesRefs{function_name, arguments, argument_index, /* with_separate_tags = */ false});
}


void checkArgumentTypeForConstString(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    if (argument_index >= arguments.size())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} can't be called with {} arguments", function_name, arguments.size());

    auto type = arguments[argument_index].type;
    auto nested_type = removeLowCardinality(type);

    if (!isString(nested_type))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument #{} of function {} has wrong type {}, it must be {}",
                        argument_index + 1, function_name, type, "String");
}


void checkArgumentTypeForConstTagName(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    checkArgumentTypeForConstString(function_name, arguments, argument_index);
}


String extractConstStringFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    chassert(argument_index < arguments.size());
    const auto & column = *arguments[argument_index].column;

    if (!checkColumnConst<ColumnString>(&column))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Argument #{} of function {} must be a constant string", argument_index + 1, function_name);

    return String{column.getDataAt(0)};
}


String extractConstTagNameFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    String tag_name = extractConstStringFromArgument(function_name, arguments, argument_index);
    if (tag_name.empty())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function {} must not be called with an empty tag name", function_name);
    }
    return tag_name;
}


void checkArgumentTypeForConstStrings(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    if (argument_index >= arguments.size())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} can't be called with {} arguments", function_name, arguments.size());

    auto type = arguments[argument_index].type;
    auto nested_type = removeLowCardinality(type);

    if (!isArray(nested_type))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument #{} of function {} has wrong type {}, it must be {}",
                        argument_index + 1, function_name, type, "Array(String)");

    auto element_type = typeid_cast<const DataTypeArray &>(*nested_type).getNestedType();
    if (!isString(element_type) && !isNothing(element_type))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument #{} of function {} has wrong type {}, it must be {}",
                        argument_index + 1, function_name, type, "Array(String)");
}


void checkArgumentTypeForConstTagNames(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    checkArgumentTypeForConstStrings(function_name, arguments, argument_index);
}


Strings extractConstStringsFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    chassert(argument_index < arguments.size());
    const auto & column = *arguments[argument_index].column;

    const auto * array_column = checkAndGetColumnConstData<ColumnArray>(&column);
    if (!array_column)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Argument #{} of function {} must be a constant Array(String)", argument_index + 1, function_name);

    if (checkAndGetColumn<ColumnNothing>(&array_column->getData()))
        return {};

    size_t count = array_column->getOffsets()[0];
    const auto * string_column = checkAndGetColumn<ColumnString>(&array_column->getData());
    if (!string_column)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Argument #{} of function {} must be a constant Array(String)", argument_index + 1, function_name);

    Strings res;
    res.reserve(count);
    for (size_t i = 0; i != count; ++i)
        res.emplace_back(String{string_column->getDataAt(i)});

    return res;
}


Strings extractConstTagNamesFromArgument(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index)
{
    Strings tag_names = extractConstStringsFromArgument(function_name, arguments, argument_index);
    for (const auto & tag_name : tag_names)
    {
        if (tag_name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function {} must not be called with an empty tag name", function_name);
    }
    return tag_names;
}


void checkArgumentTypeForID(std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t argument_index, bool allow_nullable)
{
    if (argument_index >= arguments.size())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} can't be called with {} arguments", function_name, arguments.size());

    auto type = removeLowCardinality(arguments[argument_index].type);

    if (allow_nullable)
        type = removeNullable(type);

    bool id_ok = !type->isNullable() && !isNothing(*type) && type->isComparable()
        && !isVariant(*type) && !type->hasDynamicSubcolumns();
    if (!id_ok)
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Argument #{} of function {} has wrong type {}, it must be a comparable non-Nullable type",
                        argument_index + 1, function_name, arguments[argument_index].type);
}


ColumnPtr makeColumnForGroup(const VectorWithMemoryTracking<Group> & groups)
{
    auto res = ColumnUInt64::create();
    res->reserve(groups.size());
    for (auto group : groups)
        res->insertValue(group);
    return res;
}


ColumnPtr makeColumnForTagNamesAndValues(const VectorWithMemoryTracking<TagNamesAndValuesPtr> & tags_vector)
{
    size_t total_tags = 0;
    for (const auto & tags : tags_vector)
        total_tags += tags->size();

    auto tag_names = ColumnString::create();
    auto tag_values = ColumnString::create();
    auto offsets = ColumnArray::ColumnOffsets::create();

    tag_names->reserve(total_tags);
    tag_values->reserve(total_tags);
    offsets->reserve(tags_vector.size());

    for (const auto & tags : tags_vector)
    {
        for (const auto & [tag_name, tag_value] : *tags)
        {
            tag_names->insertData(tag_name.data(), tag_name.length());
            tag_values->insertData(tag_value.data(), tag_value.length());
        }
        offsets->insertValue(tag_names->size());
    }

    MutableColumns tuple_columns;
    tuple_columns.reserve(2);
    tuple_columns.push_back(std::move(tag_names));
    tuple_columns.push_back(std::move(tag_values));
    MutableColumnPtr nested_column = ColumnArray::create(ColumnTuple::create(std::move(tuple_columns)), std::move(offsets));
    return ColumnMap::create(std::move(nested_column));
}

}
