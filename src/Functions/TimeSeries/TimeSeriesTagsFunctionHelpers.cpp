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

#include <algorithm>
#include <optional>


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

    /// Reads tag names or tag values from a column.
    class TagStringReader
    {
    public:
        explicit TagStringReader(const IColumn & column_) : column(&column_)
        {
            if (const auto * low_cardinality_column = checkAndGetColumn<ColumnLowCardinality>(column))
            {
                /// The dictionary keeps an empty string for NULL.
                indexes = &low_cardinality_column->getIndexes();
                column = low_cardinality_column->getDictionary().getNestedNotNullableColumn().get();
            }
            string_column = checkAndGetColumn<ColumnString>(column);
            is_fixed_string = isFixedStringColumn(*column);
        }

        [[nodiscard]] std::string_view get(size_t row) const
        {
            if (indexes)
                row = indexes->getUInt(row);

            if (string_column)
                return string_column->getDataAt(row);

            if (column->isNullAt(row))
                return {};

            auto value = std::string_view{column->getDataAt(row)};

            /// FixedString pads its values with zero bytes, they are not a part of a tag name or a tag value.
            if (is_fixed_string)
                trimRight(value, '\0');

            return value;
        }

    private:
        const IColumn * column;
        const IColumn * indexes = nullptr;
        const ColumnString * string_column = nullptr;
        bool is_fixed_string = false;
    };

    /// A set of tags pointing to the data of the columns it was read from.
    using TagViews = VectorWithMemoryTracking<std::pair<std::string_view, std::string_view>>;

    /// Reads sets of tags from a column of type Array(Tuple(String, String)) containing pairs (tag_name, tag_value).
    class TagsArrayReader
    {
    public:
        TagsArrayReader(std::string_view function_name, size_t argument_index, ColumnPtr column_tags_array)
            : column(std::move(column_tags_array))
        {
            const String original_column_name = column->getName();
            while (true)
            {
                /// The argument can be Array(Tuple(String, String)) or Array(Nothing).
                if (const auto * array_column = checkAndGetColumn<ColumnArray>(column.get()))
                {
                    const auto * tuple_column = checkAndGetColumn<ColumnTuple>(&array_column->getData());
                    if (tuple_column && (tuple_column->tupleSize() == 2))
                    {
                        array = array_column;
                        tag_names.emplace(tuple_column->getColumn(0));
                        tag_values.emplace(tuple_column->getColumn(1));
                        return;
                    }

                    /// [] is of type Array(Nothing).
                    if (checkColumn<ColumnNothing>(&array_column->getData()))
                        return;
                }

                /// The argument can be literal NULL.
                if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(column.get()))
                {
                    if (checkColumn<ColumnNothing>(&nullable_column->getNestedColumn()))
                        return;
                }

                /// The argument can be wrapped in a ColumnMap.
                if (const auto * map_column = checkAndGetColumn<ColumnMap>(column.get()))
                {
                    column = map_column->getNestedColumnPtr();
                    continue;
                }

                /// The argument can be wrapped in ColumnConst or ColumnLowCardinality.
                auto full_column = column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
                if (full_column.get() == column.get())
                    break;
                column = std::move(full_column);
            }

            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN,
                "Illegal column {} of argument #{} of function {}, it must be {}",
                original_column_name, argument_index + 1, function_name, "Array(Tuple(String, String))");
        }

        void appendTo(TagViews & tags, size_t row) const
        {
            if (!array)
                return;

            const auto offsets = array->getOffsets();
            const auto end_offset = offsets[row];
            for (size_t i = offsets[static_cast<ssize_t>(row) - 1]; i != end_offset; ++i)
                tags.emplace_back(tag_names->get(i), tag_values->get(i));
        }

    private:
        /// Keeps `array`, it can be a converted column.
        ColumnPtr column;

        /// Null if all the sets of tags are empty.
        const ColumnArray * array = nullptr;
        std::optional<TagStringReader> tag_names;
        std::optional<TagStringReader> tag_values;
    };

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

    /// Sorts a set of tags and removes duplicate tags.
    /// The function also removes tags with empty values.
    void sortTagsAndRemoveDuplicates(std::string_view function_name, TagViews & tags)
    {
        for (const auto & [tag_name, _] : tags)
        {
            if (tag_name.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function {} must not be called with an empty tag name", function_name);
        }

        std::sort(tags.begin(), tags.end());
        tags.erase(std::unique(tags.begin(), tags.end()), tags.end());

        /// A tag with an empty value means the tag is absent, so drop such tags before checking for
        /// conflicts. This lets a caller pass an empty value for a tag that is also present (with a
        /// non-empty value) in the tags array - e.g. an empty `metric_name` column when `__name__` is
        /// already in the tags - without it being treated as a conflict.
        std::erase_if(tags, [](const auto & tag) { return tag.second.empty(); });

        auto adjacent = std::adjacent_find(tags.begin(), tags.end(), [](const auto & left, const auto & right) { return left.first == right.first; });
        if (adjacent != tags.end())
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Found two tags with the same name {} but different values {} and {} while executing function {}",
                quoteString(adjacent->first), quoteString(adjacent->second), quoteString(std::next(adjacent)->second), function_name);
        }
    }

    /// Reads a set of tags from each row of the arguments [start_argument_index, end_argument_index): the first of them contains a tags
    /// array, the others contain separate pairs name & value. Calls `callback` with each set sorted and without duplicates.
    template <typename Callback>
    void forEachSetOfTags(
        std::string_view function_name,
        const ColumnsWithTypeAndName & arguments,
        size_t start_argument_index,
        size_t end_argument_index,
        Callback && callback)
    {
        chassert(start_argument_index < end_argument_index);
        chassert((end_argument_index - start_argument_index) % 2 == 1);

        const TagsArrayReader tags_array_reader{function_name, start_argument_index, arguments[start_argument_index].column};

        VectorWithMemoryTracking<TagStringReader> readers;
        readers.reserve(end_argument_index - start_argument_index - 1);
        for (size_t i = start_argument_index + 1; i != end_argument_index; ++i)
            readers.emplace_back(*arguments[i].column);

        const size_t num_rows = arguments[start_argument_index].column->size();
        TagViews tags;
        for (size_t row = 0; row != num_rows; ++row)
        {
            tags.clear();
            tags_array_reader.appendTo(tags, row);
            for (size_t i = 0; i != readers.size(); i += 2)
                tags.emplace_back(readers[i].get(row), readers[i + 1].get(row));

            sortTagsAndRemoveDuplicates(function_name, tags);
            callback(tags);
        }
    }

    VectorWithMemoryTracking<TagNamesAndValuesPtr> extractSetsOfTags(
        std::string_view function_name, const ColumnsWithTypeAndName & arguments, size_t start_argument_index, size_t end_argument_index)
    {
        VectorWithMemoryTracking<TagNamesAndValuesPtr> res;
        res.reserve(arguments[start_argument_index].column->size());
        forEachSetOfTags(function_name, arguments, start_argument_index, end_argument_index, [&](const TagViews & tags)
        {
            res.emplace_back(std::make_shared<TagNamesAndValues>(tags.begin(), tags.end()));
        });
        return res;
    }

    /// Makes a column of type Map(String, String) from sets of tags.
    class TagsMapColumnBuilder
    {
    public:
        explicit TagsMapColumnBuilder(size_t num_rows) { offsets->reserve(num_rows); }

        template <typename Tags>
        void add(const Tags & tags)
        {
            for (const auto & [tag_name, tag_value] : tags)
            {
                tag_names->insertData(tag_name.data(), tag_name.length());
                tag_values->insertData(tag_value.data(), tag_value.length());
            }
            offsets->insertValue(tag_names->size());
        }

        [[nodiscard]] ColumnPtr build()
        {
            MutableColumns tuple_columns;
            tuple_columns.reserve(2);
            tuple_columns.push_back(std::move(tag_names));
            tuple_columns.push_back(std::move(tag_values));
            MutableColumnPtr nested_column = ColumnArray::create(ColumnTuple::create(std::move(tuple_columns)), std::move(offsets));
            return ColumnMap::create(std::move(nested_column));
        }

    private:
        ColumnString::MutablePtr tag_names = ColumnString::create();
        ColumnString::MutablePtr tag_values = ColumnString::create();
        ColumnArray::ColumnOffsets::MutablePtr offsets = ColumnArray::ColumnOffsets::create();
    };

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

VectorWithMemoryTracking<TagNamesAndValuesPtr> extractTagNamesAndValuesFromArguments(
    std::string_view function_name,
    const ColumnsWithTypeAndName & arguments,
    size_t start_argument_index)
{
    return extractSetsOfTags(function_name, arguments, start_argument_index, arguments.size());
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
    chassert(argument_index < arguments.size());
    return extractSetsOfTags(function_name, arguments, argument_index, argument_index + 1);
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
    TagsMapColumnBuilder builder{tags_vector.size()};
    for (const auto & tags : tags_vector)
        builder.add(*tags);
    return builder.build();
}


ColumnPtr makeColumnForTagNamesAndValuesFromArguments(
    std::string_view function_name,
    const ColumnsWithTypeAndName & arguments,
    size_t start_argument_index)
{
    chassert(start_argument_index < arguments.size());
    TagsMapColumnBuilder builder{arguments[start_argument_index].column->size()};
    forEachSetOfTags(function_name, arguments, start_argument_index, arguments.size(), [&](const TagViews & tags) { builder.add(tags); });
    return builder.build();
}

}
