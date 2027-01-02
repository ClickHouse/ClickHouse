#include <Storages/ObjectStorage/DataLakes/DeltaLake/DataSkipping.h>

#if USE_PARQUET && USE_DELTA_KERNEL_RS

#include <Common/FieldAccurateComparison.h>
#include <Common/typeid_cast.h>
#include <Core/DecimalFunctions.h>
#include <Columns/ColumnConst.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Field.h>
#include <Core/Range.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Functions/IFunction.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelUtils.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/PartitionValues.h>

#if USE_SIMDJSON
#    include <Common/JSONParsers/SimdJSONParser.h>
#elif USE_RAPIDJSON
#    include <Common/JSONParsers/RapidJSONParser.h>
#endif

#include <cmath>
#include <unordered_map>
#include <unordered_set>

namespace DeltaLake
{

#if USE_SIMDJSON
using JSONParser = DB::SimdJSONParser;
#    define DELTA_LAKE_HAS_JSON_PARSER 1
#elif USE_RAPIDJSON
using JSONParser = DB::RapidJSONParser;
#    define DELTA_LAKE_HAS_JSON_PARSER 1
#else
#    define DELTA_LAKE_HAS_JSON_PARSER 0
#endif

struct DataSkipper::Parser
{
#if DELTA_LAKE_HAS_JSON_PARSER
    JSONParser parser;
#endif
};

namespace
{

/// The statistics of timestamps are truncated to milliseconds, so the maximum can be less than the largest value.
constexpr Int64 TIMESTAMP_MAXIMUM_ADJUSTMENT_MICROSECONDS = 999;

/// 1900-01-01. Old writers have the dates and the timestamps before the Gregorian calendar in the Julian calendar
/// in the data files, and the timestamps before the time zones with the local mean time. The statistics have them
/// as text, so the values in the statistics and in the data files of that time can differ: they are not used.
constexpr Int64 MIN_RELIABLE_DAY = -25567;
constexpr Int64 MIN_RELIABLE_MICROSECOND = MIN_RELIABLE_DAY * 86400 * 1'000'000;

constexpr std::string_view NUM_RECORDS_PREFIX = R"({"numRecords":)";

/// The types of the columns which writers collect the minimum and maximum values of.
bool hasStatistics(const DB::DataTypePtr & type)
{
    const DB::WhichDataType which(type);
    return which.isInt8() || which.isInt16() || which.isInt32() || which.isInt64() || which.isFloat32() || which.isFloat64()
        || which.isDate32() || which.isDateTime64() || which.isString() || which.isDecimal32() || which.isDecimal64()
        || which.isDecimal128();
}

struct Leaf
{
    std::string name;
    std::vector<std::string> physical_path;
    DB::DataTypePtr type;
};

/// Collects the columns of the primitive types under a column: the column itself, or the fields of a struct
/// at any depth. The name of a field is the name of its subcolumn in ClickHouse.
void collectLeaves(
    const std::string & name,
    const DB::DataTypePtr & type,
    const std::string & logical_path,
    const std::string & physical_path,
    const std::vector<std::string> & physical_components,
    const DB::NameToNameMap & physical_names_map,
    std::vector<Leaf> & leaves)
{
    const auto type_without_nullable = DB::removeNullable(type);
    const auto * tuple_type = typeid_cast<const DB::DataTypeTuple *>(type_without_nullable.get());
    if (!tuple_type)
    {
        if (hasStatistics(type_without_nullable))
            leaves.push_back(Leaf{.name = name, .physical_path = physical_components, .type = type});
        return;
    }

    if (!tuple_type->hasExplicitNames())
        return;

    const auto & element_names = tuple_type->getElementNames();
    const auto & element_types = tuple_type->getElements();
    for (size_t i = 0; i < element_names.size(); ++i)
    {
        const auto element_logical_path = appendToLogicalPath(logical_path, element_names[i]);

        /// The map has the full physical path of a field, and the statistics have its own physical name.
        std::string element_physical_path = physical_path.empty() ? element_names[i] : physical_path + "." + element_names[i];
        std::string element_physical_name = element_names[i];
        if (!physical_names_map.empty())
        {
            const auto it = physical_names_map.find(element_logical_path);
            if (it == physical_names_map.end())
                continue;
            element_physical_path = it->second;
            element_physical_name = !physical_path.empty() && element_physical_path.size() > physical_path.size() + 1
                ? element_physical_path.substr(physical_path.size() + 1)
                : element_physical_path;
        }

        auto element_components = physical_components;
        element_components.push_back(element_physical_name);
        collectLeaves(
            name + "." + element_names[i], element_types[i], element_logical_path, element_physical_path, element_components,
            physical_names_map, leaves);
    }
}

/// Counts the names of a column and of all its subcolumns: the fields of a struct at any depth, whatever their types.
/// Unlike `collectLeaves`, it does not skip the columns without statistics, because such a column can still have
/// the same name as a column with statistics.
void countSubcolumnNames(const std::string & name, const DB::DataTypePtr & type, std::unordered_map<std::string, size_t> & name_counts)
{
    ++name_counts[name];

    const auto type_without_nullable = DB::removeNullable(type);
    const auto * tuple_type = typeid_cast<const DB::DataTypeTuple *>(type_without_nullable.get());
    if (!tuple_type)
        return;

    const auto & element_names = tuple_type->getElementNames();
    const auto & element_types = tuple_type->getElements();
    for (size_t i = 0; i < element_names.size(); ++i)
        countSubcolumnNames(name + "." + element_names[i], element_types[i], name_counts);
}

/// Whether the condition on a column can be true for a row where the column is NULL, by the kinds of its atoms.
///
/// `KeyCondition` cannot apply functions to NULL, so for NULL it treats the atoms with functions of the column
/// (`CAST(c AS Date) = '2000-01-01'`, `toYear(c) > 2000`) as unknown. But such an atom is not true for NULL:
/// the functions which it understands return NULL for NULL, or throw (a conversion to a type without `Nullable`).
/// So the condition can be true for NULL only through an atom that accepts NULL: `IS NULL`, a range with NULL,
/// a set, or a function that is unknown to `KeyCondition`.
///
/// The functions of an atom can also map NULL to a value (`ifNull`, `coalesce`, `assumeNotNull`), and then the atom
/// can be true for NULL: such an atom is treated as unknown, see `chainKeepsNull`.
bool chainKeepsNull(const DB::KeyCondition::MonotonicFunctionsChain & chain)
{
    for (const auto & function : chain)
    {
        /// A conversion to a type without `Nullable` throws for NULL.
        const auto & name = function->getName();
        if (name == "CAST" || name == "_CAST" || name == "accurateCast")
            continue;

        DB::ColumnsWithTypeAndName arguments;
        for (const auto & type : function->getArgumentTypes())
            arguments.emplace_back(type->createColumnConstWithDefaultValue(1), type, "");
        if (!function->prepare(arguments)->isNullPropagating(function->getResultType()))
            return false;
    }
    return true;
}

bool mayBeTrueForNull(const DB::KeyCondition & condition)
{
    using Element = DB::KeyCondition::RPNElement;

    std::vector<bool> stack;
    for (const auto & element : condition.getRPN())
    {
        switch (element.function)
        {
            case Element::FUNCTION_IN_RANGE:
                /// NULL is the value after all of the other values.
                stack.push_back(
                    (element.range.right_included && element.range.right.isPositiveInfinity())
                    || !chainKeepsNull(element.monotonic_functions_chain));
                break;
            case Element::FUNCTION_NOT_IN_RANGE:
                stack.push_back(!chainKeepsNull(element.monotonic_functions_chain));
                break;
            case Element::FUNCTION_IS_NOT_NULL:
            case Element::ALWAYS_FALSE:
                /// The negation of a comparison with NULL is not true either.
                stack.push_back(false);
                break;
            case Element::FUNCTION_AND:
            case Element::FUNCTION_OR:
            {
                if (stack.size() < 2)
                    return true;
                const bool rhs = stack.back();
                stack.pop_back();
                stack.back() = element.function == Element::FUNCTION_AND ? (stack.back() && rhs) : (stack.back() || rhs);
                break;
            }
            case Element::FUNCTION_NOT:
                /// Whether the argument can be false is not tracked.
                return true;
            default:
                stack.push_back(true);
                break;
        }
    }
    return stack.size() != 1 || stack.back();
}

DB::ExpressionActionsPtr makeKeyExpression(const DB::NamesAndTypesList & columns, const DB::ContextPtr & context)
{
    return std::make_shared<DB::ExpressionActions>(DB::ActionsDAG(columns), DB::ExpressionActionsSettings(context));
}

#if DELTA_LAKE_HAS_JSON_PARSER

using Element = JSONParser::Element;

bool findByPath(const Element & root, const std::vector<std::string> & path, Element & result)
{
    Element current = root;
    for (const auto & key : path)
    {
        if (!current.isObject())
            return false;
        Element next;
        if (!current.getObject().find(key, next))
            return false;
        current = next;
    }
    result = current;
    return true;
}

/// A bound of the unscaled values of a decimal column from a number in JSON. The parser has already
/// rounded the number to a floating point value, so the bound is widened by the error of the rounding.
std::optional<Int128> getDecimalBound(Float64 value, UInt32 scale, bool is_maximum)
{
    const Float64 scaled = value * std::pow(10.0, static_cast<Float64>(scale));
    if (!std::isfinite(scaled))
        return {};

    const Float64 margin = std::abs(scaled) * 1e-15 + 1;
    const Float64 bound = is_maximum ? std::ceil(scaled + margin) : std::floor(scaled - margin);
    if (std::abs(bound) > 1e37)
        return {};
    return static_cast<Int128>(bound);
}

std::optional<DB::Field> makeDecimalField(Int128 unscaled, const DB::DataTypePtr & type)
{
    const UInt32 scale = DB::getDecimalScale(*type);
    const DB::WhichDataType which(type);
    if (which.isDecimal32())
    {
        if (unscaled > std::numeric_limits<Int32>::max() || unscaled < std::numeric_limits<Int32>::min())
            return {};
        return DB::Field(DB::DecimalField<DB::Decimal32>(DB::Decimal32(static_cast<Int32>(unscaled)), scale));
    }
    if (which.isDecimal64())
    {
        if (unscaled > std::numeric_limits<Int64>::max() || unscaled < std::numeric_limits<Int64>::min())
            return {};
        return DB::Field(DB::DecimalField<DB::Decimal64>(DB::Decimal64(static_cast<Int64>(unscaled)), scale));
    }
    return DB::Field(DB::DecimalField<DB::Decimal128>(DB::Decimal128(unscaled), scale));
}

/// The minimum or the maximum value of a column of the type `type` (without `Nullable`) from the statistics.
/// The value can have the type which the column had when the data file was written, if its type was widened.
/// Returns nothing if the value cannot be a bound: the file is not skipped by this column then.
std::optional<DB::Field> getBound(const Element & element, const DB::DataTypePtr & type, bool is_maximum)
{
    const DB::WhichDataType which(type);

    if (which.isInt8() || which.isInt16() || which.isInt32() || which.isInt64())
    {
        if (element.isInt64())
            return DB::Field(element.getInt64());
        return {};
    }

    if (which.isFloat32() || which.isFloat64())
    {
        Float64 value = 0;
        if (element.isDouble())
            value = element.getDouble();
        else if (element.isInt64())
            value = static_cast<Float64>(element.getInt64());
        else
            return {};
        if (std::isnan(value))
            return {};

        /// The statistics have the shortest text that reads back as the value of the column, which for a `float`
        /// column is not the nearest `double`. A `double` column can have been a `float` column when the data file
        /// was written (type widening), so its bound is the outer one of the value as `float` and as `double`.
        const auto float_value = static_cast<Float64>(static_cast<Float32>(value));
        if (which.isFloat32())
            return DB::Field(float_value);
        return DB::Field(is_maximum ? std::max(value, float_value) : std::min(value, float_value));
    }

    if (which.isDecimal())
    {
        const UInt32 scale = DB::getDecimalScale(*type);
        if (element.isInt64())
        {
            Int128 unscaled = 0;
            if (common::mulOverflow(static_cast<Int128>(element.getInt64()), DB::DecimalUtils::scaleMultiplier<Int128>(scale), unscaled))
                return {};
            return makeDecimalField(unscaled, type);
        }
        if (element.isDouble())
        {
            const auto unscaled = getDecimalBound(element.getDouble(), scale, is_maximum);
            if (!unscaled)
                return {};
            return makeDecimalField(*unscaled, type);
        }
        return {};
    }

    if (!element.isString())
        return {};
    const auto str = element.getString();

    if (which.isString())
        return DB::Field(String(str));

    if (which.isDate32())
    {
        const auto days = tryParseDate(str);
        if (!days || *days < MIN_RELIABLE_DAY)
            return {};
        return DB::Field(*days);
    }

    if (which.isDateTime64())
    {
        auto microseconds = tryParseTimestamp(str);
        if (!microseconds || *microseconds < MIN_RELIABLE_MICROSECOND)
            return {};
        if (is_maximum && common::addOverflow(*microseconds, TIMESTAMP_MAXIMUM_ADJUSTMENT_MICROSECONDS, *microseconds))
            return {};
        return DB::Field(DB::DecimalField<DB::DateTime64>(DB::DateTime64(*microseconds), 6));
    }

    return {};
}

#endif

}

std::optional<UInt64> tryGetNumRecords(std::string_view stats)
{
    /// Writers put the number of the records first, so usually the statistics do not have to be parsed.
    if (stats.starts_with(NUM_RECORDS_PREFIX))
    {
        auto rest = stats.substr(NUM_RECORDS_PREFIX.size());
        size_t digits = 0;
        while (digits < rest.size() && rest[digits] >= '0' && rest[digits] <= '9')
            ++digits;
        UInt64 result = 0;
        if (digits > 0 && digits < rest.size() && (rest[digits] == ',' || rest[digits] == '}') && DB::tryParse(result, rest.substr(0, digits)))
            return result;
    }

#if DELTA_LAKE_HAS_JSON_PARSER
    JSONParser parser;
    Element document;
    if (!parser.parse(stats, document) || !document.isObject())
        return {};

    Element num_records;
    if (!document.getObject().find("numRecords", num_records))
        return {};
    if (num_records.isUInt64())
        return num_records.getUInt64();
    if (num_records.isInt64() && num_records.getInt64() >= 0)
        return static_cast<UInt64>(num_records.getInt64());
#endif
    return {};
}

DataSkipper::DataSkipper(
    const DB::ActionsDAG & filter,
    const DB::NamesAndTypesList & table_schema,
    const DB::Names & partition_columns,
    const DB::NameToNameMap & physical_names_map,
    DB::ContextPtr context)
    : parser(std::make_unique<Parser>())
{
    if (filter.getOutputs().empty())
        return;

    std::unordered_set<std::string_view> filter_columns;
    for (const auto * input : filter.getInputs())
        filter_columns.insert(input->result_name);

    const std::unordered_set<std::string> partition_columns_set(partition_columns.begin(), partition_columns.end());

    struct Candidate
    {
        Leaf leaf;
        bool is_partition_column = false;
    };
    std::vector<Candidate> candidates;
    for (const auto & [name, type] : table_schema)
    {
        const auto logical_path = appendToLogicalPath({}, name);
        std::string physical_name = name;
        if (!physical_names_map.empty())
        {
            const auto it = physical_names_map.find(logical_path);
            if (it == physical_names_map.end())
                continue;
            physical_name = it->second;
        }

        if (partition_columns_set.contains(name))
        {
            candidates.push_back(Candidate{.leaf = Leaf{.name = name, .physical_path = {physical_name}, .type = type}, .is_partition_column = true});
            continue;
        }

        std::vector<Leaf> leaves;
        collectLeaves(name, type, logical_path, physical_name, {physical_name}, physical_names_map, leaves);
        for (auto & leaf : leaves)
            candidates.push_back(Candidate{.leaf = std::move(leaf), .is_partition_column = false});
    }

    /// A top-level column with a dot in its name (`a.b`) and a field of a struct (`a` -> `b`), or two such fields
    /// inside structs, can have the same name of the subcolumn. The filter cannot tell which of them it refers to,
    /// so such columns are not used: binding the condition to the statistics of the wrong one would skip the files
    /// with matching rows. The names are counted over all columns of the schema, not only the candidates: the other
    /// column can have a type without statistics (an array) and still be the one the filter refers to.
    std::unordered_map<std::string, size_t> name_counts;
    for (const auto & [name, type] : table_schema)
        countSubcolumnNames(name, type, name_counts);

    const DB::ActionsDAGWithInversionPushDown inverted_dag(filter.getOutputs().front(), context, /* boolean_context */ true);

    DB::NamesAndTypesList joint_key;
    for (auto & [leaf, is_partition_column] : candidates)
    {
        if (!filter_columns.contains(leaf.name) || name_counts[leaf.name] > 1)
            continue;

        leaf.type = useTimeZoneOfFilterColumn(leaf.type, leaf.name, filter);
        const auto type = DB::removeNullable(leaf.type);
        DB::KeyCondition condition(inverted_dag, context, {leaf.name}, makeKeyExpression({{leaf.name, type}}, context));
        if (condition.alwaysUnknownOrTrue())
            continue;

        /// The minimum and the maximum of a column with NaN do not tell if the column has NaN.
        if (!is_partition_column && DB::KeyCondition::typeMayHideNaN(type))
            condition.relaxAtomsOverNaNHidingColumns({type});

        Column column{
            .name = leaf.name,
            .physical_path = std::move(leaf.physical_path),
            .is_partition_column = is_partition_column,
            .type = type,
            .is_nullable = leaf.type->isNullable(),
            .condition = std::move(condition),
            .null_condition = {},
            .nullable_type = leaf.type,
        };
        if (column.is_nullable)
        {
            column.null_condition.emplace(
                inverted_dag, context, DB::Names{column.name}, makeKeyExpression({{column.name, leaf.type}}, context), /* single_point */ true);
            column.may_be_true_for_null = mayBeTrueForNull(*column.null_condition);
        }

        joint_key.emplace_back(column.name, type);
        columns.push_back(std::move(column));
    }

    if (columns.size() > 1)
    {
        joint_types = joint_key.getTypes();
        joint_condition.emplace(inverted_dag, context, joint_key.getNames(), makeKeyExpression(joint_key, context));
        joint_condition->relaxAtomsOverNaNHidingColumns(joint_types);
    }
}

DataSkipper::~DataSkipper() = default;

bool DataSkipper::canSkip(std::string_view stats, const PartitionValues * partition_values) const
{
    if (columns.empty())
        return false;

    bool has_stats = false;
#if DELTA_LAKE_HAS_JSON_PARSER
    std::optional<Int64> num_records;
    Element document;
    Element min_values;
    Element max_values;
    Element null_counts;
    bool has_min_values = false;
    bool has_max_values = false;
    bool has_null_counts = false;
    if (!stats.empty() && parser->parser.parse(stats, document) && document.isObject())
    {
        has_stats = true;
        const auto object = document.getObject();
        if (Element element; object.find("numRecords", element) && element.isInt64())
            num_records = element.getInt64();
        has_min_values = object.find("minValues", min_values);
        has_max_values = object.find("maxValues", max_values);
        has_null_counts = object.find("nullCount", null_counts);
    }
#else
    UNUSED(stats);
#endif

    DB::Hyperrectangle hyperrectangle;
    hyperrectangle.reserve(columns.size());

    for (const auto & column : columns)
    {
        /// What is known about the values of the column in the data file.
        bool is_known = false;
        bool may_have_nulls = column.is_nullable;
        bool has_only_nulls = false;
        std::optional<DB::Field> min;
        std::optional<DB::Field> max;

        if (column.is_partition_column)
        {
            if (partition_values)
            {
                /// A partition without a value or with NULL is the partition of NULL, and so is an empty string
                /// for a column which is not a string (see `parsePartitionValue`).
                DB::Field value;
                for (const auto & [name, serialized_value] : *partition_values)
                {
                    if (name == column.physical_path.front())
                    {
                        value = parsePartitionValue(serialized_value, column.type);
                        break;
                    }
                }

                if (value.isNull())
                {
                    is_known = column.is_nullable;
                    has_only_nulls = true;
                }
                else
                {
                    /// NaN is not a bound of a range.
                    const bool is_nan = value.getType() == DB::Field::Types::Float64 && std::isnan(value.safeGet<Float64>());
                    if (!is_nan)
                    {
                        is_known = true;
                        may_have_nulls = false;
                        min = value;
                        max = std::move(value);
                    }
                }
            }
        }
        else if (has_stats)
        {
#if DELTA_LAKE_HAS_JSON_PARSER
            is_known = true;

            std::optional<Int64> null_count;
            if (Element element; has_null_counts && findByPath(null_counts, column.physical_path, element) && element.isInt64())
                null_count = element.getInt64();

            /// The statistics count the rows which a deletion vector removes, so they are the bounds of the values
            /// of the remaining rows, and the number of NULLs is exact only if there are no NULLs or only NULLs.
            may_have_nulls = column.is_nullable && !(null_count && *null_count == 0);
            has_only_nulls = column.is_nullable && null_count && num_records && *num_records > 0 && *null_count == *num_records;

            if (Element element; has_min_values && findByPath(min_values, column.physical_path, element))
                min = getBound(element, column.type, /* is_maximum */ false);
            if (Element element; has_max_values && findByPath(max_values, column.physical_path, element))
                max = getBound(element, column.type, /* is_maximum */ true);
#endif
        }

        if (!is_known)
        {
            hyperrectangle.push_back(DB::Range::createWholeUniverse());
            continue;
        }

        /// Writers with bugs have written the maximum less than the minimum: such bounds say nothing.
        if (min && max && DB::accurateLess(*max, *min))
        {
            min.reset();
            max.reset();
        }

        /// The range of the values that are not NULL. The statistics can have only one of the bounds.
        std::optional<DB::Range> range;
        if (min && max)
            range.emplace(DB::FieldRef(*min), true, DB::FieldRef(*max), true);
        else if (min)
            range = DB::Range::createLeftBounded(DB::FieldRef(*min), true);
        else if (max)
            range = DB::Range::createRightBounded(DB::FieldRef(*max), true);

        bool may_be_true = false;
        if (!has_only_nulls)
            may_be_true = !range || column.condition.checkInHyperrectangle({*range}, {column.type}).can_be_true;
        if (!may_be_true && may_have_nulls && column.may_be_true_for_null)
        {
            /// NULL is the value after all of the other values.
            const DB::Field null_field = DB::POSITIVE_INFINITY;
            const DB::FieldRef null(null_field);
            may_be_true = column.null_condition->mayBeTrueInRange(1, &null, &null, {column.nullable_type});
        }
        if (!may_be_true)
            return true;

        if (range && !may_have_nulls)
            hyperrectangle.push_back(*range);
        else
            hyperrectangle.push_back(DB::Range::createWholeUniverse());
    }

    return joint_condition && !joint_condition->checkInHyperrectangle(hyperrectangle, joint_types).can_be_true;
}

}

#endif
