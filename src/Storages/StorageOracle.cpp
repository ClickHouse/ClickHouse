#include <Storages/StorageOracle.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/QueryNode.h>
#include <Columns/ColumnLowCardinality.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/FieldVisitorToString.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Common/RemoteHostFilter.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/logger_useful.h>
#include <Common/parseAddress.h>
#include <Common/timespanFromSeconds.h>
#include <Core/Oracle/TypeConversion.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSubquery.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/Sources/OracleSource.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/Oracle/OracleSettings.h>
#include <Storages/StorageFactory.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/transformQueryForExternalDatabase.h>

#include <Poco/UTF8String.h>

#include <mutex>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_oracle;
    extern const SettingsBool external_table_functions_use_nulls;
    extern const SettingsBool external_table_strict_query;
    extern const SettingsBool transform_null_in;
}

namespace OracleSetting
{
    extern const OracleSettingsUInt64 connection_pool_size;
    extern const OracleSettingsUInt64 connect_timeout;
    extern const OracleSettingsUInt64 read_write_timeout;
    extern const OracleSettingsUInt64 fetch_size;
    extern const OracleSettingsUInt64 insert_batch_size;
    extern const OracleSettingsBool secure;
    extern const OracleSettingsBool verify_certificate;
    extern const OracleSettingsString ssl_ca_pem;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_QUERY;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int QUERY_WAS_CANCELLED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNEXPECTED_PACKET_FROM_SERVER;
}

namespace
{

/// Oracle accepts at most this number of the elements of a list in an expression.
constexpr size_t MAX_ELEMENTS_OF_LIST = 1000;

/// An identifier in a query for Oracle. There is no way to write a double quote inside it.
String quoteIdentifier(const String & name)
{
    if (name.empty() || name.contains('"') || name.contains('\0'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid identifier for Oracle: {}", quoteString(name));
    return '"' + name + '"';
}

String getQualifiedTableName(const String & schema, const String & table)
{
    return schema.empty() ? quoteIdentifier(table) : quoteIdentifier(schema) + '.' + quoteIdentifier(table);
}

/// The query that reads the columns of the result of a query given by the user.
/// The list of the columns is not empty: at least one column is always asked from a storage,
/// also by a query like `SELECT count()`, and `StorageSnapshot::check` refuses an empty list.
String buildQueryOverUserQuery(const String & user_query, const Names & columns)
{
    WriteBufferFromOwnString out;
    /// Oracle allows a query that declares a function in its `WITH` clause in a subquery only with this hint.
    out << "SELECT /*+ WITH_PLSQL */ ";
    for (size_t i = 0; i < columns.size(); ++i)
    {
        if (i)
            out << ", ";
        out << quoteIdentifier(columns[i]);
    }
    /// Unlike in other databases, a subquery needs no alias in Oracle, and `AS` is not allowed before one.
    /// The parenthesis is on a new line, so that a comment at the end of the query does not hide it.
    out << " FROM (" << user_query << "\n)";
    return out.str();
}

/// The time zone of a date and time type, or nullptr for another type.
const DateLUTImpl * tryGetTimeZone(const DataTypePtr & type)
{
    const DataTypePtr nested = removeNullable(removeLowCardinality(type));
    const WhichDataType which(nested);
    if (which.isDateTime64())
        return &assert_cast<const DataTypeDateTime64 &>(*nested).getTimeZone();
    if (which.isDateTime())
        return &assert_cast<const DataTypeDateTime &>(*nested).getTimeZone();
    return nullptr;
}

/// Whether a local time is the same moment of time in both time zones, such as in `UTC` and in `Etc/UTC`.
bool haveSameLocalTime(const DateLUTImpl & lhs, const DateLUTImpl & rhs)
{
    return &lhs == &rhs
        || (lhs.hasFixedOffset() && rhs.hasFixedOffset() && lhs.getOffsetAtStartOfEpoch() == rhs.getOffsetAtStartOfEpoch());
}

/// The properties of the constants that a column is compared with in the filter of a query. For some of them
/// the comparison gives different results in Oracle and in ClickHouse, depending on the type of the column.
struct ComparedConstants
{
    /// A fixed point number is compared with a floating point constant as a floating point number in ClickHouse.
    bool has_float = false;

    /// The text of a date and time constant is its local time in its own time zone, and Oracle compares it with
    /// the local times of a column without a time zone, which ClickHouse reads in the time zone of the column.
    bool has_time_in_other_time_zone = false;

    /// The number of the digits of the fraction of a second in the texts of the date and time constants.
    /// The text of a constant is converted by Oracle to the type of the column, and a `DATE` has no fraction.
    UInt32 max_time_scale = 0;

    /// A number. Oracle does not compare a date with a number, and ClickHouse compares it with the number of seconds.
    bool has_number = false;

    /// An integer or a decimal number with more significant digits than a `NUMBER` of Oracle holds.
    /// Oracle rounds the literal, and compares the column with another number.
    bool has_inexact_number = false;

    /// A date or a date and time. It is sent as a text, which Oracle does not compare with a number.
    bool has_time = false;

    /// `true` or `false`, which are not literals in the SQL of Oracle before the version 23.
    bool has_bool = false;

    /// A constant of any other type than a number, a date, a string or `NULL`: nothing is known about how Oracle reads it.
    bool has_other = false;

    /// A string. It is sent to Oracle only for a column of dates, and only in the format below,
    /// so the text of a string from a query never gets into the query for Oracle as it is.
    bool has_text = false;

    /// A string that is not a date and time in the format `YYYY-MM-DD[ hh:mm:ss[.fraction]]`,
    /// or that ClickHouse and Oracle read as different dates when they compare it with the column.
    bool has_other_text = false;

    /// `column_time_zone` is the time zone of the column that the constant is compared with,
    /// or nullptr if it is not a column of dates and times.
    void addType(const DataTypePtr & type, const DateLUTImpl * column_time_zone)
    {
        const DataTypePtr nested = removeNullable(removeLowCardinality(type));
        const WhichDataType which(nested);

        /// `Bool` is `UInt8` with another name.
        const bool is_bool = isBool(nested);
        const bool is_number = !is_bool && (which.isInteger() || which.isFloat() || which.isDecimal());
        const bool is_time = which.isDate() || which.isDate32() || which.isDateTime() || which.isDateTime64();
        has_bool |= is_bool;
        has_number |= is_number;
        has_time |= is_time;

        if (!is_bool && !is_number && !is_time && !which.isString() && !which.isFixedString() && !which.isNothing()
            && !which.isTuple() && !which.isArray())
            has_other = true;

        if (which.isFloat())
        {
            has_float = true;
        }
        else if (which.isDateTime())
        {
            if (!column_time_zone || !haveSameLocalTime(assert_cast<const DataTypeDateTime &>(*nested).getTimeZone(), *column_time_zone))
                has_time_in_other_time_zone = true;
        }
        else if (which.isDateTime64())
        {
            const auto & datetime_type = assert_cast<const DataTypeDateTime64 &>(*nested);
            if (!column_time_zone || !haveSameLocalTime(datetime_type.getTimeZone(), *column_time_zone))
                has_time_in_other_time_zone = true;
            max_time_scale = std::max(max_time_scale, datetime_type.getScale());
        }
        else if (which.isTuple())
        {
            for (const auto & element : assert_cast<const DataTypeTuple &>(*nested).getElements())
                addType(element, column_time_zone);
        }
        else if (which.isArray())
        {
            addType(assert_cast<const DataTypeArray &>(*nested).getNestedType(), column_time_zone);
        }
    }

    /// ClickHouse converts a string to the type of the column that it is compared with, and it is lenient about it:
    /// it drops the digits of the fraction of a second that the type does not have, reads the hour 25 as an hour
    /// of the next day, and replaces a date out of the range of `DateTime` with the nearest one of the range.
    /// Oracle compares the column with the date and time as it is written, or refuses it. So a string is a date and
    /// time for Oracle only if ClickHouse reads it as exactly what is written in it.
    void addText(std::string_view text, const DataTypePtr & column_type)
    {
        has_text = true;

        static constexpr std::string_view pattern = "dddd-dd-dd dd:dd:dd";
        const auto matches = [&](size_t size)
        {
            for (size_t i = 0; i < size; ++i)
                if (pattern[i] == 'd' ? !isNumericASCII(text[i]) : text[i] != pattern[i])
                    return false;
            return true;
        };

        constexpr size_t date_size = 10;
        const bool has_time_of_day = text.size() >= pattern.size();
        UInt32 text_scale = 0;
        if (text.size() == date_size || text.size() == pattern.size())
        {
            if (!matches(text.size()))
            {
                has_other_text = true;
                return;
            }
        }
        else if (text.size() > pattern.size() + 1 && text.size() <= pattern.size() + 10 && matches(pattern.size()) && text[pattern.size()] == '.'
            && std::all_of(text.begin() + pattern.size() + 1, text.end(), isNumericASCII))
        {
            text_scale = static_cast<UInt32>(text.size() - pattern.size() - 1);
        }
        else
        {
            has_other_text = true;
            return;
        }

        const DataTypePtr nested_column_type = removeNullable(removeLowCardinality(column_type));
        const WhichDataType which(nested_column_type);

        /// ClickHouse reads the string in the time zone of the column. (If the type of the column has no time zone,
        /// it is the time zone of the session, and a condition on the column is sent only if they are the same.)
        const DateLUTImpl * time_zone = tryGetTimeZone(column_type);
        if (!time_zone)
        {
            /// A condition on a column of another type with a string is not sent to Oracle.
            return;
        }

        /// The years in which ClickHouse reads every date and time exactly as a value of the type.
        UInt32 min_year = 1;
        UInt32 max_year = 9998;
        UInt32 column_scale = 0;
        if (which.isDateTime())
        {
            /// The range of `DateTime` is from 1970-01-01 to 2106-02-07 in UTC.
            min_year = 1971;
            max_year = 2105;
        }
        else
        {
            column_scale = assert_cast<const DataTypeDateTime64 &>(*nested_column_type).getScale();
            if (column_scale >= 8)
            {
                /// With 9 digits of the fraction of a second, the ticks of 292 years before and after 1970 fit into 64 bits.
                min_year = 1678;
                max_year = 2261;
            }
            else if (time_zone->getOffsetAtStartOfEpoch() >= 0)
            {
                /// In a time zone behind UTC the last hours of the year 9999 are in the year 10000 in UTC,
                /// and ClickHouse does not find such a value equal to the string that it is read from.
                max_year = 9999;
            }
        }

        const auto number = [&](size_t offset, size_t size)
        {
            UInt32 res = 0;
            for (size_t i = 0; i < size; ++i)
                res = res * 10 + static_cast<UInt32>(text[offset + i] - '0');
            return res;
        };

        const UInt32 year = number(0, 4);
        const UInt32 month = number(5, 2);
        const UInt32 day = number(8, 2);
        const bool is_valid_date = year >= min_year && year <= max_year && month >= 1 && month <= 12 && day >= 1
            && day <= time_zone->daysInMonth(static_cast<Int16>(year), static_cast<UInt8>(month));
        const bool is_valid_time_of_day = !has_time_of_day || (number(11, 2) <= 23 && number(14, 2) <= 59 && number(17, 2) <= 59);

        if (!is_valid_date || !is_valid_time_of_day || text_scale > column_scale)
        {
            has_other_text = true;
            return;
        }

        max_time_scale = std::max(max_time_scale, text_scale);
    }

    /// The text of an integer or a decimal number. A `NUMBER` of Oracle holds 38 significant decimal digits,
    /// and its exponent is wide enough for every integer and decimal type of ClickHouse,
    /// so only the significant digits matter: the leading and the trailing zeros do not.
    void addExactNumber(std::string_view text)
    {
        static constexpr size_t max_significant_digits = 38;

        String digits;
        for (const char c : text)
            if (isNumericASCII(c))
                digits += c;

        const size_t first = digits.find_first_not_of('0');
        if (first == String::npos)
            return;
        const size_t last = digits.find_last_not_of('0');
        if (last - first + 1 > max_significant_digits)
            has_inexact_number = true;
    }

    void addValue(const Field & value, const DataTypePtr & column_type)
    {
        switch (value.getType())
        {
            case Field::Types::String:
                addText(value.safeGet<String>(), column_type);
                break;
            case Field::Types::Float64:
                has_float = true;
                break;
            case Field::Types::Int128:
            case Field::Types::UInt128:
            case Field::Types::Int256:
            case Field::Types::UInt256:
            case Field::Types::Decimal32:
            case Field::Types::Decimal64:
            case Field::Types::Decimal128:
            case Field::Types::Decimal256:
                addExactNumber(applyVisitor(FieldVisitorToString(), value));
                break;
            case Field::Types::Tuple:
                for (const auto & element : value.safeGet<Tuple>())
                    addValue(element, column_type);
                break;
            case Field::Types::Array:
                for (const auto & element : value.safeGet<Array>())
                    addValue(element, column_type);
                break;
            default:
                break;
        }
    }
};

/// What is known about the filter of a query.
struct FilterAnalysis
{
    /// The query is not available as a query tree, so nothing is known about the constants and the conditions
    /// of its filter, and nothing of the filter is sent. The queries of users always have a query tree:
    /// this is about a caller inside the server that has analyzed a query with `TreeRewriter`.
    bool unknown = false;

    /// Oracle limits the number of the elements of a list.
    bool has_long_list = false;

    /// By the name of a column.
    UnorderedMapWithMemoryTracking<String, ComparedConstants> constants;

    /// The columns of the conditions that would be sent to Oracle, but are not valid conditions there.
    NameSet columns_of_invalid_conditions;

    /// Such a condition has no columns, so it cannot be kept from Oracle by its columns: nothing of the filter is sent.
    bool has_invalid_condition_without_columns = false;
};

/// Whether the expression consists only of columns, constants and the functions
/// that `transformQueryForExternalDatabase` sends to an external database.
bool consistsOfPushableFunctions(const IQueryTreeNode * node)
{
    static const NameSet pushable_functions = {
        "and", "or", "not", "equals", "notEquals", "less", "greater", "lessOrEquals", "greaterOrEquals", "in", "isNull", "isNotNull"};

    checkStackSize();

    if (node->as<ColumnNode>() || node->as<ConstantNode>())
        return true;

    const auto * function_node = node->as<FunctionNode>();
    if (!function_node || !pushable_functions.contains(function_node->getFunctionName()))
        return false;

    return std::ranges::all_of(
        function_node->getArguments().getNodes(), [](const QueryTreeNodePtr & argument) { return consistsOfPushableFunctions(argument.get()); });
}

/// `transformQueryForExternalDatabase` writes the numbers 0 and 1 as `1 = 0` and `1 = 1`
/// where they are operands of `AND` and `OR`, and where one of them is the whole condition.
/// Other constants, such as `true`, `NULL` or 5, are written as they are, and they are not conditions in Oracle.
bool isBooleanConstant(const IQueryTreeNode * node)
{
    const auto * constant_node = node->as<ConstantNode>();
    if (!constant_node || constant_node->getResultType()->getName() != "UInt8")
        return false;

    UInt64 value = 0;
    return constant_node->getValue().tryGet<UInt64>(value) && value <= 1;
}

/// Whether Oracle accepts the expression as a condition. Its SQL has no values of the boolean type before the version 23:
/// a comparison cannot be an operand of another comparison or of `IS NULL`, and a column or a constant is not a condition.
/// It is called for an expression of the functions above.
bool isValidCondition(const IQueryTreeNode * node, bool boolean_constant_is_allowed)
{
    checkStackSize();

    if (boolean_constant_is_allowed && isBooleanConstant(node))
        return true;

    const auto * function_node = node->as<FunctionNode>();
    if (!function_node)
        return false;

    const String & name = function_node->getFunctionName();
    const auto & arguments = function_node->getArguments().getNodes();
    if (name == "and" || name == "or")
        return std::ranges::all_of(arguments, [](const QueryTreeNodePtr & argument) { return isValidCondition(argument.get(), true); });
    if (name == "not")
        return std::ranges::all_of(arguments, [](const QueryTreeNodePtr & argument) { return isValidCondition(argument.get(), false); });

    return std::ranges::all_of(
        arguments, [](const QueryTreeNodePtr & argument) { return argument->as<ColumnNode>() || argument->as<ConstantNode>(); });
}

void collectColumnNames(const IQueryTreeNode * node, NameSet & names)
{
    checkStackSize();

    if (const auto * column_node = node->as<ColumnNode>())
        names.insert(column_node->getColumnName());

    for (const auto & child : node->getChildren())
        if (child)
            collectColumnNames(child.get(), names);
}

/// Finds the conditions that would be sent to Oracle as they are, but are not valid there.
/// The conditions that are combined with `AND` are sent independently of each other.
void findInvalidConditions(const IQueryTreeNode * node, FilterAnalysis & res)
{
    checkStackSize();

    if (const auto * function_node = node->as<FunctionNode>(); function_node && function_node->getFunctionName() == "and")
    {
        for (const auto & argument : function_node->getArguments().getNodes())
            findInvalidConditions(argument.get(), res);
        return;
    }

    if (!consistsOfPushableFunctions(node) || isValidCondition(node, true))
        return;

    NameSet names;
    collectColumnNames(node, names);
    if (names.empty())
        res.has_invalid_condition_without_columns = true;
    else
        res.columns_of_invalid_conditions.insert(names.begin(), names.end());
}

FilterAnalysis analyzeFilter(const SelectQueryInfo & query_info)
{
    static const NameSet comparison_functions = {"equals", "notEquals", "less", "greater", "lessOrEquals", "greaterOrEquals", "in", "notIn"};

    FilterAnalysis res;

    const auto * query_node = query_info.query_tree ? query_info.query_tree->as<QueryNode>() : nullptr;
    if (query_info.syntax_analyzer_result || !query_node)
    {
        res.unknown = true;
        return res;
    }

    std::vector<const IQueryTreeNode *> nodes; /// STYLE_CHECK_ALLOW_STD_CONTAINERS: a short-lived stack of pointers
    if (query_node->hasWhere())
    {
        nodes.push_back(query_node->getWhere().get());
        findInvalidConditions(query_node->getWhere().get(), res);
    }
    if (query_node->hasPrewhere())
    {
        nodes.push_back(query_node->getPrewhere().get());
        findInvalidConditions(query_node->getPrewhere().get(), res);
    }

    while (!nodes.empty())
    {
        const auto * node = nodes.back();
        nodes.pop_back();

        if (const auto * constant_node = node->as<ConstantNode>())
        {
            const Field & value = constant_node->getValue();
            if (value.getType() == Field::Types::Tuple)
                res.has_long_list |= value.safeGet<Tuple>().size() > MAX_ELEMENTS_OF_LIST;
            else if (value.getType() == Field::Types::Array)
                res.has_long_list |= value.safeGet<Array>().size() > MAX_ELEMENTS_OF_LIST;
        }
        else if (const auto * function_node = node->as<FunctionNode>(); function_node && comparison_functions.contains(function_node->getFunctionName()))
        {
            /// A comparison of columns with constants: every constant is compared with every column of it.
            const auto & arguments = function_node->getArguments().getNodes();

            /// A comparison of columns with each other: Oracle does not compare a date with a number,
            /// and ClickHouse compares it with the number of seconds or days. And Oracle compares the local times
            /// of two columns of dates, while ClickHouse compares the moments of time, which is the same
            /// only if a local time is the same moment of time in the time zones of both columns.
            bool has_time_column = false;
            bool has_number_column = false;
            bool has_time_columns_with_different_local_time = false;
            const DateLUTImpl * time_zone_of_columns = nullptr;
            for (const auto & argument : arguments)
            {
                if (!argument->as<ColumnNode>())
                    continue;
                const WhichDataType which(removeNullable(removeLowCardinality(argument->getResultType())));
                has_time_column |= which.isDate() || which.isDate32() || which.isDateTime() || which.isDateTime64();
                has_number_column |= which.isInteger() || which.isFloat() || which.isDecimal();

                if (const DateLUTImpl * time_zone = tryGetTimeZone(argument->getResultType()))
                {
                    if (!time_zone_of_columns)
                        time_zone_of_columns = time_zone;
                    else if (!haveSameLocalTime(*time_zone_of_columns, *time_zone))
                        has_time_columns_with_different_local_time = true;
                }
            }
            if ((has_time_column && has_number_column) || has_time_columns_with_different_local_time)
                collectColumnNames(node, res.columns_of_invalid_conditions);
            for (const auto & column_argument : arguments)
            {
                const auto * column_node = column_argument->as<ColumnNode>();
                if (!column_node)
                    continue;
                for (const auto & constant_argument : arguments)
                {
                    if (const auto * compared_constant = constant_argument->as<ConstantNode>())
                    {
                        auto & constants = res.constants[column_node->getColumnName()];
                        constants.addType(compared_constant->getResultType(), tryGetTimeZone(column_node->getResultType()));
                        constants.addValue(compared_constant->getValue(), column_node->getResultType());
                    }
                }
            }
        }

        for (const auto & child : node->getChildren())
            if (child)
                nodes.push_back(child.get());
    }

    return res;
}


class ReadFromOracle : public SourceStepWithFilter
{
public:
    ReadFromOracle(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        SharedHeader sample_block,
        size_t max_block_size_,
        UInt64 fetch_size_,
        String remote_schema_,
        TableNameOrQuery remote_table_or_query_,
        NameSet local_only_columns_,
        Oracle::ConnectionPoolPtr pool_)
        : SourceStepWithFilter(std::move(sample_block), column_names_, query_info_, storage_snapshot_, context_)
        , logger(getLogger("ReadFromOracle"))
        , max_block_size(max_block_size_)
        , fetch_size(fetch_size_)
        , remote_schema(std::move(remote_schema_))
        , remote_table_or_query(std::move(remote_table_or_query_))
        , local_only_columns(std::move(local_only_columns_))
        , pool(std::move(pool_))
    {
    }

    [[nodiscard]] std::string getName() const override { return "ReadFromOracle"; }

    [[nodiscard]] QueryPlanStepPtr clone() const override
    {
        return std::make_unique<ReadFromOracle>(
            requiredSourceColumns(),
            query_info,
            storage_snapshot,
            context,
            getOutputHeader(),
            max_block_size,
            fetch_size,
            remote_schema,
            remote_table_or_query,
            local_only_columns,
            pool);
    }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override
    {
        const NamesAndTypesList physical_columns = storage_snapshot->metadata->getColumns().getAllPhysical();

        /// The query of the user is passed to Oracle as is, and no filter of the outer query is added to it.
        /// A query that is refused for that reason is refused before a connection is made.
        if (remote_table_or_query.isQuery())
            rejectOuterFilterForQueryBackedExternalSourceIfStrict(
                query_info, physical_columns, context, storage_snapshot->storage.getStorageID(), local_only_columns);

        auto connection = pool->get();

        String query;
        if (remote_table_or_query.isQuery())
        {
            query = buildQueryOverUserQuery(remote_table_or_query.getQuery(), required_source_columns);
        }
        else
        {
            query = buildQueryOverTable(*connection, physical_columns);
        }
        LOG_TRACE(logger, "Query: {}", query);

        pipeline.init(Pipe(std::make_shared<OracleSource>(std::move(connection), query, getOutputHeader(), max_block_size, fetch_size)));
    }

private:
    String buildQueryOverTable(Oracle::ConnectionPool::Entry & connection, const NamesAndTypesList & physical_columns)
    {
        /// A condition is sent to Oracle only if it gives there the same result as in ClickHouse for every row,
        /// because the rows that Oracle filters out are not seen by ClickHouse (see `Oracle::isPushdownSafe`).
        /// It depends on the types of the columns in Oracle now, which may differ from the ones at the time
        /// when the table was created in ClickHouse.
        const String table_name = getQualifiedTableName(remote_schema, remote_table_or_query.getTableName());

        /// Only the columns that the query reads are described, and the columns of its conditions are among them:
        /// the types of the other columns are not needed, and the user may have no access to some of them.
        WriteBufferFromOwnString describe_query;
        describe_query << "SELECT ";
        for (size_t i = 0; i < required_source_columns.size(); ++i)
        {
            if (i)
                describe_query << ", ";
            describe_query << quoteIdentifier(required_source_columns[i]);
        }
        describe_query << " FROM " << table_name;
        const auto remote_columns = connection->describe(describe_query.str());

        const DateLUTImpl & session_time_zone = DateLUT::instance();
        const FilterAnalysis filter = analyzeFilter(query_info);

        /// `NOT IN` and, with `transform_null_in`, `IN` treat `NULL` differently in ClickHouse and in Oracle,
        /// which follows the three-valued logic. Strings are not compared by Oracle at all, so `LIKE` is not
        /// needed. A comparison of row values has another syntax in Oracle.
        NameSet unsupported_functions{"like", "notLike", "notIn", "tuple"};
        if (filter.has_long_list || context->getSettingsRef()[Setting::transform_null_in])
            unsupported_functions.insert("in");

        if (filter.unknown || filter.has_invalid_condition_without_columns)
        {
            /// The whole filter is executed by ClickHouse, so there is no limit for Oracle either.
            /// With `external_table_strict_query` a query is refused if it has conditions on the columns of the table
            /// that Oracle does not execute. `transformQueryForExternalDatabase` does that when it may send no column
            /// at all, and the query that it builds is not needed.
            if (context->getSettingsRef()[Setting::external_table_strict_query])
            {
                NameSet all_columns = local_only_columns;
                for (const auto & column : physical_columns)
                    all_columns.insert(column.name);

                std::optional<size_t> limit_of_unused_query;
                [[maybe_unused]] const String unused_query
                    = transformQuery(physical_columns, unsupported_functions, all_columns, limit_of_unused_query);
            }

            /// The list of the columns is not empty: at least one column is always asked from a storage.
            WriteBufferFromOwnString out;
            out << "SELECT ";
            for (size_t i = 0; i < required_source_columns.size(); ++i)
            {
                if (i)
                    out << ", ";
                out << quoteIdentifier(required_source_columns[i]);
            }
            out << " FROM " << table_name;
            return out.str();
        }

        NameSet local_only = local_only_columns;
        for (const auto & column : physical_columns)
        {
            const auto it = std::ranges::find_if(remote_columns, [&](const auto & remote) { return remote.name == column.name; });

            bool safe = it != remote_columns.end() && Oracle::isPushdownSafe(*it, column.type, session_time_zone);
            if (safe)
            {
                /// The constants that the column is compared with matter as well.
                const WhichDataType which(removeNullable(column.type));
                const bool is_time = which.isDateTime() || which.isDateTime64();
                if (const auto constants = filter.constants.find(column.name); constants != filter.constants.end())
                {
                    /// A condition is sent only if every constant that the column is compared with is exact in Oracle.
                    /// A floating point constant is written in its shortest decimal form, which is another number
                    /// for the exact `NUMBER` of Oracle, so it is never sent, for a column of any type.
                    /// An integer or a decimal constant is exact unless it has more significant digits than a `NUMBER`.
                    if (constants->second.has_float || constants->second.has_inexact_number || constants->second.has_bool
                        || constants->second.has_other)
                        safe = false;
                    if (!is_time && (constants->second.has_text || constants->second.has_time))
                        safe = false;
                    if (is_time
                        && (constants->second.has_number
                            || constants->second.has_time_in_other_time_zone
                            || constants->second.has_other_text
                            || (it->type == Oracle::TypeNum::DATE && constants->second.max_time_scale > 0)))
                        safe = false;
                }
            }
            if (filter.columns_of_invalid_conditions.contains(column.name))
                safe = false;

            if (!safe)
                local_only.insert(column.name);
        }

        std::optional<size_t> limit_for_oracle;
        String query = transformQuery(physical_columns, unsupported_functions, local_only, limit_for_oracle);

        /// There is no `LIMIT` in Oracle.
        if (limit_for_oracle)
            query += fmt::format(" FETCH FIRST {} ROWS ONLY", *limit_for_oracle);
        return query;
    }

    /// The query for Oracle with the conditions of the query that have none of the columns of `local_only`.
    [[nodiscard]] String transformQuery(
        const NamesAndTypesList & physical_columns,
        const NameSet & unsupported_functions,
        const NameSet & local_only,
        std::optional<size_t> & limit_for_oracle) const
    {
        std::optional<size_t> transform_query_limit;
        if (limit && !filter_actions_dag)
            transform_query_limit = limit;

        return transformQueryForExternalDatabase(
            query_info,
            required_source_columns,
            physical_columns,
            /// An identifier in double quotes is taken by Oracle as is, and a string literal has no escape
            /// sequences: a quote is doubled, every other byte is literal.
            IdentifierQuotingStyle::DoubleQuotesPostgreSQL,
            LiteralEscapingStyle::SQLite,
            remote_schema,
            remote_table_or_query.getTableName(),
            storage_snapshot->storage.getStorageID(),
            context,
            transform_query_limit,
            unsupported_functions,
            local_only,
            /* require_dialect_neutral_literals= */ false,
            /* allow_limit_push_down= */ true,
            &limit_for_oracle);
    }

    LoggerPtr logger;
    size_t max_block_size;
    UInt64 fetch_size;
    String remote_schema;
    TableNameOrQuery remote_table_or_query;
    NameSet local_only_columns;
    Oracle::ConnectionPoolPtr pool;
};


class OracleSink final : public SinkToStorage
{
public:
    OracleSink(
        const StorageMetadataPtr & metadata_snapshot_,
        Oracle::ConnectionPoolPtr pool_,
        const String & remote_schema_,
        const String & remote_table_,
        UInt64 batch_size_)
        : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
        , pool(std::move(pool_))
        , batch_size(std::clamp<UInt64>(batch_size_, 1, std::numeric_limits<UInt32>::max()))
    {
        const Block & header = getHeader();
        const String table_name = getQualifiedTableName(remote_schema_, remote_table_);

        WriteBufferFromOwnString out;
        WriteBufferFromOwnString describe_out;
        out << "INSERT INTO " << table_name << " (";
        describe_out << "SELECT ";
        for (size_t i = 0; i < header.columns(); ++i)
        {
            if (i)
            {
                out << ", ";
                describe_out << ", ";
            }
            out << quoteIdentifier(header.getByPosition(i).name);
            describe_out << quoteIdentifier(header.getByPosition(i).name);
        }
        describe_out << " FROM " << table_name;
        describe_query = describe_out.str();
        out << ") VALUES (";
        for (size_t i = 0; i < header.columns(); ++i)
        {
            if (i)
                out << ", ";
            out << ':' << (i + 1);
        }
        out << ")";
        statement = out.str();

        binds.resize(header.columns());
    }

    ~OracleSink() override
    {
        /// The rows that are sent but not committed are rolled back by the server when the connection is closed.
        if (connection)
            (*connection)->invalidate();
    }

    String getName() const override { return "OracleSink"; }

    void consume(Chunk & chunk) override
    {
        const Block & header = getHeader();
        const size_t num_rows = chunk.getNumRows();
        if (!num_rows)
            return;

        Columns columns = chunk.getColumns();
        DataTypes types(columns.size());
        for (size_t i = 0; i < columns.size(); ++i)
        {
            columns[i] = recursiveRemoveLowCardinality(columns[i]->convertToFullColumnIfConst());
            types[i] = recursiveRemoveLowCardinality(header.getByPosition(i).type);
        }

        if (!connection)
        {
            /// The login is limited by the timeout of the connection, and every call after it can be interrupted.
            auto new_connection = pool->get();

            std::lock_guard lock(cancel_mutex);
            connection = std::move(new_connection);

            /// The query was cancelled while the connection was being established: the first call is interrupted.
            if (cancelled)
                (*connection)->cancel();
        }

        if (remote_columns.empty())
        {
            /// The types of the remote columns tell how to send the values: for example, a `String` is sent
            /// as bytes to a `RAW` column and as a text to a `VARCHAR2` column.
            auto described_columns = (*connection)->describe(describe_query);
            if (described_columns.size() != columns.size())
                throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                    "The Oracle server described {} columns instead of {} for the query: {}",
                    described_columns.size(), columns.size(), describe_query);
            remote_columns = std::move(described_columns);
        }

        for (size_t offset = 0; offset < num_rows; offset += batch_size)
        {
            const size_t limit = std::min<size_t>(batch_size, num_rows - offset);
            for (size_t i = 0; i < columns.size(); ++i)
                Oracle::fillBindColumn(binds[i], *columns[i], types[i], remote_columns[i], offset, limit);
            (*connection)->executeBatch(statement, binds, static_cast<UInt32>(limit));
        }
    }

    void onFinish() override
    {
        if (!connection)
            return;

        {
            std::lock_guard lock(cancel_mutex);

            /// The rows of a query that is cancelled before this point are not committed: the connection is closed,
            /// and the server rolls the transaction back. The executor does not call this method after a cancellation,
            /// unless it is already about to call it.
            if (cancelled)
            {
                (*connection)->invalidate();
                connection.reset();
                throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "The query was cancelled before its rows were committed in Oracle");
            }

            /// From this point the commit is not interrupted: after an interrupted commit nobody would know
            /// whether the rows are inserted.
            commit_started = true;
        }

        (*connection)->commit();

        std::lock_guard lock(cancel_mutex);
        connection.reset();
    }

    /// The server interrupts the call that waits for it, and the call fails with an exception.
    /// A connection with a cancelled call is not used again.
    void onCancel() noexcept override
    {
        std::lock_guard lock(cancel_mutex);
        cancelled = true;
        if (connection && !commit_started)
            (*connection)->cancel();
    }

private:
    Oracle::ConnectionPoolPtr pool;
    const UInt64 batch_size;
    String statement;
    String describe_query;
    Oracle::ColumnInfos remote_columns;
    VectorWithMemoryTracking<Oracle::BindColumn> binds;

    /// The connection is taken and returned by the thread of the sink, and a query is cancelled from another thread.
    std::mutex cancel_mutex;
    Oracle::ConnectionPool::EntryPtr connection;
    bool cancelled = false;
    bool commit_started = false;
};

}


StorageOracle::StorageOracle(
    const StorageID & table_id_,
    Oracle::ConnectionPoolPtr pool_,
    const TableNameOrQuery & remote_table_or_query_,
    const String & remote_schema_,
    UInt64 fetch_size_,
    UInt64 insert_batch_size_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment,
    ContextPtr context_)
    : StorageWithCommonVirtualColumns(table_id_)
    , remote_table_or_query(remote_table_or_query_)
    , remote_schema(remote_schema_)
    , pool(std::move(pool_))
    , fetch_size(fetch_size_)
    , insert_batch_size(insert_batch_size_)
    , log(getLogger("StorageOracle (" + table_id_.getFullTableName() + ")"))
{
    StorageInMemoryMetadata storage_metadata;

    if (columns_.empty())
        storage_metadata.setColumns(getTableStructureFromData(pool, remote_table_or_query, remote_schema, context_));
    else
        storage_metadata.setColumns(columns_);

    storage_metadata.setConstraints(constraints_);
    storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageOracle::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

String StorageOracle::normalizeIdentifier(const String & name, std::string_view description)
{
    if (name.size() >= 2 && name.front() == '"' && name.back() == '"')
    {
        const String inner = name.substr(1, name.size() - 2);
        if (inner.empty() || inner.contains('"') || inner.contains('\0'))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid name of the {} in Oracle: {}", description, quoteString(name));
        return inner;
    }

    if (name.empty() || name.contains('"') || name.contains('\0'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid name of the {} in Oracle: {}", description, quoteString(name));

    return Poco::UTF8::toUpper(name);
}

ColumnsDescription StorageOracle::getTableStructureFromData(
    const Oracle::ConnectionPoolPtr & pool, const TableNameOrQuery & table_or_query, const String & schema, const ContextPtr & context)
{
    const bool use_nulls = context->getSettingsRef()[Setting::external_table_functions_use_nulls];

    /// The query is only parsed by Oracle, not executed.
    const String query = table_or_query.isQuery()
        ? table_or_query.getQuery()
        : "SELECT * FROM " + getQualifiedTableName(schema, table_or_query.getTableName());

    auto connection = pool->get();
    const auto remote_columns = (*connection)->describe(query);

    NamesAndTypesList columns;
    for (const auto & column : remote_columns)
        columns.emplace_back(column.name, Oracle::getDefaultDataType(column, use_nulls));
    return ColumnsDescription{columns};
}

void StorageOracle::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t /*num_streams*/)
{
    storage_snapshot->check(column_names);

    Block sample_block;
    for (const String & column_name : column_names)
    {
        auto column_data = storage_snapshot->metadata->getColumns().getPhysical(column_name);
        sample_block.insert({column_data.type, column_data.name});
    }

    auto reading = std::make_unique<ReadFromOracle>(
        column_names,
        query_info,
        storage_snapshot,
        local_context,
        std::make_shared<const Block>(sample_block),
        max_block_size,
        fetch_size,
        remote_schema,
        remote_table_or_query,
        getLocalOnlyColumnNames(storage_snapshot->metadata),
        pool);
    query_plan.addStep(std::move(reading));
}

SinkToStoragePtr StorageOracle::write(
    const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr /*context*/, bool /*async_insert*/)
{
    if (remote_table_or_query.isQuery())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Cannot write into an Oracle table representing the result of a query");

    return std::make_shared<OracleSink>(metadata_snapshot, pool, remote_schema, remote_table_or_query.getTableName(), insert_batch_size);
}

StorageOracle::Configuration StorageOracle::getConfiguration(
    ASTs engine_args, ContextPtr context, OracleSettings & storage_settings, const StorageID * table_id, const ASTSetQuery * settings)
{
    Configuration configuration;

    if (auto named_collection = tryGetNamedCollectionWithOverrides(
            engine_args, context, mysqlPostgreSQLSecretArguments(4), /*throw_unknown_collection=*/ true, /*complex_args=*/ nullptr, table_id, settings))
    {
        if (const auto * identifier = engine_args.front()->as<ASTIdentifier>())
            configuration.named_collection_name = identifier->name();

        ValidateKeysMultiset<ExternalDatabaseEqualKeysSet> required_arguments = {"host", "hostname", "user", "username", "password", "service_name"};
        /// The data source is either a table or a query passed to Oracle as is.
        required_arguments.insert(named_collection->has("query") ? "query" : "table");

        ValidateKeysMultiset<ExternalDatabaseEqualKeysSet> optional_arguments = {"port", "schema"};
        /// The set keeps views of the names, which are owned by the settings.
        for (const auto & name : storage_settings.getAllRegisteredNames())
            optional_arguments.insert(name);

        validateNamedCollection<ValidateKeysMultiset<ExternalDatabaseEqualKeysSet>>(*named_collection, required_arguments, optional_arguments);

        configuration.host = named_collection->getAny<String>({"host", "hostname"});
        configuration.port = static_cast<UInt16>(named_collection->getOrDefault<UInt64>("port", Oracle::DEFAULT_PORT));
        configuration.service_name = named_collection->get<String>("service_name");
        configuration.username = named_collection->getAny<String>({"username", "user"});
        configuration.password = named_collection->get<String>("password");
        if (named_collection->has("query"))
            configuration.table_or_query = TableNameOrQuery(TableNameOrQuery::Type::QUERY, named_collection->get<String>("query"));
        else
            configuration.table_or_query = TableNameOrQuery(
                TableNameOrQuery::Type::TABLE, normalizeIdentifier(named_collection->get<String>("table"), "table"));
        configuration.schema = named_collection->getOrDefault<String>("schema", "");

        storage_settings.loadFromNamedCollection(*named_collection);
    }
    else
    {
        if (engine_args.size() < 5 || engine_args.size() > 6)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Storage Oracle requires 5 or 6 parameters: "
                "Oracle('host:port', 'service_name', 'table' (or query('...')), 'user', 'password'[, 'schema']). Got: {}",
                engine_args.size());

        /// The 3rd argument is either a table name or a query passed to Oracle as is - `query('SELECT ...')`.
        if (engine_args[2]->as<ASTSubquery>())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "A query for Oracle cannot be passed as a subquery, because it would be read in the SQL dialect of ClickHouse. "
                "Pass the text of the query as `query('SELECT ...')`");
        auto maybe_query = tryGetQueryFunctionArgument(engine_args[2], context);

        for (size_t i = 0; i < engine_args.size(); ++i)
        {
            if (i == 2 && maybe_query)
                continue;
            engine_args[i] = evaluateConstantExpressionOrIdentifierAsLiteral(engine_args[i], context);
        }

        const auto address = parseAddress(checkAndGetLiteralArgument<String>(engine_args[0], "host:port"), Oracle::DEFAULT_PORT);
        configuration.host = address.first;
        configuration.port = address.second;
        configuration.service_name = checkAndGetLiteralArgument<String>(engine_args[1], "service_name");
        if (maybe_query)
            configuration.table_or_query = TableNameOrQuery(TableNameOrQuery::Type::QUERY, *maybe_query);
        else
            configuration.table_or_query = TableNameOrQuery(
                TableNameOrQuery::Type::TABLE, normalizeIdentifier(checkAndGetLiteralArgument<String>(engine_args[2], "table"), "table"));
        configuration.username = checkAndGetLiteralArgument<String>(engine_args[3], "user");
        configuration.password = checkAndGetLiteralArgument<String>(engine_args[4], "password");
        if (engine_args.size() >= 6)
            configuration.schema = checkAndGetLiteralArgument<String>(engine_args[5], "schema");
    }

    if (!configuration.schema.empty())
    {
        if (configuration.table_or_query.isQuery())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The schema cannot be specified together with a query for Oracle: qualify the names of the tables in the query instead");
        configuration.schema = normalizeIdentifier(configuration.schema, "schema");
    }

    if (configuration.table_or_query.isQuery() && configuration.table_or_query.getQuery().empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The query for Oracle must not be empty");

    context->getRemoteHostFilter().checkHostAndPort(configuration.host, toString(configuration.port));

    return configuration;
}

Oracle::ConnectionPoolPtr StorageOracle::createPool(const Configuration & configuration, const OracleSettings & storage_settings, ContextPtr context)
{
    Oracle::ConnectionSettings connection_settings;
    connection_settings.host = configuration.host;
    connection_settings.port = configuration.port;
    connection_settings.service_name = configuration.service_name;
    connection_settings.user = configuration.username;
    connection_settings.password = configuration.password;
    connection_settings.secure = storage_settings[OracleSetting::secure];
    connection_settings.verify_certificate = storage_settings[OracleSetting::verify_certificate];
    connection_settings.ca_certificates_pem = storage_settings[OracleSetting::ssl_ca_pem];

    /// A timeout is kept as a number of microseconds in 64 bits.
    static constexpr UInt64 max_timeout_seconds = std::numeric_limits<Int64>::max() / 1'000'000;
    const UInt64 connect_timeout = storage_settings[OracleSetting::connect_timeout].value;
    const UInt64 read_write_timeout = storage_settings[OracleSetting::read_write_timeout].value;
    if (connect_timeout == 0 || read_write_timeout == 0 || connect_timeout > max_timeout_seconds || read_write_timeout > max_timeout_seconds)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The timeouts of a connection to Oracle must be positive and not greater than {} seconds", max_timeout_seconds);

    connection_settings.connect_timeout = timespanFromSeconds(connect_timeout);
    connection_settings.read_write_timeout = timespanFromSeconds(read_write_timeout);

    /// The listener of Oracle may redirect a client to another address. It is checked like the configured one.
    connection_settings.check_address = [global_context = context->getGlobalContext()](const String & host, UInt16 port)
    {
        global_context->getRemoteHostFilter().checkHostAndPort(host, toString(port));
    };

    Oracle::prepareTLSContext(connection_settings);

    return std::make_shared<Oracle::ConnectionPool>(std::move(connection_settings), storage_settings[OracleSetting::connection_pool_size]);
}


void registerStorageOracle(StorageFactory & factory);
void registerStorageOracle(StorageFactory & factory)
{
    factory.registerStorage("Oracle", [](const StorageFactory::Arguments & args)
    {
        /// The setting is for creating a table: a table that exists is attached without it.
        if (isFreshDefinition(args.mode) && !args.getLocalContext()->getSettingsRef()[Setting::enable_oracle])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "The `Oracle` table engine is experimental. Set the setting `enable_oracle` to enable it");

        OracleSettings oracle_settings;

        auto configuration = StorageOracle::getConfiguration(
            args.engine_args, args.getLocalContext(), oracle_settings, &args.table_id, args.storage_def->settings);

        /// The `SETTINGS` clause has precedence over the named collection.
        oracle_settings.loadFromQuery(*args.storage_def);

        auto pool = StorageOracle::createPool(configuration, oracle_settings, args.getContext());

        return std::make_shared<StorageOracle>(
            args.table_id,
            std::move(pool),
            configuration.table_or_query,
            configuration.schema,
            oracle_settings[OracleSetting::fetch_size],
            oracle_settings[OracleSetting::insert_batch_size],
            args.columns,
            args.constraints,
            args.comment,
            args.getContext());
    },
    mysqlPostgreSQLSecretArguments(4),
    {
        .supports_settings = true,
        .supports_schema_inference = true,
        .source_access_type = AccessTypeObjects::Source::ORACLE,
        .named_collection_argument = true,
        .has_builtin_setting_fn = OracleSettings::hasBuiltin,
        .enumerate_engine_settings_fn = enumerateCompiledDefaults<OracleSettings>,
    },
    Documentation{
        .description = R"DOCS_MD(
The Oracle engine allows `SELECT` and `INSERT` queries on data stored in an Oracle Database.

ClickHouse connects to the database with its own implementation of the Oracle Net protocol. Neither the Oracle client libraries (OCI), nor ODBC or JDBC drivers and bridges are needed.

<Info>
This is an experimental feature that may change in backwards-incompatible ways in future releases.
Enable the `Oracle` table engine and the `oracle` table function with the setting [enable_oracle](/reference/settings/session-settings/enable#enable_oracle):

`SET enable_oracle = 1`.
</Info>

<Note>
The engine is tested with Oracle Database 23ai only. The versions from 12.1 use the same protocol and are expected to work, but they are not tested.
</Note>

## Creating a table {#creating-a-table}

```sql
CREATE TABLE [IF NOT EXISTS] [db.]table_name [ON CLUSTER cluster]
(
    name1 type1,
    name2 type2,
    ...
) ENGINE = Oracle({host:port, service_name, table, user, password[, schema] | named_collection[, option=value [,..]]})
[SETTINGS name = value, ...]
```

The structure of the table can be omitted: it is then taken from the table in Oracle.

The table structure can differ from the structure of the table in Oracle:

- Column names should be the same as in the table in Oracle, but you can use just some of these columns and in any order. The names are case sensitive: a column that Oracle shows as `ID` is `ID` in ClickHouse, not `id`.
- Column types may differ from the ones that ClickHouse chooses by default, see [Data types](#data-types).
- The [external_table_functions_use_nulls](/reference/settings/session-settings/external-table#external_table_functions_use_nulls) setting defines how to handle Nullable columns. Default value: 1. If 0, the columns are not made Nullable when the structure is taken from Oracle, and default values are inserted instead of nulls.

**Engine Parameters**

- `host:port` — The address of the listener of the Oracle Database. The default port is 1521.
- `service_name` — The service name of the database (for example, the name of a pluggable database).
- `table` — The name of the table, or a query passed to Oracle as is (see [Passing a query instead of a table name](#passing-a-query)).
- `user` — The user.
- `password` — The password of the user.
- `schema` — The schema of the table, if it is not the schema of the user. Optional.

The names of the table and the schema are read as Oracle reads them in a query: a name is not case sensitive and means the name in upper case (`employees` is the table `EMPLOYEES`), unless it is enclosed in double quotes (`"Employees"`).

[Named collections](/concepts/features/configuration/server-config/named-collections) are recommended for production environment. Here is an example:

```xml
<named_collections>
    <oracle_creds>
        <host>localhost</host>
        <port>1521</port>
        <service_name>FREEPDB1</service_name>
        <user>clickhouse</user>
        <password>****</password>
    </oracle_creds>
</named_collections>
```

```sql
SELECT * FROM oracle(oracle_creds, table = 'employees');
```

The keys of a named collection are `host`, `port`, `service_name`, `user`, `password`, `table` or `query`, `schema`, and the names of the settings below.

## Settings {#settings}

The settings are specified in the `SETTINGS` clause of the table, or as keys of a named collection.

| Setting | Default | Description |
|---|---|---|
| `connection_pool_size` | `16` | The maximum number of idle connections that are kept for reuse. The number of connections in use is not limited. |
| `connect_timeout` | `10` | The time in seconds for establishing a connection as a whole: the attempts to connect to all the addresses of the host (the time that is left is divided between the addresses that are not tried yet), the TLS handshake, the authentication, and the same again if the listener redirects to another address. The resolution of the host name is not included. A server that does not confirm the cancellation of a query in this time is disconnected. The requests for the description of a table or of a query, which Oracle answers without executing anything, are limited by this time as a whole as well: they are sent while a query is planned, where the query cannot be cancelled yet. |
| `read_write_timeout` | `300` | The timeout in seconds of a wait for a response of the server. A query that Oracle executes longer before it returns the first rows needs a larger value. |
| `fetch_size` | `8192` | The maximum number of rows that are requested from the server in one round trip. |
| `insert_batch_size` | `8192` | The maximum number of rows that are sent to the server in one round trip on `INSERT`. |
| `secure` | `0` | Connect with TLS (the `TCPS` protocol of Oracle Net). The address must be the one of a TCPS listener. |
| `verify_certificate` | `1` | Verify the certificate of the server and that it is issued for the host name of the server. |
| `ssl_ca_pem` | | The certificates of the certificate authorities in the PEM format to verify the certificate of the server with. If empty, the system certificates are used. |

```sql
CREATE TABLE employees ENGINE = Oracle('oracle-host:2484', 'FREEPDB1', 'employees', 'clickhouse', 'password')
SETTINGS secure = 1, read_write_timeout = 3600;
```

## Data types {#data-types}

| Oracle | ClickHouse (default) | Other supported types |
|---|---|---|
| `NUMBER(p)`, `NUMBER(p, 0)`, `NUMBER(p, s)` with a negative `s` | `Int8` ... `Int256` by the number of digits | integers, `Decimal`, `Float`, `String` |
| `NUMBER(p, s)` | `Decimal(p, s)` | integers, `Decimal`, `Float`, `String` |
| `NUMBER` without a precision | `Decimal(38, 10)` | integers, `Decimal`, `Float`, `String` |
| `FLOAT`, `REAL`, `DOUBLE PRECISION` | `Float64` | integers, `Decimal`, `Float`, `String` |
| `BINARY_FLOAT` | `Float32` | `Float64` |
| `BINARY_DOUBLE` | `Float64` | `Float32` |
| `VARCHAR2`, `NVARCHAR2`, `CHAR`, `NCHAR`, `LONG`, `CLOB`, `NCLOB` | `String` | |
| `RAW`, `LONG RAW`, `BLOB` | `String` | |
| `DATE` | `DateTime64(0, 'UTC')` | `DateTime`, `Date32`, `Date`, `String` |
| `TIMESTAMP(n)` | `DateTime64(n, 'UTC')` | `DateTime`, `Date32`, `Date`, `String` |
| `TIMESTAMP(n) WITH [LOCAL] TIME ZONE` | `DateTime64(n, 'UTC')` | `DateTime`, `Date32`, `Date`, `String` |
| `INTERVAL YEAR TO MONTH` | `Int32` (months) | `Int64` |
| `INTERVAL DAY TO SECOND` | `Int64` (nanoseconds) | |
| `BOOLEAN` | `Bool` | integers, `String` |
| `ROWID`, `UROWID` | `String` | |
| `VECTOR` | `String` (the text form, such as `[1.5E+000,2.0E+000]`) | |

Other types (`JSON`, `XMLTYPE`, object types and collections, `BFILE`, `REF CURSOR`) are not supported. Convert them to a supported type in a [query passed to Oracle](#passing-a-query), for example, with `JSON_SERIALIZE` or `XMLSERIALIZE`. A table with a column of such a type can be used if the structure of the table in ClickHouse is specified explicitly and does not contain this column.

Values are converted exactly. A value that cannot be represented in the type of the column in ClickHouse raises an exception instead of being rounded or clamped: a number with a fractional part or out of the range for an integer column, a number with too many digits for a `Decimal` column, a date before the year 1. Declare the column with another type in a table with the `Oracle` engine to read such values (`Float64` or `String` for numbers, `String` for dates), or convert them in a [query passed to Oracle](#passing-a-query). The exceptions are the conversions which are lossy by their nature: of any number to `Float`, of a number with more fractional digits than the scale of a `Decimal` (it is rounded), of a timestamp to a type with a lower precision or to a date (it is truncated). Only the rows that are read are checked: a condition that is executed by Oracle removes the other rows before they are transferred, like a condition on a key does in a table of ClickHouse. This includes the intervals, whose range in Oracle is wider than the default types: an INTERVAL YEAR TO MONTH of more than 2147483647 months does not fit into Int32 (declare the column as Int64, which holds every such interval), and an INTERVAL DAY TO SECOND of more than about 106751 days does not fit into a number of nanoseconds in Int64.

A column of a table with the `Oracle` engine can be declared as `LowCardinality` of a type, for example, `LowCardinality(String)` for a column with few different values. It is read and written as the type inside it.

A `NUMBER` column without a precision can hold any number, including one with 38 fractional digits, so the default type `Decimal(38, 10)` rounds the fractional part to 10 digits and cannot hold a number with more than 28 digits in the integer part. If such a column contains integers, such as identifiers, declare it as an integer in the structure of the table: it is exact, and conditions on it are executed by Oracle.

`DATE` and `TIMESTAMP` values have no time zone in Oracle. They are read as local times in the time zone of the column in ClickHouse. By default it is `UTC`: a value is shown as it is in Oracle, and a string is compared with it as it is written, with any time zone of the session and of the server. An inserted value is written as its local time in the time zone of the column. If the values are local times of another time zone, declare the column with it in a table with the `Oracle` engine, for example `DateTime64(6, 'Europe/Amsterdam')`. Write the time zone in such a type: a type without a time zone takes the time zone of the session that creates or attaches the table (the time zone of the server when it starts), so the same row would become another moment of time, and a string would be compared with it in the time zone of the session of the query. Oracle uses the Julian calendar before October 15, 1582; the dates are read by their year, month and day as they are.

An empty string is `NULL` in Oracle. An empty `String` is inserted as `NULL`, and is read back as `NULL`, or as an empty string if the column is not `Nullable`. The same holds for bytes: Oracle has no `RAW` value of zero length, and an empty value for a `BLOB` or a `CLOB` column is inserted as `NULL`, not as an empty large object (`EMPTY_BLOB()`, `EMPTY_CLOB()`), which is read as `NULL` as well.

On `INSERT`, numbers are sent as `NUMBER` (floating point numbers as `BINARY_DOUBLE`), `Date` and `DateTime` as `DATE`, `DateTime64` as `TIMESTAMP`, strings, `UUID`, `Enum` and IP addresses as `VARCHAR2`, and Oracle converts them to the types of the columns of the table. The values for the columns that are read in another way than Oracle converts them are sent in the types of these columns: a `String` for a `RAW`, `LONG RAW` or `BLOB` column is sent as bytes, and an integer for an `INTERVAL` column is sent as an interval of this number of months or nanoseconds. Other types of ClickHouse cannot be inserted.

ClickHouse asks Oracle for the types of the columns before the first row is sent, so the user needs the `SELECT` privilege on the table for `INSERT` as well.

## Implementation details {#implementation-details}

`SELECT` queries read the rows with array fetch in batches of `fetch_size` rows. Large objects (`CLOB`, `BLOB`) are transferred along with the rows, not by locators.

`INSERT` queries are executed with array binds in batches of `insert_batch_size` rows, in one transaction that is committed at the end of the `INSERT` query. If the query fails or is cancelled before the commit is sent, Oracle rolls the transaction back, and no rows are inserted. A commit that is already sent is not interrupted by a cancellation of the query: the query waits for the answer of Oracle to it, and if Oracle confirms the commit, the rows are inserted, although the query is reported as cancelled. If the connection is lost after the commit is sent and before its confirmation arrives, it is unknown whether the rows are inserted, and a repeated query may insert them twice.

The session uses the time zone `UTC`, binary comparison of strings (`NLS_COMP = BINARY`), and the formats of dates of ClickHouse (`NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'` and similar).

### Conditions executed by Oracle {#pushdown}

Simple conditions of the `WHERE` clause (`=`, `!=`, `>`, `>=`, `<`, `<=`, `IN`, `IS NULL`, combined with `AND`, `OR` and `NOT`) are executed by Oracle if they give there the same result as in ClickHouse for every row, so that the rows that Oracle filters out are exactly the ones ClickHouse would filter out. This is the case for the conditions on the columns that are:

- `NUMBER` in Oracle and an integer in ClickHouse;
- `NUMBER(p, s)` in Oracle and `Decimal` with a scale of at least `s` in ClickHouse, if there are no floating point constants in the `WHERE` clause;
- `DATE` or `TIMESTAMP(n)` in Oracle and `DateTime64` with a scale of at least `n` in ClickHouse (or `DateTime` for `DATE`), if the time zone of the column has no clock changes (for example, `UTC`), and a local time is the same moment of time in it and in the time zones of all the date and time constants that the column is compared with and of the date and time columns that it is compared with. A constant such as `now()` or `toDateTime64('2024-01-01 00:00:00', 6)` is in the time zone of the session, so with a column in `UTC` it is sent to Oracle in a session in `UTC` or `Etc/UTC`, and compared by ClickHouse in another one. A string and a `Date` are compared in the time zone of the column, so they do not depend on the session. If the type of the column has no time zone, it must also be the time zone of the session.

A condition is not sent to Oracle either if the column is compared with a number of more than 38 significant digits, such as a `Decimal256` or an `Int256` constant, because Oracle rounds it to the precision of `NUMBER`.

A date and time column can be compared with a string. ClickHouse converts the string to the type of the column, and Oracle reads it as it is written, so the condition is sent to Oracle only if both give the same date and time: the string has the format `YYYY-MM-DD[ hh:mm:ss[.fraction]]`, it is a valid date and time, it has no more digits of the fraction of a second than the type of the column in ClickHouse (ClickHouse drops the other digits: a `DateTime64(3)` column is equal to `'2024-01-01 00:00:00.0001'` if it is equal to `'2024-01-01 00:00:00.000'`), and its year is one of those in which ClickHouse reads every date and time exactly: from 1971 to 2105 for `DateTime`, from 1678 to 2261 for `DateTime64` with 8 or 9 digits of the fraction, from 1 to 9998 for `DateTime64` with fewer digits (and 9999 if the time zone of the column is not behind UTC).

The column must be either `Nullable` in ClickHouse or `NOT NULL` in Oracle. `IN` with more than 1000 elements, and `IN` with the `transform_null_in` setting are not sent to Oracle.

All other conditions are executed by ClickHouse after the rows are read. This includes the conditions that are not conditions in the SQL of Oracle before the version 23, such as a comparison that is used as a value (`(a > 1) = (b > 2)`) or a column that is used as a condition (`WHERE flag`). In particular, this applies to all the conditions on strings: an empty string is `NULL` in Oracle, `CHAR` values are compared with blank padding, and the order of strings depends on the character set of the database. To filter by a string in Oracle, [pass a query](#passing-a-query).

`LIMIT` is sent to Oracle (as `FETCH FIRST n ROWS ONLY`) if all the conditions of the query are executed by Oracle and [external_storage_push_down_limit](/reference/settings/session-settings/external-storage#external_storage_push_down_limit) is enabled. Joins, aggregations and sorting are executed by ClickHouse.

## Passing a query instead of a table name {#passing-a-query}

Instead of a table name, the `table` argument can be a query passed to Oracle as is, wrapped into the `query` function. The structure of the table is taken from the description of the result of the query, which Oracle gives without executing it:

```sql
CREATE TABLE top_departments ENGINE = Oracle('oracle-host:1521', 'FREEPDB1',
    query('SELECT d.name, COUNT(*) AS employees FROM departments d JOIN employees e ON e.department_id = d.id GROUP BY d.name'),
    'clickhouse', 'password');
```

With a named collection, pass the query in the `query` key instead of `table`.

This is useful to execute joins, aggregations and any conditions in Oracle. Such a table is read-only. ClickHouse wraps the query into `SELECT ... FROM (<query>)`, so it must not end with a semicolon. The conditions of the query in ClickHouse are not added to the passed query: they are applied to its result. With [`external_table_strict_query = 1`](/reference/settings/session-settings/external-table#external_table_strict_query), a query in ClickHouse with a condition on the columns of such a table is rejected.

The subquery form `(SELECT ...)`, which other table engines for external databases accept, is not supported: use `query('...')`.

## TLS {#tls}

With the `secure` setting, ClickHouse connects with TLS to a `TCPS` listener of the database. The certificate of the server is verified with the system certificates or with the ones given in `ssl_ca_pem`, and it must be issued for the host name of the server. `verify_certificate = 0` disables both checks. What is tested is the handshake and the verification of the certificate with a test server, and a session through a TLS proxy in front of a listener. A `TCPS` listener of Oracle itself is not tested.

Native Network Encryption of Oracle is not supported: if the server requires it (`SQLNET.ENCRYPTION_SERVER = REQUIRED`), the connection fails with an exception.

## Limitations {#limitations}

- Authentication with a user name and a password only: the user has to have the password version `11G` or `12C` (`PASSWORD_VERSIONS` in `DBA_USERS`). Kerberos, RADIUS, tokens and wallets are not supported.
- One address of the server. The client follows a redirect of the listener to another address, which is how a `SCAN` listener of Oracle RAC sends a client to a node. It is tested with a redirect to a dispatcher of shared servers, and not with Oracle RAC.
- No dictionary source and no database engine for Oracle yet.

## Usage example {#usage-example}

A table in Oracle:

```sql
CREATE TABLE employees (id NUMBER(10) PRIMARY KEY, name VARCHAR2(100), salary NUMBER(10, 2), hired DATE);
INSERT INTO employees VALUES (1, 'Alice', 5000.50, DATE '2020-01-15');
COMMIT;
```

Reading it from ClickHouse:

```sql
SELECT * FROM oracle('oracle-host:1521', 'FREEPDB1', 'employees', 'clickhouse', 'password') WHERE ID = 1;
```

```text
┌─ID─┬─NAME──┬─SALARY─┬───────────────HIRED─┐
│  1 │ Alice │ 5000.5 │ 2020-01-15 00:00:00 │
└────┴───────┴────────┴─────────────────────┘
```

Writing to it:

```sql
INSERT INTO FUNCTION oracle('oracle-host:1521', 'FREEPDB1', 'employees', 'clickhouse', 'password')
VALUES (2, 'Bob', 4200, '2021-06-01 00:00:00');
```

**See Also**

- [The `oracle` table function](/reference/functions/table-functions/oracle)
)DOCS_MD",
        .syntax = "ENGINE = Oracle('host:port', 'service_name', 'table', 'user', 'password'[, 'schema'])",
        .related = {"MySQL", "PostgreSQL", "SQLite"}});
}

}
