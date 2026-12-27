#include <Common/FunctionDocumentation.h>

#include <Common/Exception.h>
#include <boost/algorithm/string/predicate.hpp>
#include <boost/algorithm/string/trim.hpp>
#include <unordered_map>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Example input 'types' vector: {"(U)Int*", "Float*"}
/// Example output string: [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
String mapTypesToTypesWithLinks(const std::vector<std::string> & types, const FunctionDocumentation::Syntax & syntax)
{
    String result;
    bool is_first = true;
    for (auto type : types)
    {
        if (is_first)
            is_first = false;
        else
            result += " or ";

        result += "[`" + type;

        if (type.starts_with("const "))
            type = type.substr(6); // Remove "const " prefix

        if (type == "NULL")
            result += "`](/reference/syntax#null)";
        else if (type == "Any")
            result += "`](/reference/data-types/index)";
        else if (type == "String" || type == "String literal")
            result += "`](/reference/data-types/string)";
        else if (type.starts_with("FixedString"))
            result += "`](/reference/data-types/fixedstring)";
        else if (type == "Interval") /// Must precede the "Int" prefix below, which "Interval" also matches
            result += "`](/reference/data-types/special-data-types/interval)";
        else if (type.starts_with("Int") || type.starts_with("UInt") || type.starts_with("(U)Int")) /// "Int8", "Int16", ... || "UInt8", "UInt16", ... || "(U)Int*", "(U)Int8", "(U)Int16", ...
            result += "`](/reference/data-types/int-uint)";
        else if (type.starts_with("Float") || type == "BFloat16") /// "Float32", "Float64", "BFloat16"
            result += "`](/reference/data-types/float)";
        else if (type.starts_with("Decimal")) /// "Decimal(P, S)", "Decimal32", "Decimal64", ...
            result += "`](/reference/data-types/decimal)";
        else if (type == "Date")
            result += "`](/reference/data-types/date)";
        else if (type == "Date32")
            result += "`](/reference/data-types/date32)";
        else if (type == "DateTime")
            result += "`](/reference/data-types/datetime)";
        else if (type.starts_with("DateTime64")) /// "DateTime64(P)", "DateTime64(3)", "DateTime64(6)", ...
            result += "`](/reference/data-types/datetime64)";
        else if (type == "Time")
            result += "`](/reference/data-types/time)";
        else if (type.starts_with("Time64")) //// "Time64(P)", "Time64(3)", ...
            result += "`](/reference/data-types/time64)";
        else if (type == "Enum")
            result += "`](/reference/data-types/enum)";
        else if (type == "UUID")
            result += "`](/reference/data-types/uuid)";
        else if (type == "Object")
            result += "`](/reference/data-types/newjson)";
        else if (type == "IPv4")
            result += "`](/reference/data-types/ipv4)";
        else if (type == "IPv6")
            result += "`](/reference/data-types/ipv6)";
        else if (type.starts_with("Array")) /// "Array(T)", "Array(UInt8)", "Array(String)", ...
            result += "`](/reference/data-types/array)";
        else if (type.starts_with("FixedArray")) /// "FixedArray", "FixedArray(N, T)", ...
            result += "`](/reference/data-types/fixedarray)";
        else if (type == "Bool")
            result += "`](/reference/data-types/boolean)";
        else if (type.starts_with("Tuple")) /// "Tuple(T1, T2)", "Tuple(UInt8, String)", ...
            result += "`](/reference/data-types/tuple)";
        else if (type.starts_with("Map")) /// "Map(K, V)"
            result += "`](/reference/data-types/map)";
        else if (type.starts_with("Variant")) /// "Variant(T1, T2, ...)", "Variant(UInt8, String)", ...
            result += "`](/reference/data-types/variant)";
        else if (type == "GeometryCollection")
            result += "`](/reference/data-types/geo#geometrycollection)";
        else if (type.starts_with("Geometry"))
            result += "`](/reference/data-types/geo)";
        else if (type.starts_with("LowCardinality")) /// "LowCardinality(T)", "LowCardinality(UInt8)", "LowCardinality(String)", ...
            result += "`](/reference/data-types/lowcardinality)";
        else if (type.starts_with("Nullable")) /// "Nullable(T)", "Nullable(UInt8)", "Nullable(String)", ...
            result += "`](/reference/data-types/nullable)";
        else if (type.starts_with("AggregateFunction")) /// "AggregateFunction(agg_func, T)", "AggregateFunction(any, UInt8)", ...
            result += "`](/reference/data-types/aggregatefunction)";
        else if (type.starts_with("SimpleAggregateFunction")) /// "SimpleAggregateFunction(agg_func, T)", "SimpleAggregateFunction(any, UInt8)", ...
            result += "`](/reference/data-types/simpleaggregatefunction)";
        else if (type == "Geo")
            result += "`](/reference/data-types/geo)";
        else if (type == "Point")
            result += "`](/reference/data-types/geo#point)";
        else if (type == "MultiPoint")
            result += "`](/reference/data-types/geo#multipoint)";
        else if (type == "Ring")
            result += "`](/reference/data-types/geo#ring)";
        else if (type == "LineString")
            result += "`](/reference/data-types/geo#linestring)";
        else if (type == "MultiLineString")
            result += "`](/reference/data-types/geo#multilinestring)";
        else if (type == "Polygon")
            result += "`](/reference/data-types/geo#polygon)";
        else if (type == "MultiPolygon")
            result += "`](/reference/data-types/geo#multipolygon)";
        else if (type == "numericIndexedVector")
            result += "`](/reference/functions/regular-functions/numeric-indexed-vector-functions#create-numeric-indexed-vector-object)";
        else if (type == "Expression")
            result += "`](/reference/data-types/special-data-types/expression)";
        else if (type == "Set")
            result += "`](/reference/data-types/special-data-types/set)";
        else if (type == "Nothing")
            result += "`](/reference/data-types/special-data-types/nothing)";
        else if (type.starts_with("Nested")) /// "Nested(N1 T1, N2 T2, ...)", ...
            result += "`](/reference/data-types/nested-data-structures/index)";
        else if (type == "Dynamic")
            result += "`](/reference/data-types/dynamic)";
        else if (type == "JSON")
            result += "`](/reference/data-types/newjson)";
        else if (type == "Lambda function")
            result += "`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)";
        else if (type == "NULL")
            result += "`](/reference/syntax#null)";
        else if (type.starts_with("QBit")) /// "QBit(T, UInt64)", "QBit(Float64, UInt64)", ...
            result += "`](/reference/data-types/qbit)";
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected data type in function {}: {}", syntax, type);
    }
    result += "\n";
    return result;
}
}

template <typename Type>
String argumentsOrParametersAsString(const Type & arguments_or_parameters, const FunctionDocumentation::Syntax & syntax)
{
    String result;
    for (const auto & [name, description_, types] : arguments_or_parameters)
    {
        result += "- `" + name + "` — " + description_ + " ";

        /// We assume that if 'type' is empty(), 'description' already ends with a type definition. This is a reasonable assumption to be
        /// able to handle special cases which cannot be represented by the type mapping in mapTypesToTypesWithLinks.
        if (!types.empty())
            result += mapTypesToTypesWithLinks(types, syntax);
    }
    return result;
}

String FunctionDocumentation::argumentsAsString() const
{
    return argumentsOrParametersAsString(arguments, syntax);
}

String FunctionDocumentation::parametersAsString() const
{
    return argumentsOrParametersAsString(parameters, syntax);
}

/// Documentation is often defined with raw strings, therefore we need to trim leading and trailing whitespace + newlines.
/// Example:
///
///     FunctionDocumentation::ReturnedValue returned_value = R"(
/// Returns the difference between `x` and the nearest integer not greater than
/// `x` divisible by `y`.
/// )";

String FunctionDocumentation::syntaxAsString() const
{
    String trimmed_syntax = boost::algorithm::trim_copy(syntax);

    /// It is tempting to write 'SELECT someFunction(arg1, arg2)' in the syntax field but we
    /// really want 'someFunction(arg1, arg2)'.
    if (boost::algorithm::istarts_with(trimmed_syntax, "SELECT "))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Syntax field must not start with 'SELECT': {}", syntax);

    if (syntax.ends_with(";"))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Syntax field must not end with ';': {}", syntax);

    return trimmed_syntax;
}

String FunctionDocumentation::returnedValueAsString() const
{
    String result = returned_value.description + " ";

    /// We assume that if 'type' is empty(), 'description' already ends with a type definition. This is a reasonable assumption to be
    /// able to handle special cases which cannot be represented by the type mapping in mapTypesToTypesWithLinks.
    if (!returned_value.types.empty())
        result += mapTypesToTypesWithLinks(returned_value.types, syntax);
    return boost::algorithm::trim_copy(result);
}

String FunctionDocumentation::examplesAsString() const
{
    String res;
    for (const auto & [name, query, result] : examples)
    {
        res += "**" + name + "**" + "\n\n";

        const String trimmed_query = boost::algorithm::trim_copy(query);
        if (!trimmed_query.empty())
            res += "```sql title=""Query""\n" + trimmed_query + "\n```\n\n";

        /// Only emit the response block when there is a response; otherwise an empty example
        /// (e.g. for some internal functions) would render as an empty code box.
        const String trimmed_result = boost::algorithm::trim_copy(result);
        if (!trimmed_result.empty())
            res += "```response title=""Response""\n" + trimmed_result + "\n```\n\n";
    }
    return res;
}

String FunctionDocumentation::introducedInAsString() const
{
    if (introduced_in == FunctionDocumentation::VERSION_UNKNOWN)
        return ""; /// we could show "unknown" here but for consistency with other fields return the empty string
    else
        return introduced_in.toString();
}

String FunctionDocumentation::categoryAsString() const
{
    static const std::unordered_map<Category, std::string> category_to_string =
    {
        {Category::Unknown, ""}, /// Default enum value for default-constructed FunctionDocumentation objects. Be consistent with other default fields (empty).

        {Category::AI, "AI"},
        {Category::Arithmetic, "Arithmetic"},
        {Category::Array, "Arrays"},
        {Category::Bit, "Bit"},
        {Category::Bitmap, "Bitmap"},
        {Category::Comparison, "Comparison"},
        {Category::Conditional, "Conditional"},
        {Category::DateAndTime, "Dates and Times"},
        {Category::Decimal, "Decimal"},
        {Category::Dictionary, "Dictionary"},
        {Category::Distance, "Distance"},
        {Category::EmbeddedDictionary, "Embedded Dictionary"},
        {Category::Geo, "Geo"},
        {Category::GeoPolygon, "Geo Polygon"},
        {Category::Encoding, "Encoding"},
        {Category::Encryption, "Encryption"},
        {Category::Financial, "Financial"},
        {Category::Hash, "Hash"},
        {Category::IPAddress, "IP Address"},
        {Category::Introspection, "Introspection"},
        {Category::JSON, "JSON"},
        {Category::Logical, "Logical"},
        {Category::MachineLearning, "Machine Learning"},
        {Category::Map, "Map"},
        {Category::Mathematical, "Mathematical"},
        {Category::NLP, "Natural Language Processing"},
        {Category::Null, "Null"},
        {Category::NumericIndexedVector, "NumericIndexedVector"},
        {Category::Other, "Other"},
        {Category::QBit, "QBit"},
        {Category::RandomNumber, "Random Number"},
        {Category::Rounding, "Rounding"},
        {Category::StringReplacement, "String Replacement"},
        {Category::StringSearch, "String Search"},
        {Category::StringSplitting, "String Splitting"},
        {Category::String, "String"},
        {Category::TimeSeries, "Time Series"},
        {Category::TimeWindow, "Time Window"},
        {Category::Tuple, "Tuple"},
        {Category::TypeConversion, "Type Conversion"},
        {Category::ULID, "ULID"},
        {Category::URL, "URL"},
        {Category::UUID, "UUID"},
        {Category::UniqTheta, "UniqTheta"},

        {Category::Internal, "Internal"},

        {Category::AggregateFunction, "Aggregate Functions"},
        {Category::TableFunction, "Table Functions"},
        {Category::WindowFunction, "Window Functions"}
    };

    if (auto it = category_to_string.find(category); it != category_to_string.end())
        return it->second;
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Category has no mapping to string");
}

FunctionDocumentation FunctionDocumentation::INTERNAL_FUNCTION_DOCS = {"This function is used internally by ClickHouse (for example by the query planner or by other functions) and is not part of the public interface. It should not be used directly and may change or be removed at any time.", "", {}, {}, {"", {}}, {}, FunctionDocumentation::VERSION_UNKNOWN, FunctionDocumentation::Category::Internal};

}
