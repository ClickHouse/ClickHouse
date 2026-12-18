#include <Interpreters/VectorQueryParameters.h>
#include <Interpreters/VectorQueryRewrite.h>

#include <Core/Defines.h>
#include <Core/Settings.h>
#include <Core/Types.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/IAST.h>
#include <Parsers/Lexer.h>

#include <Common/Exception.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/FieldVisitorToString.h>
#include <Common/StringUtils.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/FieldToDataType.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Interpreters/ActionsDAG.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Common/MakeIntrusive.h>
#include <Common/SipHash.h>
#include <Interpreters/castColumn.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Interpreters/convertFieldToType.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/TotalsHavingStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>

#include <Poco/String.h>
#include <Common/BinStringDecodeHelper.h>
#include <Columns/ColumnArray.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <cmath>
#include <cstdlib>
#include <functional>
#include <memory>
#include <optional>
#include <string_view>
#include <unordered_set>

namespace DB
{

namespace
{

auto logger = getLogger("VectorQueryParameters");
using NodePath = std::vector<UInt32>;

/// Canonical lowercase names for the recognized vector/search functions.
constexpr std::string_view COSINEDISTANCE_FUNCTION_NAME = "cosinedistance";
constexpr std::string_view L2DISTANCE_FUNCTION_NAME = "l2distance";
constexpr std::string_view DOTPRODUCT_FUNCTION_NAME = "dotproduct";
constexpr std::string_view HASTOKEN_FUNCTION_NAME = "hastoken";
constexpr std::string_view CAST_FUNCTION_NAME = "cast";
constexpr std::string_view REINTERPRET_FUNCTION_NAME = "reinterpret";
constexpr std::string_view UNHEX_FUNCTION_NAME = "unhex";

/// Convert a DataTypePtr to its string representation for logging/debugging.
String dataTypePtrToString(const DataTypePtr & type)
{
    if (!type)
        return "nullptr";
    return type->getName();
}


/// Determine whether a function's arguments can be safely normalized (replaced with '?')
/// for caching purposes.  Functions that are non-deterministic, timezone-sensitive, or
/// whose string arguments are structural (type names, format patterns) would cause
/// incorrect cache key collisions if normalized, so they are excluded.
bool functionCanCache(const String & function_name)
{
    String fun_name = Poco::toLower(function_name);
    // Functions that take type name as string argument - the string changes query structure
    // and cannot be normalized to a placeholder without causing cache key collisions
    if (fun_name == "variantelement" ||
        fun_name == "tupleelement" ||
        fun_name == "dynamicelement" ||
        fun_name == "reinterpretasstring" ||
        fun_name == "reinterpretasint8" ||
        fun_name == "reinterpretasint16" ||
        fun_name == "reinterpretasint32" ||
        fun_name == "reinterpretasint64" ||
        fun_name == "reinterpretasuint8" ||
        fun_name == "reinterpretasuint16" ||
        fun_name == "reinterpretasuint32" ||
        fun_name == "reinterpretasuint64" ||
        fun_name == "reinterpretasdate" ||
        fun_name == "reinterpretasdatetime" ||
        fun_name == "reinterpretasdatetime64" ||
        fun_name == "reinterpretastimestamp" ||
        fun_name == "substringindex" ||
        fun_name == "bech32" ||
        fun_name == "tochar" ||
        fun_name == "format" ||
        fun_name == "extract" ||
        fun_name == "dateformat" ||
        fun_name == "frombase64" ||
        fun_name == "tobase64" ||
        fun_name == "hex" ||
        fun_name == "bitmasktoarray" ||
        fun_name == "polygon" ||
        fun_name == "polygonconvexhull" ||
        fun_name == "polygonarea" ||
        fun_name == "polygonperimeter" ||
        fun_name == "polygonpoint" ||
        fun_name == "polygoncontains" ||
        fun_name == "geohashencode" ||
        fun_name == "geohashdecode" ||
        fun_name == "h3tochildren" ||
        fun_name == "h3fromchildren" ||
        fun_name == "geodesyazimuth" ||
        fun_name == "printf" ||
        fun_name == "xxhash64" ||
        fun_name == "xxhash32" ||
        fun_name == "cityhash64" ||
        fun_name == "cityhash32" ||
        fun_name == "cityhash32" ||
        fun_name == "hasanytokens" ||
        fun_name == "hasalltokens" ||
        fun_name == "hasphrase" ||
        fun_name == "interval" ||
        fun_name == "profileevents" ||
        fun_name == "tonullable" ||
        // rand functions
        fun_name == "rand" ||
        fun_name == "rand64" ||
        fun_name == "randcanonical" ||
        fun_name == "randconstant" ||
        fun_name == "randuniform" ||
        fun_name == "randnormal" ||
        fun_name == "randomstring" ||
        fun_name == "randomstringutf8" ||
        fun_name == "randomprintableascii" ||
        fun_name == "randomfixedstring" ||
        // Timezone-related functions - timezone affects query result
        fun_name == "datetrunc" ||
        fun_name == "todate" ||
        fun_name == "todate32" ||
        fun_name == "todatetime" ||
        fun_name == "todatetime64" ||
        fun_name == "toyyyymm" ||
        fun_name == "toyyyymmdd" ||
        fun_name == "toyyyymmddhhmmss" ||
        fun_name == "tostartofday" ||
        fun_name == "tostartofweek" ||
        fun_name == "tostartofmonth" ||
        fun_name == "tostartofquarter" ||
        fun_name == "tostartofyear" ||
        fun_name == "tostartofminute" ||
        fun_name == "tostartofhour" ||
        fun_name == "tostartoffiveminute" ||
        fun_name == "tostartoftenminutes" ||
        fun_name == "tounixtimestamp" ||
        fun_name == "timezonehour" ||
        fun_name == "timezoneminute" ||
        fun_name == "fromunixtime" ||
        fun_name == "formatdatetime")
    {
        LOG_DEBUG(logger, "fun_name={}", fun_name);
        return false;
    }
    return true;
}


bool isVectorDistanceFunctionName(const String & function_name)
{
    /// The pre-parse rewriter recognizes exactly these functions; a name missing there is rewritten
    /// into the canonical cast form but never collected as a cacheable constant here (or the other way
    /// round), which silently costs cache hits rather than producing a wrong answer.
    return VectorQueryRewrite::isVectorDistanceFunctionName(function_name);
}

/// Map a FunctionNames enum value to its canonical lowercase string_view.
std::string_view getFunctionName(FunctionNames fn_enum)
{
    switch (fn_enum)
    {
        case FunctionNames::COSINEDISTANCE:
            return COSINEDISTANCE_FUNCTION_NAME;
        case FunctionNames::L2DISTANCE:
            return L2DISTANCE_FUNCTION_NAME;
        case FunctionNames::DOTPRODUCT:
            return DOTPRODUCT_FUNCTION_NAME;
        case FunctionNames::HASTOKEN:
            return HASTOKEN_FUNCTION_NAME;
        case FunctionNames::CAST:
            return CAST_FUNCTION_NAME;
        case FunctionNames::REINTERPRET:
            return REINTERPRET_FUNCTION_NAME;
        case FunctionNames::UNHEX:
            return UNHEX_FUNCTION_NAME;
    }
    UNREACHABLE();
}

/// Check whether a function name should be processed by the parameterizer.
/// When `only_vector` is true, only the vector distance functions (`cosinedistance`,
/// `l2distance`) are recognized.  Otherwise, the general functionCanCache
/// check is used.
bool checkFunctionName(const String function_name, bool only_vector)
{
    if (only_vector)
        return isVectorDistanceFunctionName(function_name)
            || function_name == getFunctionName(FunctionNames::HASTOKEN);
    return functionCanCache(function_name);
}

/// Assign a numeric rank to each numeric TypeIndex for type promotion decisions.
/// Higher rank means wider type; used by getType() to pick the wider of two numeric types.
constexpr int getTypeRank(TypeIndex idx)
{
    switch (idx)
    {
        case TypeIndex::UInt8: return 1;
        case TypeIndex::UInt16: return 2;
        case TypeIndex::UInt32: return 3;
        case TypeIndex::UInt64: return 4;
        case TypeIndex::UInt128: return 5;
        case TypeIndex::UInt256: return 6;
        case TypeIndex::Int8: return 11;
        case TypeIndex::Int16: return 12;
        case TypeIndex::Int32: return 13;
        case TypeIndex::Int64: return 14;
        case TypeIndex::Int128: return 15;
        case TypeIndex::Int256: return 16;
        case TypeIndex::BFloat16: return 20;
        case TypeIndex::Float32: return 21;
        case TypeIndex::Float64: return 22;
        default: return 0;
    }
}

/// Pick the wider of two numeric types for constant replacement.
/// When the runtime parameter type is wider than the plan's stored type (e.g. Int64 vs Int32),
/// the wider type is used to avoid truncation.  Array types always use the result_type.
DataTypePtr getType(DataTypePtr data_type_ptr, DataTypePtr result_type)
{
    if (isArray(result_type) || !data_type_ptr)
        return result_type;

    WhichDataType which_data(data_type_ptr);
    WhichDataType which_result(result_type);
    bool data_is_numeric = which_data.isInteger() || which_data.isFloat();
    bool result_is_numeric = which_result.isInteger() || which_result.isFloat();

    if (!data_is_numeric || !result_is_numeric)
        return result_type;

    int data_rank = getTypeRank(data_type_ptr->getColumnType());
    int result_rank = getTypeRank(result_type->getColumnType());

    if (data_rank > result_rank)
        return data_type_ptr;
    return result_type;
}

/// Parse the text form of an array literal (e.g. "[1.0, 2.0, 3.0]", as written inside
/// cast('[...]', 'Array(Float32)')) into a column of the target Array type.
/// Uses the target DataTypeArray's own serialization, i.e. the same code path CAST uses,
/// instead of a hand-written element parser.
/// Returns nullptr on parse failure or if the target type is not an array type.
ColumnPtr numericTextToArrayColumn(std::string_view literal, const DataTypePtr & target_type)
{
    if (!target_type || !typeid_cast<const DataTypeArray *>(target_type.get()))
        return nullptr;

    try
    {
        // Get the serialization for the target array type
        auto array_serialization = target_type->getDefaultSerialization();

        // Create a column to hold the result
        auto result_column = target_type->createColumn();

        // Create read buffer from the literal string
        ReadBufferFromMemory read_buffer(literal.data(), literal.size());

        // Use format settings (can be customized if needed)
        FormatSettings format_settings;

        // Directly deserialize the whole text into the column
        // This bypasses the castColumn overhead and goes straight to serialization
        array_serialization->deserializeWholeText(*result_column, read_buffer, format_settings);

        // Verify that the entire input was consumed
        if (!read_buffer.eof())
        {
            // There's unexpected data after parsing, treat as failure
            return nullptr;
        }

        return result_column;
    }
    catch (...)
    {
        LOG_TRACE(logger, "numericTextToArrayColumn error: {}", getCurrentExceptionMessage(false));
        // Any exception during parsing should be caught and return nullptr
        return nullptr;
    }
}

/// Same as numericTextToArrayColumn, for the call sites that compare against a Field.
bool stringToNumericArrayField(std::string_view literal, const DataTypePtr & target_type, Field & result)
{
    ColumnPtr column = numericTextToArrayColumn(literal, target_type);
    if (!column)
        return false;
    column->get(0, result);
    return true;
}

/// Strip the quotes, and an optional x/b prefix, from a hex literal token.
/// Accepted forms: 'ABCD', "ABCD", x'ABCD', X'ABCD', b'0101', B'0101', ABCD.
std::string_view hexLiteralToDigits(const String & raw)
{
    if (raw.size() >= 2
        && ((raw.front() == '\'' && raw.back() == '\'') || (raw.front() == '"' && raw.back() == '"')))
        return std::string_view(raw).substr(1, raw.size() - 2);
    if (raw.size() >= 3
        && (raw[0] == 'x' || raw[0] == 'X' || raw[0] == 'b' || raw[0] == 'B')
        && raw[1] == '\'' && raw.back() == '\'')
        return std::string_view(raw).substr(2, raw.size() - 3);
    return std::string_view(raw);
}

/// Decode hex digits to raw bytes. The decoding loop is ClickHouse's own `hexStringDecode`, which is
/// exactly the body of the built-in `unhex` function (`UnhexImpl::decode` in
/// src/Functions/FunctionsBinaryRepresentation.cpp). The digit check in front of it is not a
/// re-implementation of the decoding: it tells hex text apart from raw bytes, because `unhex` accepts
/// any byte and maps non-hex characters to an arbitrary value instead of rejecting them.
/// Input: hex digits like "0000004000000040" (no prefix, no quotes).
bool decodeHexToBytes(std::string_view hex, String & bytes)
{
    if (hex.empty())
        return true;
    if (hex.size() % 2 != 0)
        return false;
    for (char c : hex)
    {
        if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')))
            return false;
    }
    bytes.resize(hex.size() / 2);
    char * out = bytes.data();
    const char * pos = hex.data();
    const char * end = hex.data() + hex.size();
    hexStringDecode(pos, end, out, /*word_size=*/2);
    return true;
}


/// Reinterpret raw bytes as a ClickHouse Column of `target_type` (must be Array(T)) by
/// calling the built-in `reinterpret` function through the FunctionFactory, which handles
/// the byte reinterpretation natively (src/Functions/reinterpretAs.cpp).
///
/// Example: 4 bytes of little-endian float {0x3F, 0x80, 0x00, 0x00} with target Array(Float32) → [1.0]
///
/// Returns nullptr if the bytes cannot be reinterpreted as `target_type`.
ColumnPtr reinterpretBytesToArrayColumn(std::string_view raw_bytes, const DataTypePtr & target_type)
{
    if (!target_type)
    {
        return nullptr;
    }
    const auto * array_type = typeid_cast<const DataTypeArray *>(target_type.get());
    if (!array_type)
    {
        return nullptr;
    }

    auto bytes_column = ColumnString::create();
    bytes_column->insertData(raw_bytes.data(), raw_bytes.size());

    ColumnsWithTypeAndName arguments
    {
        {ColumnConst::create(std::move(bytes_column), 1), make_intrusive<DataTypeString>(), {}},
        {DataTypeString().createColumnConst(1, target_type->getName()), make_intrusive<DataTypeString>(), {}}
    };

    auto resolver = FunctionFactory::instance().get("reinterpret", nullptr);
    if (!resolver)
    {
        return nullptr;
    }

    auto function = resolver->build(arguments);
    if (!function)
    {
        return nullptr;
    }

    ColumnPtr result;
    try
    {
        result = function->execute(arguments, target_type, 1, /*dry_run=*/false);
    }
    catch (...)
    {
        LOG_DEBUG(logger, "reinterpretBytesToArrayColumn: execute threw: {}", getCurrentExceptionMessage(false));
        return nullptr;
    }

    return result;
}

/// Same as reinterpretBytesToArrayColumn, for the call sites that compare against a Field.
bool binaryToArrayField(const String & raw_bytes, const DataTypePtr & target_type, Field & result)
{
    ColumnPtr column = reinterpretBytesToArrayColumn(raw_bytes, target_type);
    if (!column)
        return false;
    column->get(0, result);
    return true;
}

/// Convert a hex literal token (from unhex('...') or x'...') into a column of the target array type:
/// hex digits are decoded to raw bytes, which are then reinterpreted by the built-in `reinterpret`.
ColumnPtr hexTextToArrayColumn(const String & raw_hex_token, const DataTypePtr & target_type)
{
    String raw_bytes;
    if (!decodeHexToBytes(hexLiteralToDigits(raw_hex_token), raw_bytes))
        return nullptr;
    return reinterpretBytesToArrayColumn(raw_bytes, target_type);
}

/// Same as hexTextToArrayColumn, for the call sites that compare against a Field.
bool hexStringToArrayField(const String & raw_hex_token, const DataTypePtr & target_type, Field & result)
{
    ColumnPtr column = hexTextToArrayColumn(raw_hex_token, target_type);
    if (!column)
        return false;
    column->get(0, result);
    return true;
}

/// True when an already materialized Array Field can be inserted into `array_type` without
/// re-decoding its text, i.e. it is an array whose element type the column accepts directly.
bool equivalentArraysOf(const Field & array_field, const DataTypePtr & array_type)
{
    const auto * target = typeid_cast<const DataTypeArray *>(array_type.get());
    if (!target)
        return false;
    const auto & elements = array_field.safeGet<Array>();
    if (elements.empty())
        return true;

    const DataTypePtr & element_type = target->getNestedType();
    const Field & sample = elements.front();
    if (isInteger(element_type) || isFloat(element_type) || isBool(element_type))
        return sample.getType() == Field::Types::Int64
            || sample.getType() == Field::Types::UInt64
            || sample.getType() == Field::Types::Float64;
    return true;
}

/// Convert a String parameter into the Array column a plan node expects, using ClickHouse's own
/// conversion code for each of the three ways such a parameter can be written:
///   1. array text   '[...]'     — cast('[...]', 'Array(Float32)');
///   2. hex text     'hexdigits' — reinterpret(unhex('...'), 'Array(Float32)');
///   3. raw bytes    <bytes>     — reinterpret(x'...', 'Array(Float32)'), decoded by the lexer already.
/// The order matters: array text must be recognized first, otherwise a short text literal whose
/// length happens to be a whole number of elements would be reinterpreted as raw bytes.
/// Returns nullptr when none of the three applies, in which case the parameter is not an array value.
ColumnPtr stringParamToArrayColumn(const String & raw_text, const DataTypePtr & target_type)
{
    if (ColumnPtr column = numericTextToArrayColumn(raw_text, target_type))
        return column;
    if (ColumnPtr column = hexTextToArrayColumn(raw_text, target_type))
        return column;
    return reinterpretBytesToArrayColumn(raw_text, target_type);
}

/// Check if a raw parameter string looks like a hex literal from reinterpret(unhex('...')) or reinterpret(x'...').
[[maybe_unused]] bool isHexLiteralString(const String & raw)
{
    if (raw.size() >= 3 && raw.front() == '\'' && raw.back() == '\'')
        return true;
    if (raw.size() >= 4 &&
        (raw[0] == 'x' || raw[0] == 'X' || raw[0] == 'b' || raw[0] == 'B') &&
        raw[1] == '\'' && raw.back() == '\'')
        return true;
    return false;
}

/// Check if a Field type is one of the three numeric types (UInt64, Int64, Float64).
bool isNumericFieldType(Field::Types::Which type)
{
    return type == Field::Types::UInt64
        || type == Field::Types::Int64
        || type == Field::Types::Float64;
}

/// Convert any numeric Field value to Float64 for cross-type comparison.
/// Returns 0.0 for non-numeric types.
Float64 toFloat64(const Field & field)
{
    switch (field.getType())
    {
        case Field::Types::UInt64:
            return static_cast<Float64>(field.safeGet<UInt64>());
        case Field::Types::Int64:
            return static_cast<Float64>(field.safeGet<Int64>());
        case Field::Types::Float64:
            return field.safeGet<Float64>();
        default:
            return 0.0;
    }
}

/// Compare two Fields for value equality, handling cross-type numeric comparison.
/// Array fields are compared element-wise recursively.  When types differ but both
/// are numeric, the values are promoted to Float64 before comparison.
bool fieldsEquivalent(const Field & lhs, const Field & rhs)
{
    const auto lhs_type = lhs.getType();
    const auto rhs_type = rhs.getType();
    if (lhs_type == rhs_type)
    {
        if (lhs_type == Field::Types::Array)
        {
            const auto & lhs_array = lhs.safeGet<Array>();
            const auto & rhs_array = rhs.safeGet<Array>();
            if (lhs_array.size() != rhs_array.size())
                return false;
            for (size_t i = 0; i < lhs_array.size(); ++i)
            {
                if (!fieldsEquivalent(lhs_array[i], rhs_array[i]))
                    return false;
            }
            return true;
        }
        return lhs == rhs;
    }

    if (isNumericFieldType(lhs_type) && isNumericFieldType(rhs_type))
        return toFloat64(lhs) == toFloat64(rhs);

    return false;
}


String getThirdLastFunctionName(const std::vector<String> & function_list)
{
    if (function_list.size() < 3)
        return {};
    return Poco::toLower(function_list[function_list.size() - 3]);
}

bool isVectorArgumentTransformFunctionName(const String & function_name)
{
    return function_name == getFunctionName(FunctionNames::CAST)
        || function_name == getFunctionName(FunctionNames::REINTERPRET);
}

/// Number of CAST/reinterpret layers sitting between a literal and the vector search
/// function it is an argument of. `function_list` holds the enclosing function names
/// outermost first, so walking backwards from its end visits the layers from the
/// literal outwards; the first name that is not a transform must be the vector search.
///
/// `distance(v, CAST([1,2], 'Array(Float32)'))` has depth 1, and
/// `distance(v, CAST(CAST('[1,2]', 'Array(Float)') AS Array(Float32)))` - the shape
/// enable_cast_vector's rewriter used to produce for `CAST([..] AS Array(Float32))`
/// queries - has depth 2. A depth of 0 means the literal is not a vector search
/// argument reached through transforms.
size_t vectorArgumentTransformDepthUnderVectorSearch(const std::vector<String> & function_list)
{
    size_t index = function_list.size();
    while (index > 0 && isVectorArgumentTransformFunctionName(function_list[index - 1]))
        --index;
    /// No transform layer at all, or nothing above the outermost one.
    if (index == function_list.size() || index == 0)
        return 0;
    const String & outer_function_name = function_list[index - 1];
    if (!isVectorDistanceFunctionName(outer_function_name))
        return 0;
    return function_list.size() - index;
}

std::vector<String> collectDirectIdentifiersFromFunctionArguments(const ASTFunction & function)
{
    std::vector<String> result;
    if (!function.arguments)
        return result;

    for (const auto & child : function.arguments->children)
    {
        if (const auto * ident = child->as<ASTIdentifier>())
            result.push_back(ident->name());
    }
    return result;
}

std::vector<String> collectNearestVectorSearchIdentifiers(const std::vector<ASTPtr> & parent_list)
{
    for (auto it = parent_list.rbegin(); it != parent_list.rend(); ++it)
    {
        if (!*it)
            continue;
        const auto * function = (*it)->as<ASTFunction>();
        if (!function)
            continue;
        if (isVectorDistanceFunctionName(Poco::toLower(function->name)))
            return collectDirectIdentifiersFromFunctionArguments(*function);
    }
    return {};
}

/// Extract the field name portion after the last '.' in a qualified name.
/// For example, "table.column" returns "column".  Returns empty string on failure.
String getFieldName(String input_name)
{
    if (input_name.empty())
        return "";
    size_t index = input_name.find_last_of('.');
    if (input_name.size() > index + 1)
        return input_name.substr(index + 1);
    return "";
}


/// Check whether a plan step's scope string matches the expected step type.
/// step_type 1/4 → "ExpressionStep" (4 also matches a vector-search read step),
/// step_type 2 → "FilterStep" (also matches a PREWHERE pushed into the read step).
bool scopeMatchesStepType(Int32 step_type, const String & scope)
{
    switch (step_type)
    {
        case 1:
            return scope == "ExpressionStep";
        case 4:
            return scope == "ExpressionStep" || scope == "VectorSearch";
        case 2:
            return scope == "FilterStep" || scope == "Prewhere";
        default:
            return false;
    }
}

/// Determine whether a plan-side constant candidate matches an AST-side literal position.
/// Matching criteria (all must pass):
///   1. The plan step scope must match the AST step type (Expression/Filter).
///   2. The identifier (column) name must match when the AST has one.
///   3. The enclosing function chain must be compatible.
///   4. The runtime parameter value must be equivalent to the candidate's current value.
/// Returns true if the candidate is a valid match for the given AST literal.
bool candidateMatchesAstLiteral(
    const PlanConstantCandidate & candidate,
    size_t ast_index,
    const VectorQueryPlanCache::ASTLiteralPosition & position,
    const VectorQueryParameters::NormalizedQueryResult & parameters)
{
    if (!scopeMatchesStepType(position.step_type, candidate.binding.dag_scope))
        return false;
    if (!position.identifier_name.empty() && position.identifier_name != " "
        && candidate.identifier_names != position.identifier_name)
        return false;
    if (!candidate.function_names.empty())
    {
        /// The candidate chain may align with either end of the AST chain: the plan can drop
        /// outer wrappers (e.g. a `CAST` applied by the projection) or inner ones (folded before
        /// the constant reaches the plan). Accept a prefix or a suffix match, and still compare
        /// element-wise to avoid building a joined string for every candidate/literal pair.
        const size_t candidate_function_count = candidate.function_names.size();
        if (candidate_function_count > position.function_list.size())
            return false;

        auto matches_at = [&](size_t offset)
        {
            for (size_t i = 0; i < candidate_function_count; ++i)
            {
                if (position.function_list[offset + i] != candidate.function_names[i])
                    return false;
            }
            return true;
        };

        /// For equal lengths the prefix and the suffix are the same range, so only one check is needed.
        if (!matches_at(0))
        {
            if (candidate_function_count == position.function_list.size())
                return false;
            if (!matches_at(position.function_list.size() - candidate_function_count))
                return false;
        }
    }
    if (ast_index < parameters.parsed_params.size())
    {
        /// A String parameter can stand for a non-String plan constant: literals inside
        /// reinterpret(x'...'), reinterpret(unhex('...')) and cast('[...]', 'Array(...)') stay
        /// Strings in the AST — that keeps a restored AST identical to a freshly parsed one — and
        /// are converted to the target type only when the plan constant binding is applied.
        /// The `position.field_type` is therefore not required to be Array; what matters is the
        /// value type of the constant taken from the plan.
        if (parameters.parsed_params[ast_index].getType() == Field::Types::String
            && candidate.value.getType() != Field::Types::String)
        {
            // LOG_ERROR(logger, "candidateMatchesAstLiteral: string+non-string path, candidate_value_type={}, has_target_type={}, target_type={}",
            //     static_cast<int>(candidate.value.getType()),
            //     static_cast<bool>(candidate.binding.target_type),
            //     candidate.binding.target_type ? dataTypePtrToString(candidate.binding.target_type) : "null");
            if (candidate.binding.target_type)
            {
                Field converted;
                const auto & raw_text = parameters.parsed_params[ast_index].safeGet<String>();
                // LOG_ERROR(logger, "candidateMatchesAstLiteral: raw_text_size={}, raw_text_prefix={}", raw_text.size(), raw_text.substr(0, std::min(raw_text.size(), size_t(20))));
                if (stringToNumericArrayField(raw_text, candidate.binding.target_type, converted))
                {
                    bool eq = fieldsEquivalent(converted, candidate.value);
                    LOG_DEBUG(logger, "candidateMatchesAstLiteral: stringToArray match, raw_text_size={}, eq={}", raw_text.size(), eq);
                    return eq;
                }
                if (hexStringToArrayField(raw_text, candidate.binding.target_type, converted))
                {
                    bool eq = fieldsEquivalent(converted, candidate.value);
                    LOG_DEBUG(logger, "candidateMatchesAstLiteral: hexStringToArray match, raw_text_size={}, eq={}", raw_text.size(), eq);
                    return eq;
                }
                /// For raw_bytes_x (x'...'), the AST literal value is already decoded to binary
                /// by the ClickHouse lexer. Neither stringToNumericArrayField nor
                /// hexStringToArrayField can handle raw binary data, so we use
                /// binaryToArrayField which reinterprets the bytes directly.
                /// Uses position.target_type (from reinterpret's second argument) as the
                /// array element type, since candidate.binding.target_type may differ.
                if (position.target_type && binaryToArrayField(raw_text, position.target_type, converted))
                {
                    bool eq = fieldsEquivalent(converted, candidate.value);
                    LOG_DEBUG(logger, "candidateMatchesAstLiteral: binaryToArray match, raw_text_size={}, eq={}", raw_text.size(), eq);
                    return eq;
                }
                // LOG_ERROR(logger, "candidateMatchesAstLiteral: binaryToArray failed or skipped, target_type={}, candidate_target_type={}, position_target_type_is_null={}",
                //     candidate.binding.target_type ? dataTypePtrToString(candidate.binding.target_type) : "null",
                //     position.target_type ? dataTypePtrToString(position.target_type) : "null",
                //     position.target_type ? "false" : "true");
            }
            return false;
        }
        if (candidate.value.getType() == Field::Types::Tuple)
        {
            LOG_DEBUG(logger, "not support tuple type");
            return false;
        }
        bool eq = fieldsEquivalent(parameters.parsed_params[ast_index], candidate.value);
        if (!eq && candidate.binding.target_type)
        {
            /// The AST literal may contain Float64 values (the default ClickHouse parser type)
            /// while the plan constant stores values that went through a Float32 column and
            /// were promoted back to Float64 with precision loss (e.g. 0.1 -> ~0.10000000149011612).
            /// Converting the AST literal to the candidate's target type with inexact float
            /// rounding and retrying the comparison closes the gap.
            Field converted = convertFieldToType(
                parameters.parsed_params[ast_index],
                *candidate.binding.target_type,
                nullptr,   // from_type_hint
                {},        // format_settings (default)
                false,     // strict
                true);     // convert_inexact_floats
            if (converted.getType() != Field::Types::Null)
            {
                bool eq_converted = fieldsEquivalent(converted, candidate.value);
                if (eq_converted)
                {
                    LOG_DEBUG(logger, "candidateMatchesAstLiteral: match after inexact float conversion");
                    return true;
                }
            }
        }
        if (!eq)
            LOG_DEBUG(logger, "candidateMatchesAstLiteral: value mismatch, parsed_type={}, candidate_type={}",
                static_cast<int>(parameters.parsed_params[ast_index].getType()), static_cast<int>(candidate.value.getType()));
        return eq;
    }
    return false;
}

/// Walk an ActionsDAG from its output nodes and collect all COLUMN (constant) nodes
/// that are children of recognized cacheable functions.  Each constant becomes a
/// PlanConstantCandidate with its DAG node index, parent function chain, identifier name,
/// and current value.  When `only_vector` is true, only constants inside vector search
/// functions are collected.  Shared COLUMN nodes (used by multiple parent functions) are
/// automatically split so each parent gets its own independent constant node.
void findActionsDAGAndCollectConstants(
    ActionsDAG & dag,
    const std::vector<UInt32> & plan_node_path,
    const String & dag_scope,
    Int32 step_type,
    std::vector<PlanConstantCandidate> & out_candidates,
    bool only_vector)
{
    if (dag.getOutputs().empty())
        return;
    // Helper to check if a function is a comparison operator
    auto is_comparison_function = [](const String & func_name) -> bool
    {
        static const std::unordered_set<String> comparison_ops = {
            "equals", "notEquals", "less", "greater",
            "lessOrEquals", "greaterOrEquals",
            "like", "notLike", "in", "notIn"
        };
        return comparison_ops.contains(func_name);
    };

    String current_field_name;
    bool should_clear_and_return = false;
    std::unordered_map<const ActionsDAG::Node *, size_t> map;
    for (const auto & node : dag.getNodes())
    {
        size_t idx = map.size();
        map[&node] = idx;
    }
    // Recursive traversal function starting from a node
    std::function<void(const ActionsDAG::Node *, const ActionsDAG::Node *, std::vector<String>&)> traverse_node;
    traverse_node = [&](const ActionsDAG::Node * node, const ActionsDAG::Node * parent_node, std::vector<String>& function_names)
    {
        if (!node || should_clear_and_return)
            return;
        auto map_it = map.find(node);
        if (map_it == map.end())
            return;
        // Process based on node type
        switch (node->type)
        {
            case ActionsDAG::ActionType::FUNCTION:
            {
                // Push function name to the list
                if (node->function_base)
                {
                    String func_name = Poco::toLower(node->function_base->getName());
                    if (checkFunctionName(func_name, only_vector))
                    {
                        function_names.push_back(func_name);
                        // Recursively traverse children
                        for (const auto * child : node->children)
                            traverse_node(child, node, function_names);
                        function_names.pop_back();
                    }
                    else
                    {
                        /// Even if the function is not tracked in the name list (e.g. reinterpret
                        /// when only_vector=true), we must still traverse its children to reach
                        /// constant COLUMN nodes that are buried inside transform functions.
                        for (const auto * child : node->children)
                            traverse_node(child, node, function_names);
                    }
                }
                break;
            }

            case ActionsDAG::ActionType::INPUT:
            {
                // Save current field name
                current_field_name = node->result_name;
                break;
            }

            case ActionsDAG::ActionType::COLUMN:
            {
                // Check if this is a constant column
                if (node->column && isColumnConst(*node->column))
                {
                    const auto * column_const = typeid_cast<const ColumnConst *>(node->column.get());
                    if (!column_const)
                        break;

                    const Field value = column_const->getField();

                    /// Runtime join filters inject internal `_rf_*` constants that do not come from
                    /// the query text; they must not participate in literal binding.
                    if (startsWith(node->result_name, "_rf_")
                        || (value.getType() == Field::Types::String && startsWith(value.safeGet<String>(), "_rf_")))
                        break;
                    int column_const_number = 0;
                    int input_number = 0;
                    size_t function_size = function_names.size();
                    String last_function_name;
                    if (function_size >= 1)
                        last_function_name = function_names[function_size - 1];
                    current_field_name = " ";
                    DataTypePtr result_type;
                    if (parent_node)
                    {
                        for (const auto * child : parent_node->children)
                        {
                            switch (child->type)
                            {
                                case ActionsDAG::ActionType::INPUT:
                                    input_number++;
                                    current_field_name = getFieldName(child->result_name);
                                    result_type = child->result_type;
                                    break;
                                case ActionsDAG::ActionType::COLUMN:
                                    column_const_number++;
                                    break;
                                default:
                                    break;
                            }
                        }
                        if (input_number > 1 || (column_const_number > 1 && is_comparison_function(last_function_name)))
                        {
                            // Set clear flag and return immediately
                            should_clear_and_return = true;
                            return;
                        }
                        PlanConstantCandidate candidate;
                        candidate.binding.plan_node_path = plan_node_path;
                        candidate.binding.parameter_index = 0;
                        candidate.binding.dag_scope = dag_scope;
                        candidate.binding.dag_node_index = static_cast<UInt32>(map[node]);
                        candidate.binding.parent_function_node_index = parent_node ? static_cast<UInt32>(map[parent_node]) : std::numeric_limits<UInt32>::max();
                        candidate.binding.value_text = applyVisitor(FieldVisitorToString(), value);
                        candidate.binding.field_type = static_cast<Int32>(value.getType());
                        candidate.binding.target_type = result_type;
                        candidate.value = value;
                        candidate.step_type = step_type;
                        candidate.function_names = function_names;
                        candidate.identifier_names = current_field_name;
                        // LOG_ERROR(logger, "findActionsDAGAndCollectConstants: found candidate, identifier_names={}, function_names={}, field_type={}, step_type={}, value_type={}, target_type={}",
                        //     current_field_name, function_names, static_cast<int>(value.getType()), step_type, static_cast<int>(value.getType()),
                        //     result_type ? dataTypePtrToString(result_type) : "null");
                        out_candidates.push_back(candidate);
                    }
                }
                break;
            }
            default:
                break;
        }
    };
    if (dag_scope == "ExpressionStep" || dag_scope == "FilterStep" || dag_scope == "Prewhere")
    {
        for (const auto * node : dag.getOutputs())
        {
            std::vector<String> function_names;
            traverse_node(node, nullptr, function_names);

            if (should_clear_and_return)
                out_candidates.clear();
        }
    }

    std::unordered_map<UInt32, std::vector<size_t>> node_index_to_candidate_indices;
    for (size_t i = 0; i < out_candidates.size(); ++i)
        node_index_to_candidate_indices[out_candidates[i].binding.dag_node_index].push_back(i);

    for (auto & [dag_node_index, candidate_indices] : node_index_to_candidate_indices)
    {
        if (candidate_indices.size() <= 1)
            continue;

        LOG_DEBUG(logger, "Detected shared COLUMN node {} with {} candidates, splitting", dag_node_index, candidate_indices.size());

        auto node_it = dag.getNodes().begin();
        std::advance(node_it, std::min<size_t>(dag_node_index, dag.getNodes().size()));
        if (node_it == dag.getNodes().end())
            continue;

        const ActionsDAG::Node & original_node = *node_it;

        std::unordered_map<UInt32, ActionsDAG::Node *> func_index_to_node;
        {
            size_t idx = 0;
            for (auto it = dag.getNodes().begin(); it != dag.getNodes().end(); ++it, ++idx)
            {
                auto & dag_node = const_cast<ActionsDAG::Node &>(*it);
                if (dag_node.type != ActionsDAG::ActionType::FUNCTION)
                    continue;
                for (const auto * child : dag_node.children)
                {
                    if (child == &original_node)
                    {
                        func_index_to_node[static_cast<UInt32>(idx)] = &dag_node;
                        break;
                    }
                }
            }
        }

        for (size_t ci = 1; ci < candidate_indices.size(); ++ci)
        {
            size_t candidate_idx = candidate_indices[ci];
            auto & candidate = out_candidates[candidate_idx];
            UInt32 parent_func_idx = candidate.binding.parent_function_node_index;

            auto func_it = func_index_to_node.find(parent_func_idx);
            if (func_it == func_index_to_node.end())
            {
                LOG_DEBUG(logger, "Cannot find parent FUNCTION node {} for candidate[{}], skipping", parent_func_idx, candidate_idx);
                continue;
            }

            ActionsDAG::Node * parent_func = func_it->second;

            const auto * col_const = typeid_cast<const ColumnConst *>(original_node.column.get());
            if (!col_const)
                continue;

            const ActionsDAG::Node & added_node = dag.addColumn(
                original_node.column, original_node.result_type,
                original_node.result_name + "_" + std::to_string(ci),
                original_node.is_deterministic_constant);

            auto & mutable_children = parent_func->children;
            for (auto & child : mutable_children)
            {
                if (child == &original_node)
                {
                    child = &added_node;
                    break;
                }
            }

            size_t new_node_index = dag.getNodes().size() - 1;
            candidate.binding.dag_node_index = static_cast<UInt32>(new_node_index);

            // LOG_ERROR(logger, "Split shared COLUMN node: candidate[{}] now points to new node {} (value='{}'), parent FUNCTION node {} updated",
            //     candidate_idx, new_node_index, candidate.binding.value_text, parent_func_idx);
        }
    }
}

namespace
{



}

}




/// Rewrite every constant slot in the cached QueryPlan with the current runtime values.
///
/// Each binding in `plan_constant_bindings` points to a specific COLUMN node inside an
/// ActionsDAG (identified by plan_node_path + dag_node_index).  The method replaces that
/// node's const column with a new ColumnConst holding the parsed runtime Field value.
///
/// The replacement process:
///   1. Navigate to the plan node by its path from the root.
///   2. Identify the step type (FilterStep or ExpressionStep).
///   3. Locate the ActionsDAG node by index.
///   4. Convert the runtime value to the appropriate type.
///   5. Replace the COLUMN node's const column payload.
///
/// Returns false if any replacement fails (type mismatch, missing node, etc.).
bool VectorQueryParameters::replaceConstantsInQueryPlan(
    QueryPlan & plan,
    NormalizedQueryResult & parameters,
    const std::vector<VectorQueryPlanCache::PlanConstantBinding> & plan_constant_bindings,
    const std::vector<Field> * converted_values)
{
    if (plan_constant_bindings.empty() || parameters.parsed_params.empty())
        return false;
    auto * root = plan.getRootNode();
    if (!root)
        return false;

    /// Lambda to navigate the plan tree by a sequence of child indices.
    auto get_node_by_path = [&](const NodePath & path) -> QueryPlan::Node *
    {
        QueryPlan::Node * current = root;
        for (const auto index : path)
        {
            if (!current || index >= current->children.size())
                return nullptr;
            current = current->children[index];
        }
        return current;
    };

    /// Build the replacement constant column for one runtime value.
    ///
    /// The value has already been converted by the parameter-parse stage (AST literal
    /// positions or plan bindings), so it must not be turned back into text and parsed
    /// again just because its element Fields do not have the exact element type of the
    /// target column. The fast path below lets the column narrow the value while
    /// inserting it, which is exactly how the SQL CAST does it:
    /// - Float64 element Fields are accepted by `ColumnVector<Float32>::insert` and
    ///   truncated there, instead of running a conversion over ~768 elements;
    /// - integer element Fields (a bare integer literal array becomes Array(UInt64)),
    ///   which that insert path rejects with BAD_GET, are narrowed value-wise.
    auto build_constant_column = [&](const Field & field, const DataTypePtr & type) -> ColumnConstPtr
    {
        try
        {
            return type->createColumnConst(1, field);
        }
        catch (...)
        {
            /// Value-wise narrowing; `strict = false` + `convert_inexact_floats`
            /// keeps the same rounding as the SQL CAST.
            Field narrowed = convertFieldToType(field, *type, nullptr, {}, false, true);
            if (narrowed.getType() == Field::Types::Array)
                return type->createColumnConst(1, narrowed);

            /// Only arrays get the text fallback: strings were already decoded by
            /// `stringParamToArrayColumn` above, and scalars keep their old behaviour.
            if (!isArray(type))
                throw;

            Field from_text;
            if (stringToNumericArrayField(applyVisitor(FieldVisitorToString(), field), type, from_text)
                && from_text.getType() == Field::Types::Array)
                return type->createColumnConst(1, from_text);

            throw;
        }
    };

    /// Lambda to replace a single COLUMN node in an ActionsDAG with a new constant value.
    /// Handles type promotion via getType() and array string-to-field conversion.
    auto apply_bindings_to_dag = [&](ActionsDAG & dag, const UInt32 dag_node_index, const UInt32 parameter_index, DataTypePtr data_type_ptr)
    {
        if (parameter_index >= parameters.parsed_params.size())
            return false;
        auto node_it = dag.getNodes().begin();
        std::advance(node_it, std::min<size_t>(dag_node_index, dag.getNodes().size()));
        if (node_it == dag.getNodes().end())
            return false;

        auto & dag_node = const_cast<ActionsDAG::Node &>(*node_it);
        if (dag_node.type != ActionsDAG::ActionType::COLUMN || !dag_node.column || !isColumnConst(*dag_node.column) || !dag_node.result_type)
            return false;
        try
        {
            Field raw_value = parameters.parsed_params[parameter_index];
            DataTypePtr final_type = getType(data_type_ptr, dag_node.result_type);
            /// A String parameter can stand for the Array constant of this plan node: the literals of
            /// cast('[...]', 'Array(...)'), reinterpret(unhex('...'), 'Array(...)') and
            /// reinterpret(x'...', 'Array(...)') stay Strings in the AST — that keeps a restored AST
            /// identical to a freshly parsed one — and are converted to the Array only here, using
            /// the type the plan node itself carries. The conversion returns the constant column
            /// directly, so a vector literal never has to be materialized as a Field.
            if (raw_value.getType() == Field::Types::String && isArray(final_type))
            {
                /// A query-tree restore in the same request may already have materialized this
                /// vector. Reuse it only when the element type matches: the plan node's type, not the
                /// one written in the SQL, is authoritative here.
                if (converted_values && parameter_index < converted_values->size()
                    && (*converted_values)[parameter_index].getType() == Field::Types::Array
                    && equivalentArraysOf((*converted_values)[parameter_index], final_type))
                {
                    /// `createColumnConst` already returns a `ColumnConst`; wrapping it again would
                    /// nest a const inside a const, which the column invariants forbid.
                    auto const_column = final_type->createColumnConst(1, (*converted_values)[parameter_index]);
                    const_cast<DataTypePtr &>(dag_node.result_type) = std::move(final_type);
                    dag_node.column = std::move(const_column);
                    return true;
                }
                if (ColumnPtr converted_column = stringParamToArrayColumn(raw_value.safeGet<String>(), final_type))
                {
                    /// The conversion yields a single value, so the node keeps the same shape as on
                    /// the generic path below — but the value never goes through a Field.
                    const_cast<DataTypePtr &>(dag_node.result_type) = std::move(final_type);
                    dag_node.column = ColumnConst::create(std::move(converted_column), 1);
                    return true;
                }
            }
            // ActionsDAG constants are rewritten by replacing the const column payload
            // at the recorded node index with the parsed runtime Field value.
            ColumnConstPtr new_column = build_constant_column(raw_value, final_type);
            const_cast<DataTypePtr &>(dag_node.result_type) = std::move(final_type);
            dag_node.column = std::move(new_column);
            return true;
        }
        catch (...)
        {
            LOG_DEBUG(logger, "Exception caught when updating DAG node column: {}", getCurrentExceptionMessage(false));
            return false;
        }
    };

    // Each binding points to one mutable constant slot inside the cached plan.
    // Rewriting all bindings restores the plan to the runtime literal values of
    // the current execution without rebuilding planner output from scratch.
    //
    // Note that bindings are intentionally heterogeneous: the same ordered runtime
    // parameter vector may feed a DAG node.
    for (const auto & plan_constant_binding : plan_constant_bindings)
    {
        auto * node = get_node_by_path(plan_constant_binding.plan_node_path);
        if (!node || !node->step)
        {
            continue;
        }

        if (auto * filter_step = typeid_cast<FilterStep *>(node->step.get()))
        {
            if (plan_constant_binding.dag_scope != "FilterStep")
                continue;
            ActionsDAG & dag = filter_step->getExpression();
            if (!apply_bindings_to_dag(dag, plan_constant_binding.dag_node_index, plan_constant_binding.parameter_index, plan_constant_binding.target_type))
                return false;
        }
        else if (auto * expression_step = typeid_cast<ExpressionStep *>(node->step.get()))
        {
            if (plan_constant_binding.dag_scope != "ExpressionStep")
                continue;
            ActionsDAG & dag = expression_step->getExpression();
            if (!apply_bindings_to_dag(dag, plan_constant_binding.dag_node_index, plan_constant_binding.parameter_index, plan_constant_binding.target_type))
                return false;
        }
        else if (auto * totals_having_step = typeid_cast<TotalsHavingStep *>(node->step.get()))
        {
            if (plan_constant_binding.dag_scope != "FilterStep")
                continue;
            ActionsDAG * dag = totals_having_step->getActions();
            if (!dag)
                return false;
            if (!apply_bindings_to_dag(*dag, plan_constant_binding.dag_node_index, plan_constant_binding.parameter_index, plan_constant_binding.target_type))
                return false;
        }
        else if (auto * read_from_merge_tree = typeid_cast<ReadFromMergeTree *>(node->step.get()))
        {
            const String & scope = plan_constant_binding.dag_scope;
            if (scope == "Prewhere")
            {
                auto prewhere_info = read_from_merge_tree->getPrewhereInfo();
                if (!prewhere_info)
                    return false;

                /// The clone shares the prewhere object with the cache entry, so patch a copy.
                auto new_prewhere_info = std::make_shared<PrewhereInfo>(prewhere_info->clone());
                if (!apply_bindings_to_dag(
                        new_prewhere_info->prewhere_actions,
                        plan_constant_binding.dag_node_index,
                        plan_constant_binding.parameter_index,
                        plan_constant_binding.target_type))
                    return false;
                read_from_merge_tree->updatePrewhereInfo(new_prewhere_info);
            }
            else if (scope == "VectorSearch")
            {
                auto vector_search_parameters = read_from_merge_tree->getVectorSearchParameters();
                if (!vector_search_parameters || !plan_constant_binding.target_type)
                    return false;
                if (plan_constant_binding.parameter_index >= parameters.parsed_params.size())
                    return false;

                Field raw_value = parameters.parsed_params[plan_constant_binding.parameter_index];
                Field converted = raw_value;
                if (raw_value.getType() == Field::Types::String && isArray(plan_constant_binding.target_type))
                {
                    Field from_text;
                    if (!stringToNumericArrayField(raw_value.safeGet<String>(), plan_constant_binding.target_type, from_text))
                        return false;
                    converted = std::move(from_text);
                }
                else
                {
                    converted = convertFieldToType(
                        raw_value, *plan_constant_binding.target_type,
                        nullptr, {}, false, /*convert_inexact_floats=*/true);
                }

                if (converted.getType() != Field::Types::Array)
                    return false;

                VectorWithMemoryTracking<Float64> reference_vector;
                const auto & array = converted.safeGet<Array>();
                reference_vector.reserve(array.size());
                for (const auto & element : array)
                    reference_vector.push_back(applyVisitor(FieldVisitorConvertToNumber<Float64>(), element));

                vector_search_parameters->reference_vector = std::move(reference_vector);
                read_from_merge_tree->setVectorSearchParameters(std::move(vector_search_parameters));
            }
            else
            {
                continue;
            }
        }
    }
    return true;
}


namespace
{

/// Saved literal value plus the node it came from, restored when the scope exits so that the
/// placeholder written for the normalized key never survives into the AST the analyzer will see.
struct SavedLiteral
{
    ASTLiteral * literal;
    Field value;
};

/// The key placeholder carries the slot index and the target type name, so a literal whose type
/// changes yields a different key by construction (which is exactly the invariant the tree level
/// needs: a slot may only be rebound to a value of the type it was recorded with). `serializeAST`
/// quotes it as a string literal, so no post-substitution is needed.
String makePlaceholder(UInt32 index, const String & type_name)
{
    return "__VQPH_" + toString(index) + "_" + type_name + "__";
}

}

VectorQueryParameters::NormalizedQueryResult VectorQueryParameters::normalizedAST(
    const ASTPtr & query_ast,
    bool only_vector) const
{
    NormalizedQueryResult query_result;

    if (!query_ast)
    {
        return query_result;
    }

    std::vector<VectorQueryPlanCache::ASTLiteralPosition> positions;
    std::vector<SavedLiteral> saved_literals;

    auto should_skip_limit_child = [](const ASTPtr & parent, const ASTPtr & child)
    {
        const auto * select = parent ? parent->as<ASTSelectQuery>() : nullptr;
        if (!select || !child)
            return false;

        // LIMIT / OFFSET are restored through plan-step bindings instead of the
        // generic AST literal-position list. Excluding them here keeps the main
        // positional literal order focused on semantic constants used by filters,
        // vector functions, and other expressions that survive plan reuse.
        return child == select->limitLength()
            || child == select->limitOffset()
            || child == select->limitByLength()
            || child == select->limitByOffset();
    };

    bool can_cache = true;

    auto get_node_name = [&](const ASTPtr & child) -> String
    {
        if (!child)
            return "null";
        if (child->as<ASTLiteral>())
            return "";
        // Fallback to generic getID() which returns type name
        return child->getID('-');
    };

    UInt32 vector_parameter_number = 0;

    std::function<void(ASTPtr &, std::vector<ASTPtr> &, size_t, NodePath &, std::vector<String> &, String)> collect
        = [&](ASTPtr & ast, std::vector<ASTPtr> & parent_list, size_t depth, NodePath & path,
        std::vector<String> & function_list, String ast_path_name)
    {
        if (!ast || !can_cache)
            return;
        parent_list.push_back(ast);
        size_t function_size = function_list.size();
        String last_function_name;
        if (function_size >= 1)
            last_function_name = function_list[function_size - 1];
        String last_second_function_name;
        if (function_size >= 2)
            last_second_function_name = function_list[function_size - 2];
        const size_t vector_argument_transform_depth = vectorArgumentTransformDepthUnderVectorSearch(function_list);
        const bool is_vector_argument_transform = vector_argument_transform_depth > 0;
        const bool is_reinterpret_child_literal = last_second_function_name == getFunctionName(FunctionNames::REINTERPRET)
            && (isVectorDistanceFunctionName(getThirdLastFunctionName(function_list)));
        bool is_reinterpret_unhex = false;
        bool is_reinterpret_raw_bytes = false;
        DataTypePtr reinterpret_target_type;
        if (auto * literal_node = ast->as<ASTLiteral>())
        {
            if (!functionCanCache(last_function_name))
            {
                can_cache = false;
                LOG_DEBUG(logger, "do not support {} Function", last_function_name);
                return;
            }
            if (last_function_name == "modulo")
            {
                LOG_DEBUG(logger, "do not support {} Function", last_function_name);
                can_cache = false;
                return;
            }
            const auto type = literal_node->value.getType();
            /// Pass 1 only records the type NAME of an enclosing `cast`, which is a cheap string
            /// read. Resolving it through `DataTypeFactory` walks the type registry and recursively
            /// parses the type arguments, so it is deferred to `collectPlanMatchInfo` - except for a
            /// String literal, whose array text has to be decoded on the hit path as well and
            /// therefore needs its element type here.
            String cast_type_name;
            const IAST * enclosing_node = nullptr;
            for (auto it = parent_list.rbegin(); it != parent_list.rend(); ++it)
            {
                if (!*it)
                    continue;
                const auto * cast_func = (*it)->as<ASTFunction>();
                if (!cast_func)
                    continue;
                const auto func_name_lower = Poco::toLower(cast_func->name);
                if (func_name_lower != CAST_FUNCTION_NAME && func_name_lower != "_cast")
                    continue;
                enclosing_node = cast_func;
                if (cast_func->arguments && cast_func->arguments->children.size() >= 2)
                {
                    const auto & type_arg = cast_func->arguments->children[1];
                    if (const auto * type_literal = type_arg->as<ASTLiteral>())
                    {
                        if (type_literal->value.getType() == Field::Types::String)
                            cast_type_name = type_literal->value.safeGet<String>();
                    }
                }
                break;
            }

            /// A bare array or a scalar takes its type from the value itself, which is cheap; the
            /// `DataTypeFactory` lookup for a `cast` type name happens in pass 2.
            DataTypePtr target_type;
            const bool literal_is_string = static_cast<Int32>(type) == static_cast<Int32>(Field::Types::String);
            if (literal_is_string && !cast_type_name.empty())
            {
                try
                {
                    target_type = DataTypeFactory::instance().get(cast_type_name);
                }
                catch (...)
                {
                    LOG_DEBUG(logger, "Failed to get target type from CAST AST: {}", getCurrentExceptionMessage(false));
                }
            }
            else if (!literal_is_string)
                target_type = applyVisitor(FieldToDataType(), literal_node->value);


            /// Collect only what belongs to a vector query: the reference vector of a distance
            /// function (as an array, or as the string of a `cast`) and a text-search token. A plain
            /// scalar is left in the key: its value can steer a value-dependent pass, so rebinding
            /// one would need the tree to be re-analyzed, which is not supported yet. An array
            /// outside a distance function is still safe because no pass branches on its elements.
            /// In the vector-only mode keep the parameters to vector-query literals. Otherwise a
            /// plain scalar is collected as well; those shapes are restored in B1 mode (the passes
            /// that branch on a constant value re-run on a hit) and the plan level is skipped for
            /// them, so a value that also moves the plan's expressions cannot be left stale.
            if (only_vector)
            {
                const bool in_vector_query_context = std::any_of(
                    function_list.begin(), function_list.end(), [](const String & name)
                    {
                        return isVectorDistanceFunctionName(name) || name == getFunctionName(FunctionNames::HASTOKEN);
                    });
                const bool is_reference_vector = static_cast<Int32>(type) == static_cast<Int32>(FieldRef::Types::Array)
                    || (literal_is_string && target_type && typeid_cast<const DataTypeArray *>(target_type.get()));
                if (!in_vector_query_context && !is_reference_vector)
                {
                    parent_list.pop_back();
                    return;
                }
            }

            std::vector<String> ident_name_list;
            VectorQueryPlanCache::ASTLiteralPosition pos;
            pos.identifier_name = "";
            pos.field_type = static_cast<Int32>(type);
            int literal_number = 0;

            size_t parent_size = parent_list.size();
            int parent_index = static_cast<int>(parent_size) - 2;
            if (is_vector_argument_transform)
            {
                // LOG_ERROR(logger, "normalizedAST: is_vector_argument_transform=true, depth={}, function_list=[{}], last_function_name={}, last_second_function_name={}, parent_size={}",
                //     vector_argument_transform_depth,
                //     [&]() { String s; for (const auto & f : function_list) { if (!s.empty()) s += ","; s += f; } return s; }(),
                //     last_function_name, last_second_function_name, parent_size);
                /// Every CAST/reinterpret layer contributes its own function node plus
                /// its argument list to parent_list, so the vector search function that
                /// owns the vector argument sits 2 entries further up per layer.
                parent_index = parent_index - 2 * static_cast<int>(vector_argument_transform_depth);
                // LOG_ERROR(logger, "normalizedAST: is_vector_argument_transform adjusted parent_index={}", parent_index);
            }
            else if (last_function_name == getFunctionName(FunctionNames::UNHEX) && last_second_function_name == getFunctionName(FunctionNames::REINTERPRET))
            {
                String third_function_name = getThirdLastFunctionName(function_list);
                if (isVectorDistanceFunctionName(third_function_name))
                {
                    is_reinterpret_unhex = true;
                    parent_index = parent_index - 4;
                }
                else
                {
                    LOG_DEBUG(logger, "unhex inside reinterpret but not inside vector function, skip");
                    parent_list.pop_back();
                    return;
                }
            }
            else if (last_function_name == getFunctionName(FunctionNames::REINTERPRET)
                     && !is_vector_argument_transform
                     && (isVectorDistanceFunctionName(last_second_function_name)))
            {
                if (parent_index >= 0 && static_cast<size_t>(parent_index) < parent_list.size())
                {
                    auto reinterpret_args = parent_list[parent_index];
                    bool is_first_arg = false;
                    for (size_t ci = 0; ci < reinterpret_args->children.size(); ++ci)
                    {
                        if (reinterpret_args->children[ci].get() == ast.get())
                        {
                            is_first_arg = (ci == 0);
                            break;
                        }
                    }
                    if (!is_first_arg)
                    {
                        parent_list.pop_back();
                        return;
                    }
                }
                is_reinterpret_raw_bytes = true;
                parent_index = parent_index - 2;
            }
            if (parent_index < 0 || static_cast<size_t>(parent_index) >= parent_list.size())
            {
                LOG_DEBUG(logger, "Prevent out-of-bounds access");
                parent_list.pop_back();
                return; // Prevent out-of-bounds access
            }
            auto parent = parent_list[parent_index];
            for (size_t i = 0; i < parent->children.size(); ++i)
            {
                if (parent->children[i]->as<ASTLiteral>())
                    literal_number++;
                if (const auto * ident_node = parent->children[i]->as<ASTIdentifier>())
                    ident_name_list.push_back(ident_node->name());
            }
            if (ident_name_list.empty() && (is_vector_argument_transform || is_reinterpret_child_literal || is_reinterpret_unhex || is_reinterpret_raw_bytes))
                ident_name_list = collectNearestVectorSearchIdentifiers(parent_list);
            parent_list.pop_back();
            if (isVectorDistanceFunctionName(last_second_function_name))
            {
                if (vector_parameter_number)
                {
                    return;
                }
            }
            if (last_function_name == getFunctionName(FunctionNames::HASTOKEN))
            {
                /// The token argument of a text search predicate is always a string; anything else
                /// means the plan constant will not match the position.
                if (static_cast<Int32>(type) != FieldRef::Types::String)
                {
                    can_cache = false;
                    LOG_DEBUG(logger, "2, last_function_name = {} type = {}",
                        last_function_name, static_cast<Int32>(type));
                    return;
                }
            }
            else if (isVectorArgumentTransformFunctionName(last_function_name))
            {
                // LOG_ERROR(logger, "normalizedAST: entered isVectorArgumentTransformFunctionName handler, last_function_name={}, is_vector_argument_transform={}, vector_parameter_number={}", last_function_name, is_vector_argument_transform, vector_parameter_number);
                if (is_vector_argument_transform)
                {
                    /// Keep the literal's own type: a literal written as a string, e.g.
                    /// cast('[11,36,..]', 'Array(Float32)'), must stay a string position.
                    /// The enclosing CAST already parses the text, so a restored string is
                    /// both equivalent for execution and much cheaper to key on. Forcing
                    /// Array here made the parameter be re-parsed into a 128-element numeric
                    /// array on every restore, and made the result-cache key differ from the
                    /// one written by the non-plan-cache path (result_off/only_cache_query_plan),
                    /// which is what made the cast workload slower with the plan cache enabled.
                    pos.field_type = static_cast<Int32>(type) == FieldRef::Types::String
                        ? FieldRef::Types::String
                        : FieldRef::Types::Array;
                    if (!path.empty() && path.back() > 0)
                        return;
                    if (!vector_parameter_number)
                    {
                        if (last_function_name == getFunctionName(FunctionNames::CAST)
                            && static_cast<Int32>(type) != FieldRef::Types::String
                            && static_cast<Int32>(type) != FieldRef::Types::Array)
                        {
                            can_cache = false;
                            LOG_DEBUG(logger, "3, last_function_name = {} vector_parameter_number = {} type = {}",
                                last_function_name, vector_parameter_number, static_cast<Int32>(type));
                            return;
                        }
                        if (last_function_name == getFunctionName(FunctionNames::REINTERPRET))
                        {
                            pos.field_type = FieldRef::Types::String;
                            if (static_cast<Int32>(type) != FieldRef::Types::String)
                            {
                                can_cache = false;
                                LOG_DEBUG(logger, "4, last_function_name = {} vector_parameter_number = {} type = {}",
                                    last_function_name, vector_parameter_number, static_cast<Int32>(type));
                                return;
                            }
                            /// Extract reinterpret_target_type from reinterpret's second argument
                            /// (the type string, e.g. 'Array(Float32)') for raw_bytes_x literals.
                            /// Without this, candidateMatchesAstLiteral cannot convert the String
                            /// parameter to the Array type needed to match the plan constant,
                            /// causing CollectQueryPlanConstants to return empty bindings and
                            /// preventing the plan from being cached.
                            {
                                // LOG_ERROR(logger, "normalizedAST(isVectorArgTransform): extracting reinterpret_target_type, parent_size={}, parent_list.size()={}", parent_size, parent_list.size());
                                size_t reinterpret_args_idx = parent_size >= 2 ? parent_size - 2 : 0;
                                // LOG_ERROR(logger, "normalizedAST(isVectorArgTransform): reinterpret_args_idx={}", reinterpret_args_idx);
                                if (reinterpret_args_idx < parent_list.size())
                                {
                                    auto reinterpret_args = parent_list[reinterpret_args_idx];
                                    // LOG_ERROR(logger, "normalizedAST(isVectorArgTransform): reinterpret_args id={}, children.size()={}", reinterpret_args->getID(), reinterpret_args->children.size());
                                    if (reinterpret_args->children.size() >= 2)
                                    {
                                        // LOG_ERROR(logger, "normalizedAST(isVectorArgTransform): child[0] id={}, child[1] id={}", reinterpret_args->children[0]->getID(), reinterpret_args->children[1]->getID());
                                        if (const auto * type_lit = reinterpret_args->children[1]->as<ASTLiteral>())
                                        {
                                            if (type_lit->value.getType() == Field::Types::String)
                                            {
                                                const auto & type_str = type_lit->value.safeGet<String>();
                                                try
                                                {
                                                    reinterpret_target_type = DataTypeFactory::instance().get(type_str);
                                                    // LOG_ERROR(logger, "normalizedAST(isVectorArgTransform): parsed target_type={}", reinterpret_target_type ? reinterpret_target_type->getName() : "null");
                                                }
                                                catch (...)
                                                {
                                                    LOG_DEBUG(logger, "normalizedAST(isVectorArgTransform): failed to parse type '{}': {}", type_str, getCurrentExceptionMessage(false));
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    else
                        return;
                }
                else
                {
                    can_cache = false;
                    LOG_DEBUG(logger, "5, last_function_name = {} vector_parameter_number = {} type = {}",
                            last_function_name, vector_parameter_number, static_cast<Int32>(type));
                    return;
                }
            }
            else if (is_reinterpret_unhex || is_reinterpret_raw_bytes)
            {
                /// reinterpret(unhex('<hex>'), 'Array(Float32)') and
                /// reinterpret(x'<hex>', 'Array(Float32)') take the same treatment as the
                /// CAST above: the literal is a string and stays one, so the restored
                /// parameter is the original text. The QueryPlan side turns it into the
                /// array with the real target type of the vector column (apply_bindings_to_dag
                /// / apply_bindings_to_vector_info), which is where the type is known.
                /// Forcing Array here only sent the restore down the array-parsing path,
                /// which re-decoded the hex and then failed to build the array anyway.
                pos.field_type = static_cast<Int32>(type) == FieldRef::Types::String
                    ? FieldRef::Types::String
                    : FieldRef::Types::Array;
                {
                    size_t reinterpret_args_idx = is_reinterpret_unhex ? (parent_size - 3) : (parent_size - 2);
                    if (reinterpret_args_idx < parent_list.size())
                    {
                        auto reinterpret_args = parent_list[reinterpret_args_idx];
                        if (reinterpret_args->children.size() >= 2)
                        {
                            if (const auto * type_lit = reinterpret_args->children[1]->as<ASTLiteral>())
                            {
                                if (type_lit->value.getType() == Field::Types::String)
                                {
                                    const auto & type_str = type_lit->value.safeGet<String>();
                                    try
                                    {
                                        reinterpret_target_type = DataTypeFactory::instance().get(type_str);
                                    }
                                    catch (...)
                                    {
                                        LOG_DEBUG(logger, "normalizedAST: failed to parse reinterpret target type: {}", type_str);
                                    }
                                }
                            }
                        }
                    }
                }
                if (!path.empty() && path.back() > 0)
                    return;
                if (vector_parameter_number)
                    return;
            }
            else if (is_reinterpret_child_literal)
            {
                if (static_cast<Int32>(type) != FieldRef::Types::String)
                {
                    can_cache = false;
                    LOG_DEBUG(logger, "reinterpret child function literal has invalid type, last_function_name = {} type = {}", last_function_name, type);
                    return;
                }
            }
            else if (!only_vector)
            {
                if (literal_number == 1 && (last_function_name == "and" || last_function_name == "or"))
                {
                    LOG_DEBUG(logger, "found {} constant ", last_function_name);
                    can_cache = false;
                    return;
                }
                if (literal_number >= 2 && (last_function_name == "equals" || last_function_name == "notEquals" ||
                    last_function_name == "less" || last_function_name == "greater" ||
                    last_function_name == "lessOrEquals" || last_function_name == "greaterOrEquals" ||
                    last_function_name == "like" || last_function_name == "notLike" ||
                    last_function_name == "in" || last_function_name == "notIn"))
                {
                    LOG_DEBUG(logger, "last_function_name={} found constant op constant", last_function_name);
                    can_cache = false;
                    return;
                }
                if (!ident_name_list.empty())
                {
                    ast_path_name += "Identifier-" + ident_name_list[0];
                    pos.identifier_name = ident_name_list[0];
                }
                else
                {
                    ast_path_name += "parameter-" + toString(path[path.size() - 1]);
                    pos.identifier_name = " ";
                }
            }
            if (!ident_name_list.empty()  && !vector_parameter_number && 
                    (isVectorDistanceFunctionName(last_function_name)
                        || last_function_name == getFunctionName(FunctionNames::HASTOKEN)
                        || is_vector_argument_transform ||
                        is_reinterpret_child_literal || is_reinterpret_unhex || is_reinterpret_raw_bytes
                    )
                )
            {
                vector_parameter_number++;
                ast_path_name += "Identifier-" + ident_name_list[0];
                pos.identifier_name = ident_name_list[0];
            }
            if (!pos.identifier_name.empty())
            {
                /// Pass 1 records the position without the literal's text and without the step type.
                /// Rendering a 768-element array to a string is the expensive part of
                /// `ast_path_name`, and the step type is read out of that same string at
                /// `Offset::StepType` - i.e. once the text is there. Both belong to the physical-plan
                /// matcher, which `collectPlanMatchInfo` feeds on the plan-level miss path; the tree
                /// level binds slots by AST pointer and needs neither.
                ast_path_name += "_Literal-" + dataTypePtrToString(target_type) + "-";
                pos.step_type = -1;
                pos.path = path;
                pos.target_type = reinterpret_target_type ? reinterpret_target_type : target_type;
                pos.target_type_name = pos.target_type ? dataTypePtrToString(pos.target_type) : std::move(cast_type_name);
                pos.function_list = function_list;
                pos.ast_path_name = ast_path_name;
                /// `" "` records "no identifier" and is normalized to an empty name below.
                pos.identifier_name = pos.identifier_name == " " ? String{} : getFieldName(pos.identifier_name);
                /// Anchors into the AST that the analyzer will build its tree from. `literal` is the
                /// node whose `ConstantNode` a slot binds to; `enclosing` is the fallback when
                /// analysis folds the literal into its parent expression.
                pos.literal = literal_node;
                pos.enclosing = enclosing_node;
                pos.parameter_index = static_cast<UInt32>(positions.size());
                if (static_cast<Int32>(type) == FieldRef::Types::String)
                {
                    pos.kind = LiteralKind::StringCast;
                    /// Which decoder produced the bytes decides how the text is read back.
                    if (is_reinterpret_raw_bytes)
                        pos.string_form = ArrayStringForm::Binary;
                    else if (is_reinterpret_unhex || is_reinterpret_child_literal)
                        pos.string_form = ArrayStringForm::Hex;
                    else
                        pos.string_form = ArrayStringForm::Text;
                }
                else
                    pos.kind = LiteralKind::BareLiteral;
                positions.push_back(pos);

                query_result.parsed_params.push_back(literal_node->value);
                /// Write the placeholder on the AST that gets serialized, and remember the original
                /// so it can be restored before the caller hands this AST to the analyzer.
                saved_literals.push_back(SavedLiteral{literal_node, std::move(literal_node->value)});
                literal_node->value = makePlaceholder(
                    static_cast<UInt32>(positions.size() - 1), positions.back().target_type_name);
            }
            return;
        }
        if (const auto * func = ast->as<ASTFunction>())
        {
            // Preserve a stable traversal order for function nodes:
            // parameters first, then regular arguments, then any remaining children.
            // The same order must be used everywhere that maps parameter index ->
            // AST literal position -> QueryPlan binding.
            String function_name = Poco::toLower(func->name);

            /// Descend through every function, whatever `only_vector` says: that switch decides
            /// only which literals are worth collecting (below), not which parts of the query the
            /// walk visits. Restricting the walk as well used to hide a vector nested in another
            /// call, e.g. `round(L2Distance(vec, [..]), 4)`.
            {
                if (isVectorDistanceFunctionName(function_name))
                    vector_parameter_number = 0;
                function_list.push_back(function_name);
                if (!isVectorDistanceFunctionName(function_name))
                {
                    for (size_t i = 0; i < ast->children.size(); ++i)
                    {
                        auto & child = ast->children[i];
                        if (child == func->parameters)
                        {
                            path.push_back(static_cast<UInt32>(i));
                            collect(child, parent_list, depth + 1, path, function_list, ast_path_name + "_" + get_node_name(child));
                            path.pop_back();
                        }
                    }
                }
                for (size_t i = 0; i < ast->children.size(); ++i)
                {
                    auto & child = ast->children[i];
                    if (child == func->arguments)
                    {
                        path.push_back(static_cast<UInt32>(i));
                        collect(child, parent_list, depth + 1, path, function_list, ast_path_name + "_" + get_node_name(child));
                        path.pop_back();
                    }
                }
                for (size_t i = 0; i < ast->children.size(); ++i)
                {
                    auto & child = ast->children[i];
                    if (child == func->parameters || child == func->arguments)
                        continue;
                    if (should_skip_limit_child(ast, child))
                        continue;
                    path.push_back(static_cast<UInt32>(i));
                    collect(child, parent_list, depth + 1, path, function_list, ast_path_name + "_" + get_node_name(child));
                    path.pop_back();
                }
                function_list.pop_back();
                parent_list.pop_back();
                return;
            }
        }

        for (size_t i = 0; i < ast->children.size(); ++i)
        {
            auto & child = ast->children[i];
            if (should_skip_limit_child(ast, child))
                continue;
            path.push_back(static_cast<UInt32>(i));
            collect(child, parent_list, depth + 1, path, function_list, ast_path_name + "_" + get_node_name(child));
            path.pop_back();
        }
        parent_list.pop_back();
    };

    NodePath root_path;
    std::vector<ASTPtr> parent_list;
    std::vector<String> function_list;

    /// The literals are replaced on the ORIGINAL AST rather than on a clone: a 768-dimensional
    /// reference vector is a 12 KB `Array` of `Float64` `Field`s, and `ASTLiteral::clone()` copies
    /// that value, so cloning dominated the cost of building the key. The values are restored below,
    /// and by the guard on any early exit or exception, so the AST the caller passes to the analyzer
    /// is byte-identical to the one that came in.
    struct RestoreGuard
    {
        std::vector<SavedLiteral> & saved;
        ~RestoreGuard()
        {
            for (auto & item : saved)
                item.literal->value = std::move(item.value);
        }
    } guard{saved_literals};

    /// `collect` rewrites literal values in place, so it needs a mutable handle on the same AST.
    ASTPtr mutable_ast = query_ast;
    collect(mutable_ast, parent_list, 0, root_path, function_list, "");
    if (!can_cache || positions.empty())
    {
        query_result.parsed_params.clear();
        positions.clear();
        return query_result;
    }

    /// `formatWithSecretsOneLine` is the canonical serialization: it does not mask secret parts (so
    /// two queries differing only in a masked password get different keys) and does not truncate.
    /// It runs while the placeholders are in place, which is what keeps a large array out of the key.
    query_result.normalized_sql = mutable_ast->formatWithSecretsOneLine();

    /// Restore the literal values now that the key text is built. The guard is left with an empty
    /// list to walk on the normal path, and still rolls back if the hashing or allocation below
    /// throws.
    for (auto & item : saved_literals)
        item.literal->value = std::move(item.value);
    saved_literals.clear();

    SipHash hash;
    hash.update(query_result.normalized_sql);
    query_result.hash = hash.get64();
    query_result.ast_literal_position_list = std::move(positions);
    return query_result;
}



/// Complete the literal positions with the data only the physical-plan matcher needs.
///
/// Pass 1 deliberately leaves out two things that cost real time on a large reference vector: the
/// rendered literal text inside `ast_path_name` and the `DataTypeFactory` lookup that turns a
/// `cast` type name into a `DataTypePtr`. Both are only consulted by `CollectQueryPlanConstants`,
/// which runs when the plan level is enabled and the normalized key missed.
void VectorQueryParameters::collectPlanMatchInfo(const ASTPtr &, NormalizedQueryResult & result, bool only_vector)
{
    if (result.plan_metadata_ready)
        return;
    result.plan_metadata_ready = true;

    std::unordered_set<String> unique_path_names;

    for (auto & position : result.ast_literal_position_list)
    {
        const auto * literal = position.literal ? position.literal->as<ASTLiteral>() : nullptr;
        if (!literal)
            continue;

        if (!position.target_type && !position.target_type_name.empty())
        {
            try
            {
                position.target_type = DataTypeFactory::instance().get(position.target_type_name);
            }
            catch (...)
            {
                LOG_DEBUG(logger, "Failed to resolve target type '{}' for plan matching", position.target_type_name);
            }
        }

        /// A reference vector is described by a digest rather than its text: rendering 768 floats
        /// into the path name is exactly the cost pass 1 avoids, and the plan side never compares
        /// that text anyway (it matches the vector by scope and position). The digest stays unique
        /// per literal because it covers the element count and the value bytes.
        if (only_vector && static_cast<Field::Types::Which>(position.field_type) == Field::Types::Array)
        {
            const auto & array = literal->value.safeGet<Array>();
            SipHash digest;
            digest.update(array.size());
            for (const auto & element : array)
                digest.update(applyVisitor(FieldVisitorToString(), element));
            position.ast_path_name += "array#" + toString(digest.get64());
        }
        else
            position.ast_path_name += applyVisitor(FieldVisitorToString(), literal->value);

        /// The step type is read out of the completed path name at a fixed offset, so it is only
        /// meaningful now that the literal text is appended. `E` is an expression step, `F` a filter,
        /// `T` a text-search step (a `JOIN ... ON` predicate, which the plan matcher cannot rebind).
        position.step_type = -1;
        if (position.ast_path_name.length() > static_cast<size_t>(Offset::StepType))
        {
            const char step_char = position.ast_path_name[static_cast<size_t>(Offset::StepType)];
            const bool vector_context = !position.function_list.empty()
                && isVectorDistanceFunctionName(position.function_list.back());
            if (step_char == 'E')
                position.step_type = vector_context ? 4 : 1;
            else if (step_char == 'F')
                position.step_type = 2;
            else if (step_char == 'T')
                position.step_type = 3;
        }

        /// A `JOIN ... ON` literal has no single plan node to bind to, and two literals that are
        /// indistinguishable by path, type and value cannot be mapped back to separate constants.
        /// Either way only the plan level is unusable: clearing the names disables it while leaving
        /// the query-tree level (which binds by AST pointer) untouched.
        if (position.step_type == 3 || !unique_path_names.insert(position.ast_path_name).second)
        {
            LOG_DEBUG(logger, "ast_path_name={} cannot identify a plan constant", position.ast_path_name);
            for (auto & other : result.ast_literal_position_list)
                other.ast_path_name.clear();
            return;
        }
    }
}

/// One pass over the tree collects every constant, the original-AST anchors, and the constants that
/// sit in a vector distance function's reference argument. Kept to a single traversal because the
/// template tree is walked on every cache write.
namespace
{

struct TreeConstantScan
{
    /// `ConstantNode`s reachable by their original AST, in traversal order.
    std::vector<ConstantNode *> constants;
    /// Constants found inside a vector distance function's argument list, in order.
    std::vector<ConstantNode *> vector_argument_constants;
};

void scanTreeConstants(const QueryTreeNodePtr & node, TreeConstantScan & scan, bool inside_vector_argument)
{
    if (!node)
        return;

    if (auto * constant = node->as<ConstantNode>())
    {
        scan.constants.push_back(constant);
        if (inside_vector_argument)
            scan.vector_argument_constants.push_back(constant);
    }

    /// The reference-vector context covers the whole argument subtree, not just the direct
    /// children: the arguments themselves live under an expression-list node, and analysis may have
    /// folded or wrapped the reference value, so the constant can sit several levels down.
    bool child_inside_vector_argument = inside_vector_argument;
    if (const auto * function = node->as<FunctionNode>())
    {
        const std::string_view function_name = function->getFunctionName();
        child_inside_vector_argument = child_inside_vector_argument
            || isVectorDistanceFunctionName(String(function_name));
    }

    for (const auto & child : node->getChildren())
        scanTreeConstants(child, scan, child_inside_vector_argument);
}

/// Bind a Field to `slot.target_type`, preferring the already materialized array form so a reference
/// vector is decoded from its text at most once per query rather than once per restoration path.
/// Returns false when the value cannot be represented as the slot type (the shape drifted).
bool tryMakeConstantValue(
    const VectorQueryPlanCache::ConstantSlot & slot,
    const Field & value,
    std::vector<Field> * converted_values,
    size_t value_index,
    ConstantNodePtr & out_node)
{
    const DataTypePtr & slot_type = slot.target_type;
    if (!slot_type)
        return false;

    /// An array slot fed by a string position: use the shared converted value when it is available.
    if (converted_values && value_index < converted_values->size()
        && !(*converted_values)[value_index].isNull()
        && static_cast<Field::Types::Which>((*converted_values)[value_index].getType()) == Field::Types::Array)
    {
        /// `ConstantValue` only stores what it is given, so this skips the `convertFieldToType` pass
        /// that `ConstantNode(Field, DataTypePtr)` would run over every element of a 768-dimension
        /// vector a second time, after `buildConvertedParams` already produced the target type.
        out_node = std::make_shared<ConstantNode>(
            ConstantValue((*converted_values)[value_index], slot_type));
        converted_values->at(value_index) = Field();
        return true;
    }

    /// A bare array literal (the rewrite is off) already holds an `Array` Field; only the element
    /// width has to be narrowed, which `createColumnConst` does while inserting. `ConstantValue`
    /// therefore skips the `convertFieldToType` rebuild of the whole array that
    /// `ConstantNode(Field, DataTypePtr)` would run over every element.
    if (value.getType() == Field::Types::Array && typeid_cast<const DataTypeArray *>(slot_type.get()))
    {
        try
        {
            out_node = std::make_shared<ConstantNode>(ConstantValue(value, slot_type));
            return true;
        }
        catch (...)
        {
            /// Fall through to the converting constructor: it reports the mismatch uniformly.
        }
    }

    try
    {
        out_node = std::make_shared<ConstantNode>(value, slot_type);
    }
    catch (...)
    {
        /// Type drift (an integer that outgrew the slot type, an array of a different element type)
        /// means the cached tree's resolved function overload no longer fits.
        LOG_DEBUG(logger, "Cannot bind a constant to the cached type {}: {}", slot_type->getName(), getCurrentExceptionMessage(false));
        return false;
    }
    return true;
}

}

bool VectorQueryParameters::collectConstantSlots(
    const QueryTreeNodePtr & tree,
    const std::vector<VectorQueryPlanCache::ASTLiteralPosition> & positions,
    std::vector<ConstantSlot> & out_slots)
{
    out_slots.clear();
    if (!tree || positions.empty())
        return false;

    TreeConstantScan scan;
    scanTreeConstants(tree, scan, false);
    if (scan.constants.empty())
        return false;

    /// Anchor -> constant nodes. `QueryAnalysisPass` keeps the `original_ast` of the expression it
    /// folded, so a literal that survived as its own node is found by `literal`, one that was
    /// folded into its enclosing `cast` is found by `enclosing`, and a constant whose anchor was
    /// dropped entirely is still found when its value is unique.
    ///
    /// One literal can survive as several `ConstantNode`s: resolving an alias used in `ORDER BY`
    /// clones the projected expression, so both copies keep the same `original_ast`. All of them
    /// must be rebound together, otherwise the sort key keeps the old reference vector while the
    /// projection shows the new one.
    std::unordered_map<const IAST *, std::vector<ConstantNode *>> by_original_ast;
    by_original_ast.reserve(scan.constants.size());
    for (auto * constant : scan.constants)
    {
        if (constant->hasOriginalAST())
            by_original_ast[constant->getOriginalAST().get()].push_back(constant);
    }

    size_t vector_argument_slot = 0;
    std::vector<ConstantNode *> used(scan.constants.size(), nullptr);
    auto mark_used = [&](ConstantNode * node) -> bool
    {
        for (auto & slot_node : used)
        {
            if (slot_node == node)
                return false;
            if (!slot_node)
            {
                slot_node = node;
                return true;
            }
        }
        return false;
    };

    for (size_t index = 0; index < positions.size(); ++index)
    {
        const auto & position = positions[index];
        const bool position_is_vector_argument = std::any_of(
            position.function_list.begin(), position.function_list.end(),
            [](const String & name) { return isVectorDistanceFunctionName(name); });
        std::vector<ConstantNode *> matched_nodes;

        if (position.literal)
        {
            auto it = by_original_ast.find(position.literal);
            if (it != by_original_ast.end())
                matched_nodes = it->second;
        }
        if (matched_nodes.empty() && position.enclosing)
        {
            auto it = by_original_ast.find(position.enclosing);
            if (it != by_original_ast.end())
                matched_nodes = it->second;
        }
        /// The reference-vector positions are the arguments of a distance function, so fall back to
        /// the vector-argument constants in traversal order. Counted separately from `index`: when
        /// scalars are parameterized too, the two orders do not line up.
        if (matched_nodes.empty() && position_is_vector_argument && vector_argument_slot < scan.vector_argument_constants.size())
            matched_nodes.push_back(scan.vector_argument_constants[vector_argument_slot++]);
        /// Last resort: a folded constant that kept neither anchor is identified by its value.
        if (matched_nodes.empty() && position.literal)
        {
            if (const auto * ast_literal = position.literal->as<ASTLiteral>())
            {
                for (auto * candidate : scan.constants)
                {
                    if (fieldsEquivalent(candidate->getValue(), ast_literal->value))
                    {
                        matched_nodes.push_back(candidate);
                        break;
                    }
                }
            }
        }

        /// A cloned expression - an alias used in `ORDER BY` is resolved by copying the projection -
        /// carries a cloned literal AST, so its `ConstantNode` keeps the folded value but not the
        /// anchor. Match those copies by the folded value and resolved type of the nodes already
        /// anchored. A node claimed by another position is rejected by `mark_used`, so ambiguity
        /// only disables tree caching instead of rebinding the wrong value.
        if (!matched_nodes.empty())
        {
            const Field folded_value = matched_nodes.front()->getValue();
            const DataTypePtr folded_type = matched_nodes.front()->getResultType();
            for (auto * candidate : scan.vector_argument_constants)
            {
                if (std::find(matched_nodes.begin(), matched_nodes.end(), candidate) != matched_nodes.end())
                    continue;
                const DataTypePtr candidate_type = candidate->getResultType();
                if (candidate_type && folded_type && !candidate_type->equals(*folded_type))
                    continue;
                if (fieldsEquivalent(candidate->getValue(), folded_value))
                    matched_nodes.push_back(candidate);
            }
        }

        if (matched_nodes.empty())
        {
            /// Without a one-to-one map, a hit could rebind a value into the wrong slot. The query
            /// is simply not tree-cacheable and falls back to full analysis.
            LOG_DEBUG(logger, "Literal position {} cannot be mapped to a surviving ConstantNode", index);
            out_slots.clear();
            return false;
        }

        for (auto * node : matched_nodes)
        {
            if (!mark_used(node))
            {
                LOG_DEBUG(logger, "Literal position {} maps to an already used ConstantNode", index);
                out_slots.clear();
                return false;
            }

            ConstantSlot slot;
            slot.node = node;
            slot.parameter_index = position.parameter_index == std::numeric_limits<UInt32>::max()
                ? static_cast<UInt32>(index)
                : position.parameter_index;
            slot.kind = position.kind;
            slot.field_type = position.field_type;
            slot.string_form = position.string_form;
            /// The slot type is what the tree actually resolved, which is stronger than the type the SQL
            /// asked for: `cast('[..]', 'Array(Float32)')` on a Float64 column is widened by analysis.
            slot.target_type = node->getResultType();
            out_slots.push_back(slot);
        }
    }

    return !out_slots.empty();
}


namespace
{

/// Child-index path to a node inside the cached template.
const IQueryTreeNode * navigateTreeNode(const QueryTreeNodePtr & root, const std::vector<UInt32> & path)
{
    const IQueryTreeNode * node = root.get();
    for (UInt32 index : path)
    {
        if (!node || index >= node->getChildren().size())
            return nullptr;
        const auto & child = node->getChildren()[index];
        if (!child)
            return nullptr;
        node = child.get();
    }
    return node;
}

struct TreeMetadataScan
{
    const std::vector<VectorQueryPlanCache::ConstantSlot> * slots = nullptr;
    std::vector<std::vector<UInt32>> table_paths;
    std::vector<const IQueryTreeNode *> table_nodes;
    std::vector<std::pair<std::vector<UInt32>, const IQueryTreeNode *>> pending_column_references;
};

void scanTreeRestoreMetadata(
    const QueryTreeNodePtr & node,
    std::vector<UInt32> & path,
    TreeMetadataScan & scan,
    std::vector<VectorQueryPlanCache::ConstantSlot> & slots)
{
    if (!node)
        return;

    for (size_t slot_index = 0; slot_index < slots.size(); ++slot_index)
    {
        if (slots[slot_index].node == node.get())
        {
            slots[slot_index].path = path;
            break;
        }
    }

    if (auto * table_node = node->as<TableNode>())
    {
        scan.table_paths.push_back(path);
        scan.table_nodes.push_back(node.get());
        table_node->detachStorage();
    }
    else if (const auto * column_node = node->as<ColumnNode>())
    {
        auto source = column_node->getColumnSourceOrNull();
        if (source && typeid_cast<const TableNode *>(source.get()))
            scan.pending_column_references.emplace_back(path, source.get());
    }

    const auto & children = node->getChildren();
    for (size_t index = 0; index < children.size(); ++index)
    {
        if (!children[index])
            continue;
        path.push_back(static_cast<UInt32>(index));
        scanTreeRestoreMetadata(children[index], path, scan, slots);
        path.pop_back();
    }
}

}

void VectorQueryParameters::collectTreeRestoreMetadata(
    const QueryTreeNodePtr & tree,
    std::vector<ConstantSlot> & slots,
    std::vector<std::vector<UInt32>> & table_paths,
    std::vector<VectorQueryPlanCache::TreeColumnReference> & column_references)
{
    table_paths.clear();
    column_references.clear();
    if (!tree)
        return;

    TreeMetadataScan scan;
    std::vector<UInt32> path;
    scanTreeRestoreMetadata(tree, path, scan, slots);

    table_paths = std::move(scan.table_paths);

    /// `table_nodes` is in traversal order, the same order as `table_paths`.
    for (const auto & [column_path, source] : scan.pending_column_references)
    {
        for (size_t table_index = 0; table_index < scan.table_nodes.size(); ++table_index)
        {
            if (scan.table_nodes[table_index] == source)
            {
                column_references.push_back({column_path, static_cast<UInt32>(table_index)});
                break;
            }
        }
    }
}

VectorQueryParameters::TreeRestoreStatus VectorQueryParameters::restoreTree(
    const QueryTreeNodePtr & tree,
    const std::vector<ConstantSlot> & slots,
    const std::vector<std::vector<UInt32>> & table_paths,
    const std::vector<VectorQueryPlanCache::TreeColumnReference> & column_references,
    const std::vector<Field> & values,
    std::vector<Field> * converted_values,
    const ContextPtr & context,
    QueryTreeNodePtr & restored_tree)
{
    restored_tree = nullptr;
    if (!tree || slots.empty())
        return TreeRestoreStatus::BindFailed;

    std::vector<IQueryTreeNode::PathReplacement> replacements;
    replacements.reserve(slots.size() + table_paths.size() + column_references.size());

    /// Materialize one replacement per parameter index. The analyzed tree keeps one constant per
    /// position - resolving the projection alias for `ORDER BY` copies it - so a reference vector
    /// appears in several slots; building its 768-element column once instead of per slot is the
    /// difference between a ~25us and a ~50us constant phase.
    std::unordered_map<UInt32, ConstantNodePtr> replacements_by_parameter;
    replacements_by_parameter.reserve(slots.size());
    for (const auto & slot : slots)
    {
        if (!slot.node || slot.path.empty() || slot.parameter_index >= values.size())
            return TreeRestoreStatus::BindFailed;

        auto replacement_it = replacements_by_parameter.find(slot.parameter_index);
        if (replacement_it == replacements_by_parameter.end())
        {
            ConstantNodePtr replacement;
            if (!tryMakeConstantValue(slot, values[slot.parameter_index], converted_values, slot.parameter_index, replacement))
                return TreeRestoreStatus::BindFailed;
            replacement_it = replacements_by_parameter.emplace(slot.parameter_index, std::move(replacement)).first;
        }
        replacements.push_back({slot.path, replacement_it->second, false});
    }

    /// Resolve each table once, then reuse the storage for every recorded node of that table.
    using StorageCache = std::unordered_map<StorageID, StoragePtr, StorageID::DatabaseAndTableNameAndUUIDHash, StorageID::DatabaseAndTableNameAndUUIDEqual>;
    StorageCache storages;
    std::vector<QueryTreeNodePtr> refreshed_tables;
    refreshed_tables.reserve(table_paths.size());

    for (const auto & table_path : table_paths)
    {
        const IQueryTreeNode * raw_node = navigateTreeNode(tree, table_path);
        const auto * table_node = raw_node ? raw_node->as<TableNode>() : nullptr;
        if (!table_node)
            return TreeRestoreStatus::StorageRefreshFailed;

        try
        {
            const StorageID & storage_id = table_node->getStorageID();
            auto [it, inserted] = storages.try_emplace(storage_id);
            if (inserted)
            {
                it->second = DatabaseCatalog::instance().tryGetTable(storage_id, context);
                if (!it->second)
                    return TreeRestoreStatus::StorageRefreshFailed;
            }

            QueryTreeNodePtr table_clone = table_node->clone();
            table_clone->as<TableNode>()->updateStorage(it->second, context);
            replacements.push_back({table_path, table_clone, false});
            refreshed_tables.push_back(std::move(table_clone));
        }
        catch (...)
        {
            return TreeRestoreStatus::StorageRefreshFailed;
        }
    }

    for (const auto & reference : column_references)
    {
        if (reference.table_index >= refreshed_tables.size())
            return TreeRestoreStatus::StorageRefreshFailed;
        replacements.push_back({reference.path, refreshed_tables[reference.table_index], true});
    }

    restored_tree = IQueryTreeNode::cloneWithPathChanges(tree, std::move(replacements));
    return restored_tree ? TreeRestoreStatus::Ok : TreeRestoreStatus::BindFailed;
}

std::optional<std::vector<Field>> VectorQueryParameters::buildConvertedParams(
    const std::vector<Field> & parsed_params,
    const std::vector<VectorQueryPlanCache::ASTLiteralPosition> & positions)
{
    std::optional<std::vector<Field>> converted;

    for (size_t index = 0; index < positions.size() && index < parsed_params.size(); ++index)
    {
        const auto & position = positions[index];
        if (position.kind != LiteralKind::StringCast || !position.target_type)
            continue;
        /// Only string positions whose target is an array need a conversion; a plain string constant
        /// is already in its final form.
        if (!typeid_cast<const DataTypeArray *>(position.target_type.get()))
            continue;

        const String & raw = parsed_params[index].safeGet<String>();
        Field array_value;
        bool converted_ok = false;

        if (position.string_form == ArrayStringForm::Hex)
            converted_ok = hexStringToArrayField(raw, position.target_type, array_value);
        else if (position.string_form == ArrayStringForm::Binary)
            converted_ok = binaryToArrayField(raw, position.target_type, array_value);
        else
            converted_ok = stringToNumericArrayField(raw, position.target_type, array_value);

        if (!converted_ok)
        {
            LOG_DEBUG(logger, "Failed to convert a string parameter to {} for the query plan cache", position.target_type->getName());
            continue;
        }

        if (!converted)
        {
            converted.emplace(parsed_params);
        }
        converted->at(index) = std::move(array_value);
    }

    return converted;
}






/// Scan a built QueryPlan and match every mutable constant slot back to the ordered AST
/// literal metadata collected earlier for the same query.
///
/// The algorithm:
///   1. Walk the plan tree, collecting PlanConstantCandidate from each ExpressionStep,
///      FilterStep, PREWHERE of a ReadFromMergeTree, and vector-search read (via
///      findActionsDAGAndCollectConstants).
///   2. Walk each ActionsDAG object only once, even when several plan steps expose it, so the
///      same slot is not collected twice and no post-pass deduplication is needed.
///   3. Iterate the plan slots once and match every slot against all AST literals using
///      candidateMatchesAstLiteral() (scope, identifier, function chain, value). A slot must match
///      exactly one literal. One literal may match several slots when an optimization copied the
///      same condition into more than one DAG (e.g. PREWHERE and the ExpressionStep consuming it);
///      all those slots get the same parameter index.
///   4. If any slot has zero matches or matches several literals, or any AST literal has no slot,
///      the entire result is invalidated (returns empty bindings) to prevent incorrect plan reuse.
///   5. Bindings carry the AST literal index, so their order is irrelevant to the restore path.
///
/// Returns an empty vector on any mismatch (logged at DEBUG level).
std::vector<VectorQueryPlanCache::PlanConstantBinding> VectorQueryParameters::CollectQueryPlanConstants(
    QueryPlan & query_plan,
    const NormalizedQueryResult & parameters, bool only_vector)
{
    std::vector<VectorQueryPlanCache::PlanConstantBinding> bindings;
    QueryPlan::Node * root = query_plan.getRootNode();
    if (!root)
        return bindings;
    if (parameters.ast_literal_position_list.empty())
        return bindings;

    std::vector<std::pair<QueryPlan::Node *, NodePath>> stack;
    stack.emplace_back(root, NodePath{});
    std::unordered_set<QueryPlan::Node *> visited;
    visited.reserve(64);
    std::vector<PlanConstantCandidate> candidates;
    candidates.reserve(parameters.ast_literal_position_list.size());
    /// A DAG can be exposed by more than one plan step (for example a shared `PrewhereInfo`).
    /// Walk it once: every step sees the same object, so replacing its constants once suffices.
    std::unordered_set<const ActionsDAG *> collected_dags;
    auto collect_dag = [&](ActionsDAG & dag, const NodePath & path, const String & scope, Int32 step_type)
    {
        if (!collected_dags.insert(&dag).second)
            return;
        findActionsDAGAndCollectConstants(dag, path, scope, step_type, candidates, only_vector);
    };
    while (!stack.empty())
    {
        auto [node, path] = stack.back();
        stack.pop_back();
        if (!node || !visited.insert(node).second)
            continue;

        if (auto * expression_step = typeid_cast<ExpressionStep *>(node->step.get()))
            collect_dag(expression_step->getExpression(), path, "ExpressionStep", 1);

        if (auto * filter_step = typeid_cast<FilterStep *>(node->step.get()))
            collect_dag(filter_step->getExpression(), path, "FilterStep", 2);

        /// HAVING is not a separate `FilterStep`: it lives in the `TotalsHavingStep`'s actions DAG.
        /// Its literals carry the Filter AST step type, so they are collected under the same scope.
        if (auto * totals_having_step = typeid_cast<TotalsHavingStep *>(node->step.get()))
        {
            if (auto * actions = totals_having_step->getActions())
                collect_dag(*actions, path, "FilterStep", 2);
        }

        /// Optimizations may move query constants out of the expression/filter steps: a WHERE
        /// constant is pushed into the read step's PREWHERE, and the vector-search rewrite consumes
        /// the reference-vector literal into `VectorSearchParameters`. Both must be bindable when the
        /// plan is cached after optimization.
        if (auto * read_from_merge_tree = typeid_cast<ReadFromMergeTree *>(node->step.get()))
        {
            if (auto prewhere_info = read_from_merge_tree->getPrewhereInfo())
                collect_dag(prewhere_info->prewhere_actions, path, "Prewhere", 2);

            /// Only the `_distance` rewrite consumes the reference-vector literal. In rescoring
            /// mode the literal stays in the expression step and is bound there.
            if (auto vector_search_parameters = read_from_merge_tree->getVectorSearchParameters();
                vector_search_parameters && read_from_merge_tree->isVectorColumnReplaced())
            {
                Array reference_vector_values;
                reference_vector_values.reserve(vector_search_parameters->reference_vector.size());
                for (const auto value : vector_search_parameters->reference_vector)
                    reference_vector_values.push_back(Field(value));

                PlanConstantCandidate candidate;
                candidate.binding.plan_node_path = path;
                candidate.binding.parameter_index = 0;
                candidate.binding.dag_scope = "VectorSearch";
                candidate.binding.dag_node_index = 0;
                candidate.binding.value_text = applyVisitor(FieldVisitorToString(), Field(reference_vector_values));
                candidate.binding.field_type = static_cast<Int32>(Field::Types::Array);
                candidate.binding.target_type
                    = make_intrusive<DataTypeArray>(make_intrusive<DataTypeFloat64>());
                candidate.value = Field(reference_vector_values);
                candidate.step_type = 4;
                candidate.function_names = {Poco::toLower(vector_search_parameters->distance_function)};
                candidate.identifier_names = getFieldName(vector_search_parameters->column);
                candidates.push_back(std::move(candidate));
            }
        }

        for (size_t i = 0; i < node->children.size(); ++i)
        {
            NodePath child_path = path;
            child_path.push_back(static_cast<UInt32>(i));
            stack.emplace_back(node->children[i], std::move(child_path));
        }
    }

    /// Each plan slot must match exactly one AST literal. Iterate the slots once: a slot with no
    /// matching literal cannot be restored on a cache hit, and a slot matching several literals is
    /// ambiguous because we cannot tell which runtime value belongs to it.
    std::vector<uint8_t> literal_matched(parameters.ast_literal_position_list.size(), 0);
    size_t matched_literals = 0;
    bindings.reserve(candidates.size());

    std::vector<size_t> matched_ast_indexes;
    matched_ast_indexes.reserve(parameters.ast_literal_position_list.size());

    for (size_t candidate_index = 0; candidate_index < candidates.size(); ++candidate_index)
    {
        const auto & candidate = candidates[candidate_index];
        matched_ast_indexes.clear();
        for (size_t ast_index = 0; ast_index < parameters.ast_literal_position_list.size(); ++ast_index)
        {
            if (candidateMatchesAstLiteral(
                    candidate, ast_index, parameters.ast_literal_position_list[ast_index], parameters))
                matched_ast_indexes.push_back(ast_index);
        }

        if (matched_ast_indexes.empty())
        {
            /// A plan constant with no collected literal is one we deliberately did not
            /// parameterize (a scalar in the vector-only mode, say). It stays a constant in the
            /// cached plan and is correct as is, so it is simply not rebound. The check below still
            /// fails the collection if any *collected* literal ends up without a slot.
            LOG_DEBUG(
                logger,
                "Skipping QueryPlan constant scope={} dag_node_index={} value={} (no matching literal position)",
                candidate.binding.dag_scope,
                candidate.binding.dag_node_index,
                candidate.binding.value_text);
            continue;
        }

        if (matched_ast_indexes.size() > 1)
        {
            LOG_DEBUG(
                logger,
                "CollectQueryPlanConstants failed: QueryPlan constant scope={} dag_node_index={} value={} matches AST literals {} and {}",
                candidate.binding.dag_scope,
                candidate.binding.dag_node_index,
                candidate.binding.value_text,
                matched_ast_indexes.front(),
                matched_ast_indexes.back());
            bindings.clear();
            return bindings;
        }

        /// One AST literal may legitimately own several slots: an optimization can leave copies of
        /// the same condition in different DAGs (for example PREWHERE and the ExpressionStep that
        /// consumes its result). All of them get the same parameter index and are updated with the
        /// same runtime value; binding only one would leave the others with the old literal.
        const size_t ast_index = matched_ast_indexes.front();
        if (!literal_matched[ast_index])
        {
            literal_matched[ast_index] = 1;
            ++matched_literals;
        }

        auto binding = candidate.binding;
        binding.parameter_index = static_cast<UInt32>(ast_index);
        bindings.push_back(std::move(binding));
    }

    /// Every AST literal needs at least one slot; otherwise its runtime value cannot be applied.
    /// Build the diagnostic only on the failure path.
    if (matched_literals < literal_matched.size())
    {
        for (size_t ast_index = 0; ast_index < literal_matched.size(); ++ast_index)
        {
            if (literal_matched[ast_index])
                continue;

            const auto & ast_position = parameters.ast_literal_position_list[ast_index];
            String function_chain;
            for (size_t function_index = 0; function_index < ast_position.function_list.size(); ++function_index)
            {
                if (function_index)
                    function_chain += "->";
                function_chain += ast_position.function_list[function_index];
            }

            String candidates_text;
            for (const auto & candidate : candidates)
            {
                if (!candidates_text.empty())
                    candidates_text += "; ";
                candidates_text += candidate.binding.dag_scope
                    + " identifier=" + candidate.identifier_names
                    + " functions=";
                for (size_t i = 0; i < candidate.function_names.size(); ++i)
                {
                    if (i)
                        candidates_text += "-";
                    candidates_text += candidate.function_names[i];
                }
                candidates_text += " value=" + candidate.binding.value_text;
            }

            LOG_DEBUG(
                logger,
                "CollectQueryPlanConstants failed: no QueryPlan constant matches AST literal index={} step_type={} identifier_name={} ast_path_name={} parsed_param={} function_list={} candidates=[{}]",
                ast_index,
                ast_position.step_type,
                ast_position.identifier_name,
                ast_position.ast_path_name,
                ast_index < parameters.parsed_params.size() ? applyVisitor(FieldVisitorToString(), parameters.parsed_params[ast_index]) : String{},
                function_chain,
                candidates_text);
            break;
        }
        bindings.clear();
        return bindings;
    }

    return bindings;
}

}
