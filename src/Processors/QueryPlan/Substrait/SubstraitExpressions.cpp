#include <Processors/QueryPlan/Substrait/SubstraitExpressions.h>

#if USE_SUBSTRAIT

#include <ranges>
#include <Columns/ColumnConst.h>
#include <Core/AccurateComparison.h>
#include <Core/Block.h>
#include <Core/DecimalFunctions.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>
#include <Functions/IFunction.h>
#include <IO/WriteHelpers.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <base/defines.h>
#include <base/unaligned.h>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <Common/Exception.h>
#include <Common/isValidUTF8.h>


namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
extern const int TOO_BIG_AST;
}

substrait::Expression makeColumnReference(size_t position)
{
    /// A row counts as a struct whose members are the columns, hence struct_field. The empty root_reference marks the input row as the base.
    substrait::Expression expression;
    auto * selection = expression.mutable_selection();
    selection->mutable_direct_reference()->mutable_struct_field()->set_field(static_cast<Int32>(position));
    selection->mutable_root_reference();
    return expression;
}


namespace
{

using Kind = SubstraitType::Kind;

bool isConstantNode(const ActionsDAG::Node & node) { return node.column && isColumnConst(*node.column) && node.is_deterministic_constant; }

/// A constant that converts to a literal.
bool isLiteralNode(const ActionsDAG::Node & node)
{
    return isConstantNode(node) && (node.type == ActionsDAG::ActionType::COLUMN || node.type == ActionsDAG::ActionType::FUNCTION);
}

/// Rank of a signed integer kind (`i8` = 1 .. `i64` = 4), else 0.
int signedIntRank(Kind kind)
{
    switch (kind)
    {
        case Kind::I8: return 1;
        case Kind::I16: return 2;
        case Kind::I32: return 3;
        case Kind::I64: return 4;
        default: return 0;
    }
}

bool isUnsignedKind(Kind kind) { return std::ranges::contains(SubstraitType::unsigned_integer_kinds, kind); }
bool isFloatKind(Kind kind) { return std::ranges::contains(SubstraitType::float_kinds, kind); }

bool isWideningCast(Kind from, Kind to)
{
    const auto from_rank = signedIntRank(from);
    const auto to_rank = signedIntRank(to);
    const bool int_widening = from_rank != 0 && to_rank != 0 && from_rank < to_rank;
    const bool fp_widening = from == Kind::Fp32 && to == Kind::Fp64;
    return int_widening || fp_widening;
}

/// How arguments of function are brought to the types of a concrete Substrait overload.
enum class Coercion : uint8_t
{
    None, /// Arguments are used with their own types.
    ToResultType, /// All arguments are brought to the ClickHouse result type (arithmetic).
    ToCommonType, /// All arguments are brought to one common type (comparisons).
};

/// One overload of a Substrait function (`add:i64_i64` takes two `i64` and returns `i64`).
struct FunctionOverload
{
    SubstraitDeclaredArguments arg_types;
    Kind return_type;
    std::string_view urn; /// Extension that declares this function.
    FunctionOptions options = {};
};

/// One ClickHouse function's Substrait counterpart and the rules that control how we emit a call.
struct MappedFunction
{
    std::string_view substrait_name;
    Coercion coercion = Coercion::None;
    bool variadic = false;
    bool never_null = false;
    bool negate_result = false; /// For negated ClickHouse functions with no negated Substrait form, as in notLike -> not(like(...)).
    bool safe_constant_divisor_only = false; /// We throw for the smallest integer modulo -1, which Substrait `modulus` cannot express.
    bool compares_order = false; /// The argument type must order the same in every engine.
    bool compares_equality = false; /// The argument type must compare equal the same in every engine.
    /// ClickHouse `like` escapes with a backslash, Substrait `like` cannot escape (https://github.com/substrait-io/substrait/issues/1372).
    bool constant_pattern_without_backslash_only = false;
    VectorWithMemoryTracking<FunctionOverload> overloads;
};

/// How ClickHouse integer/float maps to Substrait.
FunctionOptions intArithOptions() { return {{"overflow", "SILENT"}}; }
FunctionOptions fpArithOptions() { return {{"rounding", "TIE_TO_EVEN"}}; }

/// The shared overload set of add, subtract and multiply. One overload per numeric type.
VectorWithMemoryTracking<FunctionOverload> sameTypeArithmeticOverloads()
{
    using namespace SubstraitExtensionURN;
    VectorWithMemoryTracking<FunctionOverload> overloads;
    for (const auto t : SubstraitType::signed_integer_kinds)
        overloads.push_back({{t, t}, t, arithmetic, intArithOptions()});
    for (const auto t : SubstraitType::float_kinds)
        overloads.push_back({{t, t}, t, arithmetic, fpArithOptions()});
    for (const auto t : SubstraitType::unsigned_integer_kinds)
        overloads.push_back({{t, t}, t, unsigned_integers, intArithOptions()});
    return overloads;
}

/// The ClickHouse functions we can translate, keyed by ClickHouse name. New functions go here. Only call via functionTable.
UnorderedMapWithMemoryTracking<std::string_view, MappedFunction> buildFunctionTable()
{
    using namespace SubstraitExtensionURN;

    UnorderedMapWithMemoryTracking<std::string_view, MappedFunction> table;

    /// An argument of any type.
    const auto any = std::nullopt;

    const auto add_function = [&](std::string_view ch_name,
                                  std::string_view substrait_name,
                                  VectorWithMemoryTracking<FunctionOverload> overloads,
                                  Coercion coercion = Coercion::None,
                                  bool variadic = false) -> MappedFunction &
    {
        auto & entry = table[ch_name];
        entry = {.substrait_name = substrait_name, .coercion = coercion, .variadic = variadic, .overloads = std::move(overloads)};
        return entry;
    };

    add_function("plus", "add", sameTypeArithmeticOverloads(), Coercion::ToResultType);
    add_function("minus", "subtract", sameTypeArithmeticOverloads(), Coercion::ToResultType);
    add_function("multiply", "multiply", sameTypeArithmeticOverloads(), Coercion::ToResultType);

    const FunctionOptions fp_divide_options = {{"rounding", "TIE_TO_EVEN"}, {"on_domain_error", "NAN"}, {"on_division_by_zero", "IEEE"}};
    add_function(
        "divide",
        "divide",
        {{{Kind::Fp32, Kind::Fp32}, Kind::Fp32, arithmetic, fp_divide_options},
         {{Kind::Fp64, Kind::Fp64}, Kind::Fp64, arithmetic, fp_divide_options}},
        Coercion::ToResultType);

    const FunctionOptions modulus_options = {{"division_type", "TRUNCATE"}, {"overflow", "SILENT"}, {"on_domain_error", "ERROR"}};
    VectorWithMemoryTracking<FunctionOverload> modulus_overloads;
    for (const auto ty : SubstraitType::signed_integer_kinds)
        modulus_overloads.push_back({{ty, ty}, ty, arithmetic, modulus_options});

    add_function("modulo", "modulus", std::move(modulus_overloads), Coercion::ToResultType).safe_constant_divisor_only = true;

    VectorWithMemoryTracking<FunctionOverload> negate_overloads;
    for (const auto ty : SubstraitType::signed_integer_kinds)
        negate_overloads.push_back({{ty}, ty, arithmetic, intArithOptions()});
    for (const auto ty : SubstraitType::float_kinds)
        negate_overloads.push_back({{ty}, ty, arithmetic});
    add_function("negate", "negate", std::move(negate_overloads));

    /// abs maps only for floats. ClickHouse types abs(IntN) as UIntN, which doesn't match the same-type Substrait overloads.
    add_function("abs", "abs", {{{Kind::Fp32}, Kind::Fp32, arithmetic}, {{Kind::Fp64}, Kind::Fp64, arithmetic}});

    /// Substrait declares comparisons as `any1, any1`, any type but the same one for both arguments. The coercion makes them the same.
    const VectorWithMemoryTracking<FunctionOverload> compare_overload = {{{any, any}, Kind::Bool, comparison}};
    add_function("equals", "equal", compare_overload, Coercion::ToCommonType).compares_equality = true;
    add_function("notEquals", "not_equal", compare_overload, Coercion::ToCommonType).compares_equality = true;
    add_function("less", "lt", compare_overload, Coercion::ToCommonType).compares_order = true;
    add_function("greater", "gt", compare_overload, Coercion::ToCommonType).compares_order = true;
    add_function("lessOrEquals", "lte", compare_overload, Coercion::ToCommonType).compares_order = true;
    add_function("greaterOrEquals", "gte", compare_overload, Coercion::ToCommonType).compares_order = true;
    add_function("isNull", "is_null", {{{any}, Kind::Bool, comparison}}).never_null = true;
    add_function("isNotNull", "is_not_null", {{{any}, Kind::Bool, comparison}}).never_null = true;

    const VectorWithMemoryTracking<FunctionOverload> boolean_overload = {{{Kind::Bool}, Kind::Bool, boolean}};
    add_function("and", "and", boolean_overload, Coercion::None, /*variadic=*/true);
    add_function("or", "or", boolean_overload, Coercion::None, /*variadic=*/true);
    add_function("not", "not", boolean_overload);
    add_function("xor", "xor", {{{Kind::Bool, Kind::Bool}, Kind::Bool, boolean}});

    const VectorWithMemoryTracking<FunctionOverload> like_sensitive
        = {{{Kind::String, Kind::String}, Kind::Bool, string, {{"case_sensitivity", "CASE_SENSITIVE"}}}};
    const VectorWithMemoryTracking<FunctionOverload> like_insensitive
        = {{{Kind::String, Kind::String}, Kind::Bool, string, {{"case_sensitivity", "CASE_INSENSITIVE"}}}};
    add_function("like", "like", like_sensitive);
    add_function("ilike", "like", like_insensitive);
    add_function("notLike", "like", like_sensitive).negate_result = true;
    add_function("notILike", "like", like_insensitive).negate_result = true;
    for (std::string_view like : {"like", "ilike", "notLike", "notILike"})
        table.at(like).constant_pattern_without_backslash_only = true;

    add_function(
        "concat",
        "concat",
        {{{Kind::String}, Kind::String, string, {{"null_handling", "ACCEPT_NULLS"}}}},
        Coercion::None,
        /*variadic=*/true);

    add_function("lower", "lower", {{{Kind::String}, Kind::String, string, {{"char_set", "ASCII_ONLY"}}}});
    add_function("upper", "upper", {{{Kind::String}, Kind::String, string, {{"char_set", "ASCII_ONLY"}}}});
    add_function("lowerUTF8", "lower", {{{Kind::String}, Kind::String, string, {{"char_set", "UTF8"}}}});
    add_function("upperUTF8", "upper", {{{Kind::String}, Kind::String, string, {{"char_set", "UTF8"}}}});

    add_function("length", "octet_length", {{{Kind::String}, Kind::I64, string}});
    add_function("lengthUTF8", "char_length", {{{Kind::String}, Kind::I64, string}});
    add_function(
        "startsWith", "starts_with", {{{Kind::String, Kind::String}, Kind::Bool, string, {{"case_sensitivity", "CASE_SENSITIVE"}}}});
    add_function("endsWith", "ends_with", {{{Kind::String, Kind::String}, Kind::Bool, string, {{"case_sensitivity", "CASE_SENSITIVE"}}}});

    add_function("floor", "floor", {{{Kind::Fp32}, Kind::Fp32, rounding}, {{Kind::Fp64}, Kind::Fp64, rounding}});
    add_function("ceil", "ceil", {{{Kind::Fp32}, Kind::Fp32, rounding}, {{Kind::Fp64}, Kind::Fp64, rounding}});

    add_function("sqrt", "sqrt", {{{Kind::Fp64}, Kind::Fp64, arithmetic, {{"rounding", "TIE_TO_EVEN"}, {"on_domain_error", "NAN"}}}});
    add_function("exp", "exp", {{{Kind::Fp64}, Kind::Fp64, arithmetic, fpArithOptions()}});
    const FunctionOptions log_options = {{"rounding", "TIE_TO_EVEN"}, {"on_domain_error", "NAN"}, {"on_log_zero", "MINUS_INFINITY"}};
    add_function("log", "ln", {{{Kind::Fp64}, Kind::Fp64, logarithmic, log_options}});
    add_function("log2", "log2", {{{Kind::Fp64}, Kind::Fp64, logarithmic, log_options}});
    add_function("log10", "log10", {{{Kind::Fp64}, Kind::Fp64, logarithmic, log_options}});
    for (std::string_view trig : {"sin", "cos", "tan"})
        add_function(
            trig,
            trig,
            {{{Kind::Fp32}, Kind::Fp32, arithmetic, fpArithOptions()}, {{Kind::Fp64}, Kind::Fp64, arithmetic, fpArithOptions()}});

    /// Overload matching reads only `arg_types.front`, so a variadic overload declares its one repeated argument type once.
    for ([[maybe_unused]] const auto & [ch_name, mapped] : table)
        chassert(!mapped.variadic || std::ranges::all_of(mapped.overloads, [](const auto & o) { return o.arg_types.size() == 1; }));

    return table;
}

const UnorderedMapWithMemoryTracking<std::string_view, MappedFunction> & functionTable()
{
    static const UnorderedMapWithMemoryTracking<std::string_view, MappedFunction> table = buildFunctionTable();
    return table;
}

/// The value of an integer constant, signed or unsigned. Empty for other field types.
std::optional<Int128> tryGetIntegerField(const Field & field)
{
    if (field.getType() == Field::Types::Int64)
        return field.safeGet<Int64>();
    if (field.getType() == Field::Types::UInt64)
        return field.safeGet<UInt64>();
    return {};
}

template <typename To>
bool fitsExactly(Int128 value)
{
    To result;
    return accurate::convertNumeric<Int128, To>(value, result);
}

bool integerFits(Int128 value, Kind kind)
{
    switch (kind)
    {
        case Kind::I8: return fitsExactly<Int8>(value);
        case Kind::I16: return fitsExactly<Int16>(value);
        case Kind::I32: return fitsExactly<Int32>(value);
        case Kind::I64: return fitsExactly<Int64>(value);
        case Kind::U8: return fitsExactly<UInt8>(value);
        case Kind::U16: return fitsExactly<UInt16>(value);
        case Kind::U32: return fitsExactly<UInt32>(value);
        case Kind::U64: return fitsExactly<UInt64>(value);
        case Kind::Fp32: return fitsExactly<Float32>(value);
        case Kind::Fp64: return fitsExactly<Float64>(value);
        default: return false;
    }
}

struct ConvertedLiteral
{
    substrait::Expression_Literal literal;
    SubstraitType type;
};

ConvertedLiteral encodeIntegerLiteral(Int128 value, Kind kind, bool nullable, SubstraitPlanExtensions & extensions)
{
    ConvertedLiteral out{.literal = {}, .type = SubstraitType(kind, nullable)};

    /// Unsigned integers are user-defined types whose declared structure is one string field holding the decimal value.
    if (isUnsignedKind(kind))
    {
        auto * user_defined = out.literal.mutable_user_defined();
        user_defined->set_type_reference(out.type.toProto(extensions).user_defined().type_reference());
        user_defined->mutable_struct_()->add_fields()->set_string(toString(static_cast<UInt64>(value)));
        return out;
    }

    if (kind == Kind::I8)
        out.literal.set_i8(static_cast<Int32>(value));
    else if (kind == Kind::I16)
        out.literal.set_i16(static_cast<Int32>(value));
    else if (kind == Kind::I32)
        out.literal.set_i32(static_cast<Int32>(value));
    else if (kind == Kind::I64)
        out.literal.set_i64(static_cast<Int64>(value));
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected integer type {}", SubstraitType::signatureName(kind));
    return out;
}

ConvertedLiteral encodeFloatLiteral(Float64 value, Kind kind, bool nullable)
{
    ConvertedLiteral out{.literal = {}, .type = SubstraitType(kind, nullable)};
    if (kind == Kind::Fp32)
        out.literal.set_fp32(static_cast<Float32>(value));
    else if (kind == Kind::Fp64)
        out.literal.set_fp64(value);
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected float type {}", SubstraitType::signatureName(kind));
    return out;
}

/// A cast of `input` to `type` that throws on failure, as ClickHouse casts do. The alternative returns null.
substrait::Expression makeCast(const SubstraitType & type, substrait::Expression input, SubstraitPlanExtensions & extensions)
{
    substrait::Expression result;
    auto * cast = result.mutable_cast();
    *cast->mutable_type() = type.toProto(extensions);
    *cast->mutable_input() = std::move(input);
    cast->set_failure_behavior(substrait::Expression_Cast_FailureBehavior_FAILURE_BEHAVIOR_THROW_EXCEPTION);
    return result;
}

substrait::Expression makeScalarCall(
    std::string_view urn,
    std::string_view signature,
    VectorWithMemoryTracking<substrait::Expression> arguments,
    const SubstraitType & output_type,
    SubstraitPlanExtensions & extensions,
    const FunctionOptions & options = {})
{
    substrait::Expression result;
    auto * function = result.mutable_scalar_function();
    function->set_function_reference(extensions.internFunction(urn, signature));
    for (auto & argument : arguments)
        *function->add_arguments()->mutable_value() = std::move(argument);
    addFunctionOptions(options, *function);
    *function->mutable_output_type() = output_type.toProto(extensions);
    return result;
}

/// The type of the literal for a constant or why it has none.
SubstraitResult<SubstraitType> convertLiteralType(const Field & field, const DataTypePtr & ch_type)
{
    auto type = convertTypeToSubstrait(ch_type);
    if (!type)
        return type;

    if (field.isNull())
    {
        type->setNullable(true);
        return type;
    }

    switch (type->getKind())
    {
        case Kind::String: {
            const auto & value = field.safeGet<String>();
            /// Protobuf string fields require valid UTF-8.
            if (!UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(value.data()), value.size()))
                return blocked("string constant is not valid UTF-8");
            return type;
        }
        case Kind::UUID:
        case Kind::FixedBinary:
        case Kind::List: return blocked(fmt::format("constant of type {} is not representable as a Substrait literal", ch_type->getName()));
        default: return type;
    }
}

/// The literal of a constant in the kind `target`, when the value fits there exactly. `type` comes from `convertLiteralType`.
/// `a + 1` over Int32 computes in Int64, so `1` is written as i64.
SubstraitResult<ConvertedLiteral>
encodeLiteral(const Field & field, const DataTypePtr & ch_type, SubstraitType type, Kind target, SubstraitPlanExtensions & extensions)
{
    ConvertedLiteral out{.literal = {}, .type = std::move(type)};

    if (field.isNull())
    {
        *out.literal.mutable_null() = out.type.toProto(extensions);
        return out;
    }

    const bool nullable = out.type.isNullable();
    /// For `1` in `a + 1` over Int32 the source is `u!u8` (ClickHouse types `1` as UInt8) and the target is `i64`.
    const Kind source = out.type.getKind();
    const auto target_name = SubstraitType::signatureName(target);

    const auto unsupported_target
        = [&] { return blocked(fmt::format("constant of type {} cannot be encoded as {}", ch_type->getName(), target_name)); };

    switch (source)
    {
        case Kind::Bool:
            if (target != source)
                return unsupported_target();
            out.literal.set_boolean(field.safeGet<UInt64>() != 0);
            break;
        case Kind::I8:
        case Kind::I16:
        case Kind::I32:
        case Kind::I64:
        case Kind::U8:
        case Kind::U16:
        case Kind::U32:
        case Kind::U64: {
            const auto value = tryGetIntegerField(field);
            if (!value)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Constant of integer type {} holds a non-integer field", ch_type->getName());
            if (!integerFits(*value, target))
                return blocked(fmt::format("constant {} is not exactly representable as {}", toString(*value), target_name));
            if (isFloatKind(target))
            {
                out = encodeFloatLiteral(static_cast<Float64>(*value), target, nullable);
                break;
            }
            out = encodeIntegerLiteral(*value, target, nullable, extensions);
            break;
        }
        case Kind::Fp32:
        case Kind::Fp64:
            /// A float keeps its type or widens to fp64.
            if (target != source && target != Kind::Fp64)
                return unsupported_target();
            out = encodeFloatLiteral(field.safeGet<Float64>(), target, nullable);
            break;
        case Kind::String:
            if (target != source)
                return unsupported_target();
            out.literal.set_string(field.safeGet<String>());
            break;
        case Kind::Date: {
            if (target != source)
                return unsupported_target();
            const auto days = tryGetIntegerField(field);
            if (!days)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Constant of date type {} holds a non-integer field", ch_type->getName());

            /// Substrait `date` spans 1000-01-01 to 9999-12-31. `Date32` reaches further.
            constexpr Int64 substrait_date_min = -354285;
            constexpr Int64 substrait_date_max = 2932896;
            if (*days < substrait_date_min || *days > substrait_date_max)
                return blocked(fmt::format("constant of type {} is outside the range of a Substrait date", ch_type->getName()));

            out.literal.set_date(static_cast<Int32>(*days));
            break;
        }
        case Kind::Decimal: {
            if (target != source)
                return unsupported_target();
            Int128 unscaled;
            switch (field.getType())
            {
                case Field::Types::Decimal32: unscaled = field.safeGet<DecimalField<Decimal32>>().getValue().value; break;
                case Field::Types::Decimal64: unscaled = field.safeGet<DecimalField<Decimal64>>().getValue().value; break;
                case Field::Types::Decimal128: unscaled = field.safeGet<DecimalField<Decimal128>>().getValue().value; break;
                default:
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Constant of decimal type {} holds a non-decimal field", ch_type->getName());
            }
            /// ClickHouse arithmetic can leave more digits in a value than its type declares.
            const Int128 limit = DecimalUtils::scaleMultiplier<Int128>(static_cast<UInt32>(out.type.getDecimalPrecision()));
            if (unscaled <= -limit || unscaled >= limit)
                return blocked(fmt::format("constant of type {} holds more digits than the type declares", ch_type->getName()));
            auto * decimal = out.literal.mutable_decimal();
            /// Protobuf has no 128-bit integer, so Literal.Decimal stores the unscaled value in the byte layout of Int128.
            String bytes(sizeof(Int128), '\0');
            unalignedStoreLittleEndian<Int128>(bytes.data(), unscaled);
            decimal->set_value(std::move(bytes));
            decimal->set_precision(out.type.getDecimalPrecision());
            decimal->set_scale(out.type.getDecimalScale());
            break;
        }
        case Kind::UUID:
        case Kind::FixedBinary:
        case Kind::List:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Constant of type {} must not pass `convertLiteralType`", ch_type->getName());
    }

    if (nullable && !out.literal.has_null())
        out.literal.set_nullable(true);

    return out;
}

}

VectorWithMemoryTracking<size_t>
SubstraitExpressionConverter::bindInputs(const ActionsDAG::NodeRawConstPtrs & inputs, const Block & header, size_t first_position)
{
    const auto header_columns = mapHeaderColumnsToInputs(inputs, header);

    VectorWithMemoryTracking<size_t> unread;
    for (size_t position = 0; position < header_columns.size(); ++position)
    {
        if (header_columns.passesThrough(position))
            unread.push_back(first_position + position);
        else
            input_positions.emplace(inputs[header_columns.read_by[position]], first_position + position);
    }
    return unread;
}

void SubstraitExpressionConverter::bindInputsByPosition(const ActionsDAG::NodeRawConstPtrs & inputs, size_t first_position)
{
    for (size_t position = 0; position < inputs.size(); ++position)
        if (inputs[position])
            input_positions.emplace(inputs[position], first_position + position);
}

SubstraitResult<ConvertedRelation> SubstraitExpressionConverter::convertProjection(
    const ActionsDAG::NodeRawConstPtrs & outputs, const VectorWithMemoryTracking<size_t> & passing_by, substrait::Rel child)
{
    const auto is_identity = [&]
    {
        if (outputs.size() + passing_by.size() != input_schema.size())
            return false;
        for (size_t i = 0; i < outputs.size(); ++i)
        {
            const auto it = input_positions.find(outputs[i]->getWithoutAlias());
            if (it == input_positions.end() || it->second != i)
                return false;
        }
        for (size_t i = 0; i < passing_by.size(); ++i)
            if (passing_by[i] != outputs.size() + i)
                return false;
        return true;
    };

    ConvertedRelation out;

    if (is_identity())
    {
        /// Pure pass-through or rename.
        for (size_t i = 0; i < input_schema.size(); ++i)
            out.schema.append(i < outputs.size() ? outputs[i]->result_name : input_schema[i].name, input_schema[i].type);
        out.rel = std::move(child);
        return out;
    }

    substrait::Rel project_rel;
    auto * project = project_rel.mutable_project();
    auto * emit = project->mutable_common()->mutable_emit();
    for (const auto * output : outputs)
    {
        auto converted = convert(*output);
        if (!converted)
            return std::unexpected(std::move(converted.error()));
        *project->add_expressions() = std::move(converted->expression);
        out.schema.append(output->result_name, std::move(converted->type));
    }
    for (const auto position : passing_by)
    {
        *project->add_expressions() = makeColumnReference(position);
        out.schema.append(input_schema[position].name, input_schema[position].type);
    }
    for (size_t i = 0; i < out.schema.size(); ++i)
        emit->add_output_mapping(static_cast<Int32>(input_schema.size() + i));

    *project->mutable_input() = std::move(child);
    out.rel = std::move(project_rel);
    return out;
}

SubstraitResult<substrait::Expression>
SubstraitExpressionConverter::convertConjunction(const VectorWithMemoryTracking<const ActionsDAG::Node *> & nodes)
{
    chassert(!nodes.empty());

    VectorWithMemoryTracking<substrait::Expression> conjuncts;
    conjuncts.reserve(nodes.size());
    bool any_nullable = false;
    for (const auto * node : nodes)
    {
        auto converted = convert(*node);
        if (!converted)
            return std::unexpected(std::move(converted.error()));
        if (converted->type.getKind() != Kind::Bool)
        {
            auto reason = blocked("the condition is not a boolean");
            reason.error().expression = node->getWithoutAlias()->result_name;
            return reason;
        }
        any_nullable |= converted->type.isNullable();
        conjuncts.push_back(std::move(converted->expression));
    }

    if (conjuncts.size() == 1)
        return std::move(conjuncts.front());

    return makeScalarCall(
        SubstraitExtensionURN::boolean, "and:bool", std::move(conjuncts), SubstraitType(Kind::Bool, any_nullable), extensions);
}

SubstraitResult<SubstraitExpressionConverter::ConvertedExpression> SubstraitExpressionConverter::convert(const ActionsDAG::Node & node)
{
    if (expression_nodes_left == 0)
        throw Exception(
            ErrorCodes::TOO_BIG_AST,
            "The Substrait plan would hold more than `max_expanded_ast_elements` expression nodes, "
            "because Substrait writes a shared expression in full at every use");
    --expression_nodes_left;

    auto converted = convertNodeImpl(node);
    /// The innermost failing node gets here first. The nodes above it keep its expression.
    if (!converted && converted.error().expression.empty())
        converted.error().expression = node.result_name;
    return converted;
}

SubstraitResult<SubstraitExpressionConverter::ConvertedExpression>
SubstraitExpressionConverter::convertNodeImpl(const ActionsDAG::Node & node)
{
    const auto constant_to_literal = [&]() -> SubstraitResult<ConvertedExpression>
    {
        const auto field = (*node.column)[0];
        auto type = convertLiteralType(field, node.result_type);
        if (!type)
            return std::unexpected(std::move(type.error()));
        const Kind kind = type->getKind();
        auto literal = encodeLiteral(field, node.result_type, std::move(*type), kind, extensions);
        if (!literal)
            return std::unexpected(std::move(literal.error()));
        ConvertedExpression out{.expression = {}, .type = std::move(literal->type), .node = &node};
        *out.expression.mutable_literal() = std::move(literal->literal);
        return out;
    };

    switch (node.type)
    {
        case ActionsDAG::ActionType::INPUT: {
            const auto it = input_positions.find(&node);
            if (it == input_positions.end())
                return blocked("input column is not present in the child schema");
            return ConvertedExpression{.expression = makeColumnReference(it->second), .type = input_schema[it->second].type, .node = &node};
        }
        case ActionsDAG::ActionType::COLUMN: return constant_to_literal(); /// ColumnConst
        case ActionsDAG::ActionType::ALIAS: return convert(*node.children.at(0));
        case ActionsDAG::ActionType::FUNCTION:
            /// A constant-folded deterministic function is emitted as its value.
            if (isConstantNode(node))
                return constant_to_literal();
            return convertFunction(node);
        case ActionsDAG::ActionType::ARRAY_JOIN: return blocked("ARRAY JOIN has no Substrait representation");
        case ActionsDAG::ActionType::PLACEHOLDER: return blocked("correlated columns have no Substrait representation");
    }
}

SubstraitResult<SubstraitExpressionConverter::ConvertedExpression>
SubstraitExpressionConverter::convertArgument(const ActionsDAG::Node & node)
{
    const auto & source = *node.getWithoutAlias();
    if (!isLiteralNode(source))
        return convert(node);

    auto type = convertLiteralType((*source.column)[0], source.result_type);
    if (!type)
    {
        type.error().expression = source.result_name;
        return std::unexpected(std::move(type.error()));
    }
    return ConvertedExpression{.expression = {}, .type = std::move(*type), .node = &source};
}

SubstraitResult<void> SubstraitExpressionConverter::encodeConstantArgument(ConvertedExpression & arg, std::optional<Kind> desired)
{
    const Kind target = desired.value_or(arg.type.getKind());
    auto literal = encodeLiteral((*arg.node->column)[0], arg.node->result_type, arg.type, target, extensions);
    if (!literal)
        return std::unexpected(std::move(literal.error()));
    *arg.expression.mutable_literal() = std::move(literal->literal);
    arg.type = std::move(literal->type);
    return {};
}

SubstraitResult<void> SubstraitExpressionConverter::coerceArgument(ConvertedExpression & arg, Kind desired)
{
    const Kind current = arg.type.getKind();
    if (current == desired)
        return {};

    const bool nullable = arg.type.isNullable();

    /// TODO: An INPUT over a ColumnConst takes the cast path. Its value is on the node, so it could be a literal.
    /// TODO: Emit the conversion function once the unsigned extension gets one (https://github.com/substrait-io/substrait/issues/1289).
    if (isUnsignedKind(desired))
        return blocked(
            fmt::format(
                "no coercion from {} to {} because the unsigned extension types have no conversions in Substrait",
                SubstraitType::signatureName(current),
                SubstraitType::signatureName(desired)));

    if (!isWideningCast(current, desired))
        return blocked(
            fmt::format("no exact coercion from {} to {}", SubstraitType::signatureName(current), SubstraitType::signatureName(desired)));

    SubstraitType target_type(desired, nullable);
    arg.expression = makeCast(target_type, std::move(arg.expression), extensions);
    arg.type = std::move(target_type);
    return {};
}

Kind SubstraitExpressionConverter::raiseToWidestArgument(Kind result, const VectorWithMemoryTracking<ConvertedExpression> & args)
{
    if (signedIntRank(result) == 0)
        return result;
    for (const auto & arg : args)
        if (signedIntRank(arg.type.getKind()) > signedIntRank(result))
            result = arg.type.getKind();
    return result;
}

Kind SubstraitExpressionConverter::pickCommonType(const VectorWithMemoryTracking<ConvertedExpression> & args)
{
    std::optional<Kind> common;
    for (const auto & arg : args)
    {
        if (isConstantNode(*arg.node))
            continue;
        const Kind kind = arg.type.getKind();
        if (!common || isWideningCast(*common, kind))
            common = kind;
    }
    return common.value_or(args.front().type.getKind());
}

SubstraitResult<SubstraitExpressionConverter::ConvertedExpression>
SubstraitExpressionConverter::convertFunction(const ActionsDAG::Node & node)
{
    const String & name = node.function_base->getName();

    const auto & table = functionTable();
    const auto it = table.find(name);
    if (it == table.end())
        return blocked(fmt::format("function {} is not mapped to Substrait", name));

    const MappedFunction & mapping = it->second;

    VectorWithMemoryTracking<ConvertedExpression> args;
    args.reserve(node.children.size());
    for (const auto * child : node.children)
    {
        auto arg = convertArgument(*child);
        if (!arg)
            return std::unexpected(std::move(arg.error()));
        args.push_back(std::move(*arg));
    }

    if (args.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Function {} has no arguments, but every mapped function takes at least one", name);

    if (mapping.safe_constant_divisor_only)
    {
        const auto & divisor = *args.back().node;
        const auto value = isConstantNode(divisor) ? tryGetIntegerField((*divisor.column)[0]) : std::nullopt;
        if (!value || *value == -1)
            return blocked(fmt::format("function {} is mapped only with a constant divisor other than -1", name));
    }

    if (mapping.constant_pattern_without_backslash_only)
    {
        const auto & pattern = *args[1].node;
        if (!isConstantNode(pattern) || (!pattern.column->isNullAt(0) && pattern.column->getDataAt(0).contains('\\')))
            return blocked(fmt::format("function {} is mapped only with a constant pattern without a backslash", name));
    }

    auto ch_result_type = convertTypeToSubstrait(node.result_type);

    std::optional<Kind> coercion_target;
    if (mapping.coercion == Coercion::ToResultType)
    {
        if (!ch_result_type)
            return std::unexpected(std::move(ch_result_type.error()));
        coercion_target = raiseToWidestArgument(ch_result_type->getKind(), args);
    }
    else if (mapping.coercion == Coercion::ToCommonType)
        coercion_target = pickCommonType(args);

    for (auto & arg : args)
    {
        SubstraitResult<void> ready;
        if (isLiteralNode(*arg.node))
            ready = encodeConstantArgument(arg, coercion_target);
        else if (coercion_target)
            ready = coerceArgument(arg, *coercion_target);
        if (!ready)
            return std::unexpected(std::move(ready.error()));
    }

    /// The same kind is not yet the same type. `Decimal(9, 2)` and `Decimal(18, 4)` are both `dec`.
    const auto has_common_type = [&](const auto & arg) { return arg.type.equalsIgnoringNullability(args.front().type); };
    if (mapping.coercion == Coercion::ToCommonType && !std::ranges::all_of(args, has_common_type))
    {
        const auto type_names = args | std::views::transform([](const auto & arg) { return arg.node->result_type->getName(); });
        return blocked(fmt::format("arguments of {} have different types ({})", name, fmt::join(type_names, ", ")));
    }

    if (mapping.compares_order && !std::ranges::all_of(args, [](const auto & arg) { return arg.type.hasPortableOrder(); }))
        return blocked(fmt::format("function {} compares a type whose order is not the same in every engine", name));

    if (mapping.compares_equality && !std::ranges::all_of(args, [](const auto & arg) { return arg.type.hasPortableEquality(); }))
        return blocked(fmt::format("function {} compares a type whose equality is not the same in every engine", name));

    const auto matches = [&](const FunctionOverload & candidate)
    {
        if (mapping.variadic)
            return std::ranges::all_of(
                args, [&](const auto & arg) { return substraitArgumentFits(candidate.arg_types.front(), arg.type); });
        return std::ranges::equal(candidate.arg_types, args, substraitArgumentFits, {}, &ConvertedExpression::type);
    };

    const auto overload_it = std::ranges::find_if(mapping.overloads, matches);
    if (overload_it == mapping.overloads.end())
    {
        const auto arg_names = args | std::views::transform([](const auto & arg) { return arg.type.signatureName(); });
        return blocked(fmt::format("function {} has no Substrait overload for ({})", name, fmt::join(arg_names, ", ")));
    }
    const FunctionOverload & overload = *overload_it;
    const Kind declared_return = overload.return_type;
    const String signature = substraitFunctionSignature(mapping.substrait_name, overload.arg_types);

    /// A Substrait result is nullable when any of its arguments is nullable in Substrait. ClickHouse can disagree.
    const bool any_arg_nullable = std::ranges::any_of(args, [](const auto & a) { return a.type.isNullable(); });
    const bool result_nullable = any_arg_nullable && !mapping.never_null;
    if (isNullableOrLowCardinalityNullable(node.result_type) && !result_nullable)
        return blocked(fmt::format("function {} returns a nullable result in ClickHouse but not in Substrait", name));

    /// The call returns the type that Substrait declares for it.
    const SubstraitType call_type(declared_return, result_nullable);
    SubstraitType out_type = call_type;

    /// The known exact mismatches. Substrait declares `boolean` where ClickHouse returns UInt8, with the same values and bytes.
    /// It declares `i64` where ClickHouse returns UInt64 for counts and lengths, too small to overflow `i64`.
    const DataTypePtr ch_result = removeLowCardinalityAndNullable(node.result_type);
    const bool known_mismatch
        = (declared_return == Kind::Bool && isUInt8(ch_result)) || (declared_return == Kind::I64 && isUInt64(ch_result));
    if (!known_mismatch)
    {
        /// Otherwise the result has the ClickHouse result type. The call returns it as declared, or the computation ran widened.
        if (!ch_result_type)
            return std::unexpected(std::move(ch_result_type.error()));
        const Kind ch_result_kind = ch_result_type->getKind();
        const bool ran_widened = mapping.coercion == Coercion::ToResultType && declared_return == coercion_target;
        if (ch_result_kind != declared_return && !ran_widened)
            return blocked(
                fmt::format(
                    "function {} returns {} in ClickHouse but {} in Substrait",
                    name,
                    SubstraitType::signatureName(ch_result_kind),
                    SubstraitType::signatureName(declared_return)));
        out_type = std::move(*ch_result_type);
        out_type.setNullable(result_nullable);
    }

    VectorWithMemoryTracking<substrait::Expression> arguments;
    arguments.reserve(args.size());
    for (auto & arg : args)
        arguments.push_back(std::move(arg.expression));

    auto expression = makeScalarCall(overload.urn, signature, std::move(arguments), call_type, extensions, overload.options);

    /// The computation ran widened. The cast back to the ClickHouse result type.
    if (out_type != call_type)
        expression = makeCast(out_type, std::move(expression), extensions);

    if (mapping.negate_result)
    {
        chassert(out_type.getKind() == Kind::Bool);
        VectorWithMemoryTracking<substrait::Expression> operand;
        operand.push_back(std::move(expression));
        expression = makeScalarCall(SubstraitExtensionURN::boolean, "not:bool", std::move(operand), out_type, extensions);
    }

    return ConvertedExpression{.expression = std::move(expression), .type = std::move(out_type), .node = &node};
}

substrait::Expression makeIsNan(size_t position, const SubstraitType & type, SubstraitPlanExtensions & extensions)
{
    const auto signature = fmt::format("is_nan:{}", type.signatureName());
    const SubstraitType result_type(Kind::Bool, type.isNullable());
    return makeScalarCall(SubstraitExtensionURN::comparison, signature, {makeColumnReference(position)}, result_type, extensions);
}

}

#endif
