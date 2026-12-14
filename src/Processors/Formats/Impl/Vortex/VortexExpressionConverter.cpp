#include <Processors/Formats/Impl/Vortex/VortexExpressionConverter.h>

#if USE_VORTEX

#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <Formats/FormatFilterInfo.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>
#include <Interpreters/convertFieldToType.h>
#include <Processors/TopKThresholdTracker.h>
#include <Storages/MergeTree/RPNBuilder.h>
#include <Common/DateLUTImpl.h>
#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>


#include <cmath>

#include <vortex_ffi.h>

namespace DB::Vortex
{

namespace
{

/// An `IN` set becomes `list_contains`, which looks each row up in a set built once per scan, so the
/// cost per row barely grows with the size of the set. It still grows a little, and so does the cost
/// of setting up the scan of each file: with a larger set, a scan that prunes nothing, or of many
/// small files, costs more than the reapplied filter alone.
constexpr size_t MAX_PUSHED_DOWN_SET_SIZE = 1024;

/// Some sets become a chain of equalities instead, where each element costs a comparison of every row
/// of every zone that is not pruned, so a larger set costs more than the pushdown saves:
/// - Vortex looks up the values of dates, timestamps and `Bool` in `list_contains` with a generic
///   comparator, which is slower than the reapplied filter alone.
/// - It compares an integer with up to 4 elements directly, and searches more in a sorted array (or a
///   bitmap, for a dense set), which can be slower than up to 32 comparisons. Floating-point numbers
///   are compared faster in their own encodings than looked up.
/// - It looks strings up in a hash table, which is slower than up to 3 comparisons.
constexpr size_t MAX_PUSHED_DOWN_EQUALITY_CHAIN_SIZE = 64;
constexpr size_t MAX_NUMBERS_COMPARED_DIRECTLY_BY_LIST = 4;
constexpr size_t MAX_NUMBERS_IN_EQUALITY_CHAIN = 32;
constexpr size_t MAX_STRINGS_IN_EQUALITY_CHAIN = 3;

/// The scale a `DateTime64` header must have for its ticks to be the file's ticks. A coarser or
/// finer scale would make the decoder rescale the values, and a comparison on the raw ticks would
/// then mean something else.
std::optional<UInt32> timestampUnitScale(int unit)
{
    switch (unit)
    {
        case ArrowIPC::flatbuf::TimeUnit_SECOND: return 0;
        case ArrowIPC::flatbuf::TimeUnit_MILLISECOND: return 3;
        case ArrowIPC::flatbuf::TimeUnit_MICROSECOND: return 6;
        case ArrowIPC::flatbuf::TimeUnit_NANOSECOND: return 9;
        default: return std::nullopt;
    }
}

std::optional<FFI_VortexTimeUnit> timestampFFIUnit(int unit)
{
    switch (unit)
    {
        case ArrowIPC::flatbuf::TimeUnit_SECOND: return FFI_VortexTimeUnit::Seconds;
        case ArrowIPC::flatbuf::TimeUnit_MILLISECOND: return FFI_VortexTimeUnit::Milliseconds;
        case ArrowIPC::flatbuf::TimeUnit_MICROSECOND: return FFI_VortexTimeUnit::Microseconds;
        case ArrowIPC::flatbuf::TimeUnit_NANOSECOND: return FFI_VortexTimeUnit::Nanoseconds;
        default: return std::nullopt;
    }
}

/// The Arrow types of file columns that filters can be pushed down on.
enum class FileType : UInt8
{
    Other,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float,
    Double,
    Bool,
    Date32,
    Timestamp,
    String,
    Binary,
};

FileType fileType(const ArrowIPC::ArrowType & type)
{
    using ArrowIPC::TypeKind;
    switch (type.kind)
    {
        case TypeKind::Int:
            switch (type.bit_width)
            {
                case 8: return type.is_signed ? FileType::Int8 : FileType::UInt8;
                case 16: return type.is_signed ? FileType::Int16 : FileType::UInt16;
                case 32: return type.is_signed ? FileType::Int32 : FileType::UInt32;
                case 64: return type.is_signed ? FileType::Int64 : FileType::UInt64;
                default: return FileType::Other;
            }
        case TypeKind::FloatingPoint:
            if (type.float_precision == ArrowIPC::flatbuf::Precision_SINGLE)
                return FileType::Float;
            if (type.float_precision == ArrowIPC::flatbuf::Precision_DOUBLE)
                return FileType::Double;
            return FileType::Other;
        case TypeKind::Bool: return FileType::Bool;
        case TypeKind::Date: return type.unit == ArrowIPC::flatbuf::DateUnit_DAY ? FileType::Date32 : FileType::Other;
        case TypeKind::Timestamp: return FileType::Timestamp;
        case TypeKind::Utf8:
        case TypeKind::LargeUtf8:
        case TypeKind::Utf8View: return FileType::String;
        case TypeKind::Binary:
        case TypeKind::LargeBinary:
        case TypeKind::BinaryView: return FileType::Binary;
        default: return FileType::Other;
    }
}

/// Whether an `IN` set of this size becomes `list_contains` rather than a chain of equalities, see
/// `MAX_PUSHED_DOWN_EQUALITY_CHAIN_SIZE`.
bool useListContains(FileType file_type, size_t set_size)
{
    switch (file_type)
    {
        case FileType::Date32:
        case FileType::Timestamp:
        case FileType::Bool:
            return false;
        case FileType::String:
        case FileType::Binary:
            return set_size > MAX_STRINGS_IN_EQUALITY_CHAIN;
        case FileType::Float:
        case FileType::Double:
            return set_size > MAX_NUMBERS_IN_EQUALITY_CHAIN;
        default:
            return set_size <= MAX_NUMBERS_COMPARED_DIRECTLY_BY_LIST || set_size > MAX_NUMBERS_IN_EQUALITY_CHAIN;
    }
}

/// `-0.0` in the type of a floating-point file column.
VortexExpressionPtr makeNegativeZero(const ArrowIPC::ArrowType & file_type)
{
    const auto ptype = fileType(file_type) == FileType::Float ? FFI_VortexPrimitiveType::F32 : FFI_VortexPrimitiveType::F64;
    return buildVortexExpression(vortex_ffi_expr_literal_float, ptype, -0.0);
}

/// The field of a top-level column, or null. The names are unique, `ArrowIPC::parseSchema` makes them so.
const ArrowIPC::ArrowField * findField(const ArrowIPC::ArrowSchema & schema, const String & name)
{
    for (const auto & field : schema.fields)
    {
        if (field.name == name)
            return &field;
    }
    return nullptr;
}

std::optional<FFI_VortexComparisonOperator> comparisonOperatorFromFunctionName(std::string_view name)
{
    if (name == "equals")
        return FFI_VortexComparisonOperator::Eq;
    if (name == "notEquals")
        return FFI_VortexComparisonOperator::NotEq;
    if (name == "less")
        return FFI_VortexComparisonOperator::Lt;
    if (name == "lessOrEquals")
        return FFI_VortexComparisonOperator::Lte;
    if (name == "greater")
        return FFI_VortexComparisonOperator::Gt;
    if (name == "greaterOrEquals")
        return FFI_VortexComparisonOperator::Gte;
    return std::nullopt;
}

/// `5 < n` compares the same rows as `n > 5`.
FFI_VortexComparisonOperator mirrorComparisonOperator(FFI_VortexComparisonOperator op)
{
    switch (op)
    {
        case FFI_VortexComparisonOperator::Lt: return FFI_VortexComparisonOperator::Gt;
        case FFI_VortexComparisonOperator::Lte: return FFI_VortexComparisonOperator::Gte;
        case FFI_VortexComparisonOperator::Gt: return FFI_VortexComparisonOperator::Lt;
        case FFI_VortexComparisonOperator::Gte: return FFI_VortexComparisonOperator::Lte;
        case FFI_VortexComparisonOperator::Eq:
        case FFI_VortexComparisonOperator::NotEq: return op;
    }
}

}

VortexExpressionConverter::VortexExpressionConverter(
    const Block & header_,
    const ArrowIPC::ArrowSchema & file_schema_,
    const FormatSettings & format_settings_,
    const FormatSettings & comparison_format_settings_,
    const ColumnNameMap * file_column_names_)
    : header(header_)
    , file_schema(file_schema_)
    , format_settings(format_settings_)
    , comparison_format_settings(comparison_format_settings_)
    , file_column_names(file_column_names_)
{
}

const UnorderedMapWithMemoryTracking<std::string_view, VortexExpressionConverter::Handler> & VortexExpressionConverter::handlers()
{
    /// `nullIn`/`globalNullIn` (`transform_null_in = 1`) are absent on purpose: they match NULL
    /// against NULL elements, while a Vortex comparison with NULL never matches.
    static const UnorderedMapWithMemoryTracking<std::string_view, Handler> map = {
        {"and", &VortexExpressionConverter::convertAnd},
        {"or", &VortexExpressionConverter::convertOr},
        {"not", &VortexExpressionConverter::convertNot},
        {"equals", &VortexExpressionConverter::convertComparison},
        {"notEquals", &VortexExpressionConverter::convertComparison},
        {"less", &VortexExpressionConverter::convertComparison},
        {"lessOrEquals", &VortexExpressionConverter::convertComparison},
        {"greater", &VortexExpressionConverter::convertComparison},
        {"greaterOrEquals", &VortexExpressionConverter::convertComparison},
        /// `optimize_empty_string_comparisons` rewrites `s = ''` and `s != ''` into these.
        {"empty", &VortexExpressionConverter::convertEmpty},
        {"notEmpty", &VortexExpressionConverter::convertEmpty},
        {"isNull", &VortexExpressionConverter::convertIsNull},
        {"isNotNull", &VortexExpressionConverter::convertIsNotNull},
        {"in", &VortexExpressionConverter::convertIn},
        {"globalIn", &VortexExpressionConverter::convertIn},
        {"notIn", &VortexExpressionConverter::convertIn},
        {"globalNotIn", &VortexExpressionConverter::convertIn},
        {"like", &VortexExpressionConverter::convertLike},
        {"notLike", &VortexExpressionConverter::convertNotLike},
        {"startsWith", &VortexExpressionConverter::convertStartsWith},
    };
    return map;
}

VortexExpressionPtr VortexExpressionConverter::tryConvert(const RPNBuilderTreeNode & node, bool allow_widening) const
{
    if (node.isConstant())
    {
        Field value;
        DataTypePtr value_type;
        if (!node.tryGetConstant(value, value_type))
            return nullptr;
        /// Only a predicate that never holds is useful to push: the scan then skips the whole
        /// file. NULL never passes a WHERE either. An always-true constant is simply no filter.
        bool is_false = value.isNull();
        if (value.getType() == Field::Types::UInt64)
            is_false = value.safeGet<UInt64>() == 0;
        else if (value.getType() == Field::Types::Int64)
            is_false = value.safeGet<Int64>() == 0;
        else if (value.getType() == Field::Types::Bool)
            is_false = !value.safeGet<bool>();
        if (is_false)
            return buildVortexExpression(vortex_ffi_expr_literal_bool, false);
        return nullptr;
    }

    if (node.isFunction())
    {
        auto function_node = node.toFunctionNode();
        const auto & map = handlers();
        auto it = map.find(function_node.getFunctionName());
        if (it == map.end())
            return nullptr;
        return (this->*it->second)(function_node, allow_widening);
    }

    return convertBareBooleanColumn(node);
}

std::optional<VortexExpressionConverter::ResolvedColumn>
VortexExpressionConverter::resolveColumn(const RPNBuilderTreeNode & node, TypeMatch type_match) const
{
    if (node.isFunction() || node.isConstant())
        return std::nullopt;

    String column_name = node.getColumnName();
    if (file_column_names)
    {
        /// A name the file does not know may still be in it, as another column: after a column was
        /// renamed, a new one can take its old name.
        auto it = file_column_names->find(column_name);
        if (it == file_column_names->end())
            return std::nullopt;
        column_name = it->second;
    }
    const auto * arrow_field = findField(file_schema, column_name);
    const auto * header_column = header.findByName(column_name);
    /// The values of a dictionary-encoded column are in another type than its indices, which is what the scan compares.
    if (!arrow_field || !header_column || arrow_field->dictionary)
        return std::nullopt;

    DataTypePtr cmp_type = removeNullable(recursiveRemoveLowCardinality(header_column->type));
    if (type_match == TypeMatch::Required && !typesMatchForFilterPushdown(cmp_type, arrow_field->type))
        return std::nullopt;
    if (type_match == TypeMatch::NullPreserving && !conversionPreservesNulls(cmp_type, arrow_field->type))
        return std::nullopt;

    /// When a nullable file column is read as non-nullable, its nulls become default values. The
    /// scan does not know about that substitution: it evaluates the atom on null and drops the row.
    const bool header_nullable = header_column->type->isNullable() || header_column->type->isLowCardinalityNullable();
    if (arrow_field->nullable && !header_nullable)
        return std::nullopt;

    VortexExpressionPtr column = buildVortexExpression(vortex_ffi_expr_column, column_name.c_str());
    if (!column)
        return std::nullopt;

    return ResolvedColumn{std::move(column), arrow_field, std::move(cmp_type)};
}

bool VortexExpressionConverter::typesMatchForFilterPushdown(const DataTypePtr & cmp_type, const ArrowIPC::ArrowType & arrow_type) const
{
    WhichDataType which(cmp_type);
    switch (fileType(arrow_type))
    {
        case FileType::Int8: return which.isInt8();
        case FileType::Int16: return which.isInt16();
        case FileType::Int32: return which.isInt32();
        case FileType::Int64: return which.isInt64();
        /// A `Bool` header over a `U8` file column clamps every non-zero value to 1 when read, so a
        /// comparison on the raw bytes would mean something else.
        case FileType::UInt8: return which.isUInt8() && !isBool(cmp_type);
        /// `Date` is a day number in the same `UInt16` domain, copied 1:1 from a `U16` file column.
        case FileType::UInt16: return which.isUInt16() || which.isDate();
        case FileType::UInt32: return which.isUInt32();
        case FileType::UInt64: return which.isUInt64();
        case FileType::Float: return which.isFloat32();
        case FileType::Double: return which.isFloat64();
        /// A boolean file column always reads as {0, 1}, whatever UInt8 flavor the header uses.
        case FileType::Bool: return which.isUInt8();
        /// The day numbers are copied 1:1 into either header type - a `Date` header is the same
        /// day numbering, only narrower - except under `Saturate`, where out-of-range days are
        /// clamped onto the bounds and an equality on a bound would match rows it should not. In
        /// the other modes an out-of-range day throws, which `keepUndecodableRows` preserves.
        case FileType::Date32:
            return (which.isDate32() || which.isDate())
                && format_settings.date_time_overflow_behavior != FormatSettings::DateTimeOverflowBehavior::Saturate;
        /// The ticks are copied 1:1 when the scales agree; the header's time zone only affects
        /// rendering, not the stored ticks. Any other scale makes the decoder rescale the values.
        case FileType::Timestamp: {
            if (!which.isDateTime64())
                return false;
            auto scale = timestampUnitScale(arrow_type.unit);
            return scale && assert_cast<const DataTypeDateTime64 &>(*cmp_type).getScale() == *scale;
        }
        /// FixedString is excluded: its zero padding makes it order differently from Binary.
        case FileType::String:
        case FileType::Binary: return which.isString();
        default: return false;
    }
}

bool VortexExpressionConverter::conversionPreservesNulls(const DataTypePtr & cmp_type, const ArrowIPC::ArrowType & arrow_type) const
{
    if (typesMatchForFilterPushdown(cmp_type, arrow_type))
        return true;

    /// Any value can be rendered as a string.
    if (isString(cmp_type))
        return true;

    /// An integer cast to another integer wraps around, it does not become NULL.
    switch (fileType(arrow_type))
    {
        case FileType::Bool:
        case FileType::Int8:
        case FileType::Int16:
        case FileType::Int32:
        case FileType::Int64:
        case FileType::UInt8:
        case FileType::UInt16:
        case FileType::UInt32:
        case FileType::UInt64:
            return isNativeInteger(cmp_type) && !isBool(cmp_type);
        default:
            return false;
    }
}

VortexExpressionPtr VortexExpressionConverter::makeLiteral(
    const ArrowIPC::ArrowType & file_type,
    const DataTypePtr & cmp_type,
    const Field & value,
    const DataTypePtr & value_type,
    bool * is_float_zero)
{
    if (is_float_zero)
        *is_float_zero = false;

    /// A comparison with NULL matches nothing; there is no literal to build.
    if (value.isNull())
        return nullptr;

    /// ClickHouse compares a temporal column with a floating-point value, and looks it up in a set
    /// of floating-point keys, as `Float64`, which rounds the column's ticks. The scan would
    /// compare the exact ticks instead and drop rows that only match after the rounding.
    if (isDateOrDate32OrDateTimeOrDateTime64(cmp_type)
        && (value.getType() == Field::Types::Float64 || (value_type && isFloat(removeLowCardinalityAndNullable(value_type)))))
        return nullptr;

    Field converted = value;
    if (!value_type || !value_type->equals(*cmp_type))
    {
        /// Exact: the value converts without loss or not at all. A rounded bound, or a timestamp
        /// cut down to its date, would change which rows the comparison matches.
        converted = tryConvertFieldToTypeExact(value, *cmp_type, value_type.get());
        if (converted.isNull())
            return nullptr;
    }

    auto make_int = [&](FFI_VortexPrimitiveType ptype) -> VortexExpressionPtr
    {
        if (converted.getType() == Field::Types::Int64)
            return buildVortexExpression(vortex_ffi_expr_literal_int, ptype, converted.safeGet<Int64>());
        if (converted.getType() == Field::Types::UInt64)
        {
            UInt64 uint_value = converted.safeGet<UInt64>();
            if (uint_value > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                return nullptr;
            return buildVortexExpression(vortex_ffi_expr_literal_int, ptype, static_cast<Int64>(uint_value));
        }
        return nullptr;
    };

    auto make_uint = [&](FFI_VortexPrimitiveType ptype) -> VortexExpressionPtr
    {
        if (converted.getType() == Field::Types::UInt64)
            return buildVortexExpression(vortex_ffi_expr_literal_uint, ptype, converted.safeGet<UInt64>());
        if (converted.getType() == Field::Types::Int64)
        {
            Int64 int_value = converted.safeGet<Int64>();
            if (int_value < 0)
                return nullptr;
            return buildVortexExpression(vortex_ffi_expr_literal_uint, ptype, static_cast<UInt64>(int_value));
        }
        return nullptr;
    };

    auto make_float = [&](FFI_VortexPrimitiveType ptype) -> VortexExpressionPtr
    {
        if (converted.getType() != Field::Types::Float64)
            return nullptr;
        Float64 float_value = converted.safeGet<Float64>();
        if (!std::isfinite(float_value))
            return nullptr;
        if (float_value == 0)
        {
            float_value = 0.0;
            if (is_float_zero)
                *is_float_zero = true;
        }
        return buildVortexExpression(vortex_ffi_expr_literal_float, ptype, float_value);
    };

    auto make_string = [&](bool is_utf8) -> VortexExpressionPtr
    {
        if (converted.getType() != Field::Types::String)
            return nullptr;
        const auto & string_value = converted.safeGet<String>();
        return buildVortexExpression(
            vortex_ffi_expr_literal_string, reinterpret_cast<const uint8_t *>(string_value.data()), string_value.size(), is_utf8);
    };

    auto make_bool = [&]() -> VortexExpressionPtr
    {
        UInt64 bool_value = 0;
        if (converted.getType() == Field::Types::UInt64 || converted.getType() == Field::Types::Bool)
            bool_value = converted.safeGet<UInt64>();
        else if (converted.getType() == Field::Types::Int64 && converted.safeGet<Int64>() >= 0)
            bool_value = static_cast<UInt64>(converted.safeGet<Int64>());
        else
            return nullptr;
        /// A boolean file column only holds {0, 1}; any other value can never be equal to it, and
        /// as a range bound it degenerates to always/never - not worth a special case.
        if (bool_value > 1)
            return nullptr;
        return buildVortexExpression(vortex_ffi_expr_literal_bool, bool_value == 1);
    };

    auto make_date = [&]() -> VortexExpressionPtr
    {
        /// `Date32` values are day numbers in an `Int64` field, `Date` values day numbers in a
        /// `UInt64` one; the file column counts days from the same epoch either way.
        if (converted.getType() == Field::Types::Int64)
            return buildVortexExpression(vortex_ffi_expr_literal_date, FFI_VortexTimeUnit::Days, converted.safeGet<Int64>());
        if (converted.getType() == Field::Types::UInt64)
        {
            UInt64 day_number = converted.safeGet<UInt64>();
            if (day_number > static_cast<UInt64>(std::numeric_limits<Int32>::max()))
                return nullptr;
            return buildVortexExpression(vortex_ffi_expr_literal_date, FFI_VortexTimeUnit::Days, static_cast<Int64>(day_number));
        }
        return nullptr;
    };

    auto make_timestamp = [&]() -> VortexExpressionPtr
    {
        auto unit = timestampFFIUnit(file_type.unit);
        if (!unit)
            return nullptr;
        /// The ticks are absolute; the literal only has to carry the file column's zone, because
        /// Vortex refuses to compare timestamps whose metadata differs.
        Int64 ticks = 0;
        if (converted.getType() == Field::Types::Decimal64)
            ticks = converted.safeGet<DecimalField<DateTime64>>().getValue().value;
        else if (converted.getType() == Field::Types::UInt64 && isDateTime(cmp_type) && *unit == FFI_VortexTimeUnit::Seconds)
            ticks = static_cast<Int64>(converted.safeGet<UInt64>());
        else
            return nullptr;
        const std::string & timezone = file_type.timezone;
        return buildVortexExpression(vortex_ffi_expr_literal_timestamp, *unit, timezone.empty() ? nullptr : timezone.c_str(), ticks);
    };

    switch (fileType(file_type))
    {
        case FileType::Int8: return make_int(FFI_VortexPrimitiveType::I8);
        case FileType::Int16: return make_int(FFI_VortexPrimitiveType::I16);
        case FileType::Int32: return make_int(FFI_VortexPrimitiveType::I32);
        case FileType::Int64: return make_int(FFI_VortexPrimitiveType::I64);
        case FileType::UInt8: return make_uint(FFI_VortexPrimitiveType::U8);
        case FileType::UInt16: return make_uint(FFI_VortexPrimitiveType::U16);
        case FileType::UInt32: return make_uint(FFI_VortexPrimitiveType::U32);
        case FileType::UInt64: return make_uint(FFI_VortexPrimitiveType::U64);
        case FileType::Float: return make_float(FFI_VortexPrimitiveType::F32);
        case FileType::Double: return make_float(FFI_VortexPrimitiveType::F64);
        case FileType::Bool: return make_bool();
        case FileType::Date32: return make_date();
        case FileType::Timestamp: return make_timestamp();
        case FileType::String: return make_string(/* is_utf8 */ true);
        case FileType::Binary: return make_string(/* is_utf8 */ false);
        default: return nullptr;
    }
}

VortexExpressionPtr VortexExpressionConverter::makeFloatComparison(
    const ResolvedColumn & column,
    FFI_VortexComparisonOperator op,
    VortexExpressionPtr literal,
    bool literal_is_zero,
    bool allow_widening) const
{
    const bool is_range = op != FFI_VortexComparisonOperator::Eq && op != FFI_VortexComparisonOperator::NotEq;
    if (is_range && !allow_widening)
        return nullptr;

    if (!literal_is_zero)
        return buildVortexExpression(vortex_ffi_expr_compare, op, column.expr.get(), literal.get());

    VortexExpressionPtr negative_zero = makeNegativeZero(column.field->type);
    if (!negative_zero)
        return nullptr;

    switch (op)
    {
        /// `literal` is `+0.0`: in the total order `x < +0.0` and `x <= +0.0` hold for both zeros.
        case FFI_VortexComparisonOperator::Lt:
        case FFI_VortexComparisonOperator::Lte:
            return buildVortexExpression(vortex_ffi_expr_compare, op, column.expr.get(), literal.get());
        /// And `x > -0.0` and `x >= -0.0` hold for both zeros.
        case FFI_VortexComparisonOperator::Gt:
        case FFI_VortexComparisonOperator::Gte:
            return buildVortexExpression(vortex_ffi_expr_compare, op, column.expr.get(), negative_zero.get());
        case FFI_VortexComparisonOperator::Eq:
        case FFI_VortexComparisonOperator::NotEq: {
            VortexExpressionPtr equals_positive
                = buildVortexExpression(vortex_ffi_expr_compare, FFI_VortexComparisonOperator::Eq, column.expr.get(), literal.get());
            VortexExpressionPtr equals_negative
                = buildVortexExpression(vortex_ffi_expr_compare, FFI_VortexComparisonOperator::Eq, column.expr.get(), negative_zero.get());
            if (!equals_positive || !equals_negative)
                return nullptr;
            VortexExpressionPtr equals_zero = buildVortexExpression(vortex_ffi_expr_or, equals_positive.get(), equals_negative.get());
            if (!equals_zero || op == FFI_VortexComparisonOperator::Eq)
                return equals_zero;
            return buildVortexExpression(vortex_ffi_expr_not, equals_zero.get());
        }
    }
    return nullptr;
}

VortexExpressionPtr
VortexExpressionConverter::keepUndecodableRows(const ResolvedColumn & column, VortexExpressionPtr atom, bool allow_widening) const
{
    if (!atom)
        return atom;

    auto keep_outside = [&](VortexExpressionPtr min_literal, VortexExpressionPtr max_literal) -> VortexExpressionPtr
    {
        if (!min_literal || !max_literal)
            return nullptr;
        VortexExpressionPtr below
            = buildVortexExpression(vortex_ffi_expr_compare, FFI_VortexComparisonOperator::Lt, column.expr.get(), min_literal.get());
        VortexExpressionPtr above
            = buildVortexExpression(vortex_ffi_expr_compare, FFI_VortexComparisonOperator::Gt, column.expr.get(), max_literal.get());
        if (!below || !above)
            return nullptr;
        VortexExpressionPtr undecodable = buildVortexExpression(vortex_ffi_expr_or, below.get(), above.get());
        if (!undecodable)
            return nullptr;
        return buildVortexExpression(vortex_ffi_expr_or, atom.get(), undecodable.get());
    };

    /// A `DateTime` reads the seconds of a timestamp as they are only within its `UInt32` range.
    if (fileType(column.field->type) == FileType::Timestamp && isDateTime(column.cmp_type))
    {
        if (!allow_widening)
            return nullptr;
        const String & timezone = column.field->type.timezone;
        const char * timezone_name = timezone.empty() ? nullptr : timezone.c_str();
        return keep_outside(
            buildVortexExpression(vortex_ffi_expr_literal_timestamp, FFI_VortexTimeUnit::Seconds, timezone_name, Int64{0}),
            buildVortexExpression(
                vortex_ffi_expr_literal_timestamp, FFI_VortexTimeUnit::Seconds, timezone_name, Int64{std::numeric_limits<UInt32>::max()}));
    }

    if (fileType(column.field->type) != FileType::Date32
        || format_settings.date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate)
        return atom;

    /// The same bounds as in `readColumnWithDate32Data`.
    WhichDataType which(column.cmp_type);
    Int64 min_day = 0;
    Int64 max_day = 0;
    if (which.isDate())
        max_day = DATE_LUT_MAX_DAY_NUM;
    else if (which.isDate32())
    {
        min_day = DATE_LUT_MIN_EXTEND_DAY_NUM;
        max_day = DATE_LUT_MAX_EXTEND_DAY_NUM;
    }
    /// A number is read as the raw day number, which cannot be out of range.
    else if (isNumber(column.cmp_type))
        return atom;
    /// `DateTime` and `DateTime64` headers have ranges of their own; only `IS NULL`, which does
    /// not require the types to match, gets here with them.
    else
        return nullptr;

    if (!allow_widening)
        return nullptr;

    return keep_outside(
        buildVortexExpression(vortex_ffi_expr_literal_date, FFI_VortexTimeUnit::Days, min_day),
        buildVortexExpression(vortex_ffi_expr_literal_date, FFI_VortexTimeUnit::Days, max_day));
}

VortexExpressionPtr VortexExpressionConverter::tryConvertTopKThreshold(const FormatTopKFilterInfo & top_k_filter) const
{
    const auto & tracker = top_k_filter.threshold_tracker;
    const auto * header_column = header.findByName(top_k_filter.column_name);
    const auto * field = findField(file_schema, top_k_filter.column_name);
    /// The scan drops the nulls, which the sort places by `NULLS FIRST/LAST`.
    if (!header_column || !field || field->nullable || field->dictionary)
        return nullptr;
    /// Floating-point values the scan orders differently, see `makeFloatComparison`.
    const DataTypePtr & type = header_column->type;
    if (!type->equals(*tracker->getDataType()) || !(isNativeInteger(type) || isDateOrDate32OrDateTimeOrDateTime64(type)))
        return nullptr;
    const bool date_time_seconds = isDateTime(type) && fileType(field->type) == FileType::Timestamp
        && field->type.unit == ArrowIPC::flatbuf::TimeUnit_SECOND;
    if (!date_time_seconds && !typesMatchForFilterPushdown(type, field->type))
        return nullptr;

    ResolvedColumn column{buildVortexExpression(vortex_ffi_expr_column, field->name.c_str()), field, type};
    VortexExpressionPtr prototype = makeLiteral(field->type, type, type->getDefault(), type);
    if (!column.expr || !prototype)
        return nullptr;

    /// Owned by the expression, which can outlive the reader.
    struct Threshold
    {
        TopKThresholdTrackerPtr tracker;
        ArrowIPC::ArrowType file_type;
        DataTypePtr type;
    };
    auto value = [](void * context) noexcept -> FFI_VortexExpression *
    {
        const auto & threshold = *static_cast<const Threshold *>(context);
        if (!threshold.tracker->isSet())
            return nullptr;
        try
        {
            return makeLiteral(threshold.file_type, threshold.type, threshold.tracker->getValue(), threshold.type).release();
        }
        catch (...)
        {
            /// Ok: an exception cannot unwind through the Rust frames of the scan, and without a value it keeps every row.
            return nullptr;
        }
    };
    auto release = [](void * context) noexcept { delete static_cast<Threshold *>(context); };

    /// Ties are kept: a later sort column or the group of an aggregation can still take them.
    const auto op = tracker->getDirection() == 1 ? FFI_VortexComparisonOperator::Lte : FFI_VortexComparisonOperator::Gte;
    VortexExpressionPtr comparison = buildVortexExpression(
        vortex_ffi_expr_dynamic_compare, op, column.expr.get(), prototype.get(), value, release, new Threshold{tracker, field->type, type});
    return keepUndecodableRows(column, std::move(comparison), /* allow_widening */ true);
}

VortexExpressionPtr VortexExpressionConverter::convertAnd(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const
{
    /// Dropping a conjunct only lets more rows through, so a partially translated AND is still
    /// sound where widening is allowed.
    VortexExpressionPtr result;
    for (size_t i = 0, arguments = node.getArgumentsSize(); i < arguments; ++i)
    {
        auto child = tryConvert(node.getArgumentAt(i), allow_widening);
        if (!child)
        {
            if (allow_widening)
                continue;
            return nullptr;
        }
        if (result)
            result = buildVortexExpression(vortex_ffi_expr_and, result.get(), child.get());
        else
            result = std::move(child);
    }
    return result;
}

VortexExpressionPtr VortexExpressionConverter::convertOr(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const
{
    /// Dropping a disjunct would lose rows, so every one has to translate. Each may itself be
    /// widened: a wider disjunct only widens the OR.
    VortexExpressionPtr result;
    for (size_t i = 0, arguments = node.getArgumentsSize(); i < arguments; ++i)
    {
        auto child = tryConvert(node.getArgumentAt(i), allow_widening);
        if (!child)
            return nullptr;
        if (result)
            result = buildVortexExpression(vortex_ffi_expr_or, result.get(), child.get());
        else
            result = std::move(child);
    }
    return result;
}

VortexExpressionPtr VortexExpressionConverter::convertNot(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const
{
    if (node.getArgumentsSize() != 1)
        return nullptr;
    /// NOT of a widened subtree would lose rows, so below this point everything has to translate
    /// exactly. `allow_widening` never becomes true again: a second NOT underneath would have been
    /// folded away by the inversion push-down.
    (void)allow_widening;
    auto child = tryConvert(node.getArgumentAt(0), /* allow_widening */ false);
    if (!child)
        return nullptr;
    return buildVortexExpression(vortex_ffi_expr_not, child.get());
}

VortexExpressionPtr VortexExpressionConverter::convertComparison(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const
{
    if (node.getArgumentsSize() != 2)
        return nullptr;

    auto op = comparisonOperatorFromFunctionName(node.getFunctionName());
    if (!op)
        return nullptr;

    auto lhs = node.getArgumentAt(0);
    auto rhs = node.getArgumentAt(1);

    Field value;
    DataTypePtr value_type;
    const RPNBuilderTreeNode * column_node = nullptr;
    if (rhs.isConstant() && rhs.tryGetConstant(value, value_type))
        column_node = &lhs;
    else if (lhs.isConstant() && lhs.tryGetConstant(value, value_type))
    {
        column_node = &rhs;
        *op = mirrorComparisonOperator(*op);
    }
    else
        return nullptr;

    auto column = resolveColumn(*column_node, TypeMatch::Required);
    if (!column)
        return nullptr;

    /// A `FixedString` constant compares with zero padding: `'a'` equals `toFixedString('a', 2)`,
    /// and so does `'a\0'` equal `toFixedString('a', 1)`. The scan compares the bytes as they are.
    /// A `String` column against a constant of another type is not compared as strings either.
    const DataTypePtr constant_type = value_type ? removeLowCardinalityAndNullable(value_type) : nullptr;
    if (constant_type && (isFixedString(constant_type) || (isString(column->cmp_type) && !isString(constant_type))))
        return nullptr;

    /// A string constant compared with a column of another type is parsed the way the comparison
    /// parses it, with `cast_string_to_date_time_mode` rather than the default parsing: the two read
    /// `'20200101'` as different timestamps. A string the comparison cannot parse is not pushed.
    if (constant_type && isString(constant_type) && !isString(column->cmp_type))
    {
        value = tryConvertFieldToType(value, *column->cmp_type, constant_type.get(), comparison_format_settings);
        if (value.isNull())
            return nullptr;
        value_type = column->cmp_type;
    }

    bool literal_is_float_zero = false;
    auto literal = makeLiteral(column->field->type, column->cmp_type, value, value_type, &literal_is_float_zero);
    if (!literal)
        return nullptr;

    if (isFloat(column->cmp_type))
        return makeFloatComparison(*column, *op, std::move(literal), literal_is_float_zero, allow_widening);

    return keepUndecodableRows(
        *column, buildVortexExpression(vortex_ffi_expr_compare, *op, column->expr.get(), literal.get()), allow_widening);
}

VortexExpressionPtr VortexExpressionConverter::convertEmpty(const RPNBuilderFunctionTreeNode & node, bool /* allow_widening */) const
{
    if (node.getArgumentsSize() != 1)
        return nullptr;

    /// `empty` and `notEmpty` also take arrays, maps and UUIDs; only for a `String` is the empty
    /// value the empty string. A NULL string gives NULL either way, which the scan drops too.
    auto column = resolveColumn(node.getArgumentAt(0), TypeMatch::Required);
    if (!column || !isString(column->cmp_type))
        return nullptr;

    auto literal = makeLiteral(column->field->type, column->cmp_type, Field(String()), make_intrusive<DataTypeString>());
    if (!literal)
        return nullptr;

    const auto op = node.getFunctionName() == "empty" ? FFI_VortexComparisonOperator::Eq : FFI_VortexComparisonOperator::NotEq;
    return buildVortexExpression(vortex_ffi_expr_compare, op, column->expr.get(), literal.get());
}

VortexExpressionPtr VortexExpressionConverter::convertIsNull(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const
{
    if (node.getArgumentsSize() != 1)
        return nullptr;
    /// Null-ness does not compare values, so the value sets do not have to match.
    auto column = resolveColumn(node.getArgumentAt(0), TypeMatch::NullPreserving);
    if (!column)
        return nullptr;
    return keepUndecodableRows(*column, buildVortexExpression(vortex_ffi_expr_is_null, column->expr.get()), allow_widening);
}

VortexExpressionPtr VortexExpressionConverter::convertIsNotNull(const RPNBuilderFunctionTreeNode & node, bool /* allow_widening */) const
{
    if (node.getArgumentsSize() != 1)
        return nullptr;
    auto column = resolveColumn(node.getArgumentAt(0), TypeMatch::NullPreserving);
    if (!column)
        return nullptr;
    VortexExpressionPtr null_check = buildVortexExpression(vortex_ffi_expr_is_null, column->expr.get());
    return buildVortexExpression(vortex_ffi_expr_not, null_check.get());
}

VortexExpressionPtr VortexExpressionConverter::convertIn(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const
{
    if (node.getArgumentsSize() != 2)
        return nullptr;

    const std::string function_name = node.getFunctionName();
    const bool negated = function_name == "notIn" || function_name == "globalNotIn";

    auto column = resolveColumn(node.getArgumentAt(0), TypeMatch::Required);
    if (!column)
        return nullptr;

    /// The discipline of `KeyCondition`: only inspect a set that is already built - forcing one
    /// here would execute an `IN` subquery from inside a format reader - and only then materialize
    /// its ordered elements, which is cheap for a built set.
    auto future_set = node.getArgumentAt(1).tryGetPreparedSet();
    if (!future_set)
        return nullptr;
    /// A set backed by a `Set` table can still grow while the query runs, and the `in` above the
    /// scan sees the live set: a snapshot pushed into the scan would drop rows that the final
    /// filter accepts after a concurrent insert.
    if (future_set->isMutableDuringQuery())
        return nullptr;
    auto built_set = future_set->get();
    if (!built_set)
        return nullptr;
    const size_t set_size = built_set->getTotalRowCount();
    const bool use_list = useListContains(fileType(column->field->type), set_size);
    if (set_size == 0 || set_size > (use_list ? MAX_PUSHED_DOWN_SET_SIZE : MAX_PUSHED_DOWN_EQUALITY_CHAIN_SIZE))
        return nullptr;

    auto prepared_set = future_set->buildOrderedSetInplace(node.getContext());
    if (!prepared_set || !prepared_set->hasExplicitSetElements())
        return nullptr;

    const Columns set_elements = prepared_set->getSetElements();
    const DataTypes & set_types = prepared_set->getElementsTypes();
    /// Only single-column sets: the multi-column `(a, b) IN (...)` shapes have no column to
    /// compare, and their partially-collapsed forms are exactly where widening goes wrong.
    if (set_elements.size() != 1 || set_types.size() != 1)
        return nullptr;

    /// `Set::execute` converts the column to the type of the keys, while the literals below convert
    /// the keys to the type of the column. The two agree only when the conversion of the column is
    /// injective, and a key that converts back exactly does not prove that: a numeric row `1` is
    /// looked up as the string `'1'` and misses the key `'01'`, which parses to the literal `1`; a
    /// `String` row `'a'` is padded to match the `FixedString(2)` key `'a\0'`; a `UInt8` row `2`
    /// becomes `true` and matches a `Bool` key that is the literal `1`; a `DateTime` row at noon is
    /// cut down to a `Date` key. So only keys of the column's own type are pushed, and integer keys
    /// for an integer column, which `Set::execute` converts exactly or not at all.
    const DataTypePtr key_type = removeLowCardinalityAndNullable(set_types.front());
    const auto is_plain_integer = [](const DataTypePtr & type) { return isInteger(type) && !isBool(type); };
    /// `Bool` is checked apart because it `equals` `UInt8`.
    if (isBool(key_type) != isBool(column->cmp_type)
        || (!key_type->equals(*column->cmp_type) && !(is_plain_integer(key_type) && is_plain_integer(column->cmp_type))))
        return nullptr;

    const IColumn & elements = *set_elements.front();
    /// `literals` owns the elements of the list, `elements_of_list` points to them.
    VectorWithMemoryTracking<VortexExpressionPtr> literals;
    VectorWithMemoryTracking<const FFI_VortexExpression *> elements_of_list;
    literals.reserve(set_size + 1);
    elements_of_list.reserve(set_size + 1);
    auto add_to_list = [&](VortexExpressionPtr literal)
    {
        elements_of_list.push_back(literal.get());
        literals.push_back(std::move(literal));
    };
    bool has_float_zero = false;
    VortexExpressionPtr result;
    for (size_t i = 0, elements_size = elements.size(); i < elements_size; ++i)
    {
        const Field element = elements[i];
        /// With `transform_null_in = 0` (`in`, not `nullIn`) a NULL element matches no row on
        /// either side, so it may be skipped exactly.
        if (element.isNull())
            continue;
        bool literal_is_float_zero = false;
        auto literal = makeLiteral(column->field->type, column->cmp_type, element, set_types.front(), &literal_is_float_zero);
        if (!literal)
            return nullptr;
        /// Vortex finds a floating-point value only by its bits, so a zero key, which is `+0.0`, has
        /// to match `-0.0` too. Whether `-0.0` finds the key `0` in `Set` depends on how the set
        /// hashes and compares its keys: matching both zeros keeps every row either way, but is
        /// exact neither way.
        if (literal_is_float_zero && (negated || !allow_widening))
            return nullptr;
        if (!use_list)
        {
            auto equals = literal_is_float_zero
                ? makeFloatComparison(*column, FFI_VortexComparisonOperator::Eq, std::move(literal), true, allow_widening)
                : buildVortexExpression(vortex_ffi_expr_compare, FFI_VortexComparisonOperator::Eq, column->expr.get(), literal.get());
            if (!equals)
                return nullptr;
            result = result ? buildVortexExpression(vortex_ffi_expr_or, result.get(), equals.get()) : std::move(equals);
            continue;
        }
        if (!literal_is_float_zero)
        {
            add_to_list(std::move(literal));
            continue;
        }
        if (has_float_zero)
            continue;
        has_float_zero = true;
        auto negative_zero = makeNegativeZero(column->field->type);
        if (!negative_zero)
            return nullptr;
        add_to_list(std::move(literal));
        add_to_list(std::move(negative_zero));
    }
    if (use_list)
        result = buildVortexExpression(
            vortex_ffi_expr_list_contains, column->expr.get(), elements_of_list.data(), elements_of_list.size());
    if (!result)
        return nullptr;
    if (negated)
        result = buildVortexExpression(vortex_ffi_expr_not, result.get());
    return keepUndecodableRows(*column, std::move(result), allow_widening);
}

VortexExpressionPtr
VortexExpressionConverter::makePrefixRange(const ResolvedColumn & column, const String & prefix, bool allow_widening) const
{
    auto left_literal = makeLiteral(column.field->type, column.cmp_type, Field(prefix), make_intrusive<DataTypeString>());
    if (!left_literal)
        return nullptr;
    VortexExpressionPtr left_bound
        = buildVortexExpression(vortex_ffi_expr_compare, FFI_VortexComparisonOperator::Gte, column.expr.get(), left_literal.get());
    if (!left_bound)
        return nullptr;

    const String right = firstStringThatIsGreaterThanAllStringsWithPrefix(prefix);
    /// No string is greater than this prefix, so the left bound alone is already exact.
    if (right.empty())
        return left_bound;

    auto right_literal = makeLiteral(column.field->type, column.cmp_type, Field(right), make_intrusive<DataTypeString>());
    if (right_literal)
    {
        VortexExpressionPtr right_bound
            = buildVortexExpression(vortex_ffi_expr_compare, FFI_VortexComparisonOperator::Lt, column.expr.get(), right_literal.get());
        if (!right_bound)
            return nullptr;
        return buildVortexExpression(vortex_ffi_expr_and, left_bound.get(), right_bound.get());
    }

    /// The bumped last byte of the right bound may not be valid UTF-8 for a `Utf8` file column.
    /// Keeping just the left bound widens the range, which is only allowed in a positive position.
    if (allow_widening)
        return left_bound;
    return nullptr;
}

VortexExpressionPtr VortexExpressionConverter::convertLike(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const
{
    if (node.getArgumentsSize() != 2)
        return nullptr;

    Field pattern;
    DataTypePtr pattern_type;
    if (!node.getArgumentAt(1).tryGetConstant(pattern, pattern_type) || pattern.getType() != Field::Types::String)
        return nullptr;

    auto column = resolveColumn(node.getArgumentAt(0), TypeMatch::Required);
    if (!column)
        return nullptr;

    auto prefix = extractFixedPrefixFromLikePattern(pattern.safeGet<String>(), /* requires_perfect_prefix */ false);

    /// A pattern without wildcards is an equality.
    if (prefix.is_exact)
    {
        auto literal = makeLiteral(column->field->type, column->cmp_type, Field(prefix.prefix), make_intrusive<DataTypeString>());
        if (!literal)
            return nullptr;
        return buildVortexExpression(vortex_ffi_expr_compare, FFI_VortexComparisonOperator::Eq, column->expr.get(), literal.get());
    }

    if (prefix.prefix.empty())
        return nullptr;

    /// A perfect prefix (`'foo%'`) makes the range exact; an imperfect one (`'foo%bar'`) makes it
    /// an over-approximation, which is only sound where widening is allowed.
    if (!prefix.is_perfect && !allow_widening)
        return nullptr;

    return makePrefixRange(*column, prefix.prefix, allow_widening);
}

VortexExpressionPtr VortexExpressionConverter::convertNotLike(const RPNBuilderFunctionTreeNode & node, bool /* allow_widening */) const
{
    if (node.getArgumentsSize() != 2)
        return nullptr;

    Field pattern;
    DataTypePtr pattern_type;
    if (!node.getArgumentAt(1).tryGetConstant(pattern, pattern_type) || pattern.getType() != Field::Types::String)
        return nullptr;

    auto column = resolveColumn(node.getArgumentAt(0), TypeMatch::Required);
    if (!column)
        return nullptr;

    /// The negation is exact only when the prefix describes the pattern exactly, so an imperfect
    /// prefix yields nothing here.
    auto prefix = extractFixedPrefixFromLikePattern(pattern.safeGet<String>(), /* requires_perfect_prefix */ true);

    if (prefix.is_exact)
    {
        auto literal = makeLiteral(column->field->type, column->cmp_type, Field(prefix.prefix), make_intrusive<DataTypeString>());
        if (!literal)
            return nullptr;
        return buildVortexExpression(vortex_ffi_expr_compare, FFI_VortexComparisonOperator::NotEq, column->expr.get(), literal.get());
    }

    if (prefix.prefix.empty())
        return nullptr;
    chassert(prefix.is_perfect);

    auto range = makePrefixRange(*column, prefix.prefix, /* allow_widening */ false);
    if (!range)
        return nullptr;
    return buildVortexExpression(vortex_ffi_expr_not, range.get());
}

VortexExpressionPtr VortexExpressionConverter::convertStartsWith(const RPNBuilderFunctionTreeNode & node, bool allow_widening) const
{
    if (node.getArgumentsSize() != 2)
        return nullptr;

    Field prefix;
    DataTypePtr prefix_type;
    if (!node.getArgumentAt(1).tryGetConstant(prefix, prefix_type) || prefix.getType() != Field::Types::String)
        return nullptr;
    const String & prefix_string = prefix.safeGet<String>();
    if (prefix_string.empty())
        return nullptr;

    auto column = resolveColumn(node.getArgumentAt(0), TypeMatch::Required);
    if (!column)
        return nullptr;

    return makePrefixRange(*column, prefix_string, allow_widening);
}

VortexExpressionPtr VortexExpressionConverter::convertBareBooleanColumn(const RPNBuilderTreeNode & node) const
{
    auto column = resolveColumn(node, TypeMatch::Required);
    /// Only a boolean column may be a filter by itself; for any other type the engine tests
    /// truthiness, which a Vortex filter expression does not.
    if (!column || fileType(column->field->type) != FileType::Bool)
        return nullptr;
    return std::move(column->expr);
}

}

#endif
