#include <Functions/FunctionFactory.h>
#include <Functions/FunctionResultSetting.h>
#include <Formats/FormatSettings.h>
#include <Functions/CastOverloadResolver.h>
#include <base/defines.h>
#include <Functions/FunctionHelpers.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/TypeTree.h>
#include <Columns/ColumnString.h>
#include <Core/Settings.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Interpreters/Context.h>
#include <Common/DateLUTImpl.h>


namespace DB
{
namespace Setting
{
    extern const SettingsAggregateFunctionInputFormat aggregate_function_input_format;
    extern const SettingsBool allow_special_bool_values_inside_variant;
    extern const SettingsString bool_false_representation;
    extern const SettingsString bool_true_representation;
    extern const SettingsBool cast_ipv4_ipv6_default_on_conversion_error;
    extern const SettingsBool cast_keep_nullable;
    extern const SettingsDateTimeInputFormat cast_string_to_date_time_mode;
    extern const SettingsBool cast_string_to_dynamic_use_inference;
    extern const SettingsBool cast_string_to_variant_use_inference;
    extern const SettingsBool check_conversion_from_numbers_to_enum;
    extern const SettingsBool date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands;
    extern const SettingsDateTimeInputFormat date_time_input_format;
    extern const SettingsDateTimeOutputFormat date_time_output_format;
    extern const SettingsDateTimeOverflowBehavior date_time_overflow_behavior;
    extern const SettingsBool input_format_ipv4_default_on_conversion_error;
    extern const SettingsBool input_format_ipv6_default_on_conversion_error;
    extern const SettingsBool input_format_json_try_infer_numbers_from_strings;
    extern const SettingsBool input_format_null_as_default;
    extern const SettingsBool input_format_read_datetime_number_as_raw_value;
    extern const SettingsBool allow_simdjson;
    extern const SettingsBool input_format_try_infer_dates;
    extern const SettingsBool input_format_try_infer_datetimes;
    extern const SettingsBool input_format_try_infer_datetimes_only_datetime64;
    extern const SettingsBool input_format_try_infer_exponent_floats;
    extern const SettingsBool input_format_try_infer_integers;
    extern const SettingsBool input_format_try_infer_variants;
    extern const SettingsBool input_format_tsv_enum_as_number;
    extern const SettingsBool input_format_tsv_use_best_effort_in_schema_inference;
    extern const SettingsIntervalOutputFormat interval_output_format;
    extern const SettingsBool json_type_escape_dots_in_keys;
    extern const SettingsBool json_use_optimized_type_conversion;
    JSON_WRITING_RESULT_SETTINGS(DECLARE_JSON_WRITING_RESULT_SETTING)
    extern const SettingsBool type_json_skip_null_typed_paths;
    extern const SettingsBool type_json_skip_duplicated_paths;
    extern const SettingsBool type_json_allow_duplicated_key_with_literal_and_nested_object;
    extern const SettingsBool type_json_skip_duplicate_key_detection;
    extern const SettingsUInt64 input_format_json_max_depth;
    extern const SettingsUInt64Auto max_dynamic_subcolumns_in_json_type_parsing;
    extern const SettingsBool input_format_json_infer_incomplete_types_as_strings;
    extern const SettingsBool input_format_json_infer_array_of_dynamic_from_array_of_different_types;
    JSON_INFERENCE_RESULT_SETTINGS(DECLARE_RESULT_SETTING)
    extern const SettingsBool output_format_always_write_decimal_point_in_float_and_decimal;
    extern const SettingsBool output_format_decimal_trailing_zeros;
    extern const SettingsUInt64 output_format_float_precision;
    extern const SettingsBool output_format_trim_fixed_string;
    extern const SettingsBool output_format_values_escape_quote_with_quote;
    extern const SettingsBool precise_float_parsing;
    extern const SettingsTimezone session_timezone;
    extern const SettingsUInt64Auto schema_inference_make_columns_nullable;
    extern const SettingsBool type_json_skip_invalid_typed_paths;
    extern const SettingsBool type_json_use_partial_match_to_skip_paths_by_regexp;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int TYPE_MISMATCH;
}

/// accurateCastOrNull wraps the result in Nullable to represent conversion failures.
/// Types that cannot be inside Nullable (Array, Map, etc.) are not supported.
/// The nested elements need to be Nullable-capable so that we can propagate NULLs which tell
/// us whether the conversion is accurate or not.
/// This check walks Tuple elements recursively to also reject cases like
/// Tuple(Array(UInt8)) where the unsupported type is nested inside a Tuple.
/// Returns the first unsupported nested type, or nullptr when the target is supported.
static DataTypePtr findUnsupportedTypeForAccurateCastOrNull(const DataTypePtr & type)
{
    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        for (const auto & element : tuple_type->getElements())
        {
            if (auto unsupported = findUnsupportedTypeForAccurateCastOrNull(element))
                return unsupported;
        }
        return nullptr;
    }

    if (type->isNullable())
        return findUnsupportedTypeForAccurateCastOrNull(removeNullable(type));

    if (!type->canBeInsideNullable() && !canContainNull(*type))
        return type;

    return nullptr;
}

bool canBeAccurateCastOrNullTarget(const DataTypePtr & type)
{
    /// The cast wraps its target in Nullable to report a failure, so a target that cannot itself be
    /// inside Nullable is refused even when it can hold a NULL of its own.
    if (!type->isNullable() && !type->canBeInsideNullable())
        return false;

    return findUnsupportedTypeForAccurateCastOrNull(type) == nullptr;
}

std::optional<VectorWithMemoryTracking<std::optional<size_t>>> tryGetTupleCastElementPositions(
    const DataTypeTuple & from, const DataTypeTuple & to, TupleElementsMatching matching)
{
    if (from.hasExplicitNames() && to.hasExplicitNames())
    {
        auto positions = from.matchElementsByName(to, matching == TupleElementsMatching::ByNameCaseInsensitive);
        if (matching != TupleElementsMatching::Default
            || std::ranges::any_of(positions, [](const auto & position) { return position.has_value(); }))
            return positions;
    }

    if (from.getElements().size() != to.getElements().size())
        return std::nullopt;

    VectorWithMemoryTracking<std::optional<size_t>> positions;
    positions.reserve(to.getElements().size());
    for (size_t i = 0; i < to.getElements().size(); ++i)
        positions.emplace_back(i);
    return positions;
}

VectorWithMemoryTracking<std::optional<size_t>> getTupleCastElementPositions(
    const DataTypeTuple & from, const DataTypeTuple & to, TupleElementsMatching matching)
{
    auto positions = tryGetTupleCastElementPositions(from, to, matching);
    if (!positions)
        throw Exception(ErrorCodes::TYPE_MISMATCH, "CAST AS Tuple can only be performed between tuple types "
                        "with the same number of elements or from String.\nLeft type: {}, right type: {}",
                        from.getName(), to.getName());
    return std::move(*positions);
}

static void validateNestedTypesForAccurateCastOrNull(const DataTypePtr & type)
{
    if (auto unsupported = findUnsupportedTypeForAccurateCastOrNull(type))
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Type {} is not supported for accurateCastOrNull because it cannot be inside Nullable",
            unsupported->getName());
}

struct FunctionConvertSettings;
using FunctionConvertSettingsPtr = std::shared_ptr<const FunctionConvertSettings>;

FunctionConvertSettingsPtr createFunctionConvertSettings(
    const ContextPtr & context,
    FormatSettings::DateTimeOverflowBehavior date_time_overflow_behavior,
    const InternalCastSettings & internal_settings = {});

FunctionBasePtr createFunctionBaseCast(
    const FunctionConvertSettingsPtr & settings,
    const char * name,
    const ColumnsWithTypeAndName & arguments,
    const DataTypePtr & return_type,
    const std::optional<CastDiagnostic> & diagnostic,
    CastType cast_type,
    bool nulls_from_source_only);

/// If `target` is a `DateTime` or `DateTime64` (possibly wrapped in `Nullable` and/or `LowCardinality`)
/// without an explicit time zone, return a copy of it with the given time zone substituted.
/// Otherwise return `target` unchanged.
static DataTypePtr substituteTimeZoneInDateTimeType(const DataTypePtr & target, const String & timezone)
{
    if (timezone.empty())
        return target;

    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(target.get()))
    {
        auto nested = substituteTimeZoneInDateTimeType(nullable_type->getNestedType(), timezone);
        if (nested.get() == nullable_type->getNestedType().get())
            return target;
        return make_intrusive<DataTypeNullable>(nested);
    }

    if (const auto * lc_type = typeid_cast<const DataTypeLowCardinality *>(target.get()))
    {
        auto nested = substituteTimeZoneInDateTimeType(lc_type->getDictionaryType(), timezone);
        if (nested.get() == lc_type->getDictionaryType().get())
            return target;
        return make_intrusive<DataTypeLowCardinality>(nested);
    }

    if (const auto * dt_type = typeid_cast<const DataTypeDateTime *>(target.get()))
    {
        if (dt_type->hasExplicitTimeZone())
            return target;
        return make_intrusive<DataTypeDateTime>(timezone);
    }

    if (const auto * dt64_type = typeid_cast<const DataTypeDateTime64 *>(target.get()))
    {
        if (dt64_type->hasExplicitTimeZone())
            return target;
        return make_intrusive<DataTypeDateTime64>(dt64_type->getScale(), timezone);
    }

    return target;
}

/// Extract the explicit time zone of the source argument's `DateTime` or `DateTime64` type,
/// looking through `Nullable` and `LowCardinality` wrappers. Returns an empty string if the
/// source has no explicit time zone or is not a date-time type.
static String getExplicitTimeZoneOfDateTimeArgument(const DataTypePtr & source)
{
    DataTypePtr unwrapped = removeNullable(recursiveRemoveLowCardinality(source));

    if (const auto * dt = typeid_cast<const DataTypeDateTime *>(unwrapped.get()))
        return dt->hasExplicitTimeZone() ? dt->getTimeZone().getTimeZone() : String();

    if (const auto * dt64 = typeid_cast<const DataTypeDateTime64 *>(unwrapped.get()))
        return dt64->hasExplicitTimeZone() ? dt64->getTimeZone().getTimeZone() : String();

    return {};
}

/** CastInternal does not preserve nullability of the data type,
  * i.e. CastInternal(toNullable(toInt8(1)) as Int32) will be Int32(1).
  *
  * Cast preserves nullability according to setting `cast_keep_nullable`,
  * i.e. Cast(toNullable(toInt8(1)) as Int32) will be Nullable(Int32(1)) if `cast_keep_nullable` == 1.
  */
class CastOverloadResolverImpl final : public IFunctionOverloadResolver
{
public:
    static const char * getNameImpl(CastType cast_type, bool internal)
    {
        if (cast_type == CastType::accurate)
            return "accurateCast";
        if (cast_type == CastType::accurateOrNull)
            return "accurateCastOrNull";
        if (internal)
            return "_CAST";
        return "CAST";
    }

    String getName() const override
    {
        return getNameImpl(cast_type, internal);
    }

    size_t getNumberOfArguments() const override { return 2; }

    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

    /// Documentation-only, and intentionally so: CAST is where a declarative signature stops being
    /// a reasonable fit. Its result type is parsed from the const type-name argument
    /// (`typeFromString`), but `getReturnTypeImpl` then applies rules that are not type-level:
    ///   - `validateDataType` rejects "suspicious" target types based on query settings
    ///     (`allow_suspicious_low_cardinality_types`, fixed-string sizes, ...) — a settings-driven
    ///     validation, not a type computation;
    ///   - three cast-type variants (plain / accurate / accurateOrNull) plus the internal `_CAST`
    ///     differ in Nullable behavior, with `accurateOrNull` wrapping only when the target cannot
    ///     already contain NULL (and an extra nested-type validation);
    ///   - `cast_keep_nullable` wraps the result in Nullable depending on the source's nullability;
    ///   - the source time zone is substituted into a tz-less DateTime/DateTime64 target.
    /// Expressing this would require moving the settings-driven validations into the signature
    /// machinery (they cannot be), so the legacy `getReturnTypeImpl` stays authoritative and the
    /// signature is never applied by the framework. The signature string is therefore purely
    /// descriptive; we still make it as informative as possible — `(Any, const t String) ->
    /// typeFromString(t)` documents that the result type is the one named by the const second
    /// argument. It is only rendered (e.g. in `system.functions`), never evaluated, so it does not
    /// matter that CAST-as-overload-resolver would reach type deduction through the types-only path
    /// where the const value is unavailable.
    String getSignatureString() const override
    {
        return "(Any, const t String) -> typeFromString(t)";
    }

    explicit CastOverloadResolverImpl(ContextPtr context_, CastType cast_type_, bool internal_, std::optional<CastDiagnostic> diagnostic_, bool keep_nullable_, const DataTypeValidationSettings & data_type_validation_settings_)
        : cast_type(cast_type_)
        , internal(internal_)
        , diagnostic(std::move(diagnostic_))
        , keep_nullable(keep_nullable_)
        , data_type_validation_settings(data_type_validation_settings_)
        , convert_settings(createFunctionConvertSettings(context_, FormatSettings::DateTimeOverflowBehavior::Ignore))
    {
    }

    static FunctionOverloadResolverPtr create(ContextPtr context_, CastType cast_type, bool internal, std::optional<CastDiagnostic> diagnostic)
    {
        if (internal)
            return std::make_unique<CastOverloadResolverImpl>(context_, cast_type, internal, diagnostic, false /*keep_nullable*/, DataTypeValidationSettings{});

        const auto & settings_ref = context_->getSettingsRef();
        DataTypeValidationSettings validation_settings(settings_ref);
        /// A `CAST` of a stored definition (a key, an index, a TTL) keeps the version it spells,
        /// and a DDL worker replays what its initiator accepted.
        if (!context_->shouldCheckAggregateFunctionsAgainstSettings() || context_->isDDLOrOnClusterInternal())
            validation_settings.allow_suspicious_aggregate_function_version_0 = true;
        return std::make_unique<CastOverloadResolverImpl>(
            context_, cast_type, internal, diagnostic, settings_ref[Setting::cast_keep_nullable], validation_settings);
    }

    static FunctionBasePtr createInternalCast(
        ColumnWithTypeAndName from,
        DataTypePtr to,
        CastType cast_type,
        std::optional<CastDiagnostic> diagnostic,
        ContextPtr context_,
        const InternalCastSettings & internal_settings,
        bool nulls_from_source_only)
    {
        if (cast_type == CastType::accurateOrNull && !canContainNull(*to))
        {
            validateNestedTypesForAccurateCastOrNull(to);
            to = makeNullable(to);
        }

        ColumnsWithTypeAndName arguments;
        arguments.emplace_back(std::move(from));
        arguments.emplace_back().type = make_intrusive<DataTypeString>();

        return createFunctionBaseCast(
            createFunctionConvertSettings(context_, FormatSettings::DateTimeOverflowBehavior::Saturate, internal_settings),
            getNameImpl(cast_type, true), arguments, to, diagnostic, cast_type, nulls_from_source_only);
    }

protected:
    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type) const override
    {
        return createFunctionBaseCast(
            convert_settings,
            getNameImpl(cast_type, internal),
            arguments,
            return_type,
            diagnostic,
            cast_type,
            /*nulls_from_source_only=*/ false);
    }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        const auto & column = arguments.back().column;
        if (!column)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Second argument to {} must be a constant string describing type. "
                "Instead there is non-constant column of type {}", getName(), arguments.back().type->getName());

        /// The type name can arrive wrapped, e.g. from `CAST(x, toLowCardinality('String'))`.
        const auto full_column = column->convertToFullColumnIfLowCardinality();
        const auto * type_col = checkAndGetColumnConst<ColumnString>(full_column.get());
        if (!type_col)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Second argument to {} must be a constant string describing type. "
                "Instead there is a column with the following structure: {}", getName(), column->dumpStructure());

        DataTypePtr type = DataTypeFactory::instance().get(type_col->getValue<String>());
        validateDataType(type, data_type_validation_settings);

        /// CAST to `DateTime` or `DateTime64` without an explicit time zone should preserve
        /// the time zone of the source argument when it is a `DateTime`/`DateTime64` with
        /// an explicit time zone — matching the behavior of the `toDateTime`/`toDateTime64` functions.
        /// Internal `_CAST` is excluded because it is used to enforce a target column's exact type.
        if (!internal && !arguments.empty())
        {
            String source_timezone = getExplicitTimeZoneOfDateTimeArgument(arguments.front().type);
            if (!source_timezone.empty())
                type = substituteTimeZoneInDateTimeType(type, source_timezone);
        }

        if (cast_type == CastType::accurateOrNull)
        {
            /// Variant handles NULLs by itself during conversions.
            if (!canContainNull(*type))
            {
                /// Reject types inside Tuple that cannot handle accurateOrNull's
                /// ColumnNullable failure mechanism (e.g., Array, Map).
                validateNestedTypesForAccurateCastOrNull(type);
                return makeNullable(type);
            }
        }

        if (internal)
            return type;

        /// Nullable(LowCardinality(T)) is not a valid type, so a LowCardinality target
        /// carries NULL as LowCardinality(Nullable(T)) instead.
        if (keep_nullable && canContainNull(*arguments.front().type))
            return makeNullableOrLowCardinalityNullableSafe(type);

        return type;
    }

    bool useDefaultImplementationForNulls() const override { return false; }
    bool useDefaultImplementationForNothing() const override { return false; }
    bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }

private:
    CastType cast_type;
    bool internal;
    std::optional<CastDiagnostic> diagnostic;
    bool keep_nullable;
    DataTypeValidationSettings data_type_validation_settings;
    /// Snapshot taken while the constructing context is alive: the cast this resolver builds may
    /// be executed after that context is gone (stored default or mutation expressions).
    FunctionConvertSettingsPtr convert_settings;
};


FunctionBasePtr createInternalCast(
    ColumnWithTypeAndName from,
    DataTypePtr to,
    CastType cast_type,
    std::optional<CastDiagnostic> diagnostic,
    ContextPtr context,
    const InternalCastSettings & internal_settings,
    bool nulls_from_source_only)
{
    return CastOverloadResolverImpl::createInternalCast(
        std::move(from), std::move(to), cast_type, std::move(diagnostic), context, internal_settings, nulls_from_source_only);
}

REGISTER_FUNCTION(CastOverloadResolvers)
{
    factory.registerFunction("_CAST", [](ContextPtr context){ return CastOverloadResolverImpl::create(context, CastType::nonAccurate, true, {}); }, FunctionDocumentation::INTERNAL_FUNCTION_DOCS, FunctionFactory::Case::Insensitive, getConversionResultSettings(ConversionResultKind::Cast));
    /// Note: "internal" (not affected by null preserving setting) versions of accurate cast functions are unneeded.

    /// CAST documentation
    FunctionDocumentation::Description CAST_description = R"(
Converts a value to a specified data type.
Unlike the reinterpret function, CAST tries to generate the same value in the target type.
If that is not possible, an exception is raised.

`CAST` removes the `LowCardinality` wrapper. In contrast, `to<Type>` functions retain it.
`to<Type>` functions also retain the `Nullable` wrapper. `CAST` removes `Nullable` by default, but
retains it when the [`cast_keep_nullable`](/reference/settings/session-settings/cast#cast_keep_nullable)
setting is enabled.

```sql title="Query"
SELECT
    toTypeName(toLowCardinality('') AS val) AS source_type,
    toTypeName(toString(val)) AS to_type_result_type,
    toTypeName(CAST(val, 'String')) AS cast_result_type
```

```text title="Response"
┌─source_type────────────┬─to_type_result_type────┬─cast_result_type─┐
│ LowCardinality(String) │ LowCardinality(String) │ String           │
└────────────────────────┴────────────────────────┴──────────────────┘
```

```sql title="Query"
SELECT
    toTypeName(toNullable('') AS val) AS source_type,
    toTypeName(toString(val)) AS to_type_result_type,
    toTypeName(CAST(val, 'String')) AS cast_result_type
```

```text title="Response"
┌─source_type──────┬─to_type_result_type─┬─cast_result_type─┐
│ Nullable(String) │ Nullable(String)    │ String           │
└──────────────────┴─────────────────────┴──────────────────┘
```

```sql title="Query"
SELECT
    toTypeName(toNullable('') AS val) AS source_type,
    toTypeName(toString(val)) AS to_type_result_type,
    toTypeName(CAST(val, 'String')) AS cast_result_type
SETTINGS cast_keep_nullable = 1
```

```text title="Response"
┌─source_type──────┬─to_type_result_type─┬─cast_result_type─┐
│ Nullable(String) │ Nullable(String)    │ Nullable(String) │
└──────────────────┴─────────────────────┴──────────────────┘
```

When `x` is written as a number and `T` is a `Decimal` or an integer wider than 64 bits, the digits
of the number are read directly with `T`, so no precision is lost on the way. Without this,
`CAST(0.1 AS Decimal256(76))` would read `0.1` as a `Float64` first and return
`0.1000000000000000127407036708854983366254064757844793202538020642629466718208`. This applies to a
number written as the argument; a number that first takes part in an expression, as in
`CAST(0.1 + 0 AS Decimal256(76))`, is still read as a `Float64`. A number not written plainly in
decimal - in brackets, in hexadecimal, or with a leading plus - is read with `T` from the way it is
written back into a query, which is the nearest `Float64` when it has a fractional part.
    )";
    FunctionDocumentation::Syntax CAST_syntax = R"(
CAST(x, T)
or CAST(x AS T)
or x::T
    )";
    FunctionDocumentation::Arguments CAST_arguments = {
        {"x", "A value of any type.", {"Any"}},
        {"T", "The target data type.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue CAST_returned_value = {"Returns the converted value with the target data type.", {"Any"}};
    FunctionDocumentation::Examples CAST_examples = {
    {
        "Basic usage",
        R"(
SELECT CAST(42, 'String')
        )",
        R"(
┌─CAST(42, 'String')─┐
│ 42                 │
└────────────────────┘
        )"
    },
    {
        "Using AS syntax",
        R"(
SELECT CAST('2025-01-01' AS Date)
        )",
        R"(
┌─CAST('2025-01-01', 'Date')─┐
│                 2025-01-01 │
└────────────────────────────┘
        )"
    },
    {
        "Using :: syntax",
        R"(
SELECT '123'::UInt32
        )",
        R"(
┌─CAST('123', 'UInt32')─┐
│                   123 │
└───────────────────────┘
        )"
    },
    {
        "A number is read with the target Decimal, and keeps all of its digits",
        R"(
SELECT CAST(0.1 AS Decimal256(76))
        )",
        R"(
┌─CAST('0.1', 'Decimal256(76)')─┐
│                           0.1 │
└───────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn CAST_introduced_in = {1, 1};
    FunctionDocumentation::Category CAST_category = FunctionDocumentation::Category::TypeConversion;
    FunctionDocumentation CAST_documentation = {CAST_description, CAST_syntax, CAST_arguments, {}, CAST_returned_value, CAST_examples, CAST_introduced_in, CAST_category};

    /// accurateCast documentation
    FunctionDocumentation::Description accurateCast_description = R"(
Converts a value to a specified data type. Unlike [`CAST`](#CAST), `accurateCast` performs stricter type checking and throws an exception if the conversion would result in a loss of data precision or if the conversion is not possible.

This function is safer than regular `CAST` as it prevents precision loss and invalid conversions.
    )";
    FunctionDocumentation::Syntax accurateCast_syntax = "accurateCast(x, T)";
    FunctionDocumentation::Arguments accurateCast_arguments = {
        {"x", "A value to convert.", {"Any"}},
        {"T", "The target data type name.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue accurateCast_returned_value = {"Returns the converted value with the target data type.", {"Any"}};
    FunctionDocumentation::Examples accurateCast_examples = {
    {
        "Successful conversion",
        R"(
SELECT accurateCast(42, 'UInt16')
        )",
        R"(
┌─accurateCast(42, 'UInt16')─┐
│                         42 │
└────────────────────────────┘
        )"
    },
    {
        "String to number",
        R"(
SELECT accurateCast('123.45', 'Float64')
        )",
        R"(
┌─accurateCast('123.45', 'Float64')─┐
│                            123.45 │
└───────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn accurateCast_introduced_in = {1, 1};
    FunctionDocumentation::Category accurateCast_category = FunctionDocumentation::Category::TypeConversion;
    FunctionDocumentation accurateCast_documentation = {accurateCast_description, accurateCast_syntax, accurateCast_arguments, {}, accurateCast_returned_value, accurateCast_examples, accurateCast_introduced_in, accurateCast_category};

    /// accurateCastOrNull documentation
    FunctionDocumentation::Description accurateCastOrNull_description = R"(
Converts a value to a specified data type.
Like [`accurateCast`](#accurateCast), but returns `NULL` instead of throwing an exception if the conversion cannot be performed accurately.

This function combines the safety of [`accurateCast`](#accurateCast) with graceful error handling.

Values inside an `Array` or `Map`, such as in a `Nullable(Tuple(Array(UInt8)))` target, are converted as with [`accurateCast`](#accurateCast).
If such a value cannot be converted, an exception is thrown.
If the element type can contain `NULL`, such as `Nullable(UInt8)`, `LowCardinality(Nullable(FixedString(2)))` or `Variant(UInt8)`, the value is converted as with `accurateCastOrNull(value, element_type)` instead.
A `DateTime` or `DateTime64` element without a time zone does not take the time zone of the source value, unlike a top-level target.

The syntax `TRY_CAST(x AS T)`, as in the SQL dialects of Trino, Spark, Snowflake, and SQL Server, is the same as `accurateCastOrNull(x, 'T')`.
    )";
    FunctionDocumentation::Syntax accurateCastOrNull_syntax = "accurateCastOrNull(x, T)";
    FunctionDocumentation::Arguments accurateCastOrNull_arguments = {
        {"x", "A value to convert.", {"Any"}},
        {"T", "The target data type name.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue accurateCastOrNull_returned_value = {"Returns the converted value with the target data type, or `NULL` if conversion is not possible.", {"Any"}};
    FunctionDocumentation::Examples accurateCastOrNull_examples = {
    {
        "Successful conversion",
        R"(
SELECT accurateCastOrNull(42, 'String')
        )",
        R"(
┌─accurateCastOrNull(42, 'String')─┐
│ 42                               │
└──────────────────────────────────┘
        )"
    },
    {
        "Failed conversion returns NULL",
        R"(
SELECT accurateCastOrNull('abc', 'UInt32')
        )",
        R"(
┌─accurateCastOrNull('abc', 'UInt32')─┐
│                                ᴺᵁᴸᴸ │
└─────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn accurateCastOrNull_introduced_in = {1, 1};
    FunctionDocumentation::Category accurateCastOrNull_category = FunctionDocumentation::Category::TypeConversion;
    FunctionDocumentation accurateCastOrNull_documentation = {accurateCastOrNull_description, accurateCastOrNull_syntax, accurateCastOrNull_arguments, {}, accurateCastOrNull_returned_value, accurateCastOrNull_examples, accurateCastOrNull_introduced_in, accurateCastOrNull_category};

    const auto cast_settings = getConversionResultSettings(ConversionResultKind::Cast);
    factory.registerFunction("CAST", [](ContextPtr context){ return CastOverloadResolverImpl::create(context, CastType::nonAccurate, false, {}); }, CAST_documentation, FunctionFactory::Case::Insensitive, cast_settings);
    factory.registerFunction("accurateCast", [](ContextPtr context){ return CastOverloadResolverImpl::create(context, CastType::accurate, false, {}); }, accurateCast_documentation, FunctionFactory::Case::Sensitive, cast_settings);
    factory.registerFunction("accurateCastOrNull", [](ContextPtr context){ return CastOverloadResolverImpl::create(context, CastType::accurateOrNull, false, {}); }, accurateCastOrNull_documentation, FunctionFactory::Case::Sensitive, cast_settings);
}

FunctionOverloadResolverPtr createCastOverloadResolver(ContextPtr context, CastType cast_type, std::optional<CastDiagnostic> diagnostic)
{
    return CastOverloadResolverImpl::create(context, cast_type, false, std::move(diagnostic));
}

bool castResultDependsOnSetting(const FunctionResultSetting & setting, const DataTypePtr & from, const DataTypePtr & to, CastType cast_type)
{
    /// An accurate numeric cast checks the range before the date or time transform. It throws or returns `NULL`
    /// for an unrepresentable value regardless of the overflow mode. See `FunctionCast::createWrapper`.
    if (cast_type != CastType::nonAccurate && setting == FunctionResultSetting(Setting::date_time_overflow_behavior))
    {
        const WhichDataType source(removeLowCardinalityAndNullable(from));
        const WhichDataType target(removeLowCardinalityAndNullable(to));
        if ((source.isInteger() || source.isFloat()) && target.isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64())
            return false;
        if (source.isDecimal() && (target.isDateTime64() || target.isTime64()))
            return false;
    }
    if (setting == FunctionResultSetting(Setting::session_timezone))
    {
        /// `CAST(s AS JSON)` parses both typed and inferred timestamps with the captured `FormatSettings`.
        /// Nested conversions can also use `DateLUT`, e.g. a cast to `Tuple(JSON, DateTime)`.
        if (isStringOrFixedString(removeLowCardinalityAndNullable(from)) && isObject(removeLowCardinalityAndNullable(to)))
            return setting.source == FunctionResultSetting::Source::FormatSettings;
        if (setting.source == FunctionResultSetting::Source::FormatSettings)
            return anyInTypeTree(*to, [](const IDataType & type) { return isObject(type); })
                && anyInTypeTree(*from, [](const IDataType & type) { return isStringOrFixedString(type) || mayHoldAnyType(type); });
    }
    return conversionResultDependsOnSetting(setting, from, to);
}

FunctionResultSettings getConversionResultSettings(ConversionResultKind kind)
{
    /// `cast_keep_nullable` keeps the result of every conversion of a `Dynamic` or `Variant` value `Nullable`.
    static constexpr FunctionResultSetting overflow_only[] = {
        Setting::date_time_overflow_behavior, Setting::cast_keep_nullable
    };

    static constexpr FunctionResultSetting float_settings[] = {
        Setting::date_time_overflow_behavior, Setting::precise_float_parsing, Setting::cast_keep_nullable
    };

    static constexpr FunctionResultSetting date_time[] = {
        Setting::date_time_overflow_behavior, Setting::cast_string_to_date_time_mode, Setting::session_timezone, Setting::cast_keep_nullable
    };

    static constexpr FunctionResultSetting date_time_best_effort[] = {
        Setting::date_time_overflow_behavior, Setting::session_timezone, Setting::cast_keep_nullable
    };

    static constexpr FunctionResultSetting ip_address[] = {
        Setting::cast_ipv4_ipv6_default_on_conversion_error, Setting::cast_keep_nullable
    };

    static constexpr FunctionResultSetting string_settings[] = {
        Setting::date_time_output_format, Setting::date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands,
        Setting::interval_output_format, Setting::bool_true_representation, Setting::bool_false_representation,
        Setting::output_format_decimal_trailing_zeros, Setting::output_format_always_write_decimal_point_in_float_and_decimal,
        Setting::output_format_float_precision, Setting::output_format_trim_fixed_string,
        Setting::output_format_values_escape_quote_with_quote, Setting::type_json_skip_null_typed_paths,
        Setting::json_type_escape_dots_in_keys, Setting::session_timezone, Setting::cast_keep_nullable,
        JSON_WRITING_RESULT_SETTINGS(LIST_JSON_WRITING_RESULT_SETTING)
    };

    static constexpr FunctionResultSetting cast_settings[] = {
        Setting::date_time_overflow_behavior, Setting::date_time_input_format, Setting::cast_string_to_date_time_mode,
        Setting::precise_float_parsing, Setting::cast_keep_nullable, Setting::cast_ipv4_ipv6_default_on_conversion_error,
        Setting::input_format_ipv4_default_on_conversion_error, Setting::input_format_ipv6_default_on_conversion_error,
        Setting::cast_string_to_variant_use_inference, Setting::cast_string_to_dynamic_use_inference,
        Setting::check_conversion_from_numbers_to_enum, Setting::allow_special_bool_values_inside_variant,
        Setting::input_format_null_as_default, Setting::input_format_tsv_enum_as_number,
        Setting::input_format_tsv_use_best_effort_in_schema_inference, Setting::input_format_read_datetime_number_as_raw_value,
        Setting::input_format_json_try_infer_numbers_from_strings, Setting::input_format_try_infer_integers,
        Setting::input_format_try_infer_exponent_floats, Setting::input_format_try_infer_variants, Setting::input_format_try_infer_dates,
        Setting::input_format_try_infer_datetimes, Setting::input_format_try_infer_datetimes_only_datetime64,
        Setting::schema_inference_make_columns_nullable, Setting::input_format_json_infer_incomplete_types_as_strings,
        Setting::input_format_json_infer_array_of_dynamic_from_array_of_different_types, JSON_INFERENCE_RESULT_SETTINGS(LIST_RESULT_SETTING)
        Setting::aggregate_function_input_format,
        Setting::type_json_skip_invalid_typed_paths, Setting::type_json_use_partial_match_to_skip_paths_by_regexp,
        Setting::type_json_skip_null_typed_paths, Setting::type_json_skip_duplicated_paths,
        Setting::type_json_allow_duplicated_key_with_literal_and_nested_object, Setting::type_json_skip_duplicate_key_detection,
        Setting::input_format_json_max_depth, Setting::max_dynamic_subcolumns_in_json_type_parsing, Setting::allow_simdjson,
        Setting::json_type_escape_dots_in_keys, Setting::json_use_optimized_type_conversion, Setting::date_time_output_format,
        Setting::date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands, Setting::interval_output_format,
        Setting::bool_true_representation, Setting::bool_false_representation, Setting::output_format_decimal_trailing_zeros,
        Setting::output_format_always_write_decimal_point_in_float_and_decimal, Setting::output_format_float_precision,
        Setting::output_format_trim_fixed_string, Setting::output_format_values_escape_quote_with_quote,
        Setting::session_timezone, {Setting::session_timezone, FunctionResultSetting::Source::FormatSettings},
        JSON_WRITING_RESULT_SETTINGS(LIST_JSON_WRITING_RESULT_SETTING)
    };

    switch (kind)
    {
        case ConversionResultKind::OverflowOnly:
            return overflow_only;
        case ConversionResultKind::Float:
            return float_settings;
        case ConversionResultKind::DateTime:
            return date_time;
        case ConversionResultKind::DateTimeBestEffort:
            return date_time_best_effort;
        case ConversionResultKind::IPAddress:
            return ip_address;
        case ConversionResultKind::String:
            return string_settings;
        case ConversionResultKind::Cast:
            return cast_settings;
    }
    UNREACHABLE();
}

}
