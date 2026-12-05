#include <Functions/FunctionFactory.h>
#include <Formats/FormatSettings.h>
#include <Functions/CastOverloadResolver.h>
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
    extern const SettingsBool cast_keep_nullable;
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
    TupleElementsMatching tuple_elements_matching = TupleElementsMatching::Default);

FunctionBasePtr createFunctionBaseCast(
    const FunctionConvertSettingsPtr & settings,
    const char * name,
    const ColumnsWithTypeAndName & arguments,
    const DataTypePtr & return_type,
    std::optional<CastDiagnostic> diagnostic,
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
        return std::make_shared<DataTypeNullable>(nested);
    }

    if (const auto * lc_type = typeid_cast<const DataTypeLowCardinality *>(target.get()))
    {
        auto nested = substituteTimeZoneInDateTimeType(lc_type->getDictionaryType(), timezone);
        if (nested.get() == lc_type->getDictionaryType().get())
            return target;
        return std::make_shared<DataTypeLowCardinality>(nested);
    }

    if (const auto * dt_type = typeid_cast<const DataTypeDateTime *>(target.get()))
    {
        if (dt_type->hasExplicitTimeZone())
            return target;
        return std::make_shared<DataTypeDateTime>(timezone);
    }

    if (const auto * dt64_type = typeid_cast<const DataTypeDateTime64 *>(target.get()))
    {
        if (dt64_type->hasExplicitTimeZone())
            return target;
        return std::make_shared<DataTypeDateTime64>(dt64_type->getScale(), timezone);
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

/// Reconstruct implicit-timezone `DateTime` / `DateTime64` nodes under the current query's
/// `session_timezone` (matching `NativeReader::getTypeByName` on remote reads before
/// `RemoteQueryExecutor::adaptBlockStructure` invokes `castColumn`).
static DataTypePtr refreshImplicitDateTimeTimeZones(const DataTypePtr & type)
{
    return rewriteTypeTree(
        type,
        [](const DataTypePtr & node) -> DataTypePtr
        {
            if (const auto * dt = typeid_cast<const DataTypeDateTime *>(node.get()); dt && !dt->hasExplicitTimeZone())
                return std::make_shared<DataTypeDateTime>();
            if (const auto * dt64 = typeid_cast<const DataTypeDateTime64 *>(node.get()); dt64 && !dt64->hasExplicitTimeZone())
                return std::make_shared<DataTypeDateTime64>(dt64->getScale());
            return node;
        },
        CustomizationPolicy::Keep);
}

class ExecutableFunctionCastWithRefreshedSourceType final : public IExecutableFunction
{
public:
    ExecutableFunctionCastWithRefreshedSourceType(ExecutableFunctionPtr inner_, DataTypePtr refreshed_source_type_)
        : inner(std::move(inner_))
        , refreshed_source_type(std::move(refreshed_source_type_))
    {
    }

    [[nodiscard]] String getName() const override { return inner->getName(); }

protected:
    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (arguments.empty())
            return inner->execute(arguments, result_type, input_rows_count, /*dry_run=*/ false);
        ColumnsWithTypeAndName refreshed_arguments = arguments;
        refreshed_arguments[0].type = refreshed_source_type;
        return inner->execute(refreshed_arguments, result_type, input_rows_count, /*dry_run=*/ false);
    }

    [[nodiscard]] ColumnPtr executeDryRunImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (arguments.empty())
            return inner->execute(arguments, result_type, input_rows_count, /*dry_run=*/ true);
        ColumnsWithTypeAndName refreshed_arguments = arguments;
        refreshed_arguments[0].type = refreshed_source_type;
        return inner->execute(refreshed_arguments, result_type, input_rows_count, /*dry_run=*/ true);
    }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool isNullPropagating(const DataTypePtr & result_type) const override { return inner->isNullPropagating(result_type); }
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return inner->getArgumentsThatAreAlwaysConstant(); }

private:
    ExecutableFunctionPtr inner;
    DataTypePtr refreshed_source_type;
};

class FunctionBaseCastWithRefreshedSourceType final : public IFunctionBase
{
public:
    FunctionBaseCastWithRefreshedSourceType(FunctionBasePtr inner_, DataTypes original_argument_types_, DataTypePtr refreshed_source_type_)
        : inner(std::move(inner_))
        , original_argument_types(std::move(original_argument_types_))
        , refreshed_source_type(std::move(refreshed_source_type_))
    {
    }

    [[nodiscard]] String getName() const override { return inner->getName(); }
    [[nodiscard]] const DataTypes & getArgumentTypes() const override { return original_argument_types; }
    [[nodiscard]] const DataTypePtr & getResultType() const override { return inner->getResultType(); }

    [[nodiscard]] ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName & arguments) const override
    {
        if (arguments.empty())
            return inner->prepare(arguments);
        ColumnsWithTypeAndName refreshed_arguments = arguments;
        refreshed_arguments[0].type = refreshed_source_type;
        return std::make_shared<ExecutableFunctionCastWithRefreshedSourceType>(
            inner->prepare(refreshed_arguments), refreshed_source_type);
    }

    void updateHash(SipHash & hash) const override
    {
        inner->updateHash(hash);
        refreshed_source_type->updateHash(hash);
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & arguments) const override
    {
        return inner->isSuitableForShortCircuitArgumentsExecution(arguments);
    }

    [[nodiscard]] bool hasInformationAboutMonotonicity() const override { return inner->hasInformationAboutMonotonicity(); }
    [[nodiscard]] Monotonicity getMonotonicityForRange(const IDataType & type, const Field & left, const Field & right) const override
    {
        return inner->getMonotonicityForRange(type, left, right);
    }

private:
    FunctionBasePtr inner;
    DataTypes original_argument_types;
    DataTypePtr refreshed_source_type;
};

/** CastInternal does not preserve nullability of the data type,
  * i.e. CastInternal(toNullable(toInt8(1)) as Int32) will be Int32(1).
  *
  * Cast preserves nullability according to setting `cast_keep_nullable`,
  * i.e. Cast(toNullable(toInt8(1)) as Int32) will be Nullable(Int32(1)) if `cast_keep_nullable` == 1.
  */
class CastOverloadResolverImpl final : public IFunctionOverloadResolver
{
public:
    static const char * getNameImpl(CastType cast_type, bool internal, bool default_settings = false)
    {
        if (cast_type == CastType::accurate)
            return "accurateCast";
        if (cast_type == CastType::accurateOrNull)
            return "accurateCastOrNull";
        if (default_settings)
            return "__castColumn";
        if (internal)
            return "_CAST";
        return "CAST";
    }

    String getName() const override
    {
        return getNameImpl(cast_type, internal, default_settings);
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

    explicit CastOverloadResolverImpl(
        ContextPtr context_,
        CastType cast_type_,
        bool internal_,
        std::optional<CastDiagnostic> diagnostic_,
        bool keep_nullable_,
        const DataTypeValidationSettings & data_type_validation_settings_,
        bool default_settings_ = false)
        : cast_type(cast_type_)
        , internal(internal_)
        , default_settings(default_settings_)
        , diagnostic(std::move(diagnostic_))
        , keep_nullable(keep_nullable_)
        , data_type_validation_settings(data_type_validation_settings_)
        , convert_settings(createFunctionConvertSettings(
            default_settings_ ? nullptr : context_,
            default_settings_ ? FormatSettings::DateTimeOverflowBehavior::Saturate : FormatSettings::DateTimeOverflowBehavior::Ignore))
    {
    }

    static FunctionOverloadResolverPtr create(
        ContextPtr context_, CastType cast_type, bool internal, std::optional<CastDiagnostic> diagnostic, bool default_settings = false)
    {
        if (internal)
            return std::make_unique<CastOverloadResolverImpl>(
                context_, cast_type, internal, diagnostic, false /*keep_nullable*/, DataTypeValidationSettings{}, default_settings);

        const auto & settings_ref = context_->getSettingsRef();
        return std::make_unique<CastOverloadResolverImpl>(
            context_, cast_type, internal, diagnostic, settings_ref[Setting::cast_keep_nullable], DataTypeValidationSettings(settings_ref));
    }

    static FunctionBasePtr createInternalCast(
        ColumnWithTypeAndName from,
        DataTypePtr to,
        CastType cast_type,
        std::optional<CastDiagnostic> diagnostic,
        ContextPtr context_,
        TupleElementsMatching tuple_elements_matching,
        bool nulls_from_source_only)
    {
        if (cast_type == CastType::accurateOrNull && !canContainNull(*to))
        {
            validateNestedTypesForAccurateCastOrNull(to);
            to = makeNullable(to);
        }

        ColumnsWithTypeAndName arguments;
        arguments.emplace_back(std::move(from));
        arguments.emplace_back().type = std::make_unique<DataTypeString>();

        return createFunctionBaseCast(
            createFunctionConvertSettings(context_, FormatSettings::DateTimeOverflowBehavior::Saturate, tuple_elements_matching),
            getNameImpl(cast_type, true), arguments, to, diagnostic, cast_type, nulls_from_source_only);
    }

protected:
    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type) const override
    {
        if (default_settings && !arguments.empty())
        {
            DataTypePtr refreshed_source_type = refreshImplicitDateTimeTimeZones(arguments[0].type);
            if (refreshed_source_type.get() != arguments[0].type.get())
            {
                ColumnsWithTypeAndName refreshed_arguments = arguments;
                refreshed_arguments[0].type = refreshed_source_type;
                DataTypes original_types;
                original_types.reserve(arguments.size());
                for (const auto & arg : arguments)
                    original_types.push_back(arg.type);
                auto inner = createFunctionBaseCast(
                    convert_settings,
                    getNameImpl(cast_type, internal, default_settings),
                    refreshed_arguments,
                    return_type,
                    diagnostic,
                    cast_type,
                    /*nulls_from_source_only=*/ false);
                return std::make_shared<FunctionBaseCastWithRefreshedSourceType>(
                    std::move(inner), std::move(original_types), std::move(refreshed_source_type));
            }
        }

        return createFunctionBaseCast(
            convert_settings,
            getNameImpl(cast_type, internal, default_settings),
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
    bool default_settings;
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
    TupleElementsMatching tuple_elements_matching,
    bool nulls_from_source_only)
{
    return CastOverloadResolverImpl::createInternalCast(
        std::move(from), std::move(to), cast_type, std::move(diagnostic), context, tuple_elements_matching, nulls_from_source_only);
}

REGISTER_FUNCTION(CastOverloadResolvers)
{
    factory.registerFunction("_CAST", [](ContextPtr context){ return CastOverloadResolverImpl::create(context, CastType::nonAccurate, true, {}); }, FunctionDocumentation::INTERNAL_FUNCTION_DOCS, FunctionFactory::Case::Insensitive);
    /// Context-independent internal cast matching `castColumn` (used by `RemoteQueryExecutor::adaptBlockStructure`).
    factory.registerFunction("__castColumn", [](ContextPtr){ return CastOverloadResolverImpl::create(nullptr, CastType::nonAccurate, true, {}, /*default_settings=*/ true); }, FunctionDocumentation::INTERNAL_FUNCTION_DOCS, FunctionFactory::Case::Sensitive);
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
`0.1000000000000000127244406382982157680441515146893321226564617167921968152`. This applies to a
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

    factory.registerFunction("CAST", [](ContextPtr context){ return CastOverloadResolverImpl::create(context, CastType::nonAccurate, false, {}); }, CAST_documentation, FunctionFactory::Case::Insensitive);
    factory.registerFunction("accurateCast", [](ContextPtr context){ return CastOverloadResolverImpl::create(context, CastType::accurate, false, {}); }, accurateCast_documentation);
    factory.registerFunction("accurateCastOrNull", [](ContextPtr context){ return CastOverloadResolverImpl::create(context, CastType::accurateOrNull, false, {}); }, accurateCastOrNull_documentation);
}

FunctionOverloadResolverPtr createCastOverloadResolver(ContextPtr context, CastType cast_type, std::optional<CastDiagnostic> diagnostic)
{
    return CastOverloadResolverImpl::create(context, cast_type, false, std::move(diagnostic));
}

}
