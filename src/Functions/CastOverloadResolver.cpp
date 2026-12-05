#include <Functions/FunctionFactory.h>
#include <Formats/FormatSettings.h>
#include <Functions/CastOverloadResolver.h>
#include <Functions/FunctionHelpers.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/TypeTree.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/WriteBufferFromString.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Core/Settings.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Interpreters/Context.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/checkStackSize.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool cast_keep_nullable;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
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

/// Reconstruct implicit-timezone `DateTime` / `DateTime64` nodes under the initiator's effective
/// timezone (or the current query's `session_timezone` when `target_tz` is empty), matching
/// `NativeReader::getTypeByName` on remote reads before `RemoteQueryExecutor::adaptBlockStructure`
/// invokes `castColumn`.
static DataTypePtr refreshImplicitDateTimeTimeZones(const DataTypePtr & type, const String & target_tz)
{
    const String effective_tz = target_tz.empty() ? DateLUT::instance().getTimeZone() : target_tz;
    return rewriteTypeTree(
        type,
        [&effective_tz](const DataTypePtr & node) -> DataTypePtr
        {
            if (const auto * dt = typeid_cast<const DataTypeDateTime *>(node.get()); dt && !dt->hasExplicitTimeZone())
                return std::make_shared<DataTypeDateTime>(effective_tz);
            if (const auto * dt64 = typeid_cast<const DataTypeDateTime64 *>(node.get()); dt64 && !dt64->hasExplicitTimeZone())
                return std::make_shared<DataTypeDateTime64>(dt64->getScale(), effective_tz);
            return node;
        },
        CustomizationPolicy::Keep);
}

/// Rewrite binary-encoded type prefixes inside a `ColumnDynamic` shared variant (or `ColumnObject`
/// shared data values) so any implicit-timezone `DateTime` / `DateTime64` carries `effective_tz`
/// explicitly when `ConvertImplFromDynamicToColumn` decodes it via `decodeDataType`.
static ColumnPtr refreshSharedVariantValuesTimeZones(const ColumnPtr & shared_values_col, const String & target_tz)
{
    const auto * col_str = typeid_cast<const ColumnString *>(shared_values_col.get());
    if (!col_str || col_str->empty())
        return shared_values_col;

    MutableColumnPtr new_col;
    for (size_t i = 0; i < col_str->size(); ++i)
    {
        auto value = col_str->getDataAt(i);
        ReadBufferFromMemory buf(value);
        auto type = decodeDataType(buf);
        auto refreshed_type = refreshImplicitDateTimeTimeZones(type, target_tz);
        if (refreshed_type.get() == type.get())
        {
            if (new_col)
                new_col->insertData(value.data(), value.size());
            continue;
        }

        if (!new_col)
        {
            new_col = ColumnString::create();
            new_col->reserve(col_str->size());
            for (size_t j = 0; j < i; ++j)
            {
                auto prev = col_str->getDataAt(j);
                new_col->insertData(prev.data(), prev.size());
            }
        }

        WriteBufferFromOwnString out;
        encodeDataType(refreshed_type, out);
        out.write(buf.position(), buf.available());
        const auto & encoded = out.str();
        new_col->insertData(encoded.data(), encoded.size());
    }

    return new_col ? ColumnPtr(std::move(new_col)) : shared_values_col;
}

/// Recursively refresh implicit-timezone `DateTime` / `DateTime64` variant types stored inside
/// runtime `ColumnDynamic` / `ColumnObject` columns (including nested inside containers).
static ColumnPtr refreshDynamicColumnTimeZones(const ColumnPtr & column, const DataTypePtr & type, const String & target_tz)
{
    if (!column || !type || !type->hasDynamicStructure())
        return column;

    checkStackSize();

    if (const auto * col_const = typeid_cast<const ColumnConst *>(column.get()))
    {
        auto refreshed_data = refreshDynamicColumnTimeZones(col_const->getDataColumnPtr(), type, target_tz);
        if (refreshed_data.get() == col_const->getDataColumnPtr().get())
            return column;
        return ColumnConst::create(std::move(refreshed_data), col_const->size());
    }

    if (const auto * col_nullable = typeid_cast<const ColumnNullable *>(column.get()))
    {
        const auto * type_nullable = typeid_cast<const DataTypeNullable *>(type.get());
        if (!type_nullable)
            return column;
        auto refreshed_nested = refreshDynamicColumnTimeZones(col_nullable->getNestedColumnPtr(), type_nullable->getNestedType(), target_tz);
        if (refreshed_nested.get() == col_nullable->getNestedColumnPtr().get())
            return column;
        return ColumnNullable::create(std::move(refreshed_nested), col_nullable->getNullMapColumnPtr());
    }

    if (const auto * col_array = typeid_cast<const ColumnArray *>(column.get()))
    {
        const auto * type_array = typeid_cast<const DataTypeArray *>(type.get());
        if (!type_array)
            return column;
        auto refreshed_data = refreshDynamicColumnTimeZones(col_array->getDataPtr(), type_array->getNestedType(), target_tz);
        if (refreshed_data.get() == col_array->getDataPtr().get())
            return column;
        return ColumnArray::create(std::move(refreshed_data), col_array->getOffsetsPtr());
    }

    if (const auto * col_map = typeid_cast<const ColumnMap *>(column.get()))
    {
        const auto * type_map = typeid_cast<const DataTypeMap *>(type.get());
        if (!type_map)
            return column;
        auto refreshed_nested = refreshDynamicColumnTimeZones(col_map->getNestedColumnPtr(), type_map->getNestedType(), target_tz);
        if (refreshed_nested.get() == col_map->getNestedColumnPtr().get())
            return column;
        return ColumnMap::create(std::move(refreshed_nested));
    }

    if (const auto * col_tuple = typeid_cast<const ColumnTuple *>(column.get()))
    {
        const auto * type_tuple = typeid_cast<const DataTypeTuple *>(type.get());
        if (!type_tuple)
            return column;
        const auto & elem_types = type_tuple->getElements();
        const auto & cols = col_tuple->getColumns();
        if (cols.size() != elem_types.size())
            return column;
        Columns refreshed_cols;
        bool changed = false;
        refreshed_cols.reserve(cols.size());
        for (size_t i = 0; i < cols.size(); ++i)
        {
            auto refreshed = refreshDynamicColumnTimeZones(cols[i], elem_types[i], target_tz);
            if (refreshed.get() != cols[i].get())
                changed = true;
            refreshed_cols.push_back(std::move(refreshed));
        }
        if (!changed)
            return column;
        return ColumnTuple::create(std::move(refreshed_cols));
    }

    if (const auto * col_variant = typeid_cast<const ColumnVariant *>(column.get()))
    {
        const auto * type_variant = typeid_cast<const DataTypeVariant *>(type.get());
        if (!type_variant)
            return column;
        const auto & variant_types = type_variant->getVariants();
        const auto & local_to_global = col_variant->getLocalToGlobalDiscriminatorsMapping();
        Columns refreshed_variants;
        bool changed = false;
        refreshed_variants.reserve(col_variant->getNumVariants());
        for (size_t local_discr = 0; local_discr < col_variant->getNumVariants(); ++local_discr)
        {
            const auto & var_col = col_variant->getVariantPtrByLocalDiscriminator(local_discr);
            const auto global_discr = local_to_global[local_discr];
            auto refreshed = refreshDynamicColumnTimeZones(var_col, variant_types[global_discr], target_tz);
            if (refreshed.get() != var_col.get())
                changed = true;
            refreshed_variants.push_back(std::move(refreshed));
        }
        if (!changed)
            return column;
        return ColumnVariant::create(
            col_variant->getLocalDiscriminatorsPtr(), col_variant->getOffsetsPtr(), refreshed_variants, local_to_global);
    }

    if (const auto * col_dynamic = typeid_cast<const ColumnDynamic *>(column.get()))
    {
        const auto & variant_info = col_dynamic->getVariantInfo();
        const auto & old_variant_type = assert_cast<const DataTypeVariant &>(*variant_info.variant_type);
        const auto & old_variants = old_variant_type.getVariants();
        const auto shared_discr = col_dynamic->getSharedVariantDiscriminator();

        DataTypes new_variants;
        new_variants.reserve(old_variants.size());
        bool type_changed = false;
        for (size_t i = 0; i < old_variants.size(); ++i)
        {
            if (i == shared_discr)
            {
                new_variants.push_back(old_variants[i]);
                continue;
            }
            auto refreshed = refreshImplicitDateTimeTimeZones(old_variants[i], target_tz);
            if (refreshed.get() != old_variants[i].get())
                type_changed = true;
            new_variants.push_back(std::move(refreshed));
        }

        const auto & var_col = col_dynamic->getVariantColumn();
        const auto & local_to_global = var_col.getLocalToGlobalDiscriminatorsMapping();
        Columns refreshed_nested;
        bool col_changed = false;
        refreshed_nested.reserve(var_col.getNumVariants());
        for (size_t local_discr = 0; local_discr < var_col.getNumVariants(); ++local_discr)
        {
            const auto & sub_col = var_col.getVariantPtrByLocalDiscriminator(local_discr);
            const auto global_discr = local_to_global[local_discr];
            if (global_discr == shared_discr)
            {
                auto refreshed_shared = refreshSharedVariantValuesTimeZones(sub_col, target_tz);
                if (refreshed_shared.get() != sub_col.get())
                    col_changed = true;
                refreshed_nested.push_back(std::move(refreshed_shared));
                continue;
            }
            auto refreshed = refreshDynamicColumnTimeZones(sub_col, old_variants[global_discr], target_tz);
            if (refreshed.get() != sub_col.get())
                col_changed = true;
            refreshed_nested.push_back(std::move(refreshed));
        }

        if (!type_changed && !col_changed)
            return column;

        auto new_variant_type = type_changed
            ? std::make_shared<DataTypeVariant>(new_variants, DataTypeVariant::FixedDiscriminatorOrder{})
            : variant_info.variant_type;
        ColumnPtr new_variant_col = col_dynamic->getVariantColumnPtr();
        if (col_changed)
            new_variant_col = ColumnVariant::create(
                var_col.getLocalDiscriminatorsPtr(), var_col.getOffsetsPtr(), refreshed_nested, local_to_global);
        return ColumnDynamic::create(
            std::move(new_variant_col),
            new_variant_type,
            col_dynamic->getMaxDynamicTypes(),
            col_dynamic->getGlobalMaxDynamicTypes(),
            col_dynamic->getStatistics());
    }

    if (const auto * col_object = typeid_cast<const ColumnObject *>(column.get()))
    {
        const auto * type_object = typeid_cast<const DataTypeObject *>(type.get());
        if (!type_object)
            return column;

        bool changed = false;
        UnorderedMapWithMemoryTracking<String, ColumnPtr> new_typed_paths;
        new_typed_paths.reserve(col_object->getTypedPaths().size());
        const auto & typed_path_types = type_object->getTypedPaths();
        for (const auto & [path, sub_col] : col_object->getTypedPaths())
        {
            ColumnPtr col_ptr = sub_col;
            auto it = typed_path_types.find(path);
            if (it != typed_path_types.end())
            {
                auto refreshed = refreshDynamicColumnTimeZones(col_ptr, it->second, target_tz);
                if (refreshed.get() != col_ptr.get())
                    changed = true;
                col_ptr = std::move(refreshed);
            }
            new_typed_paths.emplace(path, std::move(col_ptr));
        }

        auto dyn_type = type_object->getDynamicType();
        UnorderedMapWithMemoryTracking<String, ColumnPtr> new_dynamic_paths;
        new_dynamic_paths.reserve(col_object->getDynamicPaths().size());
        for (const auto & [path, sub_col] : col_object->getDynamicPaths())
        {
            ColumnPtr col_ptr = sub_col;
            auto refreshed = refreshDynamicColumnTimeZones(col_ptr, dyn_type, target_tz);
            if (refreshed.get() != col_ptr.get())
                changed = true;
            new_dynamic_paths.emplace(path, std::move(refreshed));
        }

        ColumnPtr new_shared_data = col_object->getSharedDataPtr();
        if (const auto * shared_arr = typeid_cast<const ColumnArray *>(new_shared_data.get()))
        {
            if (const auto * shared_tuple = typeid_cast<const ColumnTuple *>(shared_arr->getDataPtr().get());
                shared_tuple && shared_tuple->tupleSize() == 2)
            {
                const auto & vals_col = shared_tuple->getColumnPtr(1);
                auto refreshed_vals = refreshSharedVariantValuesTimeZones(vals_col, target_tz);
                if (refreshed_vals.get() != vals_col.get())
                {
                    changed = true;
                    auto new_tuple = ColumnTuple::create(Columns{shared_tuple->getColumnPtr(0), std::move(refreshed_vals)});
                    new_shared_data = ColumnArray::create(std::move(new_tuple), shared_arr->getOffsetsPtr());
                }
            }
        }

        if (!changed)
            return column;

        return ColumnObject::create(
            new_typed_paths,
            new_dynamic_paths,
            new_shared_data,
            col_object->getMaxDynamicPaths(),
            col_object->getMaxDynamicPathsUpperBound(),
            col_object->getGlobalMaxDynamicPaths(),
            col_object->getMaxDynamicTypes(),
            col_object->getStatistics());
    }

    return column;
}

class ExecutableFunctionCastWithRefreshedSourceType final : public IExecutableFunction
{
public:
    ExecutableFunctionCastWithRefreshedSourceType(
        ExecutableFunctionPtr inner_, DataTypePtr refreshed_source_type_, String target_tz_)
        : inner(std::move(inner_))
        , refreshed_source_type(std::move(refreshed_source_type_))
        , target_tz(std::move(target_tz_))
    {
    }

    [[nodiscard]] String getName() const override { return inner->getName(); }

protected:
    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        return executeWithRefreshedSource(arguments, result_type, input_rows_count, /*dry_run=*/ false);
    }

    [[nodiscard]] ColumnPtr executeDryRunImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        return executeWithRefreshedSource(arguments, result_type, input_rows_count, /*dry_run=*/ true);
    }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool isNullPropagating(const DataTypePtr & result_type) const override { return inner->isNullPropagating(result_type); }
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return inner->getArgumentsThatAreAlwaysConstant(); }

private:
    [[nodiscard]] ColumnPtr executeWithRefreshedSource(
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count, bool dry_run) const
    {
        if (arguments.empty())
            return inner->execute(arguments, result_type, input_rows_count, dry_run);

        /// Pass only the first two arguments (`expr`, `target_type`) to the inner cast function.
        ColumnsWithTypeAndName refreshed_arguments;
        refreshed_arguments.reserve(std::min<size_t>(arguments.size(), 2));
        refreshed_arguments.push_back(arguments[0]);
        refreshed_arguments[0].type = refreshed_source_type;
        if (refreshed_arguments[0].column && refreshed_source_type->hasDynamicStructure())
            refreshed_arguments[0].column = refreshDynamicColumnTimeZones(
                refreshed_arguments[0].column, refreshed_source_type, target_tz);
        if (arguments.size() >= 2)
            refreshed_arguments.push_back(arguments[1]);
        return inner->execute(refreshed_arguments, result_type, input_rows_count, dry_run);
    }

    ExecutableFunctionPtr inner;
    DataTypePtr refreshed_source_type;
    String target_tz;
};

class FunctionBaseCastWithRefreshedSourceType final : public IFunctionBase
{
public:
    FunctionBaseCastWithRefreshedSourceType(
        FunctionBasePtr inner_, DataTypes original_argument_types_, DataTypePtr refreshed_source_type_, String target_tz_)
        : inner(std::move(inner_))
        , original_argument_types(std::move(original_argument_types_))
        , refreshed_source_type(std::move(refreshed_source_type_))
        , target_tz(std::move(target_tz_))
    {
    }

    [[nodiscard]] String getName() const override { return inner->getName(); }
    [[nodiscard]] const DataTypes & getArgumentTypes() const override { return original_argument_types; }
    [[nodiscard]] const DataTypePtr & getResultType() const override { return inner->getResultType(); }

    [[nodiscard]] ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName & arguments) const override
    {
        if (arguments.empty())
            return inner->prepare(arguments);
        ColumnsWithTypeAndName refreshed_arguments;
        refreshed_arguments.reserve(std::min<size_t>(arguments.size(), 2));
        refreshed_arguments.push_back(arguments[0]);
        refreshed_arguments[0].type = refreshed_source_type;
        if (arguments.size() >= 2)
            refreshed_arguments.push_back(arguments[1]);
        return std::make_shared<ExecutableFunctionCastWithRefreshedSourceType>(
            inner->prepare(refreshed_arguments), refreshed_source_type, target_tz);
    }

    void updateHash(SipHash & hash) const override
    {
        inner->updateHash(hash);
        refreshed_source_type->updateHash(hash);
        hash.update(target_tz);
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
    String target_tz;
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

    [[nodiscard]] bool isVariadic() const override { return default_settings; }

    size_t getNumberOfArguments() const override { return default_settings ? 0 : 2; }

    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override
    {
        if (default_settings)
            return {1, 2};
        return {1};
    }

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
        if (default_settings && arguments.size() >= 2)
        {
            String target_tz;
            if (arguments.size() == 3)
            {
                const auto full_tz_col = arguments[2].column ? arguments[2].column->convertToFullColumnIfLowCardinality() : nullptr;
                if (const auto * tz_col = full_tz_col ? checkAndGetColumnConst<ColumnString>(full_tz_col.get()) : nullptr)
                    target_tz = tz_col->getValue<String>();
            }

            DataTypePtr refreshed_source_type = refreshImplicitDateTimeTimeZones(arguments[0].type, target_tz);
            const bool needs_wrapper = refreshed_source_type.get() != arguments[0].type.get()
                || refreshed_source_type->hasDynamicStructure()
                || arguments.size() == 3;
            if (needs_wrapper)
            {
                ColumnsWithTypeAndName refreshed_arguments{arguments[0], arguments[1]};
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
                    std::move(inner), std::move(original_types), std::move(refreshed_source_type), std::move(target_tz));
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
        if (default_settings && (arguments.size() < 2 || arguments.size() > 3))
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Number of arguments for function {} doesn't match: passed {}, should be 2 or 3",
                getName(), arguments.size());

        const auto & type_arg = arguments[1];
        const auto & column = type_arg.column;
        if (!column)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Second argument to {} must be a constant string describing type. "
                "Instead there is non-constant column of type {}", getName(), type_arg.type->getName());

        /// The type name can arrive wrapped, e.g. from `CAST(x, toLowCardinality('String'))`.
        const auto full_column = column->convertToFullColumnIfLowCardinality();
        const auto * type_col = checkAndGetColumnConst<ColumnString>(full_column.get());
        if (!type_col)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Second argument to {} must be a constant string describing type. "
                "Instead there is a column with the following structure: {}", getName(), column->dumpStructure());

        if (default_settings && arguments.size() == 3)
        {
            const auto & tz_arg = arguments[2];
            const auto full_tz_col = tz_arg.column ? tz_arg.column->convertToFullColumnIfLowCardinality() : nullptr;
            if (!full_tz_col || !checkAndGetColumnConst<ColumnString>(full_tz_col.get()))
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Third argument to {} must be a constant string describing timezone", getName());
        }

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
