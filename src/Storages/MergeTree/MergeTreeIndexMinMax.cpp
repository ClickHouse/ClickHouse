#include <Storages/MergeTree/MergeTreeIndexMinMax.h>
#include <DataTypes/TypeTree.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsNumber.h>
#include <Core/ConstantValue.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/hasNullable.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ExpressionActionsSettings.h>
#include <Interpreters/convertFieldToType.h>

#include <base/arithmeticOverflow.h>

#include <limits>

#include <Common/FieldAccurateComparison.h>
#include <Common/assert_cast.h>
#include <Common/iota.h>
#include <Common/quoteString.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>

#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
}

namespace Setting
{
    extern const SettingsBool use_minmax_index_bulk_filtering;
    extern const SettingsUInt64 minmax_index_bulk_filtering_min_granules;
}

namespace
{

/// Whether a value of `type` is stored with the serialization of `Bool`. The storage type of a `SimpleAggregateFunction`
/// is the type of its argument, so a `SimpleAggregateFunction` of a `Bool` argument is stored as a `Bool` even when its
/// function returns `UInt8` (as `sumWithOverflow` or `groupBitOr` do), unlike what `isSimpleAggregateFunctionOfBool` checks.
/// The argument can itself be a `SimpleAggregateFunction`, as in `SimpleAggregateFunction(max, SimpleAggregateFunction(any, Bool))`,
/// so the check goes through every such wrapper.
bool isBoolOrSimpleAggregateFunctionOfBool(const IDataType & type)
{
    if (type.getName() == "Bool")
        return true;
    const auto * simple = typeid_cast<const DataTypeCustomSimpleAggregateFunction *>(type.getCustomName());
    return simple && !simple->getArgumentsDataTypes().empty() && isBoolOrSimpleAggregateFunctionOfBool(*simple->getArgumentsDataTypes().front());
}

/// How the bounds of an index column have to be read. A `Bool` is stored as a byte that need not be 0 or 1
/// (e.g. after `INSERT ... SELECT toUInt8(2)`), and the index writes that byte as is.
enum BoolBoundsKind : UInt8
{
    /// The column has no `Bool` whose stored byte could be lost.
    NO_BOOL_BOUNDS = 0,
    /// A `Bool`, possibly inside `Nullable`, `LowCardinality` or `SimpleAggregateFunction`.
    SCALAR_BOOL_BOUNDS = 1,
    /// A `Bool` inside a `Tuple`, an `Array` or a `Map`, e.g. `Tuple(Bool)`.
    NESTED_BOOL_BOUNDS = 2,
    /// As `NESTED_BOOL_BOUNDS`, but the column also has a `Dynamic`, `Variant` or `JSON` value, e.g. `Tuple(Bool, JSON)`.
    /// Only the `Bool` outside of these values is read as the stored byte (see `deserializeMixedBoolBound`).
    MIXED_BOOL_BOUNDS = 3,
};

bool isDynamicVariantOrObject(const IDataType & type)
{
    return isDynamic(type) || isVariant(type) || isObject(type);
}

/// Whether `type` has a `Bool` that is not inside a `Dynamic`, `Variant` or `JSON` value.
bool hasStaticBool(const IDataType & type)
{
    if (isBoolOrSimpleAggregateFunctionOfBool(type))
        return true;
    if (isDynamicVariantOrObject(type))
        return false;
    for (size_t i = 0; i < type.getNumberOfChildren(); ++i)
        if (hasStaticBool(*type.getChild(i)))
            return true;
    return false;
}

BoolBoundsKind getBoolBoundsKind(const DataTypePtr & type)
{
    const DataTypePtr scalar_type = removeNullable(removeLowCardinality(type));
    if (isBoolOrSimpleAggregateFunctionOfBool(*scalar_type))
        return SCALAR_BOOL_BOUNDS;

    if (!hasStaticBool(*type))
        return NO_BOOL_BOUNDS;

    /// A value of `Dynamic`, `Variant` or `JSON` carries the type of what it holds, so a `Bool` in it is compared as
    /// a `Bool` field and has to be read as one, while a `Bool` next to it, as in `Tuple(Bool, JSON)`, is read as the
    /// stored byte. Such a value can be in a `minmax` index with `allow_minmax_index_for_json`, or in the index of a
    /// table created before the check that rejects these types.
    if (anyInTypeTree(*type, isDynamicVariantOrObject))
        return MIXED_BOOL_BOUNDS;

    return NESTED_BOOL_BOUNDS;
}

/// Replaces the `Bool` values in `value` that are not inside a `Dynamic`, `Variant` or `JSON` value with the
/// ones in `as_int`, the same bound read with `read_bool_field_as_int`.
void restoreStaticBoolBytes(Field & value, const Field & as_int, const IDataType & type)
{
    if (value.isNull() || as_int.isNull())
        return;

    if (isBoolOrSimpleAggregateFunctionOfBool(type))
    {
        value = as_int;
    }
    else if (isDynamicVariantOrObject(type))
    {
        return;
    }
    else if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(&type))
    {
        restoreStaticBoolBytes(value, as_int, *nullable_type->getNestedType());
    }
    else if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(&type))
    {
        restoreStaticBoolBytes(value, as_int, *low_cardinality_type->getDictionaryType());
    }
    else if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(&type))
    {
        auto & tuple = value.safeGet<Tuple>();
        const auto & as_int_tuple = as_int.safeGet<Tuple>();
        const auto & element_types = tuple_type->getElements();
        if (tuple.size() != element_types.size() || as_int_tuple.size() != element_types.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of a tuple in a minmax index bound");
        for (size_t i = 0; i < tuple.size(); ++i)
            restoreStaticBoolBytes(tuple[i], as_int_tuple[i], *element_types[i]);
    }
    else if (const auto * array_type = typeid_cast<const DataTypeArray *>(&type))
    {
        auto & array = value.safeGet<Array>();
        const auto & as_int_array = as_int.safeGet<Array>();
        if (array.size() != as_int_array.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of an array in a minmax index bound");
        for (size_t i = 0; i < array.size(); ++i)
            restoreStaticBoolBytes(array[i], as_int_array[i], *array_type->getNestedType());
    }
    else if (const auto * map_type = typeid_cast<const DataTypeMap *>(&type))
    {
        /// Each element of a `Map` field is a `Tuple` of the key and the value.
        const auto & key_value_type = *assert_cast<const DataTypeArray &>(*map_type->getNestedType()).getNestedType();
        auto & map = value.safeGet<Map>();
        const auto & as_int_map = as_int.safeGet<Map>();
        if (map.size() != as_int_map.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of a map in a minmax index bound");
        for (size_t i = 0; i < map.size(); ++i)
            restoreStaticBoolBytes(map[i], as_int_map[i], key_value_type);
    }
}

/// Reads a bound of a `MIXED_BOOL_BOUNDS` column: its `Bool` values outside of a `Dynamic`, `Variant` or `JSON`
/// value as the stored bytes, and the ones inside such a value as `Bool` fields. A single read cannot do both,
/// because `read_bool_field_as_int` applies to the whole value, so the bound is read into a column, written back,
/// and read twice.
void deserializeMixedBoolBound(
    const ISerialization & serialization, const IDataType & type, Field & bound, ReadBuffer & istr, const FormatSettings & settings)
{
    auto column = type.createColumn();
    serialization.deserializeBinary(*column, istr, settings);

    WriteBufferFromOwnString bytes;
    serialization.serializeBinary(*column, 0, bytes, settings);

    ReadBufferFromString read_buffer(bytes.str());
    serialization.deserializeBinary(bound, read_buffer, settings);

    FormatSettings as_int_settings = settings;
    as_int_settings.binary.read_bool_field_as_int = true;
    Field as_int;
    ReadBufferFromString as_int_read_buffer(bytes.str());
    serialization.deserializeBinary(as_int, as_int_read_buffer, as_int_settings);

    restoreStaticBoolBytes(bound, as_int, type);
}

/// Whether a row between the bounds `min` and `max` of a granule can be below `min` once its `Bool` bytes other than
/// 0 and 1 are converted to 1. The bounds are values of `type` read with `read_bool_field_as_int`.
///
/// Values are compared lexicographically, element by element. Take a row with such a byte in the `Bool` at position
/// `p`. It is not below `min`, and the conversion only lowers it at `p`, so it gets below `min` only when it equals
/// `min` before `p` and the `Bool` of `min` at `p` is not 0. The row is not above `max` either. So either `max`
/// already differs from `min` before `p`, or `max` has a byte other than 0 and 1 at `p` too.
///
/// `max` is null once the upper bound differs from the lower bound before the current position.
bool convertedBoolMayBeBelowMin(const Field & min, const Field * & max, const IDataType & type)
{
    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(&type))
    {
        if (!min.isNull())
            return convertedBoolMayBeBelowMin(min, max, *nullable_type->getNestedType());
    }
    else if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(&type))
    {
        return convertedBoolMayBeBelowMin(min, max, *low_cardinality_type->getDictionaryType());
    }
    else if (isBoolOrSimpleAggregateFunctionOfBool(type))
    {
        if (min.getType() == Field::Types::UInt64 && min.safeGet<UInt64>() != 0)
        {
            if (min.safeGet<UInt64>() > 1 || !max || max->getType() != Field::Types::UInt64 || max->safeGet<UInt64>() > 1)
                return true;
        }
    }
    else if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(&type); tuple_type && min.getType() == Field::Types::Tuple)
    {
        const auto & min_tuple = min.safeGet<Tuple>();
        const auto & element_types = tuple_type->getElements();
        const Tuple * max_tuple = max && max->getType() == Field::Types::Tuple ? &max->safeGet<Tuple>() : nullptr;
        if (min_tuple.size() != element_types.size() || (max_tuple && max_tuple->size() != min_tuple.size()))
            return true;

        for (size_t i = 0; i < min_tuple.size(); ++i)
        {
            const Field * max_element = max_tuple && max ? &(*max_tuple)[i] : nullptr;
            if (convertedBoolMayBeBelowMin(min_tuple[i], max_element, *element_types[i]))
                return true;
            if (!max_element)
                max = nullptr;
        }
        return false;
    }
    else if (const auto * array_type = typeid_cast<const DataTypeArray *>(&type); array_type && min.getType() == Field::Types::Array)
    {
        const auto & min_array = min.safeGet<Array>();
        const Array * max_array = max && max->getType() == Field::Types::Array ? &max->safeGet<Array>() : nullptr;
        if (!max_array)
            max = nullptr;

        for (size_t i = 0; i < min_array.size(); ++i)
        {
            const Field * max_element = max && i < max_array->size() ? &(*max_array)[i] : nullptr;
            if (convertedBoolMayBeBelowMin(min_array[i], max_element, *array_type->getNestedType()))
                return true;
            if (!max_element)
                max = nullptr;
        }

        if (max && max_array->size() != min_array.size())
            max = nullptr;
        return false;
    }
    else if (const auto * map_type = typeid_cast<const DataTypeMap *>(&type); map_type && min.getType() == Field::Types::Map)
    {
        /// Each element of a `Map` field is a `Tuple` of the key and the value.
        const auto & key_value_type = *assert_cast<const DataTypeArray &>(*map_type->getNestedType()).getNestedType();
        const auto & min_map = min.safeGet<Map>();
        const Map * max_map = max && max->getType() == Field::Types::Map ? &max->safeGet<Map>() : nullptr;
        if (!max_map)
            max = nullptr;

        for (size_t i = 0; i < min_map.size(); ++i)
        {
            const Field * max_element = max && i < max_map->size() ? &(*max_map)[i] : nullptr;
            if (convertedBoolMayBeBelowMin(min_map[i], max_element, key_value_type))
                return true;
            if (!max_element)
                max = nullptr;
        }

        if (max && max_map->size() != min_map.size())
            max = nullptr;
        return false;
    }

    /// A value with no `Bool` inside, a `NULL`, or a `Bool` that cannot lower a row below `min`.
    if (max && *max != min)
        max = nullptr;
    return false;
}

}

MergeTreeIndexGranuleMinMax::MergeTreeIndexGranuleMinMax(const String & index_name_, const Block & index_sample_block_)
    : index_name(index_name_)
    , index_sample_block(index_sample_block_)
{
    initSerializations();
}

MergeTreeIndexGranuleMinMax::MergeTreeIndexGranuleMinMax(
    const String & index_name_,
    const Block & index_sample_block_,
    Ranges && hyperrectangle_)
    : index_name(index_name_)
    , index_sample_block(index_sample_block_)
    , hyperrectangle(std::move(hyperrectangle_))
{
    initSerializations();
}

void MergeTreeIndexGranuleMinMax::initSerializations()
{
    for (size_t i = 0; i < index_sample_block.columns(); ++i)
    {
        const DataTypePtr & type = index_sample_block.getByPosition(i).type;
        serializations.push_back(type->getDefaultSerialization());
        bool_columns.push_back(getBoolBoundsKind(type));
        has_runtime_typed_type.push_back(hasRuntimeTypedType(type));
    }
    datatypes = index_sample_block.getDataTypes();
    /// A `Bool` column can hold any byte (e.g. `INSERT ... SELECT toUInt8(2)`), so its bounds are read as the stored
    /// bytes rather than converted to `true`, and widened in `widenBoolBounds`. The same holds for a `Bool` inside
    /// a `Tuple`, an `Array` or a `Map`. A `Bool` in a `Dynamic`, `Variant` or `JSON` value is compared as a `Bool`
    /// field, so it is still read as one (see `getBoolBoundsKind` and `deserializeMixedBoolBound`).
    bool_format_settings.binary.read_bool_field_as_int = true;
}

void MergeTreeIndexGranuleMinMax::serializeBinary(WriteBuffer & ostr) const
{
    if (empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Attempt to write empty minmax index {}", backQuote(index_name));

    for (size_t i = 0; i < index_sample_block.columns(); ++i)
    {
        serializations[i]->serializeBinary(hyperrectangle[i].left, ostr, getDefaultFormatSettings());
        serializations[i]->serializeBinary(hyperrectangle[i].right, ostr, getDefaultFormatSettings());
    }
}

void MergeTreeIndexGranuleMinMax::deserializeBinary(ReadBuffer & istr, MergeTreeIndexVersion version)
{
    const size_t num_columns = index_sample_block.columns();

    /// On subsequent calls (when granule is reused), deserialize directly into the existing
    /// Range objects instead of clearing the vector and constructing new Ranges each time.
    /// This avoids repeated vector operations and Field copy-constructions
    /// in hot loops (e.g. skip index evaluation over hundreds of thousands of granules).
    const bool update_in_place = (hyperrectangle.size() == num_columns);

    if (!update_in_place)
        hyperrectangle.clear();

    Field min_val;
    Field max_val;

    for (size_t i = 0; i < num_columns; ++i)
    {
        /// When updating in place, deserialize directly into the Range's fields.
        Field & min_ref = update_in_place ? static_cast<Field &>(hyperrectangle[i].left) : min_val;
        Field & max_ref = update_in_place ? static_cast<Field &>(hyperrectangle[i].right) : max_val;
        switch (version)
        {
            case 1:
                if (!datatypes[i]->isNullable())
                {
                    deserializeBound(i, min_ref, istr);
                    deserializeBound(i, max_ref, istr);
                }
                else
                {
                    /// NOTE: that this serialization differs from
                    /// IMergeTreeDataPart::MinMaxIndex::load() to preserve
                    /// backward compatibility.
                    ///
                    /// But this is deprecated format, so this is OK.

                    bool is_null = false;
                    readBinary(is_null, istr);
                    if (!is_null)
                    {
                        deserializeBound(i, min_ref, istr);
                        deserializeBound(i, max_ref, istr);
                    }
                    else
                    {
                        min_ref = Null();
                        max_ref = Null();
                    }
                }
                break;

            /// New format with proper Nullable support for values that include NULL values
            case 2:
                deserializeBound(i, min_ref, istr);
                deserializeBound(i, max_ref, istr);

                // NULL_LAST
                if (min_ref.isNull())
                    min_ref = POSITIVE_INFINITY;
                if (max_ref.isNull())
                    max_ref = POSITIVE_INFINITY;

                break;
            default:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown index version {}.", version);
        }

        widenBoolBounds(i, min_ref, max_ref);

        /// The bounds of values whose type is known only at runtime may not cover the rows of the granule: `getExtremes`
        /// orders such values by type name, or ignores them, and `Range` orders the resulting `Field`s by type tag.
        if (has_runtime_typed_type[i])
        {
            min_ref = NEGATIVE_INFINITY;
            max_ref = POSITIVE_INFINITY;
        }

        if (update_in_place)
        {
            hyperrectangle[i].left_included = true;
            hyperrectangle[i].right_included = true;
        }
        else
        {
            hyperrectangle.emplace_back(min_val, true, max_val, true);
        }
    }
}

void MergeTreeIndexGranuleMinMax::deserializeBound(size_t i, Field & bound, ReadBuffer & istr) const
{
    if (bool_columns[i] == MIXED_BOOL_BOUNDS)
        deserializeMixedBoolBound(*serializations[i], *datatypes[i], bound, istr, format_settings);
    else
        serializations[i]->deserializeBinary(bound, istr, bool_columns[i] ? bool_format_settings : format_settings);
}

void MergeTreeIndexGranuleMinMax::widenBoolBounds(size_t i, Field & min, Field & max) const
{
    normalizeBoolFields(min);
    normalizeBoolFields(max);

    /// Some functions see the stored byte of a `Bool` (`b = true`, `toUInt8(b) = 2`), others see it converted to
    /// 0 or 1 (`b IN (true)`). A granule with bytes in `[2, 2]` must match both `toUInt8(b) = 2` and `b IN (true)`,
    /// so its range is widened to `[1, 2]`: the lower bound covers the converted value too. The upper bound
    /// already does, and a granule of only 0 and 1 is not changed.
    if (bool_columns[i] == SCALAR_BOOL_BOUNDS && min.getType() == Field::Types::UInt64 && min.safeGet<UInt64>() > 1)
        min = UInt64(1);

    /// The same for a `Bool` inside a `Tuple`, an `Array` or a `Map`: `(2)` is read as `(2)` or as `(1)`. Such
    /// values are ordered lexicographically, so replacing the byte in place would not give a lower bound for
    /// the elements after it (`(3, 0)` is above `(2, 5)`, but `(1, 0)` is below `(1, 5)`). The lower bound is
    /// dropped instead; the upper bound already covers the converted values, which are never greater.
    ///
    /// The row with the byte need not be the lower bound: a granule of several marks with `(1, 5)` and `(2, 0)`
    /// has the bounds `[(1, 5), (2, 0)]`, and `(2, 0)` converted is `(1, 0)`. So the upper bound is checked as
    /// well. A granule of only 0 and 1 between equal prefixes, e.g. `[(1, 0), (1, 5)]`, keeps its lower bound.
    if (bool_columns[i] == NESTED_BOOL_BOUNDS || bool_columns[i] == MIXED_BOOL_BOUNDS)
    {
        const Field * max_bound = &max;
        if (convertedBoolMayBeBelowMin(min, max_bound, *datatypes[i]))
            min = NEGATIVE_INFINITY;
    }
}

void MergeTreeIndexGranuleMinMax::adjustLikeDeserialized()
{
    for (size_t i = 0; i < hyperrectangle.size(); ++i)
    {
        widenBoolBounds(i, static_cast<Field &>(hyperrectangle[i].left), static_cast<Field &>(hyperrectangle[i].right));
        /// See `deserializeBinary`.
        if (has_runtime_typed_type[i])
        {
            static_cast<Field &>(hyperrectangle[i].left) = NEGATIVE_INFINITY;
            static_cast<Field &>(hyperrectangle[i].right) = POSITIVE_INFINITY;
        }
    }
}

MergeTreeIndexAggregatorMinMax::MergeTreeIndexAggregatorMinMax(const String & index_name_, const Block & index_sample_block_)
    : index_name(index_name_)
    , index_sample_block(index_sample_block_)
{
}

MergeTreeIndexGranulePtr MergeTreeIndexAggregatorMinMax::getGranuleAndReset()
{
    return std::make_shared<MergeTreeIndexGranuleMinMax>(index_name, index_sample_block, std::move(hyperrectangle));
}

void MergeTreeIndexAggregatorMinMax::update(const Block & block, size_t * pos, size_t limit)
{
    if (*pos >= block.rows())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The provided position is not less than the number of block rows. "
                "Position: {}, Block rows: {}.", *pos, block.rows());

    size_t rows_read = std::min(limit, block.rows() - *pos);

    FieldRef field_min;
    FieldRef field_max;
    size_t range_start = *pos;
    size_t range_end = *pos + rows_read;
    for (size_t i = 0; i < index_sample_block.columns(); ++i)
    {
        auto index_column_name = index_sample_block.getByPosition(i).name;
        const auto & src_column = block.getByName(index_column_name).column;
        /// Only LowCardinality needs unwrapping to expose a nested Nullable; gate the call so other
        /// columns are untouched. LC(Nullable(T)) then takes getExtremesNullLast (keeps the +inf NULL
        /// sentinel; otherwise IS NULL wrongly prunes). getExtremes on LC materializes internally too,
        /// so this adds no extra work.
        const auto column = src_column->lowCardinality() ? src_column->convertToFullColumnIfLowCardinality() : src_column;
        if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(column.get()))
            column_nullable->getExtremesNullLast(field_min, field_max, range_start, range_end);
        else
            column->getExtremes(field_min, field_max, range_start, range_end);

        if (hyperrectangle.size() <= i)
        {
            hyperrectangle.emplace_back(field_min, true, field_max, true);
        }
        else
        {
            hyperrectangle[i].left
                = accurateLess(hyperrectangle[i].left, field_min) ? hyperrectangle[i].left : field_min;
            hyperrectangle[i].right
                = accurateLess(hyperrectangle[i].right, field_max) ? field_max : hyperrectangle[i].right;
        }
    }

    *pos += rows_read;
}

namespace
{

constexpr auto OUTPUT_CAN_BE_TRUE = "__minmax_can_be_true";

KeyCondition buildCondition(const IndexDescription & index, const ActionsDAGWithInversionPushDown & filter_dag, ContextPtr context)
{
    const bool preserve_direct_comparisons = context->getSettingsRef()[Setting::use_minmax_index_bulk_filtering];
    /// A `NOT IN` atom can skip only a granule that holds one value.
    return KeyCondition{
        filter_dag,
        context,
        index.column_names,
        index.expression,
        /* single_point_ = */ false,
        /* skip_analysis_ = */ false,
        /* require_ready_sets_ = */ false,
        /* require_ready_sets_for_not_in_ = */ true,
        /* preserve_direct_comparisons_ = */ preserve_direct_comparisons};
}

using Function = KeyCondition::RPNElement::Function;

String minMaxInputName(bool is_max, size_t column_index)
{
    return fmt::format("__minmax_{}_{}", is_max ? "max" : "min", column_index);
}

const ActionsDAG::Node & addConstUInt8(ActionsDAG & dag, UInt8 value, String name)
{
    auto type = make_intrusive<DataTypeUInt8>();
    auto column = type->createColumnConst(1, Field(value));
    return dag.addColumn(std::move(column), std::move(type), std::move(name));
}

const ActionsDAG::Node & addLiteral(ActionsDAG & dag, const ConstantValue & value, const String & name_hint)
{
    return dag.addColumn(value.getColumn(), value.getType(), name_hint);
}

const ActionsDAG::Node & addNamedFunction(ActionsDAG & dag, const String & fn_name, ActionsDAG::NodeRawConstPtrs children, ContextPtr context)
{
    auto resolver = FunctionFactory::instance().get(fn_name, context);
    return dag.addFunction(resolver, std::move(children), {});
}

/// Whether an SQL comparison of a `key_type` value with a `constant_type` value may have to bring one side
/// to a different decimal scale. `DecimalComparison` throws `DECIMAL_OVERFLOW` when such a rescaling does
/// not fit, e.g. for a `DateTime64(9)` key and a `UInt64` bound above `INT64_MAX`, while the scalar `Range`
/// comparison handles any bound. The rescaled side may also be the key, so the overflow may depend on the data.
bool comparisonMayRescaleDecimal(const DataTypePtr & key_type, const DataTypePtr & constant_type)
{
    const auto * key_tuple = typeid_cast<const DataTypeTuple *>(key_type.get());
    const auto * constant_tuple = typeid_cast<const DataTypeTuple *>(constant_type.get());
    if (key_tuple || constant_tuple)
    {
        if (!key_tuple || !constant_tuple)
            return true;
        const auto & key_elements = key_tuple->getElements();
        const auto & constant_elements = constant_tuple->getElements();
        if (key_elements.size() != constant_elements.size())
            return true;
        for (size_t i = 0; i < key_elements.size(); ++i)
            if (comparisonMayRescaleDecimal(removeLowCardinality(key_elements[i]), removeLowCardinality(constant_elements[i])))
                return true;
        return false;
    }

    return tryGetDecimalScale(*key_type) != tryGetDecimalScale(*constant_type);
}

/// Emit the two UInt8 nodes (intersects, contains) for a direct comparison atom.
std::pair<const ActionsDAG::Node *, const ActionsDAG::Node *>
buildIntersectsAndContains(
    ActionsDAG & dag,
    const KeyCondition::RPNElement & element,
    const DataTypes & index_data_types,
    const std::vector<std::pair<const ActionsDAG::Node *, const ActionsDAG::Node *>> & minmax_input_nodes,
    ContextPtr context)
{
    if (!element.monotonic_functions_chain.empty()
        || element.bloom_filter_data.has_value()
        || element.argument_num_of_space_filling_curve.has_value()
        || element.key_columns.size() != 1
        || !element.direct_comparison)
        return {nullptr, nullptr};

    const size_t key_column = element.getKeyColumn();
    if (key_column >= index_data_types.size() || key_column >= minmax_input_nodes.size())
        return {nullptr, nullptr};

    /// `lower_bound` below repairs the NaN semantics only for a top-level float. The bounds of a `Tuple`
    /// are built from `getExtremes` per element, so they may combine a NaN with values of different rows,
    /// and an SQL comparison of such a bound does not agree with the scalar `Range` ordering.
    const auto key_type = removeLowCardinality(index_data_types[key_column]);
    if (!WhichDataType(key_type).isFloat() && KeyCondition::typeMayHideNaN(key_type))
        return {nullptr, nullptr};

    const auto & comparison = *element.direct_comparison;
    const ConstantValue * constant = comparison.constant.get();

    /// Compare in the key type when it holds the constant exactly. Otherwise the comparison would rescale
    /// either the constant, which may overflow, or the bounds, which may overflow depending on the data.
    std::optional<ConstantValue> constant_of_key_type;
    if (comparisonMayRescaleDecimal(key_type, removeLowCardinality(constant->getType())))
    {
        /// A strict conversion of an integer is exact: a whole number of seconds or units, Null on overflow.
        /// `tryConvertFieldToTypeExact` would also require the round trip back to the integer type.
        const auto & constant_type = constant->getType();
        Field converted = isNativeInteger(constant_type)
            ? tryConvertFieldToType(constant->getField(), *key_type, constant_type.get(), {}, /*strict=*/ true)
            : tryConvertFieldToTypeExact(constant->getField(), *key_type, constant_type.get());
        if (converted.isNull())
            return {nullptr, nullptr};
        constant = &constant_of_key_type.emplace(converted, key_type);
    }

    const auto & min_node = *minmax_input_nodes[key_column].first;
    const auto & max_node = *minmax_input_nodes[key_column].second;
    const auto & literal = addLiteral(dag, *constant, fmt::format("__minmax_lit_{}", key_column));

    auto compare = [&](std::string_view name, const ActionsDAG::Node & value)
    {
        return &addNamedFunction(dag, String(name), {&value, &literal}, context);
    };

    auto lower_bound = [&](std::string_view name)
    {
        const ActionsDAG::Node * intersects = compare(name, max_node);
        const ActionsDAG::Node * contains = compare(name, min_node);

        /// SQL comparisons with NaN are unordered, unlike the scalar Range ordering.
        if (WhichDataType(key_type).isFloat())
        {
            const auto & max_is_nan = addNamedFunction(dag, "isNaN", {&max_node}, context);
            const auto & min_is_nan = addNamedFunction(dag, "isNaN", {&min_node}, context);
            const auto & max_is_finite = addNamedFunction(dag, "not", {&max_is_nan}, context);
            const auto & min_is_finite = addNamedFunction(dag, "not", {&min_is_nan}, context);
            const auto & mixed_finite_and_nan = addNamedFunction(dag, "and", {&max_is_nan, &min_is_finite}, context);
            intersects = &addNamedFunction(dag, "or", {intersects, &mixed_finite_and_nan}, context);
            contains = &addNamedFunction(dag, "and", {contains, &max_is_finite}, context);
        }
        return std::pair{intersects, contains};
    };

    using Operator = KeyCondition::RPNElement::DirectComparison::Operator;
    switch (comparison.op)
    {
        case Operator::Less:
            return {compare("less", min_node), compare("less", max_node)};
        case Operator::LessOrEquals:
            return {compare("lessOrEquals", min_node), compare("lessOrEquals", max_node)};
        case Operator::Greater:
            return lower_bound("greater");
        case Operator::GreaterOrEquals:
            return lower_bound("greaterOrEquals");
        case Operator::Equals:
        case Operator::NotEquals:
        {
            const auto [intersects_lower, contains_lower] = lower_bound("greaterOrEquals");
            const auto * intersects_upper = compare("lessOrEquals", min_node);
            const auto * contains_upper = compare("lessOrEquals", max_node);
            const auto & intersects = addNamedFunction(dag, "and", {intersects_upper, intersects_lower}, context);
            const auto & contains = addNamedFunction(dag, "and", {contains_upper, contains_lower}, context);
            return {&intersects, &contains};
        }
    }
    UNREACHABLE();
}

/// Lower the RPN into an ActionsDAG producing `can_be_true`, or return nullptr when an
/// element cannot be represented by direct typed comparisons.
ExpressionActionsPtr tryBuildMinMaxActions(
    const KeyCondition & key_condition,
    const DataTypes & index_data_types,
    const ContextPtr & context)
{
    const auto & rpn = key_condition.getRPN();
    if (rpn.empty())
        return nullptr;

    ActionsDAG dag;

    /// Nullable inputs produce nullable comparison masks and have a different serialized shape;
    /// leave them on the scalar path. This includes a nullable type nested in a `Tuple`, e.g.
    /// `Tuple(Nullable(Int32), Int32)`, whose comparisons return `Nullable(UInt8)` as well.
    std::vector<std::pair<const ActionsDAG::Node *, const ActionsDAG::Node *>> inputs;
    inputs.reserve(index_data_types.size());
    for (size_t i = 0; i < index_data_types.size(); ++i)
    {
        if (hasTypeThatCanContainNulls(index_data_types[i]))
            return nullptr;
        /// The batched path reads the stored bytes of a `Bool` as they are, but a byte other than 0 and 1 is
        /// seen as `true` by some functions (`b IN (true)`), so the bounds have to be widened as in
        /// `MergeTreeIndexGranuleMinMax::widenBoolBounds`. Leave such columns on the scalar path.
        if (getBoolBoundsKind(index_data_types[i]) != NO_BOOL_BOUNDS)
            return nullptr;
        /// `MergeTreeIndexGranuleMinMax::deserializeBinary` discards the bounds of such types, this path would use them.
        if (hasRuntimeTypedType(index_data_types[i]))
            return nullptr;
        /// A `LowCardinality` input would make every comparison node return `LowCardinality(UInt8)`,
        /// and `can_be_true` is consumed as a plain `ColumnUInt8`. The bounds are read as full columns
        /// in `getPossibleGranules`, so the DAG works on the nested type.
        const auto input_type = removeLowCardinality(index_data_types[i]);
        String min_name = minMaxInputName(false, i);
        String max_name = minMaxInputName(true, i);
        const auto & min_input = dag.addInput(min_name, input_type);
        const auto & max_input = dag.addInput(max_name, input_type);
        inputs.emplace_back(&min_input, &max_input);
    }

    /// Walk RPN, maintaining a stack of (can_be_true, can_be_false) node pairs.
    using NodePair = std::pair<const ActionsDAG::Node *, const ActionsDAG::Node *>;
    std::vector<NodePair> stack;
    stack.reserve(rpn.size());

    auto push_const = [&](bool v)
    {
        const auto & ctr = addConstUInt8(dag, v ? 1 : 0, v ? "const_true_ctr" : "const_false_ctr");
        const auto & cbf = addConstUInt8(dag, v ? 0 : 1, v ? "const_false_cbf" : "const_true_cbf");
        stack.emplace_back(&ctr, &cbf);
    };

    auto push_unknown = [&]()
    {
        const auto & t = addConstUInt8(dag, 1, "unknown_true");
        stack.emplace_back(&t, &t);
    };

    for (const auto & element : rpn)
    {
        switch (element.function)
        {
            case Function::FUNCTION_UNKNOWN:
                push_unknown();
                break;
            case Function::ALWAYS_TRUE:
                push_const(true);
                break;
            case Function::ALWAYS_FALSE:
                push_const(false);
                break;
            case Function::FUNCTION_IN_RANGE:
            case Function::FUNCTION_NOT_IN_RANGE:
            {
                auto [intersects, contains] = buildIntersectsAndContains(dag, element, index_data_types, inputs, context);
                if (!intersects || !contains)
                    return nullptr;
                /// Same as `KeyCondition::relaxAtomsOverNaNHidingColumns` for the scalar path: the bounds come
                /// from `getExtremes`, which skips NaN, so a granule may hold a row outside of them.
                const ActionsDAG::Node * cbf = KeyCondition::typeMayHideNaN(index_data_types[element.getKeyColumn()])
                    ? &addConstUInt8(dag, 1, "nan_hiding_cbf")
                    : &addNamedFunction(dag, "not", {contains}, context);
                if (element.function == Function::FUNCTION_NOT_IN_RANGE)
                {
                    /// BoolMask negation: swap (ctr, cbf).
                    stack.emplace_back(cbf, intersects);
                }
                else
                {
                    stack.emplace_back(intersects, cbf);
                }
                break;
            }
            case Function::FUNCTION_AND:
            {
                if (stack.size() < 2)
                    return nullptr;
                auto rhs = stack.back(); stack.pop_back();
                auto lhs = stack.back(); stack.pop_back();
                const auto & ctr = addNamedFunction(dag, "and", {lhs.first, rhs.first}, context);
                const auto & cbf = addNamedFunction(dag, "or", {lhs.second, rhs.second}, context);
                stack.emplace_back(&ctr, &cbf);
                break;
            }
            case Function::FUNCTION_OR:
            {
                if (stack.size() < 2)
                    return nullptr;
                auto rhs = stack.back(); stack.pop_back();
                auto lhs = stack.back(); stack.pop_back();
                const auto & ctr = addNamedFunction(dag, "or", {lhs.first, rhs.first}, context);
                const auto & cbf = addNamedFunction(dag, "and", {lhs.second, rhs.second}, context);
                stack.emplace_back(&ctr, &cbf);
                break;
            }
            case Function::FUNCTION_NOT:
            {
                if (stack.empty())
                    return nullptr;
                auto top = stack.back();
                stack.back() = {top.second, top.first};
                break;
            }
            default:
                /// FUNCTION_IN_SET, FUNCTION_NOT_IN_SET, FUNCTION_IS_NULL, FUNCTION_IS_NOT_NULL,
                /// FUNCTION_ARGS_IN_HYPERRECTANGLE, FUNCTION_POINT_IN_POLYGON: not expressible here.
                return nullptr;
        }
    }

    if (stack.size() != 1)
        return nullptr;

    const auto & output = dag.addAlias(*stack.back().first, OUTPUT_CAN_BE_TRUE);
    dag.getOutputs().clear();
    dag.getOutputs().push_back(&output);

    /// Allow expression compilation when enabled by settings.
    ExpressionActionsSettings expr_settings(context, CompileExpressions::yes);
    return std::make_shared<ExpressionActions>(std::move(dag), expr_settings);
}

}

MergeTreeIndexConditionMinMax::MergeTreeIndexConditionMinMax(
    const IndexDescription & index, const ActionsDAGWithInversionPushDown & filter_dag, ContextPtr context_)
    : WithContext(context_)
    , min_granules_for_bulk_filtering(context_->getSettingsRef()[Setting::minmax_index_bulk_filtering_min_granules])
    , index_data_types(index.data_types)
    , condition(buildCondition(index, filter_dag, context_))
{
    /// The granule bound comes from `getExtremes`, which skips NaN.
    condition.relaxAtomsOverNaNHidingColumns(index_data_types);
}

bool MergeTreeIndexConditionMinMax::supportsBulkFiltering() const
{
    std::call_once(init_minmax_actions, [this]
    {
        const auto query_context = getContext();
        if (query_context->getSettingsRef()[Setting::use_minmax_index_bulk_filtering] && !alwaysUnknownOrTrue())
            minmax_actions = tryBuildMinMaxActions(condition, index_data_types, query_context);
    });
    return minmax_actions != nullptr;
}

bool MergeTreeIndexConditionMinMax::alwaysUnknownOrTrue() const
{
    return rpnEvaluatesAlwaysUnknownOrTrue(
        condition.getRPN(),
        {KeyCondition::RPNElement::FUNCTION_NOT_IN_RANGE,
         KeyCondition::RPNElement::FUNCTION_IN_RANGE,
         KeyCondition::RPNElement::FUNCTION_IN_SET,
         KeyCondition::RPNElement::FUNCTION_NOT_IN_SET,
         KeyCondition::RPNElement::FUNCTION_ARGS_IN_HYPERRECTANGLE,
         KeyCondition::RPNElement::FUNCTION_POINT_IN_POLYGON,
         KeyCondition::RPNElement::FUNCTION_ATOM_GROUP,
         KeyCondition::RPNElement::FUNCTION_IS_NULL,
         KeyCondition::RPNElement::FUNCTION_IS_NOT_NULL,
         KeyCondition::RPNElement::ALWAYS_FALSE});
}

bool MergeTreeIndexConditionMinMax::mayBeTrueOnGranule(const MergeTreeIndexGranulePtr & idx_granule, const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn) const
{
    const MergeTreeIndexGranuleMinMax & granule = typeid_cast<const MergeTreeIndexGranuleMinMax &>(*idx_granule);
    return condition.checkInHyperrectangle(granule.hyperrectangle, index_data_types, {}, update_partial_disjunction_result_fn).can_be_true;
}

std::string MergeTreeIndexConditionMinMax::getDescription() const
{
    return condition.getDescription().condition;
}

MergeTreeIndexGranulePtr MergeTreeIndexMinMax::createIndexGranule() const
{
    return std::make_shared<MergeTreeIndexGranuleMinMax>(index.name, index.sample_block);
}


MergeTreeIndexAggregatorPtr MergeTreeIndexMinMax::createIndexAggregator() const
{
    return std::make_shared<MergeTreeIndexAggregatorMinMax>(index.name, index.sample_block);
}

MergeTreeIndexConditionPtr MergeTreeIndexMinMax::createIndexCondition(
    const ActionsDAG::Node * predicate, ContextPtr context) const
{
    ActionsDAGWithInversionPushDown filter_dag(predicate, context, /* boolean_context */ true);
    return std::make_shared<MergeTreeIndexConditionMinMax>(index, filter_dag, context);
}

bool MergeTreeIndexMinMax::mayBeUsefulForFilter(const NameSet & filter_leaf_names) const
{
    if (!index.expression)
        return true;
    /// `KeyCondition` matches a filter node to a key subexpression by name: a leaf is named by its result name,
    /// any other node `f(...)`. Without a match the condition has no key atom and is never useful.
    for (const auto & action : index.expression->getActions())
    {
        const auto & name = action.node->result_name;
        if (name.ends_with(')') || filter_leaf_names.contains(name))
            return true;
    }
    return false;
}

MergeTreeIndexFormat MergeTreeIndexMinMax::getPhysicalFormat(
    const MergeTreeDataPartChecksums & checksums, const IDataPartStorage & storage, const std::string & relative_path_prefix) const
{
    if (indexFileExistsInChecksums(checksums, relative_path_prefix, ".idx2", &storage))
        return {2, {{MergeTreeIndexSubstream::Type::Regular, "", ".idx2"}}};

    if (indexFileExistsInChecksums(checksums, relative_path_prefix, ".idx", &storage))
        return {1, {{MergeTreeIndexSubstream::Type::Regular, "", ".idx"}}};

    return {0 /* unknown */, {}};
}

MergeTreeIndexBulkGranulesMinMax::MergeTreeIndexBulkGranulesMinMax(const String & index_name_, const Block & index_sample_block_,
                                                                   size_t index_granularity_, int direction_, size_t size_hint_, size_t last_part_granule_, bool store_map_) :
    index_name(index_name_)
    , index_sample_block(index_sample_block_)
    , index_granularity(index_granularity_)
    , direction(direction_)
    , last_part_granule(last_part_granule_)
    , store_map(store_map_)
{
    const DataTypePtr & type = index_sample_block.getByPosition(0).type;
    serialization = type->getDefaultSerialization();
    /// Keep the stored bytes of a `Bool` bound, as `MergeTreeIndexGranuleMinMax` does.
    const auto bool_bounds_kind = getBoolBoundsKind(type);
    if (bool_bounds_kind == MIXED_BOOL_BOUNDS)
        bound_type = type;
    else if (bool_bounds_kind != NO_BOOL_BOUNDS)
        format_settings.binary.read_bool_field_as_int = true;
    granules.reserve(size_hint_);
}

void MergeTreeIndexBulkGranulesMinMax::deserializeBinary(size_t granule_num, ReadBuffer & istr, MergeTreeIndexVersion /*version*/)
{
    Field value;
    Field scratch;

    /// The order in which values are read depends on 'direction':
    /// If direction == ASC, we need only min value, discard max value
    /// If direction == DESC, we need only max value, discard min value
    auto deserialize_bound = [&](Field & bound)
    {
        if (bound_type)
            deserializeMixedBoolBound(*serialization, *bound_type, bound, istr, format_settings);
        else
            serialization->deserializeBinary(bound, istr, format_settings);
    };

    if (direction == 1)
    {
        deserialize_bound(value);
        deserialize_bound(scratch);
    }
    else
    {
        deserialize_bound(scratch);
        deserialize_bound(value);
    }

    normalizeBoolFields(value);

    /// If index granularity is not 1, we insert the same value as the min
    /// or max for all the corresponding granules. For our top-K purpose, this
    /// is safe and maybe lead to false positives, but never wrong results.
    for (size_t i = 0; i < index_granularity; ++i)
    {
        auto part_granule_num = (granule_num * index_granularity) + i;
        if (part_granule_num >= last_part_granule)
            break;

        granules.emplace_back(MinMaxGranule{part_granule_num, value});
        if (store_map)
            granules_map.emplace(part_granule_num, granules.size() - 1);
    }
    empty = false;
}

/// Get top K granules of a single part
template<bool handle_ties>
void MergeTreeIndexBulkGranulesMinMax::getTopKMarks(size_t n, std::vector<MinMaxGranule> & result)
{
    if (n == 0)
        return;

    if (n >= granules.size())
    {
        result.insert(result.end(), granules.begin(), granules.end());
        return;
    }

    std::priority_queue<MinMaxGranuleItem> queue;

    for (const auto & granule : granules)
    {
        if constexpr (!handle_ties) /// more common case
        {
            if (queue.size() < n)
                queue.push({direction, 0, granule.granule_num, granule.min_or_max_value});
            else if ((direction == 1 && granule.min_or_max_value < queue.top().min_or_max_value) ||
                        (direction == -1 && granule.min_or_max_value > queue.top().min_or_max_value))
            {
                queue.pop();
                queue.push({direction, 0, granule.granule_num, granule.min_or_max_value});
            }
        }
        else
        {
            /// we need to return more than 'k' granules
            queue.push({-direction, 0, granule.granule_num, granule.min_or_max_value});
        }
    }

    if constexpr (!handle_ties)
    {
        while (!queue.empty())
        {
            result.push_back({queue.top().granule_num, queue.top().min_or_max_value});
            queue.pop();
        }
    }
    else
    {
        /// The product is a lower bound on how many granules to keep, so it saturates instead of wrapping.
        size_t min_granules_to_select = 0;
        if (common::mulOverflow(n, index_granularity, min_granules_to_select))
            min_granules_to_select = std::numeric_limits<size_t>::max();

        auto threshold = queue.top();
        for (size_t i = 0; i < min_granules_to_select && !queue.empty(); ++i)
        {
            threshold = queue.top();
            result.push_back({queue.top().granule_num, queue.top().min_or_max_value});
            queue.pop();
        }

        while (!queue.empty() && queue.top().min_or_max_value == threshold.min_or_max_value)
        {
            result.push_back({queue.top().granule_num, queue.top().min_or_max_value});
            queue.pop();
        }
    }
}

void MergeTreeIndexBulkGranulesMinMax::getTopKMarks(size_t n, bool handle_ties, std::vector<MinMaxGranule> & result)
{
    if (handle_ties)
        getTopKMarks<true>(n, result);
    else
        getTopKMarks<false>(n, result);
}

/// This routine is for top-N of top-N granules from all parts
template<bool handle_ties>
void MergeTreeIndexBulkGranulesMinMax::getTopKMarks(int direction,
                                                    size_t n,
                                                    size_t index_granularity,
                                                    const std::vector<std::vector<MinMaxGranule>> & parts,
                                                    std::vector<MarkRanges> & result)
{
    if (n == 0)
        return;

    std::priority_queue<MinMaxGranuleItem> queue;

    for (size_t part_index = 0; part_index < parts.size(); ++part_index)
    {
        for (const auto & granule : parts[part_index])
        {
            if constexpr (!handle_ties) /// more common case
            {
                if (queue.size() < n)
                    queue.push({direction, part_index, granule.granule_num, granule.min_or_max_value});
                else if ((direction == 1 && granule.min_or_max_value < queue.top().min_or_max_value) ||
                            (direction == -1 && granule.min_or_max_value > queue.top().min_or_max_value))
                {
                    queue.pop();
                    queue.push({direction, part_index, granule.granule_num, granule.min_or_max_value});
                }
            }
            else
            {
                /// we need to return more than 'k' granules
                queue.push({-direction, part_index, granule.granule_num, granule.min_or_max_value});
            }
        }
    }

    if (queue.empty())
        return;

    result.resize(parts.size(), {});
    if constexpr (!handle_ties)
    {
        while (!queue.empty())
        {
            const auto & item = queue.top();
            result[item.part_index].push_back({item.granule_num, item.granule_num + 1});
            queue.pop();
        }
    }
    else
    {
        /// The product is a lower bound on how many granules to keep, so it saturates instead of wrapping.
        size_t min_granules_to_select = 0;
        if (common::mulOverflow(n, index_granularity, min_granules_to_select))
            min_granules_to_select = std::numeric_limits<size_t>::max();

        auto threshold = queue.top();
        for (size_t i = 0; i < min_granules_to_select && !queue.empty(); ++i)
        {
            const auto & item = queue.top();
            threshold = queue.top();
            result[item.part_index].push_back({item.granule_num, item.granule_num + 1});
            queue.pop();
        }

        while (!queue.empty() && queue.top().min_or_max_value == threshold.min_or_max_value)
        {
            const auto & item = queue.top();
            result[item.part_index].push_back({item.granule_num, item.granule_num + 1});
            queue.pop();
        }
    }

    for (auto & part_ranges : result)
        std::sort(part_ranges.begin(), part_ranges.end());
}

void MergeTreeIndexBulkGranulesMinMax::getTopKMarks(int direction,
                                                    size_t n,
                                                    size_t index_granularity,
                                                    bool handle_ties,
                                                    const std::vector<std::vector<MinMaxGranule>> & parts,
                                                    std::vector<MarkRanges> & result)
{
    if (handle_ties)
        getTopKMarks<true>(direction, n, index_granularity, parts, result);
    else
        getTopKMarks<false>(direction, n, index_granularity, parts, result);
}

namespace
{

/// About one default block of `UInt64` pairs. A single large granule can exceed the budget.
constexpr size_t MAX_MINMAX_BATCH_BYTES = 1_MiB;

using ReadPairs = MergeTreeIndexBulkGranulesMinMaxColumnar::ReadPairs;

template <typename T>
ReadPairs getNativeReader(const IColumn & column)
{
    if (!typeid_cast<const ColumnVector<T> *>(&column))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected column {} for native minmax index reader", column.getName());

    return [](IColumn & min_col, IColumn & max_col, ReadBuffer & istr, size_t count)
    {
        auto & min_data = assert_cast<ColumnVector<T> &>(min_col).getData();
        auto & max_data = assert_cast<ColumnVector<T> &>(max_col).getData();
        /// The same byte order as `SerializationNumber::serializeBinary`, which wrote the granule.
        for (size_t i = 0; i < count; ++i)
        {
            T raw;
            readBinaryLittleEndian(raw, istr);
            min_data.push_back(raw);
            readBinaryLittleEndian(raw, istr);
            max_data.push_back(raw);
        }
    };
}

/// Only types whose bounds are stored as two native numbers, without any wrapper bytes.
ReadPairs getNativeReader(const IDataType & type, const IColumn & column)
{
    WhichDataType which(type);
    if (which.isUInt8())
        return getNativeReader<UInt8>(column);
    if (which.isUInt16() || which.isDate())
        return getNativeReader<UInt16>(column);
    if (which.isUInt32() || which.isDateTime())
        return getNativeReader<UInt32>(column);
    if (which.isUInt64())
        return getNativeReader<UInt64>(column);
    if (which.isInt8() || which.isEnum8())
        return getNativeReader<Int8>(column);
    if (which.isInt16() || which.isEnum16())
        return getNativeReader<Int16>(column);
    if (which.isInt32() || which.isDate32())
        return getNativeReader<Int32>(column);
    if (which.isInt64())
        return getNativeReader<Int64>(column);
    if (which.isFloat32())
        return getNativeReader<Float32>(column);
    if (which.isFloat64())
        return getNativeReader<Float64>(column);
    return nullptr;
}

}

MergeTreeIndexBulkGranulesMinMaxColumnar::MergeTreeIndexBulkGranulesMinMaxColumnar(const Block & index_sample_block)
{
    cols.reserve(index_sample_block.columns());
    for (const auto & elem : index_sample_block)
    {
        const auto & type = elem.type;
        if (hasTypeThatCanContainNulls(type))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Bulk filtering of the minmax index does not support the type {} that can contain NULL", type->getName());

        auto & column = cols.emplace_back();
        column.min_col = type->createColumn();
        column.max_col = type->createColumn();
        column.read_pairs = getNativeReader(*type, *column.min_col);
        if (!column.read_pairs)
            column.serialization = type->getDefaultSerialization();
    }

    if (std::ranges::all_of(cols, &PerColumn::read_pairs))
    {
        for (const auto & column : cols)
            native_bytes_per_granule += 2 * column.min_col->sizeOfValueIfFixed();
    }
}

size_t MergeTreeIndexBulkGranulesMinMaxColumnar::batchCapacity(size_t max_granules) const
{
    if (native_bytes_per_granule)
        max_granules = std::min(max_granules, std::max<size_t>(1, MAX_MINMAX_BATCH_BYTES / native_bytes_per_granule));
    else if (batch_bytes >= MAX_MINMAX_BATCH_BYTES)
        return 0;

    return max_granules - std::min(max_granules, size());
}

void MergeTreeIndexBulkGranulesMinMaxColumnar::startGranules(size_t granule_num)
{
    const size_t num_granules = size();
    if (num_granules == 0)
        first_granule = granule_num;
    else if (granule_num != first_granule + num_granules)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Granules of the minmax index must be read consecutively, expected granule {}, got {}", first_granule + num_granules, granule_num);
}

void MergeTreeIndexBulkGranulesMinMaxColumnar::deserializeBinary(
    size_t granule_num, ReadBuffer & istr, MergeTreeIndexVersion version)
{
    startGranules(granule_num);

    if (version != 1 && version != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown index version {}.", version);

    const size_t row = size();
    for (auto & column : cols)
    {
        if (column.read_pairs)
            column.read_pairs(*column.min_col, *column.max_col, istr, 1);
        else
        {
            /// Non-nullable bounds have the same representation in both index versions.
            Field value;
            column.serialization->deserializeBinary(value, istr, format_settings);
            column.min_col->insert(value);
            column.serialization->deserializeBinary(value, istr, format_settings);
            column.max_col->insert(value);
        }

        /// Count repeated `LowCardinality` values at their full size, as in `getPossibleGranules`.
        batch_bytes += column.min_col->byteSizeAt(row) + column.max_col->byteSizeAt(row);
    }
}

size_t MergeTreeIndexBulkGranulesMinMaxColumnar::deserializeBinaryBulk(
    size_t first_granule_num, size_t count, ReadBuffer & istr, MergeTreeIndexVersion version)
{
    if (!native_bytes_per_granule)
    {
        /// Do not reserve `count` rows here. Even the reservation for a wide `FixedString` can exceed the budget.
        size_t read = 0;
        while (read < count && batch_bytes < MAX_MINMAX_BATCH_BYTES)
        {
            deserializeBinary(first_granule_num + read, istr, version);
            ++read;
        }
        return read;
    }

    startGranules(first_granule_num);
    for (auto & column : cols)
    {
        column.min_col->reserve(column.min_col->size() + count);
        column.max_col->reserve(column.max_col->size() + count);
    }

    /// For a single column, dispatch once for the whole range.
    if (cols.size() == 1)
    {
        auto & column = cols.front();
        column.read_pairs(*column.min_col, *column.max_col, istr, count);
        return count;
    }

    /// Multiple columns are interleaved on disk.
    for (size_t g = 0; g < count; ++g)
    {
        for (auto & column : cols)
            column.read_pairs(*column.min_col, *column.max_col, istr, 1);
    }
    return count;
}

MergeTreeIndexBulkGranulesPtr MergeTreeIndexMinMax::createIndexBulkGranules() const
{
    return std::make_shared<MergeTreeIndexBulkGranulesMinMaxColumnar>(index.sample_block);
}

IMergeTreeIndexCondition::FilteredGranules MergeTreeIndexConditionMinMax::getPossibleGranules(
    const MergeTreeIndexBulkGranulesPtr & idx_granules) const
{
    const auto & bulk = assert_cast<const MergeTreeIndexBulkGranulesMinMaxColumnar &>(*idx_granules);

    if (!supportsBulkFiltering())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Minmax index condition {} does not support bulk filtering", getDescription());
    if (index_data_types.size() != bulk.cols.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Minmax index condition has {} columns, but the granules have {}", index_data_types.size(), bulk.cols.size());

    if (bulk.size() == 0)
        return {};

    auto all_granules = [&bulk]
    {
        FilteredGranules all(bulk.size());
        iota(all.data(), all.size(), bulk.first_granule);
        return all;
    };

    Block block;
    for (size_t i = 0; i < bulk.cols.size(); ++i)
    {
        /// The DAG inputs are declared with the nested type, see `tryBuildMinMaxActions`.
        const auto type = removeLowCardinality(index_data_types[i]);
        block.insert(ColumnWithTypeAndName(
            bulk.cols[i].min_col->convertToFullColumnIfLowCardinality(), type, minMaxInputName(false, i)));
        block.insert(ColumnWithTypeAndName(
            bulk.cols[i].max_col->convertToFullColumnIfLowCardinality(), type, minMaxInputName(true, i)));
    }
    size_t num_rows = bulk.size();
    minmax_actions->execute(block, num_rows);
    const auto & can_be_true = block.getByName(OUTPUT_CAN_BE_TRUE).column;
    if (const auto * constant = typeid_cast<const ColumnConst *>(can_be_true.get()))
        return constant->getUInt(0) == 0 ? FilteredGranules{} : all_granules();

    const auto & data = assert_cast<const ColumnUInt8 &>(*can_be_true).getData();
    FilteredGranules out;
    out.reserve(data.size());
    for (size_t i = 0; i < data.size(); ++i)
        if (data[i])
            out.push_back(bulk.first_granule + i);
    return out;
}

MergeTreeIndexPtr minmaxIndexCreator(
    StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & /*settings*/)
{
    return std::make_shared<MergeTreeIndexMinMax>(std::move(metadata_snapshot), index);
}

MergeTreeIndexSubstreams minmaxIndexPotentialSubstreams()
{
    /// Format changed `.idx` (v1) -> `.idx2` (v2); a part may hold either.
    return {{MergeTreeIndexSubstream::Type::Regular, "", ".idx2"}, {MergeTreeIndexSubstream::Type::Regular, "", ".idx"}};
}

void minmaxIndexValidator(const IndexDescription & index, bool is_stored_definition, const MergeTreeSettings & /*settings*/)
{
    if (is_stored_definition)
        return;

    for (const auto & column : index.sample_block)
    {
        if (!column.type->isComparable())
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Data type of argument for minmax index must be comparable, got {} type for column {} instead",
                column.type->getName(), column.name);
        }

        auto check_not_dynamic_or_variant = [&](const IDataType & type)
        {
            if (isDynamic(type) || isVariant(type))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "{} data type of column {} is not allowed in minmax index because the values of that data type can contain values "
                    "with different data types. Consider using typed subcolumns or cast column to a specific data type",
                    column.type->getName(), column.name);
        };
        forEachInTypeTree(*column.type, check_not_dynamic_or_variant);
    }
}

}
