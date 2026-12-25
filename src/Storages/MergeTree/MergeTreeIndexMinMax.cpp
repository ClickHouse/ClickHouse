#include <Storages/MergeTree/MergeTreeIndexMinMax.h>
#include <DataTypes/TypeTree.h>

#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ExpressionAnalyzer.h>

#include <base/arithmeticOverflow.h>

#include <limits>

#include <Common/FieldAccurateComparison.h>
#include <Common/assert_cast.h>
#include <Common/quoteString.h>

#include <Columns/ColumnNullable.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>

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
        widenBoolBounds(i, static_cast<Field &>(hyperrectangle[i].left), static_cast<Field &>(hyperrectangle[i].right));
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

KeyCondition buildCondition(const IndexDescription & index, const ActionsDAGWithInversionPushDown & filter_dag, ContextPtr context)
{
    /// A `NOT IN` atom can skip only a granule that holds one value.
    return KeyCondition{
        filter_dag,
        context,
        index.column_names,
        index.expression,
        /* single_point_ = */ false,
        /* skip_analysis_ = */ false,
        /* require_ready_sets_ = */ false,
        /* require_ready_sets_for_not_in_ = */ true};
}

}

MergeTreeIndexConditionMinMax::MergeTreeIndexConditionMinMax(
    const IndexDescription & index, const ActionsDAGWithInversionPushDown & filter_dag, ContextPtr context)
    : index_data_types(index.data_types)
    , condition(buildCondition(index, filter_dag, context))
{
    /// The granule bound comes from `getExtremes`, which skips NaN.
    condition.relaxAtomsOverNaNHidingColumns(index_data_types);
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
