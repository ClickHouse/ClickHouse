#include <Storages/MergeTree/MergeTreeIndexMinMax.h>
#include <DataTypes/TypeTree.h>

#include <Interpreters/ExpressionAnalyzer.h>

#include <base/arithmeticOverflow.h>

#include <limits>

#include <Common/FieldAccurateComparison.h>
#include <Common/quoteString.h>

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsCommon.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <Storages/MergeTree/MergeTreeSettings.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool minmax_index_store_null_flag;
}

namespace
{

/// Bit of the flags byte that format version 3 writes after the bounds of a Nullable column.
constexpr UInt8 MINMAX_GRANULE_HAS_NULL = 1;

}


MergeTreeIndexGranuleMinMax::MergeTreeIndexGranuleMinMax(const String & index_name_, const Block & index_sample_block_)
    : index_name(index_name_)
    , index_sample_block(index_sample_block_)
{
    for (size_t i = 0; i < index_sample_block.columns(); ++i)
    {
        const DataTypePtr & type = index_sample_block.getByPosition(i).type;
        serializations.push_back(type->getDefaultSerialization());
    }
    datatypes = index_sample_block.getDataTypes();
}

MergeTreeIndexGranuleMinMax::MergeTreeIndexGranuleMinMax(
    const String & index_name_,
    const Block & index_sample_block_,
    Ranges && hyperrectangle_,
    KeyCondition::NullStates && null_states_)
    : index_name(index_name_)
    , index_sample_block(index_sample_block_)
    , hyperrectangle(std::move(hyperrectangle_))
    , null_states(std::move(null_states_))
{
    for (size_t i = 0; i < index_sample_block.columns(); ++i)
    {
        const DataTypePtr & type = index_sample_block.getByPosition(i).type;
        serializations.push_back(type->getDefaultSerialization());
    }
    datatypes = index_sample_block.getDataTypes();
}

void MergeTreeIndexGranuleMinMax::serializeBinary(WriteBuffer & ostr) const
{
    if (empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Attempt to write empty minmax index {}", backQuote(index_name));

    /// Format version 3 when `null_states` is filled, otherwise version 2.
    for (size_t i = 0; i < index_sample_block.columns(); ++i)
    {
        serializations[i]->serializeBinary(hyperrectangle[i].left, ostr, {});
        serializations[i]->serializeBinary(hyperrectangle[i].right, ostr, {});

        if (!null_states.empty() && isNullableOrLowCardinalityNullable(datatypes[i]))
            writeBinary(null_states[i] == KeyCondition::NullState::NoNulls ? UInt8(0) : MINMAX_GRANULE_HAS_NULL, ostr);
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

    if (version == 3)
        null_states.assign(num_columns, KeyCondition::NullState::NoNulls);
    else
        null_states.clear();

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
                    serializations[i]->deserializeBinary(min_ref, istr, format_settings);
                    serializations[i]->deserializeBinary(max_ref, istr, format_settings);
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
                        serializations[i]->deserializeBinary(min_ref, istr, format_settings);
                        serializations[i]->deserializeBinary(max_ref, istr, format_settings);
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
                serializations[i]->deserializeBinary(min_ref, istr, format_settings);
                serializations[i]->deserializeBinary(max_ref, istr, format_settings);

                // NULL_LAST
                if (min_ref.isNull())
                    min_ref = POSITIVE_INFINITY;
                if (max_ref.isNull())
                    max_ref = POSITIVE_INFINITY;

                break;

            /// The bounds of the non-NULL values, and for a Nullable column a flags byte.
            case 3:
            {
                serializations[i]->deserializeBinary(min_ref, istr, format_settings);
                serializations[i]->deserializeBinary(max_ref, istr, format_settings);

                if (!isNullableOrLowCardinalityNullable(datatypes[i]))
                    break;

                UInt8 flags = 0;
                readBinary(flags, istr);
                const bool has_null = flags == MINMAX_GRANULE_HAS_NULL;
                const bool has_value = !min_ref.isNull();
                if ((flags & ~MINMAX_GRANULE_HAS_NULL) || has_value == max_ref.isNull() || (!has_value && !has_null))
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid granule of minmax index {} in format version 3", backQuote(index_name));

                if (!has_value)
                {
                    min_ref = POSITIVE_INFINITY;
                    max_ref = POSITIVE_INFINITY;
                    null_states[i] = KeyCondition::NullState::AllNulls;
                }
                else if (has_null)
                    null_states[i] = KeyCondition::NullState::SomeNulls;

                break;
            }
            default:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown index version {}.", version);
        }

        normalizeBoolFields(min_ref);
        normalizeBoolFields(max_ref);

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

MergeTreeIndexAggregatorMinMax::MergeTreeIndexAggregatorMinMax(
    const String & index_name_, const Block & index_sample_block_, bool store_null_states_)
    : index_name(index_name_)
    , index_sample_block(index_sample_block_)
    , store_null_states(store_null_states_)
{
}

MergeTreeIndexGranulePtr MergeTreeIndexAggregatorMinMax::getGranuleAndReset()
{
    auto granule = std::make_shared<MergeTreeIndexGranuleMinMax>(
        index_name, index_sample_block, std::move(hyperrectangle), std::move(null_states));
    hyperrectangle.clear();
    null_states.clear();
    return granule;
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
        const auto * column_nullable = typeid_cast<const ColumnNullable *>(column.get());

        if (column_nullable && store_null_states)
        {
            /// The bounds of the non-NULL values, `[+inf, +inf]` when there are none.
            column_nullable->getExtremes(field_min, field_max, range_start, range_end);
            const bool has_null = !memoryIsZero(column_nullable->getNullMapData().data(), range_start, range_end);
            const bool has_value = !field_min.isPositiveInfinity();
            const auto rows_state = !has_null ? KeyCondition::NullState::NoNulls
                : (has_value ? KeyCondition::NullState::SomeNulls : KeyCondition::NullState::AllNulls);

            if (hyperrectangle.size() <= i)
            {
                hyperrectangle.emplace_back(field_min, true, field_max, true);
                null_states.push_back(rows_state);
                continue;
            }

            const auto granule_state = null_states[i];
            if (granule_state != rows_state)
                null_states[i] = KeyCondition::NullState::SomeNulls;

            if (!has_value)
                continue;

            if (granule_state == KeyCondition::NullState::AllNulls)
            {
                hyperrectangle[i] = Range(field_min, true, field_max, true);
                continue;
            }
        }
        else if (column_nullable)
            column_nullable->getExtremesNullLast(field_min, field_max, range_start, range_end);
        else
            column->getExtremes(field_min, field_max, range_start, range_end);

        if (hyperrectangle.size() <= i)
        {
            hyperrectangle.emplace_back(field_min, true, field_max, true);
            if (store_null_states)
                null_states.push_back(KeyCondition::NullState::NoNulls);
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
    return KeyCondition{filter_dag, context, index.column_names, index.expression};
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

bool MergeTreeIndexConditionMinMax::mayBeTrueOnGranule(MergeTreeIndexGranulePtr idx_granule, const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn) const
{
    const MergeTreeIndexGranuleMinMax & granule = typeid_cast<const MergeTreeIndexGranuleMinMax &>(*idx_granule);
    const KeyCondition::NullStates * null_states = granule.null_states.empty() ? nullptr : &granule.null_states;
    return condition.checkInHyperrectangle(granule.hyperrectangle, index_data_types, {}, update_partial_disjunction_result_fn, null_states)
        .can_be_true;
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
    return std::make_shared<MergeTreeIndexAggregatorMinMax>(index.name, index.sample_block, store_null_states);
}

MergeTreeIndexConditionPtr MergeTreeIndexMinMax::createIndexCondition(
    const ActionsDAG::Node * predicate, ContextPtr context) const
{
    ActionsDAGWithInversionPushDown filter_dag(predicate, context, /* boolean_context */ true);
    return std::make_shared<MergeTreeIndexConditionMinMax>(index, filter_dag, context);
}

MergeTreeIndexFormat MergeTreeIndexMinMax::getPhysicalFormat(
    const MergeTreeDataPartChecksums & checksums, const IDataPartStorage & storage, const std::string & relative_path_prefix) const
{
    /// `.idx2` goes first: a part holds both only when a version without `.idx3` rebuilt the index and carried
    /// the unknown `.idx3` over, so `.idx2` and the marks are the newer ones.
    if (indexFileExistsInChecksums(checksums, relative_path_prefix, ".idx2", &storage))
        return {2, {{MergeTreeIndexSubstream::Type::Regular, "", ".idx2"}}};

    if (indexFileExistsInChecksums(checksums, relative_path_prefix, ".idx3", &storage))
        return {3, {{MergeTreeIndexSubstream::Type::Regular, "", ".idx3"}}};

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
    is_nullable = isNullableOrLowCardinalityNullable(type);
    granules.reserve(size_hint_);
}

void MergeTreeIndexBulkGranulesMinMax::deserializeBinary(size_t granule_num, ReadBuffer & istr, MergeTreeIndexVersion version)
{
    Field value;
    Field scratch;

    /// The order in which values are read depends on 'direction':
    /// If direction == ASC, we need only min value, discard max value
    /// If direction == DESC, we need only max value, discard min value
    if (direction == 1)
    {
        serialization->deserializeBinary(value, istr, format_settings);
        serialization->deserializeBinary(scratch, istr, format_settings);
    }
    else
    {
        serialization->deserializeBinary(scratch, istr, format_settings);
        serialization->deserializeBinary(value, istr, format_settings);
    }

    /// The flags byte of format version 3.
    if (version == 3 && is_nullable)
        istr.ignore(sizeof(UInt8));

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
    StorageMetadataPtr metadata_snapshot, const IndexDescription & index, const MergeTreeSettings & settings)
{
    /// Format version 3 differs from version 2 only for Nullable columns, so other indexes keep version 2.
    const bool has_nullable_column = std::ranges::any_of(
        index.sample_block, [](const auto & column) { return isNullableOrLowCardinalityNullable(column.type); });
    const bool store_null_states = has_nullable_column && settings[MergeTreeSetting::minmax_index_store_null_flag];
    return std::make_shared<MergeTreeIndexMinMax>(std::move(metadata_snapshot), index, store_null_states);
}

void minmaxIndexValidator(const IndexDescription & index, bool attach, const MergeTreeSettings & /*settings*/)
{
    if (attach)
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
