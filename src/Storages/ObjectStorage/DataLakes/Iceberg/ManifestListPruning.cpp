#include "config.h"

#if USE_AVRO

#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestListPruning.h>

#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergFieldParseHelpers.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFilesPruning.h>

#include <base/arithmeticOverflow.h>
#include <base/unaligned.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <DataTypes/DataTypeNullable.h>
#include <Formats/FormatFilterInfo.h>
#include <Interpreters/convertFieldToType.h>

using namespace DB;

namespace DB::Iceberg
{

namespace
{

std::optional<Int64> decodeSignedInteger(const String & bytes)
{
    switch (bytes.size())
    {
        case 1:
            return unalignedLoad<Int8>(bytes.data());
        case 2:
            return unalignedLoadLittleEndian<Int16>(bytes.data());
        case 4:
            return unalignedLoadLittleEndian<Int32>(bytes.data());
        case 8:
            return unalignedLoadLittleEndian<Int64>(bytes.data());
        default:
            return {};
    }
}

std::optional<Field> deserializeIntegerBound(const String & bytes, const IDataType & type)
{
    const auto value = decodeSignedInteger(bytes);
    if (!value.has_value())
        return {};

    auto converted = convertFieldToType(Field(*value), type, nullptr, {}, /* strict */ true);
    if (converted.isNull())
        return {};

    return converted;
}

std::optional<std::pair<Field, Field>> boundsOfPartitionFieldSummary(
    const PartitionFieldSummary & summary, const DataTypePtr & type, Int32 partition_spec_id, size_t field_index)
{
    if (summary.contains_nan || !summary.lower_bound.has_value() || summary.lower_bound->empty()
        || !summary.upper_bound.has_value() || summary.upper_bound->empty())
        return {};

    const auto non_nullable_type = removeNullable(type);
    const WhichDataType which(non_nullable_type);

    if (which.isUUID())
    {
        auto point = deserializeUUIDPointFromBinaryRepr(*summary.lower_bound, *summary.upper_bound);
        if (!point.has_value())
            return {};
        return std::pair{*point, *point};
    }

    std::optional<Field> lower;
    std::optional<Field> upper;
    if (which.isUInt() || which.isNativeInt())
    {
        lower = deserializeIntegerBound(*summary.lower_bound, *non_nullable_type);
        upper = deserializeIntegerBound(*summary.upper_bound, *non_nullable_type);
    }
    else
    {
        lower = deserializeFieldFromBinaryRepr(*summary.lower_bound, type, true);
        upper = deserializeFieldFromBinaryRepr(*summary.upper_bound, type, false);
    }

    if (!lower.has_value() || !upper.has_value())
        return {};

    if (accurateLess(*upper, *lower))
    {
        LOG_WARNING(
            getLogger("ManifestListPruner"),
            "Manifest list declares a lower bound above the upper bound for field {} of partition spec {}; skipping "
            "partition pruning for this field",
            field_index,
            partition_spec_id);
        return {};
    }

    return std::pair{std::move(*lower), std::move(*upper)};
}

}

ManifestListPruner::ManifestListPruner(
    const IcebergSchemaProcessor & schema_processor_,
    Int32 current_schema_id_,
    Int32 partition_schema_id_,
    const Poco::JSON::Array::Ptr & partition_specs,
    const DB::ManifestFileCacheKeys & manifest_list_entries,
    const DB::ActionsDAG * filter_dag,
    const DB::IcebergNameMapping * name_mapping,
    DB::ContextPtr context,
    bool require_ready_sets)
{
    if (filter_dag == nullptr || !partition_specs || partition_specs->size() == 0)
        return;

    UnorderedSetWithMemoryTracking<Int32> prunable_spec_ids;
    for (const auto & entry : manifest_list_entries)
        if (entry.content_type == ManifestFileContentType::DATA && !entry.partition_summaries.empty())
            prunable_spec_ids.insert(entry.partition_spec_id);
    if (prunable_spec_ids.empty())
        return;

    std::vector<Int32> used_columns_in_filter;
    std::unordered_map<Int32, DB::NameAndTypePair> row_lineage_columns_in_filter;
    auto transformed_dag = renameFilterDagColumnsToFieldIds(
        schema_processor_, current_schema_id_, partition_schema_id_, filter_dag, used_columns_in_filter, row_lineage_columns_in_filter);

    for (UInt32 i = 0; i < partition_specs->size(); ++i)
    {
        auto spec = partition_specs->getObject(i);
        if (!spec->has(f_spec_id) || !spec->has(f_fields))
            continue;

        const auto spec_id = spec->getValue<Int32>(f_spec_id);
        if (!prunable_spec_ids.contains(spec_id))
            continue;

        auto fields = spec->get(f_fields).extract<Poco::JSON::Array::Ptr>();
        if (!fields || fields->size() == 0)
            continue;

        auto partition_key = buildPartitionKeyFromSpec(fields, partition_schema_id_, schema_processor_, context, /* keep_nullable */ true);
        if (!partition_key.key_description.has_value() || partition_key.key_description->data_types.size() != fields->size())
            continue;

        std::vector<bool> unbound_fields(fields->size(), false);
        if (name_mapping)
        {
            for (UInt32 j = 0; j < fields->size(); ++j)
            {
                const auto field = fields->getObject(j);
                unbound_fields[j]
                    = field->has(f_source_id) && name_mapping->unbound_field_ids.contains(field->getValue<Int64>(f_source_id));
            }
        }

        ActionsDAGWithInversionPushDown inverted_dag(transformed_dag->getOutputs().front(), context, /* boolean_context */ true);
        DB::KeyCondition condition(
            inverted_dag,
            context,
            partition_key.key_description->column_names,
            partition_key.key_description->expression,
            /* single_point_ */ false,
            /* skip_analysis_ */ false,
            require_ready_sets);
        auto int32_truncate_wraparounds
            = getInt32TruncateWraparounds(partition_key.partition_specification, schema_processor_, partition_schema_id_);
        auto integer_truncate_fields
            = getIntegerTruncateFields(partition_key.partition_specification, partition_key.key_description->data_types);
        conditions_by_spec_id.emplace(
            spec_id,
            SpecCondition{
                *partition_key.key_description,
                std::move(condition),
                std::move(int32_truncate_wraparounds),
                std::move(integer_truncate_fields),
                std::move(unbound_fields)});
    }
}

bool ManifestListPruner::canBePruned(Int32 partition_spec_id, const PartitionFieldSummaries & partition_summaries) const
{
    if (partition_summaries.empty())
        return false;

    auto condition_it = conditions_by_spec_id.find(partition_spec_id);
    if (condition_it == conditions_by_spec_id.end())
        return false;

    const auto & partition_key = condition_it->second.partition_key;
    if (partition_key.data_types.size() != partition_summaries.size())
        return false;

    /// Each summary bounds its field independently, so the manifest's partition tuples lie in the box of these ranges.
    Hyperrectangle hyperrectangle;
    hyperrectangle.reserve(partition_summaries.size());
    for (size_t i = 0; i < partition_summaries.size(); ++i)
    {
        if (condition_it->second.unbound_fields[i])
        {
            /// A data file without field ids may not hold the values this summary bounds.
            hyperrectangle.push_back(Range::createWholeUniverse());
            continue;
        }

        const auto & summary = partition_summaries[i];
        auto bounds = boundsOfPartitionFieldSummary(summary, partition_key.data_types.at(i), partition_spec_id, i);
        if (!bounds)
            hyperrectangle.push_back(Range::createWholeUniverse());
        else if (summary.contains_null)
            /// NULL sorts after every value.
            hyperrectangle.emplace_back(bounds->first, true, POSITIVE_INFINITY, true);
        else
            hyperrectangle.emplace_back(bounds->first, true, bounds->second, true);
    }

    /// A summary that covers a wrapped value may hold it for rows whose key is the unwrapped one.
    for (const auto & wraparound : condition_it->second.int32_truncate_wraparounds)
    {
        if (wraparound.tuple_index >= hyperrectangle.size())
            continue;
        auto & range = hyperrectangle[wraparound.tuple_index];
        /// The upper bound is `+inf` when the summary also contains NULL.
        if (range.left.getType() == Field::Types::Int64 && range.left.safeGet<Int64>() <= wraparound.stored
            && (range.right.isPositiveInfinity()
                || (range.right.getType() == Field::Types::Int64 && wraparound.stored <= range.right.safeGet<Int64>()))
            && wraparound.value < range.left.safeGet<Int64>())
            range.left = Field(wraparound.value);
    }

    for (const auto & [tuple_index, width] : condition_it->second.integer_truncate_fields)
    {
        auto & lower = hyperrectangle[tuple_index].left;
        auto & upper = hyperrectangle[tuple_index].right;
        if (isLegacyTruncateValue(lower, width))
        {
            if (const auto multiple = floorToMultiple(lower.safeGet<Int64>(), width))
                lower = FieldRef(*multiple);
            else
            {
                /// No multiple of `W` is below the value, so the spec value of its rows wraps to a large positive one.
                lower = FieldRef(NEGATIVE_INFINITY);
                upper = FieldRef(POSITIVE_INFINITY);
            }
        }

        if (isLegacyTruncateValue(upper, width))
        {
            const auto multiple = floorToMultiple(upper.safeGet<Int64>(), width);
            Int64 next_multiple = 0;
            if (multiple && !common::addOverflow(*multiple, width, next_multiple))
                upper = FieldRef(next_multiple);
            else
                upper = FieldRef(POSITIVE_INFINITY);
        }
    }

    return !condition_it->second.condition.checkInHyperrectangle(hyperrectangle, partition_key.data_types).can_be_true;
}

}

#endif
