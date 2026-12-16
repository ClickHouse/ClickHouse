#include <Storages/MergeTree/AutomaticLowCardinality.h>

#include <DataTypes/IDataType.h>
#include <Interpreters/ExpressionActions.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/Statistics/Statistics.h>
#include <Storages/StorageInMemoryMetadata.h>

namespace DB
{

NameSet chooseColumnsForAutomaticLowCardinality(
    const NamesAndTypesList & columns,
    const ColumnsStatistics & statistics,
    UInt64 max_uniq_number_for_low_cardinality,
    const NameSet & excluded_columns)
{
    NameSet result;
    if (max_uniq_number_for_low_cardinality == 0)
        return result;

    for (const auto & [column_name, column_type] : columns)
    {
        if (!isStringOrFixedString(column_type) || excluded_columns.contains(column_name))
            continue;

        auto stats_it = statistics.find(column_name);
        if (stats_it == statistics.end() || !stats_it->second->hasCardinality())
            continue;

        if (stats_it->second->estimateCardinality() > max_uniq_number_for_low_cardinality)
            continue;

        result.insert(column_name);
    }

    return result;
}

NameSet getColumnsExcludedFromAutomaticLowCardinality(const StorageInMemoryMetadata & metadata, const MergeTreeData & data)
{
    NameSet result;
    const auto & columns = metadata.getColumns();
    auto add = [&](const Names & required_columns)
    {
        for (const auto & name : required_columns)
        {
            if (auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name); column && column->isSubcolumn())
                result.insert(column->getNameInStorage());
        }
    };

    add(metadata.getColumnsRequiredForPartitionKey());
    add(metadata.getColumnsRequiredForSortingKey());
    add(metadata.getColumnsRequiredForPrimaryKey());
    add(metadata.getColumnsRequiredForSampling());
    for (const auto & index : metadata.getSecondaryIndices())
    {
        if (index.expression)
            add(index.expression->getRequiredColumns());
    }

    /// `ReplacingMergeTree(s.size)` and the like: the merging algorithms read these columns from the source parts.
    const auto & merging_params = data.merging_params;
    for (const auto * column_name : {&merging_params.sign_column, &merging_params.version_column, &merging_params.is_deleted_column})
    {
        if (!column_name->empty())
            add({*column_name});
    }
    add(merging_params.columns_to_sum);
    return result;
}

void appendAutomaticLowCardinalityKind(
    SerializationInfoByName & infos,
    const NamesAndTypesList & columns,
    const NameSet & column_names,
    const SerializationInfo::Settings & settings)
{
    for (const auto & [column_name, column_type] : columns)
    {
        if (!column_names.contains(column_name))
            continue;

        if (!infos.contains(column_name))
            infos.emplace(column_name, column_type->createSerializationInfo(settings));

        auto & info = infos.at(column_name);
        const auto & kind_stack = info->getKindStack();

        if (!ISerialization::hasKind(kind_stack, ISerialization::Kind::SPARSE)
            && !ISerialization::hasKind(kind_stack, ISerialization::Kind::LOW_CARDINALITY))
            info->appendToKindStack(ISerialization::Kind::LOW_CARDINALITY);
    }
}


void removeAutomaticLowCardinalityKind(
    SerializationInfoByName & infos,
    const NamesAndTypesList & columns)
{
    for (const auto & column : columns)
    {
        auto it = infos.find(column.name);
        if (it == infos.end())
            continue;

        it->second->resetLowCardinality();
    }
}

}
