#pragma once

#include <Storages/MergeTree/MergeTreeData.h>

namespace DB
{

struct SelectQueryInfo;
class SerializationLowCardinality;
struct IndexDescription;

/// Prunes parts by the dictionaries of their `LowCardinality` columns, used as skip indexes of type `set` that cover
/// whole parts: a part cannot match the filter if no value of the dictionaries of a column satisfies it.
/// Only `Wide` parts with dictionaries that contain all values of the column are pruned,
/// see `SerializationLowCardinality::deserializeCompleteDictionaries`.
///
/// It is created once per query. Like skip indexes, it is used right before a part is read, by `MergeTreeSkipIndexReader`,
/// if the read supports it (see `ReadFromMergeTree::supportsFilteringOnDataRead`), and by index analysis
/// otherwise (see `MergeTreeDataSelectExecutor::filterPartsByLowCardinalityDictionaries`). In both cases it is used after
/// the query condition cache, the primary key and the skip indexes, so the dictionaries are not read for the parts they
/// exclude, and on data read, also not for the parts that a query with `LIMIT` does not reach.
class MergeTreeLowCardinalityDictionariesFilter
{
public:
    /// Returns nullptr if the filter does not use the dictionaries of any column, or the query cannot use the dictionaries.
    static std::shared_ptr<const MergeTreeLowCardinalityDictionariesFilter> create(
        const MergeTreeData & data,
        const StorageMetadataPtr & metadata_snapshot,
        const SelectQueryInfo & query_info,
        const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot,
        const ContextPtr & context);

    /// Identifies the settings that decide which parts the query prunes by the dictionaries, if it can use them at all.
    /// The exclusions of index analysis are recorded in the query condition cache under a key salted with it, see
    /// `MergeTreeDataSelectExecutor::getSkipIndexProfiledConditionHash`: the dictionaries evaluate the arguments of
    /// `indexHint`, so a part excluded by them can contain rows that match the filter.
    static std::optional<UInt64> getQueryConditionCacheProfile(
        const StorageMetadataPtr & metadata_snapshot,
        const SelectQueryInfo & query_info,
        const ContextPtr & context);

    MergeTreeLowCardinalityDictionariesFilter(
        const StorageMetadataPtr & metadata_snapshot,
        const SelectQueryInfo & query_info,
        const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot,
        const ContextPtr & context);

    ~MergeTreeLowCardinalityDictionariesFilter();

    /// Whether the part can match the filter. Reads the dictionaries of the part. Thread-safe.
    [[nodiscard]] bool canMatch(const MergeTreeData::DataPartPtr & part) const;

    /// Reading the dictionaries of a part costs a read per column, which is more than a read of fewer marks could save,
    /// see `min_marks_per_part_to_load_statistics`.
    [[nodiscard]] size_t getMinMarksPerPart() const { return min_marks_per_part; }

    [[nodiscard]] Names getColumnNames() const;

    /// Whether no row of a part that the filter excludes matches the filter of the query, so the exclusion can be
    /// recorded in the query condition cache. Not if the filter has `indexHint`: the dictionaries evaluate its arguments,
    /// so whether a part with rows matching the filter is excluded depends on the thresholds of the dictionaries
    /// (`min_marks_per_part_to_load_statistics`), which are applied differently by index analysis and on data read,
    /// and depend on the other parts and the ranges to read, not on the filter only.
    [[nodiscard]] bool canCacheExclusions() const { return can_cache_exclusions; }

private:
    struct ColumnCondition;
    std::vector<ColumnCondition> conditions;

    MergeTreeData::MutationsSnapshotPtr mutations_snapshot;
    ContextPtr context;
    UInt64 max_dictionaries_bytes;
    size_t min_marks_per_part;
    bool can_cache_exclusions = true;
    LoggerPtr log;
};

using MergeTreeLowCardinalityDictionariesFilterPtr = std::shared_ptr<const MergeTreeLowCardinalityDictionariesFilter>;

}
