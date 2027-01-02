#pragma once

#include <QueryPipeline/SizeLimits.h>
#include <optional>
#include <Columns/ColumnsNumber.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/StorageID.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/VirtualColumnsDescription.h>
#include <Storages/IPartitionStrategy.h>

namespace DB
{

struct FormatSettings;
struct Map;
class Block;
class Chunk;
class NamesAndTypesList;
class ColumnsDescription;

class ExpressionActions;
class IMergeTreeDataPart;
using DataPartsVector = std::vector<std::shared_ptr<const IMergeTreeDataPart>>;

struct StorageInMemoryMetadata;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

namespace VirtualColumnUtils
{

/// The filtering functions are tricky to use correctly.
/// There are 2 ways:
///  1. Call filterBlockWithPredicate() or filterBlockWithExpression() inside SourceStepWithFilter::applyFilters().
///  2. Call splitFilterDagForAllowedInputs() and buildSetsForDAG() inside SourceStepWithFilter::applyFilters().
///     Then call filterBlockWithPredicate() or filterBlockWithExpression() in initializePipeline().
///
/// Otherwise calling filter*() outside applyFilters() will throw "Not-ready Set is passed"
/// if there are subqueries.
///
/// Similar to filterBlockWithExpression(buildFilterExpression(splitFilterDagForAllowedInputs(...)))./// Similar to filterBlockWithQuery, but uses ActionsDAG as a predicate.
/// Basically it is filterBlockWithDAG(splitFilterDagForAllowedInputs).
/// If allow_filtering_with_partial_predicate is true, then the filtering will be done even if some part of the predicate
/// cannot be evaluated using the columns from the block.
void filterBlockWithPredicate(const ActionsDAG::Node * predicate, Block & block, ContextPtr context, bool allow_filtering_with_partial_predicate = true);


/// Just filters block. Block should contain all the required columns.
/// See `buildSetsForDAG` for `keep_set_elements_within_limits`.
/// If the time limit stopped the build of a set in the `break` mode, the returned expression accepts nothing.
ExpressionActionsPtr
buildFilterExpression(ActionsDAG dag, ContextPtr context, const std::optional<SizeLimits> & keep_set_elements_within_limits = {});
void filterBlockWithExpression(const ExpressionActionsPtr & actions, Block & block);

/// Builds sets used by ActionsDAG inplace.
/// Returns false if some set could not be built and is still not ready. Executing the DAG then throws
/// "Not-ready Set is passed as the second argument", so a caller that executes the DAG right away must
/// check the result.
/// `keep_set_elements_within_limits`: a set built from a subquery keeps its elements, up to these limits, see
/// `FutureSetFromSubquery::buildSetInplace`.
bool buildSetsForDAG(
    const ActionsDAG & dag, const ContextPtr & context, const std::optional<SizeLimits> & keep_set_elements_within_limits = {});

/// The same, but a set built from a subquery keeps its explicit elements when
/// `use_index_for_in_with_subqueries` allows it (the way `buildOrderedSetsForDAG` builds it), so a
/// condition on the set can still be read back afterwards - `extractConstantValuesForColumn`
/// finds nothing in a set built without them. When the setting forbids that, the sets are built
/// the plain way and stay ready for the filter to run.
void buildSetsForDAGKeepingElements(const ActionsDAG & dag, const ContextPtr & context);

/// Builds sets used by ActionsDAG inplace, but skips sets that are arguments to
/// GLOBAL IN functions (globalIn, globalNotIn, globalNullIn, globalNotNullIn).
/// Those sets need external tables set up by ReadFromRemote before they can be built.
void buildSetsForDAGExcludingGlobalIn(const ActionsDAG & dag, const ContextPtr & context);

/// Builds ordered sets used by ActionsDAG inplace.
void buildOrderedSetsForDAG(const ActionsDAG & dag, const ContextPtr & context);

/// Checks if all functions used in DAG are deterministic.
bool isDeterministic(const ActionsDAG::Node * node);

/// Like `isDeterministic`, but treats the internal `__topKFilter` function as deterministic.
///
/// `__topKFilter` is the dynamic filter that `installTopKDynamicFilter` merges into the PREWHERE of
/// the read of an `ORDER BY ... LIMIT n` query. Its non-determinism is bounded: for a fixed plan and data, the
/// running threshold only tightens, so any row whose sort-column value lies in the final top-N
/// passes the filter at every point during execution. Consequently a granule none of whose rows
/// survive the filter is one that has no row that could have reached the final result, regardless
/// of the threshold's exact trajectory through the run — such granules may be recorded in the
/// query condition cache, provided the cache key is salted with the TopK plan parameters
/// (`TopKFilterInfo::condition_hash`) so the entries are only reused under the same TopK plan.
/// A read whose filter drops the rows equal to the threshold records nothing from then on.
/// All query condition cache write and read sites for TopK reads must use this same gate,
/// otherwise their keys diverge.
bool isDeterministicAllowingTopKFilter(const ActionsDAG::Node * node);

/// Checks recursively if all functions used in DAG are deterministic in scope of query.
bool isDeterministicInScopeOfQuery(const ActionsDAG::Node * node);

/// Extract a part of predicate that can be evaluated using only columns from input_names.
/// When allow_partial_result is false, then the result will be empty if any part of if cannot be evaluated deterministically
/// on the given inputs.
/// allow_partial_result must be false when we are going to use the result to filter parts in
/// MergeTreeData::totalRowsByPartitionPredicateImp. For example, if the query is
/// `SELECT count() FROM table  WHERE _partition_id = '0' AND rowNumberInBlock() = 1`
/// The predicate will be `_partition_id = '0' AND rowNumberInBlock() = 1`, and `rowNumberInBlock()` is
/// non-deterministic. If we still extract the part `_partition_id = '0'` for filtering parts, then trivial
/// count optimization will be mistakenly applied to the query.
std::optional<ActionsDAG> splitFilterDagForAllowedInputs(
    const ActionsDAG::Node * predicate,
    const Block * allowed_inputs,
    const ContextPtr & context,
    bool allow_partial_result = true);

/// Extract from the input stream a set of `name` column values
template <typename T>
auto extractSingleValueFromBlock(const Block & block, const String & name)
{
    std::unordered_set<T> res;
    const ColumnWithTypeAndName & data = block.getByName(name);
    size_t rows = block.rows();
    for (size_t i = 0; i < rows; ++i)
        res.insert((*data.column)[i].safeGet<T>());
    return res;
}

NameSet getVirtualNamesForFileLikeStorage();

/// Whether a file-like storage may have the virtual column `name`, as `getVirtualsForFileLikeStorage` adds it. A hive partition
/// column, only without a partition strategy, is one of `sample_path`, the path from which the storage takes them, or may have
/// any name if `sample_path` is std::nullopt, when only listing the files would tell it.
bool mayHaveVirtualColumnOfFileLikeStorage(
    const String & name,
    const std::optional<String> & sample_path,
    PartitionStrategyFactory::StrategyType partition_strategy,
    const ContextPtr & context);

VirtualColumnsDescription getVirtualsForFileLikeStorage(
    ColumnsDescription & storage_columns,
    ContextPtr context,
    const std::optional<FormatSettings> & format_settings,
    std::optional<PartitionStrategyFactory::StrategyType> partition_strategy = std::nullopt,
    const std::string & path = "");
/// The overloads without format settings exist so that this header does not need the definition of FormatSettings.
VirtualColumnsDescription getVirtualsForFileLikeStorage(ColumnsDescription & storage_columns, ContextPtr context);

std::optional<ActionsDAG> createPathAndFileFilterDAG(
    const ActionsDAG::Node * predicate,
    const NamesAndTypesList & virtual_columns,
    const ContextPtr & context,
    const NamesAndTypesList & hive_columns = {});

/// If `predicate` pins the `T` column read through `column_node` down to a finite set of
/// constant values, return that set. This covers `col = 'x'`, `col IN ('x', 'y')`, `IN` over a
/// prepared set, and conjunctions and disjunctions of those; it gives up (returns `nullopt`)
/// when the column is left open-ended - no predicate on it, a range comparison, a `LIKE`, a
/// `NOT IN`, or more than `limit` values.
///
/// The result is an over-approximation: every row that can pass `predicate` has its value of
/// the column in the returned set, but a returned value need not match any row. So it is only
/// good for pruning an enumeration - looking the candidates up directly instead of walking
/// everything - and the caller must still apply the real filter to what it enumerated. An
/// empty set means the predicate cannot be satisfied at all.
template <typename T>
std::optional<std::vector<T>> extractConstantValues(
    const ActionsDAG::Node * predicate, const ActionsDAG::Node * column_node, const ContextPtr & context, size_t limit);

/// Same, for the column read through the `predicate`'s input named `column_name`.
template <typename T>
std::optional<std::vector<T>> extractConstantValuesForColumn(
    const ActionsDAG::Node * predicate, const String & column_name, const ContextPtr & context, size_t limit);

/// Extracts constant values expected for `_path` input from the query filter DAG.
std::optional<Strings> extractPathValuesFromFilter(const ActionsDAG * filter_dag, ContextPtr context, size_t limit);

/// `file_names`, if provided, must be parallel to `paths` and supplies the `_file` value for each path.
/// Otherwise `_file` is derived from the path as the substring after the last '/'. It is needed when
/// the user-visible `_file` differs from the path suffix, e.g. web paths with a query/fragment part.
ColumnPtr getFilterByPathAndFileIndexes(
    const std::vector<String> & paths,
    const ExpressionActionsPtr & actions,
    const NamesAndTypesList & virtual_columns,
    const NamesAndTypesList & hive_columns,
    const ContextPtr & context,
    const std::optional<FormatSettings> & format_settings,
    const std::vector<String> * file_names = nullptr);
ColumnPtr getFilterByPathAndFileIndexes(
    const std::vector<String> & paths,
    const ExpressionActionsPtr & actions,
    const NamesAndTypesList & virtual_columns,
    const NamesAndTypesList & hive_columns,
    const ContextPtr & context);

template <typename T>
void filterSourcesByIndexes(std::vector<T> & sources, const ColumnPtr & indexes_column)
{
    const auto & indexes = typeid_cast<const ColumnUInt64 &>(*indexes_column).getData();
    if (indexes.size() == sources.size())
        return;

    std::vector<T> filtered_sources;
    filtered_sources.reserve(indexes.size());
    for (auto index : indexes)
        filtered_sources.emplace_back(std::move(sources[index]));
    sources = std::move(filtered_sources);
}

template <typename T>
void filterByPathOrFile(
    std::vector<T> & sources,
    const std::vector<String> & paths,
    const ExpressionActionsPtr & actions,
    const NamesAndTypesList & virtual_columns,
    const NamesAndTypesList & hive_columns,
    const ContextPtr & context)
{
    filterSourcesByIndexes(sources, getFilterByPathAndFileIndexes(paths, actions, virtual_columns, hive_columns, context));
}

struct VirtualsForFileLikeStorage
{
    const String & path;
    const StorageID & storage_id;
    std::optional<size_t> size { std::nullopt };
    const String * filename { nullptr };
    std::optional<Poco::Timestamp> last_modified { std::nullopt };
    const String * etag { nullptr };
    const std::map<String, String> * tags { nullptr };
    std::optional<UInt64> data_lake_snapshot_version { std::nullopt };
    /// Original file path as stored in Iceberg metadata (before resolution to storage path).
    /// Used by Iceberg position deletes to reference data files in the metadata path format.
    const String * iceberg_metadata_file_path { nullptr };
    std::optional<UInt64> last_updated_sequence_number = std::nullopt;
    std::optional<UInt64> first_row_id = std::nullopt;
    ColumnPtr materialized_row_ids = {};
    ColumnPtr materialized_last_updated_sequence_numbers = {};
    /// The HTTP response headers of the read: the value of the `_headers` virtual column of the storages which read over HTTP.
    const Map * http_response_headers { nullptr };
};

void addRequestedFileLikeStorageVirtualsToChunk(
    Chunk & chunk, const NamesAndTypesList & requested_virtual_columns,
    VirtualsForFileLikeStorage virtual_values, ContextPtr context,
    const std::optional<FormatSettings> & format_settings);
void addRequestedFileLikeStorageVirtualsToChunk(
    Chunk & chunk, const NamesAndTypesList & requested_virtual_columns,
    VirtualsForFileLikeStorage virtual_values, ContextPtr context);

/// Returns true if the requested virtual columns contain columns that depend on
/// per-row information (e.g. _row_number). Such columns are incompatible with
/// the "need only count" optimization that skips actual row parsing.
bool hasRowDependentVirtualColumns(const NamesAndTypesList & requested_virtual_columns);

/// Append virtual columns to a physical columns list for expression analysis.
/// Virtual columns that already exist in the list are skipped.
NamesAndTypesList getColumnsWithVirtualsForAnalysis(const ColumnsDescription & columns, const VirtualColumnsDescription & virtual_columns);
NamesAndTypesList getColumnsWithVirtualsForAnalysis(const NamesAndTypesList & columns, const NamesAndTypesList & virtual_columns);

/// Find hive partitioning part inside path
/// /a/b/c/d=e/f=g/h.i => d=e/f=g
std::string_view findHivePartitioningInPath(const String & path);

/// Filter data parts by part_name using a precomputed filter expression.
/// Returns all parts if virtual_columns_filter is null.
DataPartsVector filterDataPartsWithExpression(
    const DataPartsVector & data_parts,
    const std::shared_ptr<ExpressionActions> & virtual_columns_filter);

/// Filter out common virtual column names (marked with is_common) from the given list.
Names filterVirtualColumns(
    const Names & column_names,
    const StorageMetadataPtr & metadata_snapshot,
    const VirtualsKind & kind_to_filter,
    const VirtualsMaterializationPlace & place_to_filter);

/// Splits requested column names into physical and virtual.
/// Returns {physical_names, virtual_names}. Always includes at least one physical column.
std::pair<Names, Names> splitPhysicalAndVirtualColumnNames(const Names & column_names, const StorageSnapshotPtr & storage_snapshot);

}

}
