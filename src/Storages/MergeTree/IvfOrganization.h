#pragma once

#include <Core/Field.h>
#include <Core/Names.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Parsers/IAST_fwd.h>

#include <functional>
#include <mutex>
#include <optional>

namespace DB
{

class ASTCreateQuery;
class Block;
class QueryPipeline;
class ColumnsDescription;
struct KeyDescription;
struct StorageInMemoryMetadata;

/// IVF organization of a ClusteredVectorMergeTree table:
///
///     ENGINE = ClusteredVectorMergeTree(vec, distance_function, dimensions, samples = ..., clustering = f(k, ...)[, target_cluster_size = n]
///                                    [, cluster_id_column = 'cid'])
///
/// The engine arguments are stored in the metadata as IVF(<engine arguments>).
///
/// The rows are organized into clusters of vectors: `cid` is the cluster of the vector `vec` (usually computed by
/// `__ivfAssign(vec, '<UUID of the table>')`) and is a column of the primary key, so clusters are ranges of the primary key. The
/// table owns a hidden centroids table, which CREATE TABLE trains from the samples table before the table is created, and a vector
/// search `ORDER BY distance_function(vec, reference) LIMIT k` reads only the clusters nearest to the reference vector (found by
/// `__ivfProbe`). Both functions use the centroids in memory, see getIvfCentroids.
struct IvfOrganization
{
    String vector_column;
    String cluster_id_column;
    String distance_function;
    UInt64 dimensions = 0;
    String samples_table;
    /// Aggregate function which trains the centroids from the samples, and its parameters. By contract, the first parameter
    /// is the number of clusters k, and the function returns either the k centroids as Array(Array(Float32)) or a tree of
    /// centroids as Array(Tuple(vec Array(Float32), level UInt8, cid UInt32, parent UInt32)) with k leaves.
    String clustering_function;
    Array clustering_parameters;
    /// If not 0, merges report the clusters of the new part with more than this number of rows (see IvfMergeObserver).
    UInt64 target_cluster_size = 0;
};

/// Parses and checks the organization, i.e. the engine arguments (not the specific parameters of the clustering function).
IvfOrganization parseIvfOrganization(const ASTPtr & organization);

/// Whether the stored CREATE query is of a ClusteredVectorMergeTree table. Does not require loading the table.
bool isIvfOrganizedCreateQuery(const ASTCreateQuery & create);

/// For a new ClusteredVectorMergeTree table: adds the cluster id column (`cid UInt64 MATERIALIZED __ivfAssign(vec, 'table')`, or the
/// name given by the argument cluster_id_column) and puts it first in ORDER BY and in PRIMARY KEY (if given), and adds the constraint
/// `_ivf_dimensions CHECK length(vec) = dimensions`. Throws if the user declares that column or constraint or uses the column in these
/// keys. The query is changed in place and stored in this form, so it is not called on ATTACH.
void addIvfClusterIdColumn(ASTCreateQuery & create);

/// Checks the organization against its table: the vector column is Array(Float32|Float64|BFloat16), the cluster id column is UInt64
/// and in the primary key; with check_samples_table, the samples table must exist, have the vector column and at least k rows, and
/// the clustering function must accept the parameters and return centroids.
void checkIvfOrganizationForTable(
    const StorageInMemoryMetadata & metadata,
    const KeyDescription & primary_key,
    bool check_samples_table,
    bool check_cluster_id_expression,
    const StorageID & table_id,
    ContextPtr context);

/// Whether the query replays the DDL of another replica in the Shared Catalog (ClickHouse Cloud).
bool isSharedCatalogReplay(const ContextPtr & context);

/// The internal object of an IVF table: the centroids table (level, cid, cid_end, parent, vec, active, generation,
/// generation_size, split_from, created_at = the time of the write). Level 0 holds the leaves; each write
/// (the training, and later each round of splits) is a generation with its expected size. A leaf is retired if it is not active or another leaf has it as
/// split_from. Every leaf owns the range of cluster ids [cid, cid_end): training spreads the leaves over the ids of its epoch (see
/// below), and the children of a split take the two halves of the rest of the range of their parent, so that a cluster and all
/// clusters split from it are one range of the primary key.
StorageID getIvfCentroidsTableID(const StorageID & table_id);

/// A cluster id is (epoch << IVF_EPOCH_ID_BITS) | id within the epoch, and stays below 2^63 so that it also fits signed 64-bit
/// integers. An epoch is one training of the centroids: a retraining would start a new epoch, whose clusters get ids disjoint from
/// those of the earlier epochs, so that rows assigned in different epochs can be in the table at the same time. Every epoch has
/// 2^55 ids: with 10 million leaves, a leaf can still be split about 30 times in a row. Not to be confused with the `generation`
/// column of the centroids table, which numbers the writes (the training, then every round of splits) within the table.
constexpr UInt64 IVF_EPOCH_BITS = 8;
constexpr UInt64 IVF_EPOCH_ID_BITS = 63 - IVF_EPOCH_BITS;

/// Within an epoch, the ids below 2^IVF_UPPER_LEVEL_ID_BITS belong to the centroids above the leaves: node n > 0 of level L >= 1
/// has the id (epoch << IVF_EPOCH_ID_BITS) + ((L - 1) << IVF_LEVEL_ID_BITS) + n, see ivfUpperLevelClusterId. The leaves (the clusters of the table) take the other ids of the
/// epoch, [ivfFirstLeafIdOfEpoch(epoch), ivfEndClusterIdOfEpoch(epoch)), so that no two centroids of any levels have the same id,
/// which the centroids in memory need (see getIvfCentroids). 0 is never a centroid id.
constexpr UInt64 IVF_UPPER_LEVEL_ID_BITS = 40;
constexpr UInt64 IVF_LEVEL_ID_BITS = 32;
static_assert((255ULL << IVF_LEVEL_ID_BITS) <= (1ULL << IVF_UPPER_LEVEL_ID_BITS), "The ids of levels 1 to 255 must be below the leaf ids");
constexpr UInt64 ivfEpochBase(UInt64 epoch) { return epoch << IVF_EPOCH_ID_BITS; }
constexpr UInt64 ivfFirstLeafIdOfEpoch(UInt64 epoch) { return ivfEpochBase(epoch) + (1ULL << IVF_UPPER_LEVEL_ID_BITS); }
constexpr UInt64 ivfEndClusterIdOfEpoch(UInt64 epoch) { return ivfEpochBase(epoch + 1); }
/// The id of node (an id below 2^IVF_LEVEL_ID_BITS) of level (1 to 255) in epoch.
constexpr UInt64 ivfUpperLevelClusterId(UInt64 epoch, UInt64 level, UInt64 node) { return ivfEpochBase(epoch) + ((level - 1) << IVF_LEVEL_ID_BITS) + node; }
constexpr UInt64 ivfEpochOfClusterId(UInt64 cluster_id) { return cluster_id >> IVF_EPOCH_ID_BITS; }

/// Whether the table is named as the hidden centroids table of a table organized by IVF. The names are recognized without looking for
/// the owner, which may be detached.
bool isIvfInnerObject(const StorageID & table_id);

/// Removes the settings which limit or reshape the result of the user's query (max_result_rows, max_result_bytes, limit, offset, the
/// query-construction settings select, filter, order, sort, page, additional_result_filter, and the formats) from the context of an
/// internal query whose rows are used by the server rather than returned to the user, e.g. the centroids written by training or the
/// nearest clusters found for a search. They would cut such a result short or change it without an error.
void removeResultSettingsForIvfInternalQuery(ContextMutablePtr context);

/// Observes the rows written by a merge of a table organized by IVF with a `target_cluster_size`, and reports the clusters of the new
/// part which exceed it. The merged rows are sorted by the cluster id, so each cluster of the part arrives as one contiguous run of
/// rows: a merge sees whole clusters one after another, and is therefore the place to split them. A cluster [cid, cid_end) split
/// into children [cid + 1, middle) and [middle, cid_end) keeps the part sorted, provided the rows of the first child are written
/// before those of the second. For now the merge only reports the clusters which could be split; it changes neither the rows nor
/// the centroids.
class IvfMergeObserver
{
public:
    /// Returns nullptr if the table is not organized by IVF or has no target cluster size.
    static std::shared_ptr<IvfMergeObserver> tryCreate(const StorageInMemoryMetadata & metadata, const StorageID & table_id, const String & part_name);

    /// Takes the merged rows in order.
    void consume(const Block & block);
    /// Writes the report to the server log.
    void finish();

private:
    IvfMergeObserver(String cluster_id_column_, UInt64 target_cluster_size_, StorageID table_id_, String part_name_);
    void closeCluster();

    const String cluster_id_column;
    const UInt64 target_cluster_size;
    const StorageID table_id;
    const String part_name;

    bool has_cluster = false;
    UInt64 cluster = 0;
    UInt64 cluster_rows = 0;

    UInt64 num_clusters = 0;
    UInt64 num_large_clusters = 0;
    UInt64 largest_cluster = 0;
    UInt64 largest_cluster_rows = 0;
};

/// In a new table, replaces references to the table itself in __ivfAssign(..., 'table') (e.g. in the DEFAULT expression of the
/// cluster id column) by the UUID of the table, which stays valid after RENAME and EXCHANGE. Returns whether anything was replaced.
bool rewriteIvfSelfReferences(const StorageID & table_id, ColumnsDescription & columns);

/// Creates the hidden objects of a newly created IVF table (not on ATTACH).
void createIvfInnerObjects(const StorageID & table_id, const StorageInMemoryMetadata & metadata, ContextPtr context);

/// The organization of a table, as the metadata of the engine has it: IVF(<the arguments of ClusteredVectorMergeTree>).
ASTPtr makeIvfOrganization(const ASTCreateQuery & create);

/// How to train the centroids of a new IVF table: the query running the clustering function over the samples table, and the insert
/// into the centroids table.
struct IvfTraining
{
    StorageID table_id;
    /// Only the aggregation by the clustering function over the samples.
    String select_query;
    String insert_query;
    UInt64 num_clusters = 0;
    UInt64 dimensions = 0;
    /// The centroids are normalized (cosine distance).
    bool cosine = false;
    /// The clustering function returns a tree of centroids rather than the leaves.
    bool is_tree = false;
    /// The centroids have a coarse level: derived from the leaves, or level 1 of the tree.
    bool with_coarse_level = false;
    UInt64 coarse_seed = 0;
};

IvfTraining prepareIvfTraining(const StorageID & table_id, const StorageInMemoryMetadata & metadata, ContextPtr context);

/// Trains the centroids in the current query, with its user, its progress and its memory, and fills the centroids table. Returns the
/// number of centroids written (leaves and coarse centroids).
UInt64 runIvfTraining(const IvfTraining & training, ContextPtr query_context);

/// The pipeline of CREATE TABLE ... ENGINE = ClusteredVectorMergeTree: trains the centroids, then calls `add_table`, which adds the already
/// built table to its database (and returns false if, with IF NOT EXISTS, another query created the table meanwhile), and `start_table`,
/// and returns a status row per phase once the table exists. The hidden objects must exist; they are dropped again unless the table was
/// added (training or adding failed, the table existed, or the query was cancelled).
QueryPipeline makeIvfCreatePipeline(
    IvfTraining training, std::function<bool()> add_table, std::function<void()> start_table, ContextPtr context);

/// Drops the hidden objects of an IVF table; with `sync`, waits until they are dropped, as `DROP TABLE ... SYNC`.
void dropIvfInnerObjects(const StorageID & table_id, ContextPtr context, bool sync);

/// The centroids of an IVF table in memory, in the form the functions __ivfAssign and __ivfProbe search (see assignCentroid.cpp),
/// which build them.
class IIvfCentroids
{
public:
    virtual ~IIvfCentroids() = default;
};

/// The centroids in memory of one IVF table, kept by the table, and the version of its centroids table they were built from.
struct IvfCentroidsCache
{
    std::mutex mutex;
    UInt128 version = 0;
    std::shared_ptr<const IIvfCentroids> centroids;
};

/// Builds the centroids in memory from the rows of the clusters of the table: (cid, vec), and (level, parent) as well with a coarse
/// level, in which case the rows are the leaves and the coarse centroids. `rows` is empty if there are no clusters. `source` names the
/// centroids table in messages.
using IvfCentroidsBuilder = std::function<std::shared_ptr<const IIvfCentroids>(
    const Block & rows, const IvfOrganization & organization, const String & source)>;

/// The centroids in memory of the IVF table with the UUID `table_uuid`. Built by `build` on first use and whenever the centroids table
/// changed since, from the clusters to which rows are assigned: the leaves of complete generations of the centroids table which are
/// neither inactive nor split, and the coarse level if the table has one. The query of `context` needs SELECT on the vector column of
/// the table, or with `for_insert` INSERT into the table instead. The centroids table is read internally, without the grants of the
/// user.
std::shared_ptr<const IIvfCentroids> getIvfCentroids(
    const String & table_uuid, const ContextPtr & context, bool for_insert, const IvfCentroidsBuilder & build);

}
