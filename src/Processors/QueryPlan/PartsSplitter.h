#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <optional>

#include <Interpreters/Context_fwd.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/KeyDescription.h>
#include <Storages/MergeTree/RangesInDataPart.h>

namespace DB
{

using ReadingInOrderStepGetter = std::function<Pipe(RangesInDataParts)>;

/// Result of splitting parts ranges into intersecting and non-intersecting by primary key.
struct SplitPartsRangesResult
{
    RangesInDataParts non_intersecting_parts_ranges;
    RangesInDataParts intersecting_parts_ranges;
};

/// Check if the primary key types are safe for splitting (no floats with NaN, etc.).
bool isSafePrimaryKey(const KeyDescription & primary_key);

/// The same check for a single key column, for a consumer that splits by a primary key prefix.
bool isSafePrimaryDataKeyType(const IDataType & data_type);

/// Derives whether parts are read in descending primary-key order from the sorting key's reverse
/// flags. Returns nullopt when the primary-key columns mix ascending and descending order, in which
/// case primary-key-range splitting is not possible.
std::optional<bool> deriveReverseOrder(const KeyDescription & primary_key, const KeyDescription & sorting_key);

/// Split ranges in data parts into non-intersecting (unique key ranges) and
/// intersecting (overlapping key ranges that need FINAL merge).
SplitPartsRangesResult splitPartsRanges(RangesInDataParts ranges_in_data_parts, bool in_reverse_order, const LoggerPtr & logger);

struct SplitPartsWithRangesByPrimaryKeyResult
{
    RangesInDataParts non_intersecting_parts_ranges;
    Pipes merging_pipes;
    /// Borders between consecutive `merging_pipes` in the table's key order (see `SplitPartsByRanges::borders`);
    /// empty when the intersecting ranges were not split into layers.
    VectorWithMemoryTracking<VectorWithMemoryTracking<Field>> borders;
};

/** Splits parts ranges into:
  *
  * 1. Non interesecing part ranges, for parts with level > 0.
  * 2. Merging layers, that contain ranges from multiple parts. A separate pipe will be constructed for each layer
  * with a reading step (provided by the in_order_reading_step_getter) and a filter for this layer's range of PK values.
  *
  * Will try to produce exactly max_layer layers but may return less if data is distributed in not a very parallelizable way.
  */
SplitPartsWithRangesByPrimaryKeyResult splitPartsWithRangesByPrimaryKey(
    const KeyDescription & primary_key,
    const KeyDescription & sorting_key,
    ExpressionActionsPtr sorting_expr,
    RangesInDataParts parts,
    size_t max_layers,
    ContextPtr context,
    ReadingInOrderStepGetter && in_order_reading_step_getter,
    bool split_parts_ranges_into_intersecting_and_non_intersecting,
    bool split_intersecting_parts_ranges_into_layers);

/**
  *
  * If setting use_skip_indexes_if_final_exact_mode=1, then we need to expand
  * the initial set of granules returned from the skip index by
  * looking for that initial set of PK ranges across all other newer parts.
  * If within_partition is true (all versions of a row are in one partition), granules are only added back from parts of the same partition.
  */
RangesInDataParts findPKRangesForFinalAfterSkipIndex(
    const KeyDescription & primary_key,
    const KeyDescription & sorting_key,
    RangesInDataParts & ranges_in_data_parts,
    bool within_partition,
    const LoggerPtr & logger);

struct SplitPartsByRanges
{
    using Values = VectorWithMemoryTracking<Field>;

    /// With no `borders`, the layers are disjoint by construction (groups of whole partitions, see
    /// `optimizeJoinByPartitions`) and are read without a range filter.
    VectorWithMemoryTracking<RangesInDataParts> layers;
    VectorWithMemoryTracking<Values> borders;
    bool in_reverse_order = false;

    /// The number of streams which read each layer, which is also the number of its output ports.
    /// Empty: one stream for every layer. Only for the layers without `borders`.
    VectorWithMemoryTracking<size_t> streams;

    /// The number of the output ports of the read.
    [[nodiscard]] size_t numStreams() const;
};

SplitPartsByRanges splitIntersectingPartsRangesIntoLayers(
    RangesInDataParts ranges_in_data_parts,
    size_t max_layers,
    size_t max_columns_in_index,
    bool in_reverse_order,
    const LoggerPtr & logger);

/// Divides the mark ranges at given borders, for example the borders that `splitIntersectingPartsRangesIntoLayers`
/// made for the parts of another table. Layer `i` gets each granule that can hold a key in
/// `(borders[i-1], borders[i]]`, so a granule with keys on the two sides of a border is in two layers, and the
/// reader of a layer must remove the rows of the other layers (see `addLayerRangeFilterToPipe`).
/// Returns `borders.size() + 1` layers, or nothing when a part has fewer key columns in memory than the borders have.
VectorWithMemoryTracking<RangesInDataParts> splitPartsRangesByBorders(
    const RangesInDataParts & ranges_in_data_parts,
    const VectorWithMemoryTracking<SplitPartsByRanges::Values> & borders,
    bool in_reverse_order);

/// Whether `splitIntersectingPartsRangesIntoLayers` would likely read the parts like the streams of a plain read in order:
/// parts overlap by at most a granule, and the key changes at the layer borders and between most neighbouring marks.
bool canSplitIntoLayersLikeStreams(
    const RangesInDataParts & ranges_in_data_parts, size_t max_layers, size_t max_columns_in_index, bool in_reverse_order);

Pipes readByLayers(
    SplitPartsByRanges split_ranges,
    const KeyDescription & primary_key,
    ReadingInOrderStepGetter && step_getter,
    ContextPtr context);

/// Trims `pipe` to PK-range layer `layer_index` (the interval (borders[layer_index-1], borders[layer_index]])
/// via a FilterSortedStreamByRange; no-op for the open first/last interval. Used by the distributed
/// parallel-FINAL read and by a read divided by key ranges to drop boundary-granule rows that belong to
/// neighbouring buckets. The rows of each chunk of the pipe must be in the order of the primary key.
void addLayerRangeFilterToPipe(
    Pipe & pipe,
    const KeyDescription & primary_key,
    const VectorWithMemoryTracking<SplitPartsByRanges::Values> & borders,
    size_t layer_index,
    bool in_reverse_order,
    ContextPtr context);

}
