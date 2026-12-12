#pragma once

#include <Core/ColumnNumbers.h>
#include <DataTypes/IDataType_fwd.h>
#include <Processors/Transforms/ChunkCoalescer.h>
#include <Processors/Transforms/RecentKeysFilterWindow.h>
#include <QueryPipeline/Pipe.h>

namespace DB
{

class QueryPipelineBuilder;

/// Repartitions the data by the hash of the key columns: the pipeline ends up with
/// num_partitions streams where stream i carries exactly the rows of partition i.
/// `hash_cast_types` (one entry per key, optional) selects a type to cast each key to before hashing.
/// `scattered_stream_transform` works like the getter of `addSimpleTransform`: it is applied to every
/// scattered stream before the streams of a partition are merged into one, so its work runs on all
/// streams in parallel. It may return nullptr for no transform.
void scatterByPartition(
    QueryPipelineBuilder & pipeline,
    size_t num_partitions,
    const ColumnNumbers & key_columns,
    const DataTypes & hash_cast_types = {},
    const Pipe::ProcessorGetterSharedHeader & scattered_stream_transform = {});

/// Whether `scatterForGroupLimit` can help a step that limits the rows of every group on its own, such as the
/// final `DISTINCT` or `LIMIT BY`: there are several streams and threads, and key columns. A single stream is
/// not scattered: the step keeps the input row order, which unordered queries rely on in practice, and small
/// single-stream inputs, the common case, would pay for the extra transforms.
bool canScatterForGroupLimit(const QueryPipelineBuilder & pipeline, const ColumnNumbers & key_columns);

/// Repartitions the data by the hash of the key columns, as `scatterByPartition` does, for a consumer that
/// keeps only some rows of every key. With a `window`, the rows of every key that the consumer keeps, the
/// scatter of every input stream drops the rows that the consumer does not need when a `RecentKeysFilter`
/// supports the keys and the window. A `coalesce` with nonzero rows merges the kept rows into larger pieces
/// (see `ScatterByPartitionTransform::createForGroupLimit`, whose guarantees the caller gives).
void scatterByPartitionForGroupLimit(
    QueryPipelineBuilder & pipeline,
    size_t num_partitions,
    const ColumnNumbers & key_columns,
    const std::optional<RecentKeysFilterWindow> & window,
    ChunkCoalescer::Target coalesce);

/// Hash-partitions the streams by the group keys at `key_columns` with `scatterByPartitionForGroupLimit`, so
/// that equal keys reach one stream and a step that keeps only some rows of every group can process every
/// stream independently. The number of partitions is capped, whatever the number of threads. The streams that
/// feed the partitions are capped as well, unless a `RecentKeysFilter` supports the keys and the `window`:
/// then every input stream filters its own rows. The caller guarantees that `canScatterForGroupLimit` holds.
void scatterForGroupLimit(
    QueryPipelineBuilder & pipeline,
    const ColumnNumbers & key_columns,
    const std::optional<RecentKeysFilterWindow> & window,
    ChunkCoalescer::Target coalesce);

/// Spreads whole chunks round-robin over num_partitions streams: stream i carries the chunks of
/// partition i. The scatter of input stream s starts at partition start_bucket + s.
/// `scattered_stream_transform` works as in `scatterByPartition`.
void scatterRoundRobin(
    QueryPipelineBuilder & pipeline,
    size_t num_partitions,
    size_t start_bucket,
    const Pipe::ProcessorGetterSharedHeader & scattered_stream_transform = {});

}
