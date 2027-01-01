#pragma once

#include <Core/ColumnNumbers.h>
#include <DataTypes/IDataType_fwd.h>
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
/// `mix_hash` is for data that is hashed by the same keys again later, see `ScatterByPartitionTransform`.
/// `canonicalize_nans` keeps equal NaNs of a float key in one stream, see `ScatterByPartitionTransform`.
void scatterByPartition(
    QueryPipelineBuilder & pipeline,
    size_t num_partitions,
    const ColumnNumbers & key_columns,
    const DataTypes & hash_cast_types = {},
    const Pipe::ProcessorGetterSharedHeader & scattered_stream_transform = {},
    bool mix_hash = false,
    bool canonicalize_nans = false);

/// Spreads whole chunks round-robin over num_partitions streams: stream i carries the chunks of
/// partition i. The scatter of input stream s starts at partition start_bucket + s.
/// `scattered_stream_transform` works as in `scatterByPartition`.
void scatterRoundRobin(
    QueryPipelineBuilder & pipeline,
    size_t num_partitions,
    size_t start_bucket,
    const Pipe::ProcessorGetterSharedHeader & scattered_stream_transform = {});

}
