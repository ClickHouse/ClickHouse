#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <Core/Block_fwd.h>
#include <Core/SortDescription.h>
#include <Processors/Chunk.h>
#include <Processors/IProcessor.h>
#include <Processors/RowsBeforeStepCounter.h>
#include <base/sanitizer_defs.h>

namespace DB
{

class RuntimeDataflowStatisticsCacheUpdater;
using RuntimeDataflowStatisticsCacheUpdaterPtr = std::shared_ptr<RuntimeDataflowStatisticsCacheUpdater>;

/// Implementation for LIMIT N OFFSET M
/// This processor support multiple inputs and outputs (the same number).
/// Each pair of input and output port works independently.
/// The reason to have multiple ports is to be able to stop all sources when limit is reached, in a query like:
///     SELECT * FROM system.numbers_mt WHERE number = 1000000 LIMIT 1
///
/// always_read_till_end - read all data from input ports even if limit was reached.
/// with_ties, description - implementation of LIMIT WITH TIES. It works only for single port.
class LimitTransform final : public IProcessor
{
private:
    UInt64 limit;
    UInt64 offset;

    bool always_read_till_end;

    bool with_ties;
    PositionalSortDescription description;
    bool is_shard_limit = false;

    Chunk previous_row_chunk;  /// for WITH TIES, contains only sort columns
    VectorWithMemoryTracking<size_t> sort_column_positions;

    UInt64 rows_read = 0; /// including the last read block
    RowsBeforeStepCounterPtr rows_before_limit_at_least;

    /// State of port's pair.
    /// Chunks from different port pairs are not mixed for better cache locality.
    struct PortsData
    {
        Chunk current_chunk;

        InputPort * input_port = nullptr;
        OutputPort * output_port = nullptr;
        bool is_finished = false;

        /// This flag is used to avoid counting rows multiple times before applying a limit
        /// condition, which can happen through certain input ports like PartialSortingTransform and
        /// RemoteSource.
        bool input_port_has_counter = false;
    };

    VectorWithMemoryTracking<PortsData> ports_data;
    UnorderedMapWithMemoryTracking<const InputPort *, PortsData *> input_port_to_data;
    UnorderedMapWithMemoryTracking<const OutputPort *, PortsData *> output_port_to_data;
    size_t num_finished_port_pairs = 0;

    RuntimeDataflowStatisticsCacheUpdaterPtr updater;

    Chunk makeChunkWithPreviousRow(const Chunk & current_chunk, UInt64 row_num) const;
    ColumnRawPtrs extractSortColumns(const Columns & columns) const;
    bool sortColumnsEqualAt(const ColumnRawPtrs & current_chunk_sort_columns, UInt64 current_chunk_row_num) const;

public:
    LimitTransform(
        SharedHeader header_,
        UInt64 limit_,
        UInt64 offset_,
        size_t num_streams = 1,
        bool always_read_till_end_ = false,
        bool with_ties_ = false,
        PositionalSortDescription description_ = {},
        RuntimeDataflowStatisticsCacheUpdaterPtr updater_ = nullptr);

    String getName() const override { return "Limit"; }

    /// Preview chunks get the offset and the limit applied standalone, without advancing `rows_read`.
    /// `LIMIT ... WITH TIES` cannot be applied to a preview: the tie boundary is decided by the
    /// rows that follow the limit in the real result, which a preview does not have. Fail-close -
    /// with previews unsupported here, `QueryPipeline::complete` keeps the emitters dormant.
    bool supportsQueryResultPreviews() const override { return !with_ties; }

    Status prepare(const UpdatedInputPorts & /*updated_input_ports*/, const UpdatedOutputPorts & /*updated_output_ports*/) override;
    Status prepare() override; /// Compatibility for TreeExecutor.
    NO_SANITIZE_UNSIGNED_OVERFLOW
    Status preparePair(PortsData & data);
    void splitChunk(PortsData & data);

    InputPort & getInputPort() { return inputs.front(); }
    OutputPort & getOutputPort() { return outputs.front(); }

    void markAsShardLimit() { is_shard_limit = true; }
    bool isShardLimit() const { return is_shard_limit; }

    void setRowsBeforeLimitCounter(RowsBeforeStepCounterPtr counter) override { rows_before_limit_at_least.swap(counter); }
    void setInputPortHasCounter(size_t pos) { ports_data[pos].input_port_has_counter = true; }
};

}
