#pragma once

#include <span>

#include <base/types.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/AdaptiveAggregation/StagedRecords.h>
#include <Interpreters/Aggregator.h>

namespace DB
{

class AdaptiveMissBatch;
class IColumn;

/// The argument columns of a block by their positions in the header, as `aggregate_instructions` hold them:
/// whole rows, with constant, replicated and `LowCardinality` columns materialized (see
/// `Aggregator::prepareAggregateInstructions`). `aggregates_positions` gives the header position of each
/// argument. Of a column that several aggregates read, a full instance that one of them prepared is
/// preferred to a `Sparse` one, which an aggregate of one argument keeps as it is, because reading a
/// `Sparse` column takes a pass over its offsets.
VectorWithMemoryTracking<const IColumn *> argumentColumnsByPosition(
    const ColumnNumbersList & aggregates_positions, const Aggregator::AggregateFunctionInstruction * aggregate_instructions);

/// The sources of the arguments that the writer stages for the records of a batch of misses (see
/// `Aggregator::appendDelayedRecords`), by the layout of the records (see `AdaptiveArgumentLayout`): for each
/// field and slot field, the column it is read from and the row of each record, which is the row of the
/// field's slot. A `Sparse` column, which an aggregate of one argument consumes as it is, is read through its
/// values: a dense copy of the column would also copy the values of the rows that hit the local table. The
/// sources also tell which sharing slots of each record hold another row than their bases, so that the record
/// carries their slot fields (see `StagedRecordSlots`).
class StagedArgumentSources
{
public:
    /// `columns` are the argument columns of the block, by their positions in the header. The caller
    /// guarantees that they outlive the sources, that `misses` is not empty, and that its slot rows are
    /// complete (see `AdaptiveMissBatch::fillSlotRows`).
    StagedArgumentSources(
        const AdaptiveArgumentLayout & layout, const AdaptiveMissBatch & misses, std::span<const IColumn * const> columns);

    /// The source of each staged position: the position of a field, or the staged position of a slot field.
    /// The other positions have none.
    [[nodiscard]] std::span<const StagedArgumentSource> byPosition() const { return sources; }

    /// The divergence byte of each record of the batch, a bit for each sharing slot whose row differs from
    /// its base's (see `AdaptiveArgumentLayout::sharing_slots`), or null when no record can diverge.
    [[nodiscard]] const StagedSlotMask * divergenceMasks() const { return masks.empty() ? nullptr : masks.data(); }

private:
    /// Reads the column of `source` through its values when it is `Sparse`: `rows` takes the index of the
    /// value of each of the `records` records that reads it, every record when `record_masks` is null and
    /// otherwise the records whose mask has `bit`.
    static void readThroughValues(
        StagedArgumentSource & source, PaddedPODArray<UInt32> & rows, size_t records, const StagedSlotMask * record_masks, StagedSlotMask bit);

    VectorWithMemoryTracking<StagedArgumentSource> sources;
    /// The indexes of the values of the records in each `Sparse` column, by staged position.
    VectorWithMemoryTracking<PaddedPODArray<UInt32>> value_rows;
    PaddedPODArray<StagedSlotMask> masks;
};

}
