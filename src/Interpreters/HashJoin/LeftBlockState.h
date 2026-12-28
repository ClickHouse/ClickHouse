#pragma once

#include <Interpreters/HashJoin/AddedColumns.h>
#include <Common/PODArray.h>

#include <memory>
#include <optional>
#include <utility>
#include <Common/VectorWithMemoryTracking.h>

namespace DB::JoinProbe
{

/// What the key search found for one left row in one ON disjunct: 0 if the key is not there, is NULL, or the ON section
/// masks the row out. Otherwise the `RowRef` word (`MapsOne`), the `RowRefList` word (`MapsAll`), the address of the key's
/// `SortedLookupVectorBase` (`MapsAsof`), or 1 (`MapsSet`).
using MatchWord = UInt64;

/// What the probe of one left block keeps for one ON disjunct: its key columns, and what the key searches build from them.
struct DisjunctState
{
    explicit DisjunctState(JoinOnKeyColumns columns_) : columns(std::move(columns_)) {}

    /// The key columns of the disjunct, made from the whole source block.
    JoinOnKeyColumns columns;
    /// See `keptKeyGetter`. A kept getter may cache cells of the table that the disjunct probes, as the `LowCardinality`
    /// getter does per dictionary index. That is safe for the whole block. The probe never changes the table: its build has
    /// finished, or the probe holds the `Join` engine's read lock. And a key always has its cell in that table.
    std::shared_ptr<void> key_getter;
    /// See `skipBytesOf`.
    std::optional<const UInt8 *> skip;
    IColumn::Filter skip_buffer;
    /// See `prepareKeys`.
    PODArray<UInt64> ready_keys_buffer;

    /// One lookup result per stored key position. Keep these across calls so a
    /// probe resumed after an output limit can reuse the first batch's lookups.
    std::shared_ptr<void> value_results;
};

/// Binds the mixed `JOIN ON` condition to the columns of one left block. Each batch
/// reuses the binding and evaluates the condition on its own candidate pairs.
class AdditionalFilterInputs
{
public:
    explicit AdditionalFilterInputs(const AddedColumns & added);

    /// For offsets `[2, 2, 3]`, the first left row has two candidate pairs, the second has
    /// none and the third has one. Each entry of `selected_rows` identifies the right row
    /// of one pair. The result has one flag per pair in the same order.
    ColumnPtr execute(
        const AddedColumns & added, size_t first_row, const PODArray<UInt64> & selected_rows, IColumn::OffsetsView offsets);

private:
    struct Source
    {
        size_t position;
        bool from_right;
    };

    Block header;
    VectorWithMemoryTracking<ssize_t> input_positions;
    VectorWithMemoryTracking<Source> sources;
    Columns columns;
};

/// Everything the probe of one left block keeps or works in, except the block and the outputs that go to
/// `HashJoinResult`. The row limit can cut the probe of a block into several calls of `joinBlockImpl`, and all of them
/// share this state. The first call fills it, and the call that finishes the block clears it before the output is built.
/// One thread at a time probes a block, so the state needs no lock.
struct LeftBlockState
{
    VectorWithMemoryTracking<DisjunctState> disjuncts;
    /// The key type of the first call. The types of the kept key getters follow from it.
    HashJoin::Type key_type{};
    /// `HashJoinResult::getAvgBytesPerRow` of the source block, computed by the first call whose output can be split by bytes.
    std::optional<size_t> avg_left_bytes_per_row;
    /// The last batch that the key search ran on: the block rows `[first_row, end_row)`. When the row limit stops a call
    /// inside this batch, the next call of the block starts with the rest of its rows and does not look them up again.
    struct LookedUpRows
    {
        size_t first_row = 0;
        size_t end_row = 0;
    };
    LookedUpRows looked_up;

    /// The work of the two-step paths for the current batch, over all disjuncts. Only their capacity lasts across the calls
    /// of the block, except for the match words and key offsets of `looked_up`.
    /// The match words of the batch (`JoinRightColumnsData::match_words`).
    PaddedPODArray<MatchWord> match_words;
    /// For a join with an additional filter and a used flag per key: the cell offset of the key of each row of the batch.
    PODArray<size_t> key_offsets;
    /// For a join that stops at the first match: the rows of the batch that no disjunct before the current one matched.
    PaddedPODArray<UInt64> unmatched_rows;
    /// With an additional filter: the pairs that match on the keys, and the end offset of the pairs of each left row.
    PODArray<UInt64> selected_rows;
    IColumn::Offsets row_replicate_offset;
    /// With several disjuncts: the right rows that one disjunct of a left row added, so later disjuncts of the row skip them.
    PODArray<UInt64> new_known_rows;

    /// The first nonempty batch binds the inputs for all continuations of this block.
    std::unique_ptr<AdditionalFilterInputs> filter_inputs;

    /// The join Bloom filter, if it was deciding when the probe of this block began. The probe reports its rows to it.
    HashJoinBloomFilter * probe_hit_rate_sink = nullptr;
};

/// Calls `HashJoinBloomFilter::onProbedRows`, so that the probe templates need not include `JoinBloomFilterBuild.h`.
/// `found_keys` counts probe rows whose lookup found a key, including rows whose match the join discards.
void reportProbeHits(HashJoinBloomFilter & sink, size_t rows, size_t found_keys);

}
