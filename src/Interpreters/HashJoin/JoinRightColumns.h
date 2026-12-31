#pragma once

#include <Interpreters/HashJoin/AddedColumns.h>
#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/HashJoin/JoinUsedFlags.h>
#include <Interpreters/HashJoin/KnownRowsHolder.h>
#include <Interpreters/HashJoin/LookupMethod.h>
#include <Interpreters/HashJoin/ScatteredBlock.h>

#include <memory>
#include <span>

namespace DB::JoinProbe
{

/** The probe of a hash join, through function pointers that `selectFunctions` picks for each block:
  *  - With one disjunct and no additional filter, one pass finds the key of each left row and adds its output right away.
  *    The pass depends on the key type and the match handling (`MatchHandling`), not on the join kind.
  *  - With several disjuncts or an additional filter, each batch of left rows takes two steps. The key search looks up the
  *    keys of the rows in each ON disjunct and records what it found. It depends on the key type and the map, never on the
  *    join kind. The match step then does what the join kind does with what was found, the used flags included.
  * With one disjunct, the lookups may run in the AMAC ring (`amacRun`) and finish out of order. The key search of a join
  * with an additional filter still writes each match word at the position of its left row. The pass keeps left-row order
  * unless the join allows reordering (`MatchLayout`).
  * The row limit (`max_joined_block_size_rows`) can stop a call of `runProbe`; the next call goes on with the rest of the
  * block. `probeBlock` picks the functions and `runProbe` runs them. The key search is in `FindKeys.h`; the pass, the match
  * steps, `selectFunctions` and `probeBlock` are in `JoinRightColumnsImpl.h`.
  */

struct JoinRightColumnsData;

/// Adds the matches of the current batch to the result and returns how many rows of the batch it finished. The pass of a join
/// with one disjunct has this type too, and finds the keys itself.
using AddMatchesFn = size_t (*)(JoinRightColumnsData &);

/// Turns per-left-row match words in `LazyOutput::row_refs` into replication offsets or `matched_rows`, in row order.
template <bool add_missing>
size_t replicateAmacMatches(JoinRightColumnsData & data);
template <bool keeps_rows_without_match>
size_t compactAmacMatches(JoinRightColumnsData & data);
/// `compactAmacMatches<false>` for a batch that dropped few rows: moves whole runs of kept rows instead of single rows. The
/// last `missed` elements of `matched_rows`, which has one element per row of the batch, are the dropped rows, in any order.
size_t compactAmacFewMisses(JoinRightColumnsData & data, size_t missed);
/// `matched[0..rows)` must be a permutation of `[0, rows)`, and `words[j]` the word of row `matched[j]`. Moves each word
/// to the position of its row and sets `matched[j] = j`.
void putAmacRowsInOrder(UInt64 * matched, MatchWord * words, size_t rows);

/// Appends right rows of `word` not in `known_rows`, and adds them to `known_rows` unless `is_last_disjunct`.
/// With `claim_flags`, keeps only rows whose used flag this call sets first. Returns how many rows it appended.
size_t addFoundRowAllWithFlagPerRow(
    MatchWord word,
    AddedColumns & added,
    KnownRowsHolder & known_rows,
    JoinStuff::JoinUsedFlags * claim_flags,
    bool is_last_disjunct,
    PODArray<UInt64> & new_known_rows);

/// Collects candidate pairs in `LeftBlockState::selected_rows` and `row_replicate_offset`. The row limit counts pairs
/// before filtering (`added_rows`), but we always finish the current left row even if its pairs exceed the limit.
/// Returns the filter for those pairs and marks passing right rows in `AddedColumns::match_stats` when enabled.
ColumnPtr evaluateAdditionalFilter(JoinRightColumnsData & data);

using Tables = std::span<const std::unique_ptr<HashJoinTable>>;

/// The functions of a join for one block, from `selectFunctions`.
struct Functions
{
    /// Several disjuncts or an additional filter: the key search of the first disjunct and of the later ones.
    FindKeysFn find_keys_first = nullptr;
    FindKeysFn find_keys_later = nullptr;
    /// Several disjuncts or an additional filter: the match step. One disjunct and no additional filter: the pass that
    /// finds the keys and adds the matches.
    AddMatchesFn add_matches = nullptr;
    /// Several disjuncts or an additional filter: the most rows of a batch. One disjunct and no additional filter: 0, and the
    /// batch of the pass is the whole block.
    size_t max_batch_rows = 0;
    /// For a join with an additional filter and one disjunct that sets a used flag per key: the flag is indexed by the
    /// key's cell offset. A match word does not carry that offset.
    bool records_key_offsets = false;
    /// Several disjuncts: a later disjunct looks up only the rows that no earlier disjunct matched.
    bool stops_at_first_match = false;
};

/// What the functions of one call of `runProbe` share: the inputs of the call and its current batch. `runProbe` sets the
/// batch, and the key search and the match step read it. It lives for one call because several threads probe one
/// `HashJoin` at once. What a block keeps or works in across its calls is in the block's `LeftBlockState`.
struct JoinRightColumnsData
{
    [[nodiscard]] MatchWord * matchWordsOf(size_t k) const { return match_words + k * words_stride; }

    const Functions & functions;
    const Tables tables;
    AddedColumns & added_columns;
    LeftBlockState & left_block_state;
    JoinStuff::JoinUsedFlags & used_flags;
    /// The block rows `[first_row, first_row + rows)`.
    const size_t first_row;
    const size_t rows;
    const size_t max_joined_rows;

    /// The current batch: the block rows `[batch_first_row, batch_first_row + batch_rows)`.
    size_t batch_first_row = 0;
    size_t batch_rows = 0;
    /// `[k * words_stride + j]` is the match word of disjunct `k` for row `batch_first_row + j`.
    MatchWord * match_words = nullptr;
    /// How many rows the key search of the batch ran on: `batch_rows`, or more for the rest of a batch of an earlier call.
    size_t words_stride = 0;
    /// With `Functions::records_key_offsets`: `[j]` is the cell offset of the key of row `batch_first_row + j`.
    size_t * key_offsets = nullptr;
    /// What the row limit counts so far in this call: output rows, or with an additional filter, the pairs that match on the keys.
    IColumn::Offset added_rows = 0;
    /// In the pass of one disjunct and no additional filter: the number of rows of every search batch but the last, which
    /// may have fewer.
    size_t search_batch_rows = 0;
};

/// Runs `functions` on the rows of `selector`, batch by batch. Returns how many rows of the block it finished: fewer than
/// all when the row limit stopped it, but at least one for a non-empty block. An empty block still runs one empty batch, so
/// that its result is set up as for any other block.
size_t runProbe(
    const Functions & functions,
    Tables tables,
    JoinStuff::JoinUsedFlags & used_flags,
    AddedColumns & added_columns,
    LeftBlockState & left_block_state,
    const ScatteredBlock::Selector & selector);

/// Whether no disjunct of the block has a nullable key or an ON-section condition that may filter out a row. This
/// overwhelmingly common case is compiled without the per-row null-map and join-mask checks.
bool canUseFastPath(const LeftBlockState & left_block_state);
}
