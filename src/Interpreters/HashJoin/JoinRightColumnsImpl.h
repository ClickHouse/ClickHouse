#pragma once

#include <Columns/ColumnsCommon.h>
#include <Columns/IColumn.h>
#include <Interpreters/HashJoin/AddedColumns.h>
#include <Interpreters/HashJoin/AmacLookup.h>
#include <Interpreters/HashJoin/FindKeys.h>
#include <Interpreters/HashJoin/JoinFeatures.h>
#include <Interpreters/HashJoin/JoinRightColumns.h>
#include <Interpreters/HashJoin/JoinUsedFlags.h>
#include <Interpreters/HashJoin/KnownRowsHolder.h>
#include <Interpreters/HashJoin/MatchedRowsStats.h>
#include <Common/ProfileEvents.h>

#include <algorithm>
#include <array>
#include <limits>
#include <type_traits>

namespace ProfileEvents
{
extern const Event JoinProbeAmacRows;
}

/// The single pass and the match steps of the hash join probe, `selectFunctions` and `probeBlock`. Only
/// `HashJoinMethodsImpl.h` includes it, so only the files that instantiate the methods of a join kind compile it.
namespace DB
{
namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

template <bool add_missing, bool need_offset, typename AddedColumns>
void addNotFoundRow(AddedColumns & added, IColumn::Offset & current_offset)
{
    if constexpr (add_missing)
    {
        added.appendDefaultRow();
        if constexpr (need_offset)
            ++current_offset;
    }
}

template <bool need_filter>
void setUsed(IColumn::Filter & filter, size_t pos, IColumn::Offsets & matched_rows)
{
    if constexpr (need_filter)
    {
        filter[pos] = 1;
        matched_rows.push_back(pos);
    }
}

namespace JoinProbe
{

/// What a match does to the used flags: with one disjunct to the flag of its key, with several to the flags of its right rows.
enum class UsedFlagAction : uint8_t
{
    None,
    /// RIGHT and FULL ALL, RIGHT and FULL `RightAny`, RIGHT ANTI: the scan after the probe emits the right rows nobody used.
    SetUsed,
    /// INNER ANY, RIGHT ANY, RIGHT SEMI: the first left row to set the flag takes the key. For the other rows it is no match.
    SetUsedOnce,
};

/// What a join does with a row whose key was found.
enum class OnMatch : uint8_t
{
    /// ALL, and RIGHT ANY or RIGHT SEMI once the row took the key: the left row is replicated for every row of the key.
    AllRowsOfKey,
    /// LEFT and INNER ANY, SEMI, `RightAny`.
    FirstRowOfKey,
    /// The row that `findAsof` picks, or no match if there is none.
    AsofRow,
    /// A match on a set map can keep the left row without reading a right row.
    LeftRowOnly,
    /// ANTI, and FULL ANY, which the probe does not implement.
    NoOutput,
};

/// What the pass of a join with one disjunct does with a row whose key was found and with one whose key was not. Two join
/// kinds with the same handling share one pass per key type.
template <typename MapsT, UsedFlagAction used_flag_action_, OnMatch on_match_, bool add_missing_, bool need_replication_,
          bool keeps_rows_without_match_, bool filters_always_>
struct MatchHandling
{
    using Maps = MapsT;
    static constexpr UsedFlagAction used_flag_action = used_flag_action_;
    static constexpr OnMatch on_match = on_match_;
    static constexpr bool add_missing = add_missing_;
    static constexpr bool need_replication = need_replication_;
    static constexpr bool keeps_rows_without_match = keeps_rows_without_match_;
    /// The join kind always has a filter (`JoinFeatures::need_filter`). Otherwise `AddedColumns::need_filter` tells it per block.
    static constexpr bool filters_always = filters_always_;
    static constexpr bool adds_row_ref
        = on_match == OnMatch::AllRowsOfKey || on_match == OnMatch::FirstRowOfKey || on_match == OnMatch::AsofRow;
    static constexpr bool sets_filter_on_match = adds_row_ref || on_match == OnMatch::LeftRowOnly;
    static constexpr bool mark_only = on_match == OnMatch::NoOutput && !add_missing && !keeps_rows_without_match;
    /// RIGHT and FULL `RightAny`. The join marks right rows instead of keys if it was promoted from ALL.
    static constexpr bool can_mark_rows = used_flag_action == UsedFlagAction::SetUsed && on_match == OnMatch::FirstRowOfKey;
    /// Without default rows or replication, a join that always filters keeps one row ref per match, so the numbers of kept
    /// rows, output rows and matches are equal. It drops a left row only on a miss.
    static constexpr bool kept_rows_are_matched_rows = filters_always && adds_row_ref && on_match != OnMatch::AllRowsOfKey
        && !add_missing && !keeps_rows_without_match && !need_replication;
};

/// What a join kind does with a match and with a row that has none, derived from `JoinFeatures`.
template <JoinKind KIND, JoinStrictness STRICTNESS, typename MapsTemplate>
struct MatchRules
{
    using Features = JoinFeatures<KIND, STRICTNESS, MapsTemplate>;
    using Maps = MapsTemplate;
    static constexpr JoinKind kind = KIND;
    static constexpr JoinStrictness strictness = STRICTNESS;

    static constexpr OnMatch on_match = []
    {
        if constexpr (SetJoinMaps<Maps>)
            return Features::is_anti_join ? OnMatch::NoOutput : OnMatch::LeftRowOnly;
        else if constexpr (Features::is_asof_join)
            return OnMatch::AsofRow;
        else if constexpr (Features::is_all_join || ((Features::is_any_join || Features::is_semi_join) && Features::right))
            return OnMatch::AllRowsOfKey;
        else if constexpr ((Features::is_any_join && Features::full) || Features::is_anti_join)
            return OnMatch::NoOutput;
        else
            return OnMatch::FirstRowOfKey;
    }();

    static constexpr UsedFlagAction used_flag_action = []
    {
        if constexpr (!Features::need_flags || Features::is_asof_join || (Features::is_any_join && Features::full))
            return UsedFlagAction::None;
        else if constexpr (
            (Features::is_any_join && Features::inner) || ((Features::is_any_join || Features::is_semi_join) && Features::right))
            return UsedFlagAction::SetUsedOnce;
        else if constexpr (Features::is_anti_join)
            return Features::right ? UsedFlagAction::SetUsed : UsedFlagAction::None;
        else
            return UsedFlagAction::SetUsed;
    }();

    static constexpr bool keeps_rows_without_match = Features::is_anti_join && Features::left;
    static constexpr bool stops_at_first_match
        = Features::is_any_or_semi_join && !(Features::is_any_join && (Features::right || Features::full));

    using Handling = MatchHandling<Maps, used_flag_action, on_match, Features::add_missing, Features::need_replication,
        keeps_rows_without_match, Features::need_filter>;
};

/// Adds the output of a join with one disjunct, one row at a time and in row order, as the pass finds the keys.
template <typename Handling>
class MatchAdder
{
public:
    ALWAYS_INLINE explicit MatchAdder(JoinRightColumnsData & data_)
        : data(data_)
        , first_row(data_.batch_first_row)
        , record_row_refs(data_.added_columns.record_row_refs)
        , need_filter_at_run_time(data_.added_columns.need_filter)
    {
        AddedColumns & added_columns = data.added_columns;
        const size_t rows = data.batch_rows;
        if (record_row_refs)
        {
            added_columns.lazy_output.row_refs.resize(rows);
            kept_words = added_columns.lazy_output.row_refs.data();
        }
        if (needFilter())
        {
            added_columns.filter.resize_fill(rows, 0);
            added_columns.matched_rows.resize(rows);
            filter = added_columns.filter.data();
            matched = added_columns.matched_rows.data();
        }
        if constexpr (Handling::need_replication)
        {
            added_columns.offsets_to_replicate.resize(rows);
            offsets = added_columns.offsets_to_replicate.data();
        }
        if constexpr (Handling::used_flag_action != UsedFlagAction::None)
            offset_flags = data.used_flags.offsetFlags();
        if constexpr (Handling::can_mark_rows)
            row_flags = data.used_flags.rowFlagsOfKeys();
        if constexpr (Handling::on_match == OnMatch::AsofRow)
            asof_key = &added_columns.leftAsofKey();
    }

    /// A row whose key was found. `word_of_key` gives its match word. The word is read only when the row needs it, after the
    /// claim of an ANY join.
    template <typename WordOfKey>
    ALWAYS_INLINE void addFound(size_t i, size_t key_offset, WordOfKey && word_of_key)
    {
        /// A `RIGHT ANTI` join emits no probe rows, so it counts hits during lookup.
        if constexpr (Handling::mark_only)
            ++found_keys_in_batch;
        if constexpr (Handling::used_flag_action == UsedFlagAction::SetUsedOnce)
        {
            if (!JoinStuff::JoinUsedFlags::setUsedOnceAt(offset_flags, key_offset))
            {
                /// The output shows this row as a miss, but its key is in the table.
                ++found_keys_in_batch;
                return addMiss(i);
            }
        }
        else if constexpr (Handling::used_flag_action == UsedFlagAction::SetUsed)
        {
            if (Handling::can_mark_rows && row_flags)
                JoinStuff::JoinUsedFlags::setUsedRow(row_flags, word_of_key());
            else
                JoinStuff::JoinUsedFlags::setUsedAt(offset_flags, key_offset);
        }

        if constexpr (Handling::on_match == OnMatch::AsofRow)
        {
            const RowRef * row = reinterpret_cast<SortedLookupVectorBase *>(word_of_key())->findAsof(*asof_key, first_row + i);
            if (!row)
                return addMiss(i);
            addMatch(i, row->encode());
        }
        else
        {
            MatchWord word = 1;
            if constexpr (Handling::adds_row_ref)
                word = word_of_key();
            addMatch(i, word);
        }
    }

    ALWAYS_INLINE void addMiss(size_t i)
    {
        if (Handling::keeps_rows_without_match && needFilter())
        {
            filter[i] = 1;
            matched[matched_count] = i;
            ++matched_count;
        }
        if constexpr (Handling::add_missing)
        {
            if (record_row_refs)
            {
                kept_words[kept] = 0;
                ++kept;
                ++row_count;
            }
            if constexpr (Handling::need_replication)
                ++offset;
        }
        if constexpr (Handling::need_replication)
            offsets[i] = offset;
    }

    /// Reports the probe rows `[begin, end)` of the pass, which must start where the previous report ended.
    void reportProbedRows(size_t begin, size_t end)
    {
        auto * sink = data.left_block_state.probe_hit_rate_sink;
        if (!sink)
            return;

        size_t found_keys = found_keys_in_batch;
        if constexpr (output_shows_found_keys)
        {
            if (needFilter())
            {
                found_keys += matched_count - reported_matched_count;
                reported_matched_count = matched_count;
            }
            else if constexpr (Handling::need_replication)
            {
                for (size_t i = begin; i < end; ++i)
                    found_keys += offsets[i] != offsets[static_cast<ssize_t>(i) - 1];
            }
        }
        else if constexpr (!Handling::mark_only)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A join that adds missing rows does not count its found keys");

        reportProbeHits(*sink, end - begin, found_keys);
        found_keys_in_batch = 0;
    }

    ALWAYS_INLINE size_t finish()
    {
        AddedColumns & added_columns = data.added_columns;
        if (needFilter())
            added_columns.matched_rows.resize(matched_count);
        if constexpr (Handling::kept_rows_are_matched_rows)
        {
            if (record_row_refs)
            {
                kept = matched_count;
                row_count = matched_count;
                matches = matched_count;
            }
        }

        auto & lazy_output = added_columns.lazy_output;
        if (record_row_refs)
        {
#ifndef NDEBUG
            /// The pass writes the row refs itself, not through `AddedColumns::appendFromBlock`, which checks each one.
            for (size_t j = 0; j < kept; ++j)
                if (kept_words[j])
                    added_columns.checkColumnsOfRef(kept_words[j]);
#endif
            lazy_output.row_refs.resize_assume_reserved(kept);
            const size_t output_rows = Handling::need_replication ? row_count : kept;
            lazy_output.row_count += output_rows;
            lazy_output.hash_table_matches += Handling::add_missing ? matches : output_rows;
        }
        else
            lazy_output.row_refs.clear();

        /// A join that replicates left rows keeps the whole cell word of a key, which may be a `RowRefList` word. Without
        /// `output_by_row_list`, the output reads every word as one row.
        static_assert(Handling::need_replication == (Handling::on_match == OnMatch::AllRowsOfKey));
        if constexpr (Handling::need_replication)
            lazy_output.output_by_row_list = true;
        return data.batch_rows;
    }

private:
    static constexpr bool maps_all = std::is_same_v<typename Handling::Maps, HashJoin::MapsAll>;

    /// `MatchAdder`, `AmacMatchAdder` and `addMatchesWithAdditionalFilter` report the probed rows and found keys of a join with
    /// one disjunct to `LeftBlockState::probe_hit_rate_sink`, which decides from them whether to build the join Bloom filter.
    /// `addMatchesOfDisjuncts` does not, because only a join with one `ON` disjunct leaves a Bloom filter to the join.

    /// A default row advances the replication offset just like a match.
    static constexpr bool output_shows_found_keys
        = (Handling::filters_always && Handling::sets_filter_on_match)
        || (Handling::need_replication && !Handling::add_missing);
    /// A join that drops the left rows without a match counts its found keys from its output, or else in `addFound`.
    static_assert(Handling::mark_only == (Handling::filters_always && !Handling::keeps_rows_without_match && !output_shows_found_keys));
    /// `addFound` counts a row that loses the claim of its key, which the output shows as a miss. So the output must count the
    /// rows that claimed a key, and `mark_only`, which counts every found row in `addFound`, would count the row twice.
    static_assert(Handling::used_flag_action != UsedFlagAction::SetUsedOnce || (output_shows_found_keys && !Handling::mark_only));

    [[nodiscard]] ALWAYS_INLINE bool needFilter() const
    {
        if constexpr (Handling::filters_always)
            return true;
        else
            return need_filter_at_run_time;
    }

    ALWAYS_INLINE void addMatch(size_t i, MatchWord word)
    {
        if constexpr (Handling::kept_rows_are_matched_rows)
        {
            if (record_row_refs)
            {
                if constexpr (Handling::on_match == OnMatch::FirstRowOfKey && maps_all)
                    word = RowRefList::fromWord(word).firstWord();
                kept_words[matched_count] = word;
            }
            filter[i] = 1;
            matched[matched_count] = i;
            ++matched_count;
            return;
        }

        if (Handling::sets_filter_on_match && needFilter())
        {
            filter[i] = 1;
            matched[matched_count] = i;
            ++matched_count;
        }
        size_t hit_rows = 0;
        if constexpr (Handling::adds_row_ref)
        {
            hit_rows = Handling::on_match == OnMatch::AllRowsOfKey ? refWordRows(word) : 1;
            if (record_row_refs)
            {
                if constexpr (Handling::on_match == OnMatch::FirstRowOfKey && maps_all)
                    word = RowRefList::fromWord(word).firstWord();
                kept_words[kept] = word;
                ++kept;
                row_count += hit_rows;
                matches += hit_rows;
            }
        }
        if constexpr (Handling::need_replication)
        {
            offset += hit_rows;
            offsets[i] = offset;
        }
    }

    JoinRightColumnsData & data;
    const size_t first_row;
    MatchWord * kept_words = nullptr;
    const bool record_row_refs;
    const bool need_filter_at_run_time;
    UInt8 * offset_flags = nullptr;
    JoinStuff::JoinUsedFlags::UsedFlagsForColumns * row_flags = nullptr;
    UInt8 * filter = nullptr;
    UInt64 * matched = nullptr;
    IColumn::Offset * offsets = nullptr;
    const IColumn * asof_key = nullptr;
    size_t matched_count = 0;
    size_t kept = 0;
    size_t row_count = 0;
    size_t matches = 0;
    size_t found_keys_in_batch = 0;
    size_t reported_matched_count = 0;
    IColumn::Offset offset = 0;
};

enum class MatchLayout : uint8_t
{
    Fixed, /// One output row per left row, at its position. A miss gets a default row.
    Selected, /// Kept left rows, in the order their lookups finish.
    Indexed, /// One match word per left row, at its position, for the second pass (`AmacPostPass.cpp`) that keeps the row order.
    MarkOnly, /// The pass outputs no row; it only sets the used flags.
};

/// Records each row as its ring lookup finishes, possibly out of left-row order.
template <typename Handling, MatchLayout layout>
class AmacMatchAdder
{
    static constexpr bool indexed = layout == MatchLayout::Indexed;
    static constexpr bool selected = layout == MatchLayout::Selected;
    static_assert(!Handling::need_replication || indexed);
    /// The pass stores the missed rows at the end of `matched_rows`, for `compactAmacFewMisses`.
    static constexpr bool tracks_misses = indexed && Handling::kept_rows_are_matched_rows;

public:
    ALWAYS_INLINE explicit AmacMatchAdder(JoinRightColumnsData & data_)
        : data(data_)
        , record_row_refs(data.added_columns.record_row_refs)
        , need_filter(layout == MatchLayout::Fixed && data.added_columns.need_filter)
    {
        auto & added = data.added_columns;
        auto & output = added.lazy_output;
        const size_t rows = data.batch_rows;
        if (layout != MatchLayout::MarkOnly && (record_row_refs || indexed))
        {
            output.row_refs.resize(rows);
            words = output.row_refs.data();
        }
        if (need_filter)
        {
            added.filter.resize(rows);
            filter = added.filter.data();
        }
        if constexpr (selected || tracks_misses)
        {
            added.matched_rows.resize(rows);
            matched = added.matched_rows.data();
        }
        if constexpr (tracks_misses)
            missed_begin = matched + rows;
        if constexpr (Handling::used_flag_action != UsedFlagAction::None)
            offset_flags = data.used_flags.offsetFlags();
        if constexpr (Handling::can_mark_rows)
            row_flags = data.used_flags.rowFlagsOfKeys();
        if constexpr (Handling::on_match == OnMatch::AsofRow)
            asof_key = &added.leftAsofKey();
    }

    template <typename Result>
    ALWAYS_INLINE void prefetchUsedFlag(const Result & result) const
    {
        if (Handling::can_mark_rows && row_flags)
            __builtin_prefetch(&JoinStuff::JoinUsedFlags::flagOfRow(row_flags, matchWordOf<typename Handling::Maps>(result)), 0, 3);
        else
            __builtin_prefetch(offset_flags + result.getOffset(), 0, 3);
    }

    template <typename Result>
    ALWAYS_INLINE void addFound(size_t i, size_t source_row, const Result & result)
    {
        ++found_keys_in_batch;
        if constexpr (Handling::used_flag_action == UsedFlagAction::SetUsedOnce)
        {
            if (!JoinStuff::JoinUsedFlags::setUsedOnceAt(offset_flags, result.getOffset()))
                return addMiss(i);
        }
        else if constexpr (Handling::used_flag_action == UsedFlagAction::SetUsed)
        {
            if (Handling::can_mark_rows && row_flags)
                JoinStuff::JoinUsedFlags::setUsedRow(row_flags, matchWordOf<typename Handling::Maps>(result));
            else
                JoinStuff::JoinUsedFlags::setUsedAt(offset_flags, result.getOffset());
        }

        if constexpr (Handling::on_match == OnMatch::AsofRow)
        {
            const RowRef * row = result.getMapped()->findAsof(*asof_key, source_row);
            if (!row)
                return addMiss(i);
            write<true>(i, row->encode());
        }
        else if constexpr (Handling::on_match == OnMatch::FirstRowOfKey)
            write<true>(i, record_row_refs ? firstRefWord(result.getMapped()) : 1);
        else if constexpr (Handling::on_match == OnMatch::AllRowsOfKey)
            write<true>(i, result.getMapped().word);
        else
            write<true>(i, 1);
    }

    ALWAYS_INLINE void addMiss(size_t i) { write<false>(i, 0); }

    /// Reports the `rows` probe rows of a search batch, once the ring has finished all their lookups.
    void reportProbedRows(size_t rows)
    {
        if (auto * sink = data.left_block_state.probe_hit_rate_sink)
            reportProbeHits(*sink, rows, found_keys_in_batch);
        found_keys_in_batch = 0;
    }

    ALWAYS_INLINE size_t finish()
    {
        if constexpr (layout == MatchLayout::MarkOnly)
            return data.batch_rows;
        auto & added = data.added_columns;
        if constexpr (indexed)
        {
            if constexpr (Handling::need_replication)
                return replicateAmacMatches<Handling::add_missing>(data);
            if constexpr (tracks_misses)
            {
                const size_t missed = matched + data.batch_rows - missed_begin;
                data.tables[0]->recordAmacBatch(missed == 0);
                /// The kept positions are ascending, so `gather` can take them as they are. `filter` would copy them.
                added.lazy_output.gather_selected_rows = missed != 0;
                /// The limit is below the number of misses from which the pass over every row is faster.
                if (missed <= data.batch_rows / 32)
                    return compactAmacFewMisses(data, missed);
            }
            return compactAmacMatches<Handling::keeps_rows_without_match>(data);
        }

        if constexpr (selected)
        {
            if constexpr (Handling::kept_rows_are_matched_rows)
                data.tables[0]->recordAmacBatch(matched_count == data.batch_rows);
            added.matched_rows.resize_assume_reserved(matched_count);
            /// When every left row is kept, `ScatteredBlock::filter` leaves the left block in place, so put the
            /// right refs in left-row order instead of gathering.
            if (matched_count == data.batch_rows)
            {
                if (record_row_refs && !Handling::keeps_rows_without_match)
                    putAmacRowsInOrder(matched, words, matched_count);
            }
            else
                added.lazy_output.gather_selected_rows = true;
        }
        if (record_row_refs)
        {
            const size_t output_rows = selected ? matched_count : data.batch_rows;
            added.lazy_output.row_refs.resize_assume_reserved(output_rows);
            added.lazy_output.row_count = output_rows;
            added.lazy_output.hash_table_matches = Handling::add_missing ? matches : output_rows;
#ifndef NDEBUG
            for (MatchWord word : added.lazy_output.row_refs)
                if (word)
                    added.checkColumnsOfRef(word);
#endif
        }
        return data.batch_rows;
    }

private:
    template <bool hit>
    ALWAYS_INLINE void write(size_t i, MatchWord word)
    {
        constexpr bool keep = hit ? Handling::on_match != OnMatch::NoOutput : Handling::add_missing || Handling::keeps_rows_without_match;
        if constexpr (layout == MatchLayout::MarkOnly)
            static_assert(!keep);
        else if constexpr (indexed)
        {
            /// A kept `LEFT ANTI` row has no right ref. A nonzero word marks it for `compactAmacMatches`.
            if constexpr (Handling::keeps_rows_without_match)
                words[i] = keep;
            else
                words[i] = keep ? word : 0;
            if constexpr (tracks_misses && !hit)
            {
                --missed_begin;
                *missed_begin = i;
            }
        }
        else if constexpr (layout == MatchLayout::Fixed)
        {
            static_assert(keep);
            if (need_filter)
                filter[i] = hit;
            if (record_row_refs)
            {
                words[i] = word;
                matches += hit;
            }
        }
        else if constexpr (selected && keep)
        {
            if (record_row_refs)
                words[matched_count] = word;
            matched[matched_count] = i;
            ++matched_count;
        }
    }

    JoinRightColumnsData & data;
    const bool record_row_refs;
    const bool need_filter;
    UInt8 * offset_flags = nullptr;
    JoinStuff::JoinUsedFlags::UsedFlagsForColumns * row_flags = nullptr;
    const IColumn * asof_key = nullptr;
    MatchWord * words = nullptr;
    UInt8 * filter = nullptr;
    UInt64 * matched = nullptr;
    UInt64 * missed_begin = nullptr;
    size_t matched_count = 0;
    size_t matches = 0;
    size_t found_keys_in_batch = 0;
};

/// Several disjuncts: adds the matches of the disjuncts of a row, in order. The used flags are per right row, so the match
/// word is enough to reach them. A right row that two disjuncts reach is added once. Stops before a row once the output has
/// reached the row limit, and returns how many rows of the batch it finished.
template <typename Rules>
NO_INLINE size_t addMatchesOfDisjuncts(JoinRightColumnsData & data)
{
    using Features = typename Rules::Features;
    constexpr bool need_filter = Features::need_filter;
    constexpr bool maps_all = Features::is_maps_all;
    static_assert(Rules::on_match != OnMatch::AsofRow, "An ASOF join has one disjunct");
    chassert(!data.left_block_state.probe_hit_rate_sink, "A join with several disjuncts has no join Bloom filter");

    AddedColumns & added_columns = data.added_columns;
    JoinStuff::JoinUsedFlags & used_flags = data.used_flags;
    const size_t batch_position = data.batch_first_row - data.first_row;
    if (batch_position == 0)
    {
        if constexpr (need_filter)
        {
            added_columns.filter = IColumn::Filter(data.rows, 0);
            added_columns.matched_rows.reserve(data.rows);
        }
        if constexpr (Features::need_replication)
        {
            added_columns.offsets_to_replicate.clear();
            added_columns.offsets_to_replicate.reserve(data.rows);
        }
    }

    const size_t num_disjuncts = data.tables.size();
    const size_t batch_rows = data.batch_rows;
    const MatchWord * words = data.match_words;
    const size_t words_stride = data.words_stride;
    const size_t max_joined_rows = data.max_joined_rows;
    /// Only a join that replicates rows moves the output offset. For the others it stays 0.
    IColumn::Offset current_offset = data.added_rows;
    [[maybe_unused]] IColumn::Offset * offsets = nullptr;
    if constexpr (Features::need_replication)
    {
        added_columns.offsets_to_replicate.resize(batch_position + batch_rows);
        offsets = added_columns.offsets_to_replicate.data() + batch_position;
    }
    /// A local, so that the stores of the loop do not make it reload the flag.
    [[maybe_unused]] const bool record_row_refs = added_columns.record_row_refs;
    KnownRowsHolder known_rows;
    [[maybe_unused]] PODArray<UInt64> & new_known_rows = data.left_block_state.new_known_rows;
    size_t j = 0;
    for (; j < batch_rows && (!Features::need_replication || current_offset < max_joined_rows); ++j)
    {
        const size_t row = batch_position + j;
        bool right_row_found = false;
        for (size_t k = 0; k < num_disjuncts; ++k)
        {
            const MatchWord word = words[k * words_stride + j];
            if (!word)
                continue;

            right_row_found = true;
            /// The flags of the right rows of a match: every row of a `RowRefList`, or the one row of a `RowRef`.
            if constexpr (Rules::used_flag_action == UsedFlagAction::SetUsed && maps_all)
            {
                for (const UInt64 ref_word : refsOf(word))
                    used_flags.template setUsed<true>(refWordBlockNo(ref_word), refWordRowNo(ref_word));
            }
            else if constexpr (Rules::used_flag_action == UsedFlagAction::SetUsed)
                used_flags.template setUsed<true>(refWordBlockNo(word), refWordRowNo(word));

            if constexpr (Rules::on_match == OnMatch::AllRowsOfKey)
            {
                /// RIGHT ANY and RIGHT SEMI claim each right row they add: several keys can reach it, and only one left row
                /// may emit it.
                JoinStuff::JoinUsedFlags * claim_flags = Rules::used_flag_action == UsedFlagAction::SetUsedOnce ? &used_flags : nullptr;
                current_offset
                    += addFoundRowAllWithFlagPerRow(word, added_columns, known_rows, claim_flags, k + 1 == num_disjuncts, new_known_rows);
            }
            else if constexpr (Rules::on_match == OnMatch::FirstRowOfKey)
            {
                const UInt64 first = maps_all ? RowRefList::fromWord(word).firstWord() : word;
                /// INNER ANY: the first left row to claim the first right row of the key takes the key.
                bool claimed = true;
                if constexpr (Rules::used_flag_action == UsedFlagAction::SetUsedOnce)
                    claimed = used_flags.template setUsedOnce<true>(refWordBlockNo(first), refWordRowNo(first));
                if (claimed)
                {
                    setUsed<need_filter>(added_columns.filter, row, added_columns.matched_rows);
                    added_columns.appendFromBlock(first);
                }
            }
            else if constexpr (Rules::on_match == OnMatch::LeftRowOnly)
                setUsed<need_filter>(added_columns.filter, row, added_columns.matched_rows);

            if constexpr (Rules::stops_at_first_match)
                break;
        }

        if (!right_row_found)
        {
            if constexpr (Rules::keeps_rows_without_match)
                setUsed<need_filter>(added_columns.filter, row, added_columns.matched_rows);
            if constexpr (Features::add_missing)
            {
                if (record_row_refs)
                    added_columns.lazy_output.addDefault();
                if constexpr (Features::need_replication)
                    ++current_offset;
            }
        }
        else
            known_rows.clear();

        if constexpr (Features::need_replication)
            offsets[j] = current_offset;
    }
    if constexpr (Features::need_replication)
        added_columns.offsets_to_replicate.resize(batch_position + j);
    data.added_rows = current_offset;
    return j;
}

/// An additional filter: first collects all the right rows that match a left row of the batch on the keys, then filters out
/// the pairs for which the additional filter expression is not true. Stops before a row once the pairs of the call have
/// reached the row limit, and returns how many rows of the batch it finished.
template <typename Rules>
NO_INLINE size_t addMatchesWithAdditionalFilter(JoinRightColumnsData & data)
{
    using Features = typename Rules::Features;
    static_assert(Features::is_maps_all);

    AddedColumns & added_columns = data.added_columns;
    JoinStuff::JoinUsedFlags & used_flags = data.used_flags;
    const size_t num_disjuncts = data.tables.size();
    const bool flag_per_row = Features::right || Features::full || num_disjuncts > 1;
    const bool need_filter = Features::need_filter || added_columns.need_filter;

    const size_t batch_position = data.batch_first_row - data.first_row;
    if (batch_position == 0)
    {
        if (need_filter)
        {
            added_columns.filter = IColumn::Filter(data.rows, 0);
            added_columns.matched_rows.reserve(data.rows);
        }

        if constexpr (Features::need_replication)
            added_columns.offsets_to_replicate = IColumn::Offsets(data.rows);
    }

    const ColumnPtr filter_col = evaluateAdditionalFilter(data);
    PaddedSpan<const UInt8> filter_flags = assert_cast<const ColumnUInt8 &>(*filter_col).getData();
    const PODArray<UInt64> & selected_rows = data.left_block_state.selected_rows;
    const IColumn::Offsets & row_replicate_offset = data.left_block_state.row_replicate_offset;
    const size_t left_rows = row_replicate_offset.size();
    if (auto * sink = data.left_block_state.probe_hit_rate_sink)
    {
        chassert(num_disjuncts == 1);
        const MatchWord * words = data.matchWordsOf(0);
        size_t found_keys = 0;
        for (size_t i = 0; i < left_rows; ++i)
            found_keys += words[i] != 0;
        reportProbeHits(*sink, left_rows, found_keys);
    }

    IColumn::Offset total_added_rows = 0;
    if constexpr (Features::need_replication)
        total_added_rows = batch_position ? added_columns.offsets_to_replicate[batch_position - 1] : 0;

    {
        [[maybe_unused]] UInt64 matched_left = 0;
        size_t prev_replicated_row = 0;
        /// Locals, so that the stores of the loop do not make it reload the arrays of the state.
        const IColumn::Offset * const replicate_offsets = row_replicate_offset.data();
        [[maybe_unused]] const size_t * const key_offsets = data.key_offsets;

        /// `INNER ANY` claims keys only after the filter. Prefetch the flags in left-row order if they exceed L2.
        const UInt8 * flags_to_prefetch = nullptr;
        if constexpr (Features::inner && Features::is_any_join)
            /// Skip prefetching if at most one candidate passes per look-ahead window on average.
            if (key_offsets && added_columns.enable_prefetch && data.tables.front()->bufferSizeInCells() > getMinBytesForPrefetchInJoin()
                && countBytesInFilter(filter_flags) > left_rows / amac_ring_size)
                flags_to_prefetch = used_flags.offsetFlags();

        for (size_t i = 0; i < left_rows; ++i)
        {
            if (flags_to_prefetch && i + amac_ring_size < left_rows)
                __builtin_prefetch(flags_to_prefetch + key_offsets[i + amac_ring_size]);

            const size_t row = batch_position + i;
            bool any_matched = false;
            /// right/full join or multiple disjuncts, we need to mark used flags for each row.
            if (flag_per_row)
            {
                for (size_t replicated_row = prev_replicated_row; replicated_row < replicate_offsets[i]; ++replicated_row)
                {
                    if (filter_flags[replicated_row])
                    {
                        const UInt64 selected_ref = selected_rows[replicated_row];
                        if constexpr (Features::is_semi_join || Features::is_any_join)
                        {
                            /// For LEFT/INNER SEMI/ANY JOIN, we need to add only first appeared row from left,
                            if constexpr (Features::left || Features::inner)
                            {
                                if (!any_matched)
                                {
                                    // For inner join, we need mark each right row'flag, because we only use each right row once.
                                    auto used_once = used_flags.template setUsedOnce<Features::need_flags>(
                                        refWordBlockNo(selected_ref), refWordRowNo(selected_ref));
                                    if (used_once)
                                    {
                                        any_matched = true;
                                        total_added_rows += 1;
                                        added_columns.appendFromBlock(selected_ref);
                                    }
                                }
                            }
                            else
                            {
                                auto used_once = used_flags.template setUsedOnce<Features::need_flags>(
                                    refWordBlockNo(selected_ref), refWordRowNo(selected_ref));
                                if (used_once)
                                {
                                    any_matched = true;
                                    total_added_rows += 1;
                                    added_columns.appendFromBlock(selected_ref);
                                }
                            }
                        }
                        else if constexpr (Features::is_anti_join)
                        {
                            any_matched = true;
                            if constexpr (Features::right && Features::need_flags)
                                used_flags.template setUsed<true>(refWordBlockNo(selected_ref), refWordRowNo(selected_ref));
                        }
                        else
                        {
                            any_matched = true;
                            total_added_rows += 1;
                            added_columns.appendFromBlock(selected_ref);
                            used_flags.template setUsed<Features::need_flags>(refWordBlockNo(selected_ref), refWordRowNo(selected_ref));
                        }
                    }
                }
            }
            else
            {
                for (size_t replicated_row = prev_replicated_row; replicated_row < replicate_offsets[i]; ++replicated_row)
                {
                    if constexpr (Features::is_anti_join)
                    {
                        any_matched |= filter_flags[replicated_row];
                    }
                    else if constexpr (Features::need_replication)
                    {
                        if (filter_flags[replicated_row])
                        {
                            any_matched = true;
                            added_columns.appendFromBlock(selected_rows[replicated_row]);
                            total_added_rows += 1;
                        }
                    }
                    else if (filter_flags[replicated_row])
                    {
                        if constexpr (Features::need_flags)
                            any_matched = JoinStuff::JoinUsedFlags::setUsedOnceAt(used_flags.offsetFlags(), key_offsets[i]);
                        else
                            any_matched = true;
                        if (any_matched)
                        {
                            added_columns.appendFromBlock(selected_rows[replicated_row]);
                            ++total_added_rows;
                        }
                        break;
                    }
                }
            }


            if constexpr (Features::is_anti_join)
            {
                if (!any_matched)
                {
                    if constexpr (Features::left)
                        if (need_filter)
                            setUsed<true>(added_columns.filter, row, added_columns.matched_rows);
                    addNotFoundRow<Features::add_missing, Features::need_replication>(added_columns, total_added_rows);
                }
            }
            else
            {
                if (!any_matched)
                {
                    addNotFoundRow<Features::add_missing, Features::need_replication>(added_columns, total_added_rows);
                }
                else
                {
                    if (need_filter)
                        setUsed<true>(added_columns.filter, row, added_columns.matched_rows);
                }
            }
            if constexpr (leftMatchedSource(Rules::kind, Rules::strictness) == LeftMatchedSource::DefaultRowMarkers)
                matched_left += any_matched;

            if constexpr (Features::need_replication)
            {
                added_columns.offsets_to_replicate[row] = total_added_rows;
            }
            prev_replicated_row = replicate_offsets[i];
        }

        if constexpr (leftMatchedSource(Rules::kind, Rules::strictness) == LeftMatchedSource::DefaultRowMarkers)
            added_columns.matched_left_rows += matched_left;
    }

    /// After the last batch of the call, trim the filter to the rows the call processed. The loop above may stop early at
    /// `max_joined_block_rows`, and the left block is cut to the processed rows downstream. The required right key column is
    /// built from the filter, so it must have the same rows as the cut left block.
    if (left_rows < data.batch_rows || batch_position + data.batch_rows == data.rows)
    {
        const size_t left_block_rows = batch_position + left_rows;
        if constexpr (Features::need_replication)
        {
            added_columns.offsets_to_replicate.resize(left_block_rows);
            added_columns.filter.resize(left_block_rows);
        }
        else if (need_filter)
            added_columns.filter.resize(left_block_rows);
    }
    return left_rows;
}

/// One disjunct and no additional filter: finds the keys and adds the output of each row in one pass, so that nothing is
/// stored and loaded again. It searches the block in search batches, with one adder for the whole block.
template <HashJoin::Type TYPE, bool fast_path, typename Handling, typename Lookup>
NO_INLINE size_t findKeysAndAddMatches(JoinRightColumnsData & data)
{
    using Maps = typename Handling::Maps;
    static_assert(Lookup::retires_rows_in_order, "`MatchAdder` adds rows in row order");
    MatchAdder<Handling> adder(data);
    for (size_t begin = 0; begin < data.batch_rows; begin += data.search_batch_rows)
    {
        const size_t size = std::min(data.search_batch_rows, data.batch_rows - begin);
        const size_t first = data.batch_first_row + begin;
        Lookup::template run<TYPE, Maps, fast_path, /*row_list=*/false>(
            {.table = *data.tables[0],
             .disjunct = data.left_block_state.disjuncts[0],
             .rows = {.first = first, .rows = nullptr, .size = size},
             .enable_prefetch = data.added_columns.enable_prefetch},
            [&](size_t i, size_t, const auto & result) ALWAYS_INLINE
            {
                if (!result.isFound())
                    return adder.addMiss(begin + i);
                size_t key_offset = 0;
                if constexpr (Handling::used_flag_action != UsedFlagAction::None)
                    key_offset = result.getOffset();
                adder.addFound(begin + i, key_offset, [&] ALWAYS_INLINE { return matchWordOf<Maps>(result); });
            });
        adder.reportProbedRows(begin, begin + size);
    }
    return adder.finish();
}

template <typename Handling, bool fast_path>
AddMatchesFn selectFindKeysAndAddMatches(HashJoin::Type key_type)
{
    switch (key_type)
    {
#define M(TYPE) \
    case HashJoin::Type::TYPE: \
        return &findKeysAndAddMatches<HashJoin::Type::TYPE, fast_path, Handling, PrefetchingLookup>;
        APPLY_FOR_JOIN_VARIANTS(M)
#undef M
    }
    UNREACHABLE();
}

template <HashJoin::Type TYPE, bool robin_hood, bool fast_path, typename Handling, MatchLayout layout>
NO_INLINE size_t findKeysAndAddAmacMatches(JoinRightColumnsData & data)
{
    using Maps = typename Handling::Maps;
    constexpr bool prefetch_used_flags = Handling::used_flag_action != UsedFlagAction::None;
    AmacMatchAdder<Handling, layout> adder(data);
    ProfileEvents::increment(ProfileEvents::JoinProbeAmacRows, data.batch_rows);
    /// The used flags take one byte per cell, or per right row in a join that marks rows. Prefetching them pays when they do not
    /// fit in the L2 cache, on AArch64 also when they fill it.
    bool prefetch_pays = false;
    if constexpr (prefetch_used_flags)
    {
        const auto & table = *data.tables[0];
        const size_t flag_bytes = data.used_flags.marks_rows_of_keys ? table.keys() : table.bufferSizeInCells();
#if defined(__aarch64__)
        prefetch_pays = flag_bytes >= getMinBytesForPrefetchInJoin();
#else
        prefetch_pays = flag_bytes > getMinBytesForPrefetchInJoin();
#endif
    }

    /// A match waits here until its prefetched flag arrives, `amac_ring_size` matches later.
    struct WaitingMatch
    {
        size_t i;
        size_t source_row;
        AmacFound<typename JoinMapOf<TYPE, Maps>::cell_type> result;
    };
    std::array<WaitingMatch, amac_ring_size> waiting{};
    size_t queued = 0;
    const auto add_waiting = [&](size_t position) ALWAYS_INLINE
    {
        const WaitingMatch & match = waiting[position % amac_ring_size];
        adder.addFound(match.i, match.source_row, match.result);
    };

    for (size_t begin = 0; begin < data.batch_rows; begin += data.search_batch_rows)
    {
        const size_t size = std::min(data.search_batch_rows, data.batch_rows - begin);
        const size_t first = data.batch_first_row + begin;
        const FindKeysArgs args{
            .table = *data.tables[0],
            .disjunct = data.left_block_state.disjuncts[0],
            .rows = {.first = first, .rows = nullptr, .size = size}};
        const auto on_row = [&](size_t i, size_t source_row, const auto & result) ALWAYS_INLINE
        {
            if constexpr (!result.isFound())
                return adder.addMiss(begin + i);
            else
            {
                if constexpr (prefetch_used_flags)
                {
                    if (prefetch_pays)
                    {
                        adder.prefetchUsedFlag(result);
                        if (queued >= amac_ring_size)
                            add_waiting(queued);
                        waiting[queued % amac_ring_size] = {begin + i, source_row, result};
                        ++queued;
                        return;
                    }
                }
                adder.addFound(begin + i, source_row, result);
            }
        };
        AmacLookup<robin_hood>::template run<TYPE, Maps, fast_path>(args, on_row);
        if constexpr (prefetch_used_flags)
        {
            /// Oldest first: `SetUsedOnce` gives a key to its first left row, so the matches of one key must leave in the order
            /// they were found.
            for (size_t position = queued - std::min(queued, amac_ring_size); position < queued; ++position)
                add_waiting(position);
            queued = 0;
        }
        adder.reportProbedRows(size);
    }
    return adder.finish();
}

template <typename Handling, MatchLayout layout>
AddMatchesFn selectFindKeysAndAddAmacMatches(HashJoin::Type key_type, bool robin_hood, bool fast_path)
{
    const auto of_type = [&]<HashJoin::Type TYPE, bool robin>() -> AddMatchesFn
    {
        if constexpr (AmacLookup<robin>::template supports<TYPE, typename Handling::Maps>)
            return fast_path ? &findKeysAndAddAmacMatches<TYPE, robin, true, Handling, layout>
                             : &findKeysAndAddAmacMatches<TYPE, robin, false, Handling, layout>;
        return nullptr;
    };
    switch (key_type)
    {
#define M(TYPE) \
    case HashJoin::Type::TYPE: \
        return robin_hood ? of_type.template operator()<HashJoin::Type::TYPE, true>() \
                          : of_type.template operator()<HashJoin::Type::TYPE, false>();
        APPLY_FOR_JOIN_VARIANTS(M)
#undef M
    }
    UNREACHABLE();
}

/// With several disjuncts, the most rows of a batch of `runProbe`.
constexpr size_t max_disjunct_batch_rows = 8192;

/// Picks functions per left block: `fast_path` depends on the block, and the build can change `key_type` and strictness.
template <JoinKind KIND, JoinStrictness STRICTNESS, typename Maps>
Functions selectFunctions(HashJoin::Type key_type, Tables tables, bool fast_path, const AddedColumns & added, size_t rows)
{
    using Rules = MatchRules<KIND, STRICTNESS, Maps>;
    using Features = typename Rules::Features;

    const size_t num_disjuncts = tables.size();
    const bool need_filter = added.need_filter;
    const bool use_amac = num_disjuncts == 1 && rows && tables.front()->shouldUseAmacLookup(added.amac_mode);
    const bool robin_hood = use_amac && tables.front()->hasRobinHoodBuckets();
    Functions functions;
    /// A template, so that it is instantiated only where it is called. An ASOF join never calls it, so its file does not
    /// instantiate `selectFindKeys` for `MapsAsof`.
    const auto select_find_keys = [&]<typename SearchMaps = Maps>(FindKeysMode mode)
    { return selectFindKeys<SearchMaps, PrefetchingLookup>(key_type, mode, fast_path); };

    if (added.mixed_condition)
    {
        if constexpr (Features::is_maps_all)
        {
            functions.records_key_offsets
                = Features::need_flags && !Features::right && !Features::full && !Features::is_anti_join && num_disjuncts == 1;
            functions.add_matches = &addMatchesWithAdditionalFilter<Rules>;
            /// The filter runs once per batch, so the batches have no cap of their own.
            functions.max_batch_rows = std::numeric_limits<size_t>::max();
            /// The key search of the first disjunct stops once the pairs it found reach the row limit: a later disjunct
            /// only adds pairs.
            if (use_amac)
                functions.find_keys_first = selectMixedAmacKeys(key_type, robin_hood, fast_path, functions.records_key_offsets);
            if (!functions.find_keys_first)
                functions.find_keys_first = select_find_keys(
                    functions.records_key_offsets ? FindKeysMode::WordsAndKeyOffsetsUpToRowLimit : FindKeysMode::WordsUpToRowLimit);
            if (num_disjuncts > 1)
                functions.find_keys_later = select_find_keys(FindKeysMode::Words);
            return functions;
        }
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Additional filter expression is not supported for this JOIN");
    }

    if (num_disjuncts > 1)
    {
        if constexpr (!Features::is_asof_join && !Features::one_clause_only)
        {
            /// With replication, the key search of the first disjunct stops once the right rows it found reach the row limit.
            /// The match step adds at least that many rows for those left rows, unless it skips right rows that another left
            /// row claimed. Then the output of the batch stays below the limit, and `runProbe` goes on with the next batch.
            functions.find_keys_first
                = select_find_keys(Features::need_replication ? FindKeysMode::WordsUpToRowLimit : FindKeysMode::Words);
            functions.find_keys_later = select_find_keys(Rules::stops_at_first_match ? FindKeysMode::WordsOfRowList : FindKeysMode::Words);
            /// Several disjuncts have no required right keys (see the `HashJoin` constructor), so `need_filter` is the join
            /// kind's own, which `addMatchesOfDisjuncts` assumes.
            if (need_filter == Features::need_filter)
                functions.add_matches = &addMatchesOfDisjuncts<Rules>;
            functions.max_batch_rows = max_disjunct_batch_rows;
            functions.stops_at_first_match = Rules::stops_at_first_match;
            return functions;
        }
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected hash join with {} disjuncts", num_disjuncts);
    }

    using Handling = typename Rules::Handling;
    if (use_amac)
    {
        constexpr bool fixed = Handling::add_missing && !Handling::need_replication
            && (Handling::on_match == OnMatch::FirstRowOfKey || Handling::on_match == OnMatch::AsofRow);
        /// `Selected` has to put the right refs back in row order when a block keeps every left row; `Indexed` does not.
        const bool expects_full_batch
            = Handling::kept_rows_are_matched_rows && added.record_row_refs && tables.front()->amacExpectsFullBatch();

        if constexpr (Handling::mark_only)
            functions.add_matches = selectFindKeysAndAddAmacMatches<Handling, MatchLayout::MarkOnly>(key_type, robin_hood, fast_path);
        else if constexpr (fixed)
            functions.add_matches = selectFindKeysAndAddAmacMatches<Handling, MatchLayout::Fixed>(key_type, robin_hood, fast_path);
        else if constexpr (Handling::need_replication)
            functions.add_matches = selectFindKeysAndAddAmacMatches<Handling, MatchLayout::Indexed>(key_type, robin_hood, fast_path);
        else if (added.allow_reordering && !expects_full_batch)
            functions.add_matches = selectFindKeysAndAddAmacMatches<Handling, MatchLayout::Selected>(key_type, robin_hood, fast_path);
        else
            functions.add_matches = selectFindKeysAndAddAmacMatches<Handling, MatchLayout::Indexed>(key_type, robin_hood, fast_path);

        if (functions.add_matches)
            return functions;
    }
    functions.add_matches
        = fast_path ? selectFindKeysAndAddMatches<Handling, true>(key_type) : selectFindKeysAndAddMatches<Handling, false>(key_type);
    return functions;
}

/// Probes the rows of `selector` with the functions of the join kind for this block (see `runProbe`). Instantiated with the
/// methods of each join kind in its own file, such as `InnerHashJoinAll.cpp`.
template <JoinKind KIND, JoinStrictness STRICTNESS, typename Maps>
size_t probeBlock(
    HashJoin::Type key_type,
    Tables tables,
    JoinStuff::JoinUsedFlags & used_flags,
    AddedColumns & added_columns,
    LeftBlockState & left_block_state,
    const ScatteredBlock::Selector & selector)
{
    const auto functions = selectFunctions<KIND, STRICTNESS, Maps>(
        key_type, tables, canUseFastPath(left_block_state), added_columns, selector.size());
    return runProbe(functions, tables, used_flags, added_columns, left_block_state, selector);
}
}

}
