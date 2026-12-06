#pragma once

#include <Columns/ColumnsCommon.h>
#include <Columns/IColumn.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/HashJoin/AddedColumns.h>
#include <Interpreters/HashJoin/FindKeys.h>
#include <Interpreters/HashJoin/JoinFeatures.h>
#include <Interpreters/HashJoin/JoinRightColumns.h>
#include <Interpreters/HashJoin/JoinUsedFlags.h>
#include <Interpreters/HashJoin/KnownRowsHolder.h>
#include <Interpreters/HashJoin/MatchedRowsStats.h>

#include <type_traits>

/// The single pass and the match steps of the hash join probe, `selectFunctions` and `probeBlock`. Only
/// `HashJoinMethodsImpl.h` includes it, so only the files that instantiate the methods of a join kind compile it.
namespace DB
{
namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

/// `addFoundRowAll` with a used flag per right row. Not inlined: when it is inlined, the row loops of the match steps spill
/// registers, also for the rows without a match.
template <typename AddedColumns>
NO_INLINE bool addFoundRowAllWithFlagPerRow(
    const RowRefList & mapped,
    AddedColumns & added,
    IColumn::Offset & current_offset,
    KnownRowsHolder<true> & known_rows,
    JoinStuff::JoinUsedFlags * claim_flags,
    bool is_last_disjunct,
    PODArray<UInt64> & new_known_rows)
{
    new_known_rows.clear();
    bool any_row_added = false;

    for (const UInt64 ref_word : refsOf(mapped.word))
    {
        if (known_rows.isKnown(ref_word))
            continue;

        if (claim_flags && !claim_flags->setUsedOnce<true>(refWordBlockNo(ref_word), refWordRowNo(ref_word)))
            continue;

        added.appendFromBlock(ref_word);
        ++current_offset;
        any_row_added = true;
        if (!is_last_disjunct)
            new_known_rows.push_back(ref_word);
    }

    if (!is_last_disjunct)
        known_rows.add(std::cbegin(new_known_rows), std::cend(new_known_rows));

    return any_row_added;
}

/// With `claim_flags` set, a row is appended only if this call wins its used flag, so it is emitted
/// for exactly one left row; pass nullptr when a row may be emitted more than once (ALL joins).
/// Returns whether anything was appended.
template <bool flag_per_row, typename AddedColumns>
bool addFoundRowAll(
    const RowRefList & mapped,
    AddedColumns & added,
    IColumn::Offset & current_offset,
    KnownRowsHolder<flag_per_row> & known_rows [[maybe_unused]],
    JoinStuff::JoinUsedFlags * claim_flags [[maybe_unused]],
    bool is_last_disjunct [[maybe_unused]],
    PODArray<UInt64> & new_known_rows [[maybe_unused]])
{
    if constexpr (flag_per_row)
        return addFoundRowAllWithFlagPerRow(mapped, added, current_offset, known_rows, claim_flags, is_last_disjunct, new_known_rows);
    else
    {
        /// No fast path for a single row is needed: a single ref lives inline in the cell word, and the iterator decodes it
        /// without touching the arena node.
        for (const UInt64 ref_word : refsOf(mapped.word))
        {
            added.appendFromBlock(ref_word);
            ++current_offset;
        }
        return true;
    }
}

template <bool add_missing, bool need_offset, typename AddedColumns>
void addNotFoundRow(AddedColumns & added [[maybe_unused]], IColumn::Offset & current_offset [[maybe_unused]])
{
    if constexpr (add_missing)
    {
        added.appendDefaultRow();
        if constexpr (need_offset)
            ++current_offset;
    }
}

template <bool need_filter>
void setUsed(IColumn::Filter & filter [[maybe_unused]], size_t pos [[maybe_unused]], IColumn::Offsets & matched_rows [[maybe_unused]])
{
    if constexpr (need_filter)
    {
        filter[pos] = 1;
        matched_rows.push_back(pos);
    }
}

/// Whether a pair in [begin, end) passed the filter.
static ALWAYS_INLINE bool hasPassingPair(const PaddedPODArray<UInt8> & filter_flags, size_t begin, size_t end)
{
    if (end - begin <= 16)
    {
        for (size_t row = begin; row < end; ++row)
            if (filter_flags[row])
                return true;
        return false;
    }
    return !memoryIsZero(filter_flags.data(), begin, end);
}

/// The right columns that the additional filter reads, for all candidate pairs, in the order of
/// `additional_filter_required_rhs_pos`.
template <typename AddedColumns>
static MutableColumns
buildRightFilterColumns(const NamesAndTypesList & required_cols, const RefWordSelection & pairs, AddedColumns & added_columns)
{
    const auto & rhs_pos = added_columns.additional_filter_required_rhs_pos;
    MutableColumns rhs_columns;
    rhs_columns.reserve(rhs_pos.size());
    auto rhs_pos_it = rhs_pos.begin();
    size_t pos = 0;
    for (const auto & req_col : required_cols)
    {
        if (rhs_pos_it != rhs_pos.end() && pos == rhs_pos_it->first)
        {
            rhs_columns.push_back(req_col.type->createColumn());
            ++rhs_pos_it;
        }
        ++pos;
    }

    /// The batched copy has a fixed cost per call, so a small batch is copied one row at a time.
    static constexpr size_t min_pairs_for_batched_copy = 1024;
    const bool batched = pairs.rows >= min_pairs_for_batched_copy;
    if (batched)
    {
        added_columns.planAdditionalFilterGather();
        gatherJoinOutputColumns(rhs_columns, added_columns.additional_filter_gather, pairs, /*row_store_row_length=*/std::nullopt);
    }

    for (size_t rhs_idx = 0; rhs_idx < rhs_columns.size(); ++rhs_idx)
    {
        if (batched && added_columns.additional_filter_gather[rhs_idx].node)
            continue;
        IColumn & column = *rhs_columns[rhs_idx];
        for (const UInt64 * word = pairs.begin; word != pairs.end; ++word)
        {
            for (const UInt64 selected_row : refsOf(*word))
            {
                const auto [block, position] = added_columns.filterColumnOf(selected_row, rhs_idx);
                const auto [src_col, row_pos] = getBlockColumnAndRow(block, refWordRowNo(selected_row), position);
                column.insertFrom(*src_col, row_pos);
            }
        }
    }
    return rhs_columns;
}

/// The result of the additional filter for each pair of `pairs`.
template <typename AddedColumns>
static ColumnPtr buildAdditionalFilter(
    size_t first_row,
    const RefWordSelection & pairs,
    const IColumn::Offsets & row_replicate_offset,
    AddedColumns & added_columns)
{
    ColumnPtr result_column;
    do
    {
        if (pairs.rows == 0)
        {
            result_column = ColumnUInt8::create();
            break;
        }

        if (!added_columns.additional_filter_expression)
        {
            auto filter = ColumnUInt8::create();
            filter->insertMany(1, pairs.rows);
            result_column = std::move(filter);
            break;
        }

        auto required_cols = added_columns.additional_filter_expression->getRequiredColumnsWithTypes();
        if (required_cols.empty())
        {
            Block block;
            added_columns.additional_filter_expression->execute(block);
            result_column = block.getByPosition(0).column->cloneResized(pairs.rows);
            break;
        }

        MutableColumns rhs_columns = buildRightFilterColumns(required_cols, pairs, added_columns);

        ColumnsWithTypeAndName required_columns;
        required_columns.reserve(required_cols.size());
        auto rhs_pos_it = added_columns.additional_filter_required_rhs_pos.begin();
        auto rhs_columns_it = rhs_columns.begin();
        auto req_cols_it = required_cols.begin();
        for (size_t pos = 0; pos < required_cols.size(); ++pos, ++req_cols_it)
        {
            if (rhs_pos_it != added_columns.additional_filter_required_rhs_pos.end() && pos == rhs_pos_it->first)
            {
                required_columns.emplace_back(std::move(*rhs_columns_it), req_cols_it->type, req_cols_it->name);
                ++rhs_columns_it;
                ++rhs_pos_it;
            }
            else
            {
                const auto & col_name = req_cols_it->name;
                const auto * src_col = added_columns.left_block.findByName(col_name);
                if (!src_col)
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "required columns: [{}], but not found any in left table. left table: {}, required column: {}",
                        required_cols.toString(),
                        added_columns.left_block.dumpNames(),
                        col_name);

                auto new_col = src_col->column->cloneEmpty();
                for (size_t i = 0; i < row_replicate_offset.size(); ++i)
                {
                    size_t rows = row_replicate_offset[i] - row_replicate_offset[static_cast<ssize_t>(i) - 1];
                    if (rows)
                    {
                        new_col->insertManyFrom(*src_col->column, first_row + i, rows);
                    }
                }
                required_columns.push_back({std::move(new_col), src_col->type, col_name});
            }
        }

        Block executed_block(std::move(required_columns));

        for (const auto & col : executed_block.getColumnsWithTypeAndName())
            if (!col.column || !col.type)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Illegal nullptr column in input block: {}", executed_block.dumpStructure());

        added_columns.additional_filter_expression->execute(executed_block);
        result_column = executed_block.getByPosition(0).column->convertToFullColumnIfConst();
        executed_block.clear();
    } while (false);

    result_column = result_column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
    if (result_column->isNullable())
    {
        /// Convert Nullable(UInt8) to UInt8 ensuring that nulls are zeros
        /// Trying to avoid copying data, since we are the only owner of the column.
        ColumnPtr mask_column = assert_cast<const ColumnNullable &>(*result_column).getNullMapColumnPtr();

        MutableColumnPtr mutable_column;
        {
            ColumnPtr nested_column = assert_cast<const ColumnNullable &>(*result_column).getNestedColumnPtr();
            result_column.reset();
            mutable_column = IColumn::mutate(std::move(nested_column));
        }

        auto & column_data = assert_cast<ColumnUInt8 &>(*mutable_column).getData();
        const auto & mask_column_data = assert_cast<const ColumnUInt8 &>(*mask_column).getData();
        for (size_t i = 0; i < column_data.size(); ++i)
        {
            if (mask_column_data[i])
                column_data[i] = 0;
        }
        return mutable_column;
    }
    return result_column;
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

/// Adds the output of a join with one disjunct, one row at a time and in row order, as the pass finds the keys. A found row
/// that loses its claim or has no ASOF row is a miss. The row refs are kept in order at the front of
/// `JoinRightColumnsData::match_words`.
template <typename Handling>
class MatchAdder
{
public:
    ALWAYS_INLINE explicit MatchAdder(JoinRightColumnsData & data_)
        : data(data_)
        , first_row(data_.batch_first_row)
        , kept_words(data_.match_words)
        , record_row_refs(data_.added_columns.record_row_refs)
        , need_filter_at_run_time(data_.added_columns.need_filter)
    {
        AddedColumns & added_columns = data.added_columns;
        const size_t rows = data.batch_rows;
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
        if constexpr (Handling::on_match == OnMatch::AsofRow)
            asof_key = &added_columns.leftAsofKey();
    }

    /// A row whose key was found. `word_of_key` gives its match word. The word is read only when the row needs it, after the
    /// claim of an ANY join.
    template <typename WordOfKey>
    ALWAYS_INLINE void addFound(size_t i, size_t key_offset [[maybe_unused]], WordOfKey && word_of_key)
    {
        if constexpr (Handling::used_flag_action == UsedFlagAction::SetUsedOnce)
        {
            if (!JoinStuff::JoinUsedFlags::setUsedOnceAt(offset_flags, key_offset))
                return addMiss(i);
        }
        else if constexpr (Handling::used_flag_action == UsedFlagAction::SetUsed)
            JoinStuff::JoinUsedFlags::setUsedAt(offset_flags, key_offset);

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

    ALWAYS_INLINE void addMiss(size_t i [[maybe_unused]])
    {
        if (Handling::keeps_rows_without_match && needFilter())
        {
            filter[i] = 1;
            matched[matched_count++] = i;
        }
        if constexpr (Handling::add_missing)
        {
            if (record_row_refs)
            {
                kept_words[kept++] = 0;
                ++row_count;
            }
            if constexpr (Handling::need_replication)
                ++offset;
        }
        if constexpr (Handling::need_replication)
            offsets[i] = offset;
    }

    ALWAYS_INLINE size_t finish()
    {
        AddedColumns & added_columns = data.added_columns;
        if (needFilter())
            added_columns.matched_rows.resize(matched_count);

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

    [[nodiscard]] ALWAYS_INLINE bool needFilter() const
    {
        if constexpr (Handling::filters_always)
            return true;
        else
            return need_filter_at_run_time;
    }

    ALWAYS_INLINE void addMatch(size_t i [[maybe_unused]], MatchWord word [[maybe_unused]])
    {
        if (Handling::sets_filter_on_match && needFilter())
        {
            filter[i] = 1;
            matched[matched_count++] = i;
        }
        size_t hit_rows = 0;
        if constexpr (Handling::adds_row_ref)
        {
            hit_rows = Handling::on_match == OnMatch::AllRowsOfKey ? refWordRows(word) : 1;
            if (record_row_refs)
            {
                if constexpr (Handling::on_match == OnMatch::FirstRowOfKey && maps_all)
                    word = RowRefList::fromWord(word).firstWord();
                kept_words[kept++] = word;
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
    MatchWord * kept_words;
    const bool record_row_refs;
    const bool need_filter_at_run_time;
    UInt8 * offset_flags = nullptr;
    UInt8 * filter = nullptr;
    UInt64 * matched = nullptr;
    IColumn::Offset * offsets = nullptr;
    const IColumn * asof_key = nullptr;
    size_t matched_count = 0;
    size_t kept = 0;
    size_t row_count = 0;
    size_t matches = 0;
    IColumn::Offset offset = 0;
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
    KnownRowsHolder<true> known_rows;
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
                /// The call takes the address of `offset`, so `current_offset` can stay in a register.
                IColumn::Offset offset = current_offset;
                addFoundRowAll(
                    RowRefList::fromWord(word), added_columns, offset, known_rows, claim_flags, k + 1 == num_disjuncts, new_known_rows);
                current_offset = offset;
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

/// Calls `func` with the ref of each other row of the group that starts at the right row `ref_word`. These rows are not in the
/// hash table and get the join result of `ref_word`, see `EqualRowGroups`.
template <typename Func>
ALWAYS_INLINE void forEachGroupMember(const AddedColumns & added_columns, UInt64 ref_word, Func && func)
{
    const auto & first_row_next = added_columns.lazy_output.stored_columns[refWordBlockNo(ref_word)]->next_group_member;
    if (first_row_next.empty())
        return;
    for (UInt64 member = first_row_next[refWordRowNo(ref_word)]; member != EqualRowGroups::NO_MEMBER;
         member = added_columns.lazy_output.stored_columns[refWordBlockNo(member)]->next_group_member[refWordRowNo(member)])
        func(member);
}

/// Sets `selected_rows[pair]` to the stored row of each passing pair of `ranges`, which are ranges of copied rows. The other
/// pairs keep any value.
inline void setStoredRowsOfPassingPairs(
    const AddedColumns & added_columns,
    const PaddedPODArray<UInt64> & ranges,
    const PaddedPODArray<UInt8> & filter_flags,
    size_t total_pairs,
    PODArray<UInt64> & selected_rows)
{
    selected_rows.resize(total_pairs);
    size_t pair = 0;
    for (const UInt64 range : ranges)
    {
        const UInt64 first_row = RowRefList::fromWord(range).firstWord();
        const size_t rows = refWordRows(range);
        if (hasPassingPair(filter_flags, pair, pair + rows))
        {
            for (size_t row = 0; row < rows; ++row)
                if (filter_flags[pair + row])
                    selected_rows[pair + row] = added_columns.storedRowOf(first_row + row);
        }
        pair += rows;
    }
    chassert(pair == total_pairs);
}

/// The fewest pairs of a left row for which the probe checks whether an earlier left row was equal, see
/// `LeftBlockState::first_equal_rows`.
static constexpr size_t min_pairs_to_skip_equal_left_rows = 64;

/// An additional filter: first collects all the right rows that match a left row of the batch on the keys, then filters out
/// the pairs for which the additional filter expression is not true. Stops before a row once the pairs of the call have
/// reached the row limit, and returns how many rows of the batch it finished.
template <typename Rules, bool need_filter>
NO_INLINE size_t addMatchesWithAdditionalFilter(JoinRightColumnsData & data)
{
    using Features = typename Rules::Features;
    static_assert(Features::is_maps_all);

    AddedColumns & added_columns = data.added_columns;
    JoinStuff::JoinUsedFlags & used_flags = data.used_flags;
    const size_t num_disjuncts = data.tables.size();
    const bool flag_per_row = Features::right || Features::full || num_disjuncts > 1;
    /// A right row of these joins gets its result from its first passing pair, so a used row does not need more pairs.
    static constexpr bool counts_unused_right_rows
        = Features::right && Features::need_flags && (Features::is_semi_join || Features::is_any_join || Features::is_anti_join);
    /// Leaving out a pair changes what a function sees that keeps a state between rows or has side effects.
    const bool skip_used_right_rows = counts_unused_right_rows && added_columns.filter_evaluates_each_row_alone;

    const size_t batch_position = data.batch_first_row - data.first_row;
    if (batch_position == 0)
    {
        if constexpr (need_filter)
        {
            added_columns.filter = IColumn::Filter(data.rows, 0);
            added_columns.matched_rows.reserve(data.rows);
        }

        if constexpr (Features::need_replication)
            added_columns.offsets_to_replicate = IColumn::Offsets(data.rows);
    }

    /// One ref per right row, so the additional filter can accept or reject each row.
    class PreSelectedRows
    {
    public:
        explicit PreSelectedRows(PODArray<UInt64> & container_) : container(container_) {}
        void appendFromBlock(UInt64 ref_word) { container.push_back(ref_word); }

        PODArray<UInt64> & container;
    };

    PODArray<UInt64> & selected_rows = data.left_block_state.selected_rows;
    selected_rows.clear();
    selected_rows.reserve(data.batch_rows);

    /// The pairs of a left row are a range of copied rows, so the filter reads them as one range, and the refs of the pairs
    /// are made only for the passing ones. Several disjuncts never have the copies.
    const bool collect_ranges = added_columns.refersToFilterColumnCopies();
    PaddedPODArray<UInt64> & selected_ranges = data.left_block_state.selected_ranges;
    selected_ranges.clear();

    IColumn::Offsets & row_replicate_offset = data.left_block_state.row_replicate_offset;
    row_replicate_offset.clear();
    row_replicate_offset.reserve(data.batch_rows);

    {
        IColumn::Offset current_added_rows = 0;
        PreSelectedRows selected_rows_view{selected_rows};
        PODArray<UInt64> & new_known_rows = data.left_block_state.new_known_rows;
        for (size_t i = 0; i < data.batch_rows && data.added_rows + current_added_rows < data.max_joined_rows; ++i)
        {
            /// With one disjunct a right row cannot match twice, so the duplicate check is not needed.
            if (num_disjuncts == 1)
            {
                if (const MatchWord word = data.matchWordsOf(0)[i])
                {
                    const size_t pairs = refWordRows(word);
                    /// A left row equal to an earlier one would test the same pairs with the same results. Finding it costs
                    /// about as much as testing a few pairs, so only rows with many pairs are checked.
                    FirstEqualRows * const first_equal_rows = data.left_block_state.first_equal_rows.get();
                    if (!first_equal_rows || pairs < min_pairs_to_skip_equal_left_rows
                        || first_equal_rows->isFirst(word, data.batch_first_row + i))
                    {
                        if (collect_ranges)
                        {
                            if (!skip_used_right_rows || added_columns.unusedRowsOf(word).load(std::memory_order_relaxed) != 0)
                            {
                                selected_ranges.push_back(word);
                                current_added_rows += pairs;
                            }
                        }
                        else
                        {
                            for (const UInt64 ref_word : refsOf(word))
                            {
                                if (skip_used_right_rows && used_flags.isUsed(refWordBlockNo(ref_word), refWordRowNo(ref_word)))
                                    continue;
                                selected_rows.push_back(ref_word);
                                ++current_added_rows;
                            }
                        }
                    }
                }
                row_replicate_offset.push_back(current_added_rows);
                continue;
            }

            /// Several disjuncts always set a flag per row (`flag_per_row`).
            KnownRowsHolder<true> known_rows;
            for (size_t k = 0; k < num_disjuncts; ++k)
            {
                const MatchWord word = data.matchWordsOf(k)[i];
                if (!word)
                    continue;
                const RowRefList mapped = RowRefList::fromWord(word);
                const bool is_last_disjunct = k + 1 == num_disjuncts;
                addFoundRowAll(mapped, selected_rows_view, current_added_rows, known_rows, nullptr, is_last_disjunct, new_known_rows);
            }
            row_replicate_offset.push_back(current_added_rows);
        }

        if (!collect_ranges && selected_rows.size() != current_added_rows)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Sizes are mismatched. selected_rows.size:{}, current_added_rows:{}, row_replicate_offset.size:{}",
                selected_rows.size(),
                current_added_rows,
                row_replicate_offset.size());
        data.added_rows += current_added_rows;
    }

    const size_t left_rows = row_replicate_offset.size();
    IColumn::Offset total_added_rows = 0;
    if constexpr (Features::need_replication)
        total_added_rows = batch_position ? added_columns.offsets_to_replicate[batch_position - 1] : 0;

    {
        const size_t total_pairs = row_replicate_offset.empty() ? 0 : row_replicate_offset.back();
        const RefWordSelection pairs = collect_ranges
            ? RefWordSelection{
                  .begin = selected_ranges.data(),
                  .end = selected_ranges.data() + selected_ranges.size(),
                  .rows = total_pairs,
                  .shape = RefWordShape::Ranges}
            : RefWordSelection{
                  .begin = selected_rows.data(),
                  .end = selected_rows.data() + selected_rows.size(),
                  .rows = selected_rows.size(),
                  .shape = RefWordShape::Flat};
        auto filter_col = buildAdditionalFilter(data.batch_first_row, pairs, row_replicate_offset, added_columns);

        const PaddedPODArray<UInt8> & filter_flags = assert_cast<const ColumnUInt8 &>(*filter_col).getData();

        /// The code below reads the stored row of each passing pair from `selected_rows`.
        if (collect_ranges)
            setStoredRowsOfPassingPairs(added_columns, selected_ranges, filter_flags, total_pairs, selected_rows);

        if (added_columns.match_stats) [[unlikely]]
            for (size_t row = 0; row < selected_rows.size(); ++row)
                if (filter_flags[row])
                    added_columns.match_stats->markRightMatched(selected_rows[row]);

        [[maybe_unused]] UInt64 matched_left = 0;
        size_t prev_replicated_row = 0;
        [[maybe_unused]] size_t next_range = 0;
        /// Locals, so that the stores of the loop do not make it reload the arrays of the state.
        const IColumn::Offset * const replicate_offsets = row_replicate_offset.data();
        [[maybe_unused]] const size_t * const key_offsets = data.key_offsets;
        for (size_t i = 0; i < left_rows; ++i)
        {
            const size_t row = batch_position + i;
            bool any_matched = false;
            /// Skip the pairs of a left row at once when none of them passed the filter.
            const bool range_has_match = hasPassingPair(filter_flags, prev_replicated_row, replicate_offsets[i]);
            /// A left row with pairs has the next range of `selected_ranges`.
            [[maybe_unused]] std::atomic<UInt32> * unused_rows_of_key = nullptr;
            if constexpr (counts_unused_right_rows)
                if (collect_ranges && replicate_offsets[i] != prev_replicated_row)
                    unused_rows_of_key = &added_columns.unusedRowsOf(selected_ranges[next_range++]);
            [[maybe_unused]] const auto on_right_row_used = [&]
            {
                if constexpr (counts_unused_right_rows)
                    if (unused_rows_of_key)
                        unused_rows_of_key->fetch_sub(1, std::memory_order_relaxed);
            };
            /// right/full join or multiple disjuncts, we need to mark used flags for each row.
            if (flag_per_row && range_has_match)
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
                                    on_right_row_used();
                                    any_matched = true;
                                    total_added_rows += 1;
                                    added_columns.appendFromBlock(selected_ref);
                                    if constexpr (Features::right && Features::need_flags)
                                    {
                                        forEachGroupMember(
                                            added_columns,
                                            selected_ref,
                                            [&](UInt64 member_ref)
                                            {
                                                used_flags.template setUsed<true>(refWordBlockNo(member_ref), refWordRowNo(member_ref));
                                                if (added_columns.match_stats) [[unlikely]]
                                                    added_columns.match_stats->markRightMatched(member_ref);
                                                total_added_rows += 1;
                                                added_columns.appendFromBlock(member_ref);
                                            });
                                    }
                                }
                            }
                        }
                        else if constexpr (Features::is_anti_join)
                        {
                            any_matched = true;
                            if constexpr (Features::right && Features::need_flags)
                            {
                                if (used_flags.template setUsedOnce<true>(refWordBlockNo(selected_ref), refWordRowNo(selected_ref)))
                                {
                                    on_right_row_used();
                                    forEachGroupMember(
                                        added_columns,
                                        selected_ref,
                                        [&](UInt64 member_ref)
                                        {
                                            used_flags.template setUsed<true>(refWordBlockNo(member_ref), refWordRowNo(member_ref));
                                            if (added_columns.match_stats) [[unlikely]]
                                                added_columns.match_stats->markRightMatched(member_ref);
                                        });
                                }
                            }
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
            else if (range_has_match)
            {
                if constexpr (Features::is_anti_join)
                {
                    /// One passing pair is enough, and `range_has_match` already found it.
                    any_matched = true;
                }
                else
                {
                    for (size_t replicated_row = prev_replicated_row; replicated_row < replicate_offsets[i]; ++replicated_row)
                    {
                        if constexpr (Features::need_replication)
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

/// With several disjuncts, the most rows of a batch of `runProbe`.
constexpr size_t max_disjunct_batch_rows = 8192;

/// Picks the functions of a join for one block, with `fast_path` from `canUseFastPath` and `need_filter` from
/// `AddedColumns::need_filter`. Per block, it always sees the current key type and strictness: both may change after the
/// build filled the tables.
template <JoinKind KIND, JoinStrictness STRICTNESS, typename Maps>
Functions selectFunctions(HashJoin::Type key_type, size_t num_disjuncts, bool has_additional_filter, bool fast_path, bool need_filter)
{
    using Rules = MatchRules<KIND, STRICTNESS, Maps>;
    using Features = typename Rules::Features;

    Functions functions;
    /// A template, so that it is instantiated only where it is called. An ASOF join never calls it, so its file does not
    /// instantiate `selectFindKeys` for `MapsAsof`.
    const auto select_find_keys = [&]<typename SearchMaps = Maps>(FindKeysMode mode)
    { return selectFindKeys<SearchMaps, PrefetchingLookup>(key_type, mode, fast_path); };

    /// A join kind with `JoinFeatures::need_filter` always sets `AddedColumns::need_filter`, so it needs no copy of a function
    /// for `need_filter` = false.
    if (has_additional_filter)
    {
        if constexpr (Features::is_maps_all)
        {
            /// The key search of the first disjunct stops once the pairs it found reach the row limit: a later disjunct
            /// only adds pairs.
            functions.records_key_offsets
                = Features::need_flags && !Features::right && !Features::full && !Features::is_anti_join && num_disjuncts == 1;
            functions.find_keys_first = select_find_keys(
                functions.records_key_offsets ? FindKeysMode::WordsAndKeyOffsetsUpToRowLimit : FindKeysMode::WordsUpToRowLimit);
            functions.find_keys_later = select_find_keys(FindKeysMode::Words);
            /// The filter runs once per batch, so the batches have no cap of their own.
            functions.max_batch_rows = std::numeric_limits<size_t>::max();
            if constexpr (Features::need_filter)
                functions.add_matches = need_filter ? &addMatchesWithAdditionalFilter<Rules, true> : nullptr;
            else
                functions.add_matches
                    = !need_filter ? &addMatchesWithAdditionalFilter<Rules, false> : &addMatchesWithAdditionalFilter<Rules, true>;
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

    /// The pass reads `AddedColumns::need_filter` itself.
    functions.add_matches = !fast_path ? selectFindKeysAndAddMatches<typename Rules::Handling, false>(key_type)
                                       : selectFindKeysAndAddMatches<typename Rules::Handling, true>(key_type);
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
        key_type,
        tables.size(),
        added_columns.additional_filter_expression != nullptr,
        canUseFastPath(left_block_state),
        added_columns.need_filter);
    return runProbe(functions, tables, used_flags, added_columns, left_block_state, selector);
}
}

}
