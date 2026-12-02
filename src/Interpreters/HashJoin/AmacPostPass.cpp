#include <Interpreters/HashJoin/JoinRightColumns.h>

namespace DB::JoinProbe
{
namespace
{

template <bool add_missing>
size_t replicateAmacMatches(JoinRightColumnsData & data)
{
    auto & added = data.added_columns;
    auto & output = added.lazy_output;
    auto & refs = output.row_refs;
    const size_t rows = data.batch_rows;
    const bool need_filter = added.need_filter;
    const bool record_refs = added.record_row_refs;
    added.offsets_to_replicate.resize(rows);
    if (need_filter)
        added.filter.resize(rows);

    size_t kept = 0;
    size_t total = 0;
    size_t defaults = 0;
    for (size_t i = 0; i < rows; ++i)
    {
        const MatchWord word = refs[i];
        if (need_filter)
            added.filter[i] = word != 0;
        total += word ? refWordRows(word) : add_missing;
        if constexpr (add_missing)
            defaults += !word;
        added.offsets_to_replicate[i] = total;

        if constexpr (!add_missing)
        {
            if (record_refs)
                refs[kept] = word;
            kept += word != 0;
        }
    }
    if (record_refs)
    {
        if constexpr (!add_missing)
            refs.resize_assume_reserved(kept);
        output.row_count = total;
        output.hash_table_matches = total - defaults;
#ifndef NDEBUG
        for (MatchWord word : refs)
            if (word)
                added.checkColumnsOfRef(word);
#endif
    }
    else
        refs.clear();
    output.output_by_row_list = true;
    return rows;
}

/// Writes the left rows with a nonzero match word to `matched_rows`, in row order, so that `ScatteredBlock::filter`
/// keeps the left block as is when every row is kept. A kept `LEFT ANTI` row has a token for a word and no right row.
template <bool keeps_rows_without_match>
size_t compactAmacMatches(JoinRightColumnsData & data)
{
    auto & added = data.added_columns;
    auto & output = added.lazy_output;
    auto & refs = output.row_refs;
    const size_t rows = data.batch_rows;
    chassert(added.need_filter);
    added.matched_rows.resize(rows);

    size_t kept = 0;
    const bool record_refs = added.record_row_refs;
    for (size_t i = 0; i < rows; ++i)
    {
        const MatchWord word = refs[i];
        added.matched_rows[kept] = i;
        if (record_refs)
            refs[kept] = keeps_rows_without_match ? 0 : word;
        kept += word != 0;
    }

    added.matched_rows.resize_assume_reserved(kept);
    refs.resize_assume_reserved(record_refs ? kept : 0);
    if (record_refs)
    {
        output.row_count = kept;
        output.hash_table_matches = keeps_rows_without_match ? 0 : kept;
#ifndef NDEBUG
        if constexpr (!keeps_rows_without_match)
            for (MatchWord word : refs)
                added.checkColumnsOfRef(word);
#endif
    }
    return rows;
}

}

AddMatchesFn selectAmacPostPass(bool need_replication, bool add_missing, bool keeps_rows_without_match)
{
    if (need_replication)
        return add_missing ? &replicateAmacMatches<true> : &replicateAmacMatches<false>;
    return keeps_rows_without_match ? &compactAmacMatches<true> : &compactAmacMatches<false>;
}
}
