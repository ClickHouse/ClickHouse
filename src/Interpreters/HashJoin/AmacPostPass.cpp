#include <Interpreters/HashJoin/JoinRightColumns.h>

namespace DB::JoinProbe
{
namespace
{

template <bool need_replication, bool add_missing, bool keeps_rows_without_match = false>
size_t finishAmacMatches(JoinRightColumnsData & data)
{
    auto & added = data.added_columns;
    auto & output = added.lazy_output;
    auto & refs = output.row_refs;
    const size_t rows = data.batch_rows;
    const bool need_filter = added.need_filter;
    const bool record_refs = added.record_row_refs;
    added.offsets_to_replicate.resize(rows);
    if constexpr (need_replication)
    {
        if (need_filter)
            added.filter.resize(rows);
    }
    else
        output.probe_output = ProbeOutput::FilteredOffsets;

    size_t kept = 0;
    size_t total = 0;
    size_t defaults = 0;
    for (size_t i = 0; i < rows; ++i)
    {
        const MatchWord word = refs[i];
        if constexpr (need_replication)
        {
            if (need_filter)
                added.filter[i] = word != 0;
            total += word ? refWordRows(word) : add_missing;
            if constexpr (add_missing)
                defaults += !word;
        }
        else
            total += word != 0;
        added.offsets_to_replicate[i] = total;

        if constexpr (!add_missing)
        {
            if (record_refs)
                refs[kept] = keeps_rows_without_match ? 0 : word;
            kept += word != 0;
        }
    }
    if (record_refs)
    {
        if constexpr (!add_missing)
            refs.resize_assume_reserved(kept);
        output.row_count = total;
        output.hash_table_matches = keeps_rows_without_match ? 0 : total - defaults;
#ifndef NDEBUG
        for (MatchWord word : refs)
            if (word)
                added.checkColumnsOfRef(word);
#endif
    }
    else
        refs.clear();
    output.output_by_row_list = need_replication;
    return rows;
}

}

size_t compactOrderedAmacRows(JoinRightColumnsData & data)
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
        const bool hit = word != 0;
        added.matched_rows[kept] = i;
        if (record_refs)
            refs[kept] = word;
        kept += hit;
    }

    added.matched_rows.resize_assume_reserved(kept);
    refs.resize_assume_reserved(record_refs ? kept : 0);
    if (record_refs)
    {
        output.row_count = kept;
        output.hash_table_matches = kept;
#ifndef NDEBUG
        for (MatchWord word : refs)
            added.checkColumnsOfRef(word);
#endif
    }
    return rows;
}

AddMatchesFn selectAmacPostPass(bool need_replication, bool add_missing, bool keeps_rows_without_match)
{
    if (need_replication)
        return add_missing ? &finishAmacMatches<true, true> : &finishAmacMatches<true, false>;
    return keeps_rows_without_match ? &finishAmacMatches<false, false, true> : &finishAmacMatches<false, false>;
}
}
