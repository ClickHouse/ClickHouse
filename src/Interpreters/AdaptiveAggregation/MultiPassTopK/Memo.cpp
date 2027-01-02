#include <Interpreters/AdaptiveAggregation/MultiPassTopK/Memo.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/SipHash.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool adaptive_aggregator_top_k_cache_candidates;
}

namespace MultiPassTopKImpl
{

namespace
{

/// The key of the memo of a query: the key of the hash table statistics of its aggregation, which hashes
/// the input of the aggregation and its keys, mixed with the top the query takes and its rank. Zero when the
/// statistics are disabled.
UInt64 cacheKeyOf(const MultiPassTopKTemplate & templ)
{
    const UInt64 statistics_key = templ.settings.stats_collecting_params.key;
    if (!statistics_key)
        return 0;
    SipHash hash;
    hash.update(statistics_key);
    hash.update(templ.top);
    hash.update(templ.rank_index);
    return hash.get64();
}

}

TopKRunMemo::TopKRunMemo(const MultiPassTopKTemplate & templ)
    : aggregation_stats(templ.settings.stats_collecting_params)
    , candidate_stats(StatsCollectingParams(aggregation_stats).setKey(cacheKeyOf(templ)))
    , caches_candidates(candidate_stats.isCollectionAndUseEnabled()
          && templ.input->context->getSettingsRef()[Setting::adaptive_aggregator_top_k_cache_candidates])
{
    if (!candidate_stats.isCollectionAndUseEnabled())
        return;
    auto stats = getHashTablesStatistics<AggregationEntry>().getSizeHint(aggregation_stats);
    if (!stats || !stats->top_k || stats->top_k->key != candidate_stats.key)
        return;

    const auto & memo = *stats->top_k;
    switch (memo.mode)
    {
        case TopKMemo::Mode::Original:
            if (stats->top_k->runs_without_pilot.fetch_sub(1, std::memory_order_relaxed) <= 0)
                return;
            break;
        case TopKMemo::Mode::Candidates:
        {
            if (!caches_candidates)
                return;
            auto entry = getHashTablesStatistics<TopKCandidateEntry>().getSizeHint(candidate_stats);
            if (!entry)
                return;

            /// A hash collision must not seed the aggregation with keys of a different type.
            Block keys;
            for (const auto & name : templ.keys)
                keys.insert(templ.input_header->getByName(name).cloneEmpty());
            if (!isCompatibleHeader(keys, *entry->keys))
                return;
            candidates = std::move(*entry);
            break;
        }
        case TopKMemo::Mode::Bounding:
            if (!templ.input->bounding_key)
                return;
            break;
    }
    start = memo.mode;
}

void TopKRunMemo::keep(TopKMemo::Mode mode) const
{
    if (!candidate_stats.isCollectionAndUseEnabled())
        return;
    auto & stats = getHashTablesStatistics<AggregationEntry>();
    auto entry = stats.getSizeHint(aggregation_stats).value_or(AggregationEntry{});
    entry.top_k = makeServerOwned<TopKMemo>(candidate_stats.key, mode);
    stats.update(entry, aggregation_stats);
}

void TopKRunMemo::keepCandidates(const Block & keys, bool learned) const
{
    auto & stats = getHashTablesStatistics<TopKCandidateEntry>();
    auto entry = TopKCandidateEntry::tryCreate(keys, learned, stats.maxEntryWeight(candidate_stats));
    if (!entry)
    {
        keepOriginal();
        return;
    }

    stats.update(*entry, candidate_stats);
    keep(TopKMemo::Mode::Candidates);
}

}

}
