#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveTailsGate.h>

#include <base/defines.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowArguments.h>

namespace DB
{

bool AdaptiveRecordRepeats::argumentsRepeat(size_t previous, size_t record) const
{
    if (!row_arguments)
        return true;
    row_arguments->prepareAll();
    return row_arguments->equal(source_rows[previous], source_rows[record]);
}

void AdaptiveTailsGate::watchClosedBatch(const UInt64 * hashes, size_t records, const AdaptiveRecordRepeats & record_repeats)
{
    chassert(!open);

    /// One record in `partitionsPerBucket` goes to a watched partition, and the first record of each watched
    /// partition has none to compare with, so this many records give about `watch_window` comparisons.
    const size_t window_records = (watch_window + watched_hashes.size()) * layout.partitionsPerBucket();
    const size_t begin = records - std::min(records, window_records);
    /// The records before `begin` go unseen, so the comparisons start anew. A batch that is watched from its
    /// first record continues them when its records compare with those of the batch before it: that record
    /// follows the last record of that batch.
    if (begin != 0 || !record_repeats.comparesAcrossBatches())
        watched_seen.reset();

    size_t watched = 0;
    size_t repeats = 0;
    for (size_t i = begin; i < records; ++i)
    {
        const UInt64 hash = hashes[i];
        const size_t partition = layout.partitionOf(hash);
        if (layout.subOf(partition) != 0)
            continue;
        const size_t bucket = layout.bucketOf(partition);
        if (watched_seen[bucket])
        {
            ++watched;
            repeats += watched_hashes[bucket] == hash && record_repeats.argumentsRepeat(watched_records[bucket], i);
        }
        watched_seen.set(bucket);
        watched_hashes[bucket] = hash;
        watched_records[bucket] = static_cast<UInt32>(i);
    }

    lookups += watched;
    hits += repeats;
    if (lookups >= watch_window)
        endWindow();
}

}
