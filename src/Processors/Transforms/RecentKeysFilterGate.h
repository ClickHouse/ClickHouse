#pragma once

#include <base/types.h>

namespace DB
{

/// Decides whether the filter looks the rows of a block up (see `RecentKeysFilter`), as `AdaptiveTailsGate`
/// decides for the partition tails of the adaptive aggregator. A lookup costs every row and pays only for the
/// rows it drops, which save their copy and their processing by the consumer. So the filter stays active
/// while it drops enough rows, and pauses when it stops.
///
/// One credit follows the drops of the recent windows of lookups: every window takes a quarter of the credit
/// away and adds its drops per `WINDOW` lookups. An active filter looks a block up in chunks of `CHUNK_ROWS`
/// rows, after each of which the gate takes the chunk's lookups, so the filter can pause inside a block. The
/// filter is active while the credit is at least what windows with one drop in `MIN_DROP_RATE_INVERSE`
/// lookups keep it at. So a filter that dropped a row in every third lookup stays active through three
/// windows without a drop and pauses at the fourth.
///
/// While the filter is paused, it watches a sample of its sets in the last rows of every block (see
/// `RecentKeysFilter::watch`), about one window of `WATCH_WINDOW` lookups per block, which feed the same credit.
/// The filter resumes at the first block after the watch has taken the credit back. So a paused filter comes back
/// when the data turns repetitive: after one watched window in which half the lookups would drop, or after about
/// four in which every fifth would. The watched sets hold a part of the keys, so they can miss drops that sit in a
/// few keys: a paused filter also resumes for a try after `RETRY_ROWS` rows, whatever the watch found.
///
/// An entry drops the rows of its key only after it holds enough of them, so the first lookups after the
/// filter starts only fill the entries. The gate does not judge them.
class RecentKeysFilterGate
{
public:
    /// The rows of a chunk, after which the filter reports its lookups.
    static constexpr size_t CHUNK_ROWS = 1024;
    /// The watched lookups that a window of the paused filter has at least.
    static constexpr size_t WATCH_WINDOW = 256;

    /// What lookups of the filter did.
    struct Lookups
    {
        size_t lookups = 0;
        /// The lookups that dropped their row, or that would have dropped it in a watch.
        size_t drops = 0;
    };

    /// The filter is active, and the first `fill_lookups_` lookups after every start are not judged.
    explicit RecentKeysFilterGate(size_t fill_lookups_) : fill_lookups(fill_lookups_), lookups_to_fill(fill_lookups_) { }

    /// Starts a block of `num_rows` rows, and returns whether the filter looks it up. A paused filter resumes
    /// when the watch has taken the credit back, or for a try.
    bool startBlock(size_t num_rows);

    /// Takes the lookups of a chunk through the active filter, and returns whether the filter stays active.
    /// It pauses when a window ends with the credit below the floor.
    bool addLookups(Lookups chunk);

    /// Takes the lookups of a watch through the paused filter.
    void addWatched(Lookups watched);

private:
    /// The lookups that a window of the active filter has at least.
    static constexpr size_t WINDOW = 1024;
    /// The drop rate that keeps the filter active: one lookup in this many.
    static constexpr size_t MIN_DROP_RATE_INVERSE = 8;
    /// The credit of windows with exactly the drop rate that keeps the filter active: each takes a quarter
    /// away and adds `WINDOW / MIN_DROP_RATE_INVERSE` drops. A new filter starts active with it.
    static constexpr size_t CREDIT_FLOOR = 4 * WINDOW / MIN_DROP_RATE_INVERSE;
    /// The rows after which a paused filter resumes for a try, as `retry_misses` of the tails gate.
    static constexpr size_t RETRY_ROWS = 1 << 20;

    /// Ends a window. It may have more lookups than its least, so its drops count in proportion.
    void endWindow();

    const size_t fill_lookups;
    bool active = true;
    /// The lookups that still fill the entries after the filter started.
    size_t lookups_to_fill;
    /// The lookups of the current window so far, and the drops among them.
    size_t window_lookups = 0;
    size_t window_drops = 0;
    size_t credit = CREDIT_FLOOR;
    /// The rows that went past the filter since it paused.
    size_t rows_while_paused = 0;
};

}
