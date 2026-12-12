#include <Processors/Transforms/RecentKeysFilterGate.h>

#include <Common/ProfileEvents.h>

#include <algorithm>

namespace ProfileEvents
{
    extern const Event RecentKeysFilterPaused;
}

namespace DB
{

bool RecentKeysFilterGate::startBlock(size_t num_rows)
{
    if (!active)
    {
        if (credit < CREDIT_FLOOR && rows_while_paused < RETRY_ROWS)
        {
            rows_while_paused += num_rows;
            return false;
        }
        active = true;
        lookups_to_fill = fill_lookups;
        window_lookups = 0;
        window_drops = 0;
        credit = std::max(credit, CREDIT_FLOOR);
    }
    return true;
}

bool RecentKeysFilterGate::addLookups(Lookups chunk)
{
    if (lookups_to_fill)
    {
        lookups_to_fill -= std::min(lookups_to_fill, chunk.lookups);
        return true;
    }

    window_lookups += chunk.lookups;
    window_drops += chunk.drops;
    if (window_lookups < WINDOW)
        return true;

    endWindow();
    if (credit >= CREDIT_FLOOR)
        return true;
    active = false;
    rows_while_paused = 0;
    ProfileEvents::increment(ProfileEvents::RecentKeysFilterPaused);
    return false;
}

void RecentKeysFilterGate::addWatched(Lookups watched)
{
    window_lookups += watched.lookups;
    window_drops += watched.drops;
    if (window_lookups >= WATCH_WINDOW)
        endWindow();
}

void RecentKeysFilterGate::endWindow()
{
    credit = credit - credit / 4 + window_drops * WINDOW / window_lookups;
    window_lookups = 0;
    window_drops = 0;
}

}
