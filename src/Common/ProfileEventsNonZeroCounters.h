#pragma once

#include <Common/ProfileEvents.h>

#include <utility>
#include <vector>

namespace ProfileEvents
{

/// Only the nonzero counters of a snapshot, ordered by event. For what outlives the query, such as the rows in the
/// queues of system logs: most counters are zero, and a `Snapshot` keeps all of them.
class NonZeroCounters
{
public:
    explicit NonZeroCounters(const Counters::Snapshot & snapshot);

    [[nodiscard]] auto begin() const { return counters.begin(); }
    [[nodiscard]] auto end() const { return counters.end(); }
    [[nodiscard]] size_t size() const { return counters.size(); }

private:
    std::vector<std::pair<Event, Count>> counters;
};

}
