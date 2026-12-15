#include <Processors/Executors/Runtime/V2/Engine/Metrics.h>

namespace DB
{

namespace Runtime::V2
{

void addCounters(Metrics & total, const Metrics & worker)
{
    total.async_picks += worker.async_picks;
    total.local_picks += worker.local_picks;
    total.global_picks += worker.global_picks;
    total.lifo_picks += worker.lifo_picks;
    total.fifo_picks += worker.fifo_picks;
    total.steal_picks += worker.steal_picks;
    total.stolen_records += worker.stolen_records;
    total.steal_misses += worker.steal_misses;
    total.offloads += worker.offloads;
    total.parks += worker.parks;
    total.wakes += worker.wakes;
    total.wake_skips += worker.wake_skips;
    total.spawns += worker.spawns;
    total.no_op_wakes += worker.no_op_wakes;
    total.polls += worker.polls;
    total.fired += worker.fired;
}

}

}
