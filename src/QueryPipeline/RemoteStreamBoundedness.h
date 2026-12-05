#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <atomic>
#include <memory>

namespace DB
{

/// Whether the stream of a query that another server runs may never end. Any block can report that it
/// may not end; only the first block of rows reports that it ends, and the end of the source reports it in any case.
class RemoteStreamBoundedness
{
public:
    /// Only the first report counts.
    void report(bool unbounded)
    {
        State expected = State::Unknown;
        state.compare_exchange_strong(expected, unbounded ? State::Unbounded : State::Bounded, std::memory_order_acq_rel);
    }

    /// The source has ended, so it ends whatever it reported before.
    void reportEnd() { state.store(State::Bounded, std::memory_order_release); }

    bool isBounded() const { return state.load(std::memory_order_acquire) == State::Bounded; }

private:
    enum class State : UInt8
    {
        Unknown,
        Bounded,
        Unbounded,
    };

    std::atomic<State> state{State::Unknown};
};

using RemoteStreamBoundednessPtr = std::shared_ptr<RemoteStreamBoundedness>;
using RemoteStreamsBoundedness = VectorWithMemoryTracking<std::shared_ptr<const RemoteStreamBoundedness>>;

}
