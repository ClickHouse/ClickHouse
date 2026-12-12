#pragma once

#include <Processors/Executors/Runtime/V2/Pipeline/ExecutingProcessor.h>
#include <Common/CacheLine.h>
#include <Common/Wyrd/Facade/Atomic.h>
#include <Common/Wyrd/Facade/Enabled.h>
#include <base/types.h>

#include <array>
#include <span>
#include <string>

namespace DB
{

namespace Runtime::V2
{

/// Bounded Chase-Lev ring: the owner pushes and pops at head, thieves steal batches of the oldest entries.
/// https://dl.acm.org/doi/epdf/10.1145/1073970.1073974
class LocalQueue
{
    struct Slot
    {
        Wyrd::Atomic<ExecutingProcessor *> value;
    };

public:
    static constexpr UInt32 capacity = Wyrd::enabled() ? 8 : 256;

    explicit LocalQueue(std::string name);

    UInt32 pushMany(std::span<ExecutingProcessor * const> many);

    ExecutingProcessor * pop();
    UInt32 steal(std::span<ExecutingProcessor *> out, UInt32 min_available);

    [[nodiscard]] UInt32 size() const;
    [[nodiscard]] UInt32 freeSlots() const;

private:
    std::array<Slot, capacity> buffer;

    /// Model:
    ///         - - A B C D E F - - - -
    ///             ^     ^   ^
    ///            [bounds]  head

    /// Next free buffer slot.
    alignas(2 * CH_CACHE_LINE_SIZE) Wyrd::Atomic<UInt32> head = 0;

    /// Two UInt32 halves (tail, taken) in one word.
    alignas(2 * CH_CACHE_LINE_SIZE) Wyrd::Atomic<UInt64> bounds = 0;
};

}

}
