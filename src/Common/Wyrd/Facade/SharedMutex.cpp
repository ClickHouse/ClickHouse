#include <Common/Wyrd/Facade/SharedMutex.h>

#if defined(WYRD_ENABLED)
#    include <Common/Wyrd/Facade/Futex.h>
#    include <Common/Wyrd/Strategies/Simulation/InjectFault.h>
#    include <Common/Wyrd/Strategies/Simulation/Syscall.h>
#    include <Common/Wyrd/Strategies/Adversary/InjectFault.h>
#    include <Common/Wyrd/Strategies/Mode.h>
#    include <fmt/format.h>
#    include <utility>
#endif

namespace DB::Wyrd
{

#if defined(WYRD_ENABLED)

namespace
{

constexpr UInt32 writer_bit = 1u << 31;

}

namespace SimulationMode
{

void SharedMutex::lock(std::source_location location)
{
    while (writer.exchange(1, std::memory_order::seq_cst, location) == 1)
    {
        UInt32 still_locked = 1;
        futexWaitFetch(writer, still_locked, location);
    }

    UInt32 current = state.fetch_add(writer_bit, std::memory_order::seq_cst, location) + writer_bit;
    while (current != writer_bit)
        futexWaitFetch(state, current, location);

    trace(fmt::format("{}: shared_mutex::lock -> acquired", state.getName()));
}

bool SharedMutex::try_lock(std::source_location location)
{
    if (spuriousFailure(location))
    {
        trace(fmt::format("{}: shared_mutex::try_lock -> false, spurious", state.getName()));
        return false;
    }

    UInt32 unlocked = 0;
    if (!writer.compare_exchange_strong(unlocked, 1, std::memory_order::seq_cst, std::memory_order::seq_cst, location))
    {
        trace(fmt::format("{}: shared_mutex::try_lock -> false", state.getName()));
        return false;
    }

    UInt32 no_readers = 0;
    const bool acquired = state.compare_exchange_strong(no_readers, writer_bit, std::memory_order::seq_cst, std::memory_order::seq_cst, location);
    if (!acquired)
    {
        writer.store(0, std::memory_order::seq_cst, location);
        futexWakeOne(writer, location);
    }

    trace(fmt::format("{}: shared_mutex::try_lock -> {}", state.getName(), acquired));
    return acquired;
}

void SharedMutex::unlock(std::source_location location)
{
    state.fetch_sub(writer_bit, std::memory_order::seq_cst, location);
    futexWakeAll(state, location);
    writer.store(0, std::memory_order::seq_cst, location);
    futexWakeOne(writer, location);
}

void SharedMutex::lock_shared(std::source_location location)
{
    UInt32 current = state.load(std::memory_order::seq_cst, location);
    while (true)
    {
        if ((current & writer_bit) != 0)
            futexWaitFetch(state, current, location);
        else if (state.compare_exchange_weak(current, current + 1, std::memory_order::seq_cst, std::memory_order::seq_cst, location))
            break;
    }

    trace(fmt::format("{}: shared_mutex::lock_shared -> acquired", state.getName()));
}

bool SharedMutex::try_lock_shared(std::source_location location)
{
    if (spuriousFailure(location))
    {
        trace(fmt::format("{}: shared_mutex::try_lock_shared -> false, spurious", state.getName()));
        return false;
    }

    bool acquired = false;
    UInt32 current = state.load(std::memory_order::seq_cst, location);
    while (!acquired && (current & writer_bit) == 0)
        acquired = state.compare_exchange_strong(current, current + 1, std::memory_order::seq_cst, std::memory_order::seq_cst, location);

    trace(fmt::format("{}: shared_mutex::try_lock_shared -> {}", state.getName(), acquired));
    return acquired;
}

void SharedMutex::unlock_shared(std::source_location location)
{
    const UInt32 previous = state.fetch_sub(1, std::memory_order::seq_cst, location);
    if (previous == writer_bit + 1)
        futexWakeAll(state, location);
}

void SharedMutex::setName(std::string name)
{
    writer.setName(name + ".writer");
    state.setName(std::move(name));
}

}

namespace AdversaryMode
{

void SharedMutex::lock(std::source_location location)
{
    while (writer.exchange(1, std::memory_order::seq_cst, location) == 1)
    {
        UInt32 still_locked = 1;
        futexWaitFetch(writer, still_locked, location);
    }

    UInt32 current = state.fetch_add(writer_bit, std::memory_order::seq_cst, location) + writer_bit;
    while (current != writer_bit)
        futexWaitFetch(state, current, location);
}

bool SharedMutex::try_lock(std::source_location location)
{
    if (spuriousFailure(location))
        return false;

    UInt32 unlocked = 0;
    if (!writer.compare_exchange_strong(unlocked, 1, std::memory_order::seq_cst, std::memory_order::seq_cst, location))
        return false;

    UInt32 no_readers = 0;
    const bool acquired = state.compare_exchange_strong(no_readers, writer_bit, std::memory_order::seq_cst, std::memory_order::seq_cst, location);
    if (!acquired)
    {
        writer.store(0, std::memory_order::seq_cst, location);
        futexWakeOne(writer, location);
    }

    return acquired;
}

void SharedMutex::unlock(std::source_location location)
{
    state.fetch_sub(writer_bit, std::memory_order::seq_cst, location);
    futexWakeAll(state, location);
    writer.store(0, std::memory_order::seq_cst, location);
    futexWakeOne(writer, location);
}

void SharedMutex::lock_shared(std::source_location location)
{
    UInt32 current = state.load(std::memory_order::seq_cst, location);
    while (true)
    {
        if ((current & writer_bit) != 0)
            futexWaitFetch(state, current, location);
        else if (state.compare_exchange_weak(current, current + 1, std::memory_order::seq_cst, std::memory_order::seq_cst, location))
            break;
    }
}

bool SharedMutex::try_lock_shared(std::source_location location)
{
    if (spuriousFailure(location))
        return false;

    bool acquired = false;
    UInt32 current = state.load(std::memory_order::seq_cst, location);
    while (!acquired && (current & writer_bit) == 0)
        acquired = state.compare_exchange_strong(current, current + 1, std::memory_order::seq_cst, std::memory_order::seq_cst, location);

    return acquired;
}

void SharedMutex::unlock_shared(std::source_location location)
{
    const UInt32 previous = state.fetch_sub(1, std::memory_order::seq_cst, location);
    if (previous == writer_bit + 1)
        futexWakeAll(state, location);
}

}

WyrdSharedMutex::WyrdSharedMutex()
{
    if (getMode() == Mode::Simulation)
        simulation_impl.emplace();
    else
        adversary_impl.emplace();
}

void WyrdSharedMutex::lock(std::source_location location)
{
    if (getMode() == Mode::Simulation)
        simulation_impl->lock(location);
    else
        adversary_impl->lock(location);
}

bool WyrdSharedMutex::try_lock(std::source_location location)
{
    if (getMode() == Mode::Simulation)
        return simulation_impl->try_lock(location);
    else
        return adversary_impl->try_lock(location);
}

void WyrdSharedMutex::unlock(std::source_location location)
{
    if (getMode() == Mode::Simulation)
        simulation_impl->unlock(location);
    else
        adversary_impl->unlock(location);
}

void WyrdSharedMutex::lock_shared(std::source_location location)
{
    if (getMode() == Mode::Simulation)
        simulation_impl->lock_shared(location);
    else
        adversary_impl->lock_shared(location);
}

bool WyrdSharedMutex::try_lock_shared(std::source_location location)
{
    if (getMode() == Mode::Simulation)
        return simulation_impl->try_lock_shared(location);
    else
        return adversary_impl->try_lock_shared(location);
}

void WyrdSharedMutex::unlock_shared(std::source_location location)
{
    if (getMode() == Mode::Simulation)
        simulation_impl->unlock_shared(location);
    else
        adversary_impl->unlock_shared(location);
}

SimulationMode::SharedMutex & WyrdSharedMutex::simulation()
{
    return *simulation_impl;
}

AdversaryMode::SharedMutex & WyrdSharedMutex::adversary()
{
    return *adversary_impl;
}

#endif

}
