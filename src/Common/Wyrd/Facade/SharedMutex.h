#pragma once

#include <base/defines.h>

#include <source_location>
#include <string>
#include <utility>

#include <fmt/format.h>

#if defined(WYRD_ENABLED)
#    include <Common/Wyrd/Facade/Atomic.h>
#    include <Common/Wyrd/Strategies/Mode.h>
#    include <base/types.h>
#    include <optional>
#else
#    include <Common/SharedMutex.h>
#endif

namespace DB::Wyrd
{

#if defined(WYRD_ENABLED)

namespace SimulationMode
{

class TSA_CAPABILITY("SharedMutex") SharedMutex
{
public:
    void lock(std::source_location location = std::source_location::current()) TSA_ACQUIRE();
    bool try_lock(std::source_location location = std::source_location::current()) TSA_TRY_ACQUIRE(true);
    void unlock(std::source_location location = std::source_location::current()) TSA_RELEASE();

    void lock_shared(std::source_location location = std::source_location::current()) TSA_ACQUIRE_SHARED();
    bool try_lock_shared(std::source_location location = std::source_location::current()) TSA_TRY_ACQUIRE_SHARED(true);
    void unlock_shared(std::source_location location = std::source_location::current()) TSA_RELEASE_SHARED();

    void setName(std::string name);

private:
    Atomic<UInt32> writer{0};
    Atomic<UInt32> state{0};
};

template <typename... Args>
void setName(SharedMutex & mutex, fmt::format_string<Args...> format, Args &&... args)
{
    mutex.setName(fmt::format(format, std::forward<Args>(args)...));
}

}

namespace AdversaryMode
{

class TSA_CAPABILITY("SharedMutex") SharedMutex
{
public:
    void lock(std::source_location location = std::source_location::current()) TSA_ACQUIRE();
    bool try_lock(std::source_location location = std::source_location::current()) TSA_TRY_ACQUIRE(true);
    void unlock(std::source_location location = std::source_location::current()) TSA_RELEASE();

    void lock_shared(std::source_location location = std::source_location::current()) TSA_ACQUIRE_SHARED();
    bool try_lock_shared(std::source_location location = std::source_location::current()) TSA_TRY_ACQUIRE_SHARED(true);
    void unlock_shared(std::source_location location = std::source_location::current()) TSA_RELEASE_SHARED();

private:
    Atomic<UInt32> writer{0};
    Atomic<UInt32> state{0};
};

template <typename... Args>
void setName(SharedMutex &, fmt::format_string<Args...>, Args &&...)
{
}

}

class TSA_CAPABILITY("SharedMutex") WyrdSharedMutex
{
public:
    WyrdSharedMutex();

    void lock(std::source_location location = std::source_location::current()) TSA_ACQUIRE() TSA_NO_THREAD_SAFETY_ANALYSIS;
    bool try_lock(std::source_location location = std::source_location::current()) TSA_TRY_ACQUIRE(true) TSA_NO_THREAD_SAFETY_ANALYSIS;
    void unlock(std::source_location location = std::source_location::current()) TSA_RELEASE() TSA_NO_THREAD_SAFETY_ANALYSIS;

    void lock_shared(std::source_location location = std::source_location::current()) TSA_ACQUIRE_SHARED() TSA_NO_THREAD_SAFETY_ANALYSIS;
    bool try_lock_shared(std::source_location location = std::source_location::current()) TSA_TRY_ACQUIRE_SHARED(true) TSA_NO_THREAD_SAFETY_ANALYSIS;
    void unlock_shared(std::source_location location = std::source_location::current()) TSA_RELEASE_SHARED() TSA_NO_THREAD_SAFETY_ANALYSIS;

    SimulationMode::SharedMutex & simulation();
    AdversaryMode::SharedMutex & adversary();

private:
    std::optional<SimulationMode::SharedMutex> simulation_impl;
    std::optional<AdversaryMode::SharedMutex> adversary_impl;
};

using SharedMutex = WyrdSharedMutex;

template <typename... Args>
void setName(SharedMutex & mutex, fmt::format_string<Args...> format, Args &&... args)
{
    if (getMode() == Mode::Simulation)
        SimulationMode::setName(mutex.simulation(), format, std::forward<Args>(args)...);
    else
        AdversaryMode::setName(mutex.adversary(), format, std::forward<Args>(args)...);
}

#else

using SharedMutex = ::DB::SharedMutex;

template <typename... Args>
void setName(SharedMutex &, fmt::format_string<Args...>, Args &&...)
{
}

#endif

}
