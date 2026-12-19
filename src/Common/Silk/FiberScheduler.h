#pragma once

#include "config.h"

#if USE_SILK

#include <cstdint>
#include <functional>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include <silk/fibers/fiber.h>

namespace silk
{
class FiberFuture;
}

namespace Silk
{

/// We need larger stacks than the Silk library uses because
/// OpenSSL handshakes run on fiber stacks and need more room than the silk default.
inline constexpr uint32_t DEFAULT_FIBER_STACK_SIZE = 320 * 1024;

void initialize(uint32_t fiber_stack_size, int log_level);
void destroyFiberScheduler();

bool isFiberSchedulerInitialized();

bool isInsideFiber();

/// The id of the current fiber if it is a Silk fiber that was not started by `spawn`, such as a fiber of a library
/// that uses Silk directly. `FiberLocal` is not swapped for such a fiber: it acts as a `thread_local` of the thread
/// that runs the fiber, and the fiber may resume on another thread after a suspension.
std::optional<uint64_t> getCurrentForeignFiberId() noexcept;

class [[nodiscard]] ThreadModeScope
{
public:
    ThreadModeScope() noexcept
    {
        if (isInsideFiber())
            scope.emplace();
    }

private:
    std::optional<silk::FiberScheduler::ThreadModeScope> scope;
};

using RuntimeCounters = std::vector<std::pair<std::string_view, uint64_t>>;

RuntimeCounters getRuntimeCounters();

[[nodiscard]] int spawn(std::function<int()> task, silk::FiberFuture & future);

/// Runs the task to completion: blocks a plain thread, suspends cooperatively when called from a fiber.
[[nodiscard]] int runBlocking(std::function<int()> task);

}

#else

namespace Silk
{

inline bool isInsideFiber()
{
    return false;
}

class [[nodiscard]] ThreadModeScope
{
public:
    /// Not `= default`: the constructor is provided by the user, so that a variable of this type, which nothing reads,
    /// is not reported as unused when Silk is not available.
    ThreadModeScope() noexcept {} /// NOLINT(modernize-use-equals-default, hicpp-use-equals-default)
};

}

#endif
