#pragma once

#include <utility>

namespace Silk
{

/// While active, std::mutex and std::condition_variable wait by blocking the OS thread instead of suspending the fiber.
class SuspensionBlocker
{
public:
    SuspensionBlocker()
        : previous(std::exchange(active, true))
    {
    }

    ~SuspensionBlocker() { active = previous; }

    SuspensionBlocker(const SuspensionBlocker &) = delete;
    SuspensionBlocker & operator=(const SuspensionBlocker &) = delete;

    static bool isActive() { return active; }

private:
    static inline constinit thread_local bool active = false;

    bool previous;
};

}
