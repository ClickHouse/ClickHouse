#pragma once

#include <utility>

namespace Silk
{

/// While active, std::mutex and std::condition_variable wait by blocking the OS thread instead of suspending the fiber.
class ExternalThreadingSuspensionBlocker
{
public:
    ExternalThreadingSuspensionBlocker()
        : previous(std::exchange(active, true))
    {
    }

    ~ExternalThreadingSuspensionBlocker() { active = previous; }

    ExternalThreadingSuspensionBlocker(const ExternalThreadingSuspensionBlocker &) = delete;
    ExternalThreadingSuspensionBlocker & operator=(const ExternalThreadingSuspensionBlocker &) = delete;

    static bool isActive() { return active; }

private:
    static inline constinit thread_local bool active = false;

    bool previous;
};

}
