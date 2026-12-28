#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/FailPointList.h>

#include <boost/core/noncopyable.hpp>
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <optional>


namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int SUPPORT_IS_DISABLED;
};

#if USE_LIBFIU
static struct InitFiu
{
    InitFiu()
    {
        fiu_init(0);
    }
} init_fiu;


std::unordered_map<String, std::shared_ptr<FailPointChannel>> FailPointInjection::fail_point_wait_channels;
std::mutex FailPointInjection::mu;

struct FailPointChannel
{
    /// Condition variable for target threads to wait when paused at failpoint
    std::condition_variable pause_cv;

    /// Condition variable for target threads to wait for resume notification
    std::condition_variable resume_cv;

    /// Resume epoch: incremented on each notify or disable to wake up waiting threads.
    /// Threads record the epoch when they start waiting, and only wake up
    /// if the current epoch is greater than their recorded epoch.
    size_t resume_epoch = 0;

    /// Pause epoch: incremented each time a thread pauses at this failpoint.
    /// Used by waitForPause to distinguish new pauses from stale ones:
    /// after a notify, waitForPause waits for pause_epoch > resume_epoch,
    /// ensuring the pause happened after the most recent resume.
    size_t pause_epoch = 0;

    /// Set to true by disableFailPoint so that waitForPause can return
    /// even when no thread has paused (pause_epoch <= resume_epoch).
    bool disabled = false;

    /// Number of threads currently blocked in notifyPauseAndWaitForResume on this channel.
    /// Unlike the epoch comparison, this is an exact live count of paused threads.
    size_t paused_count = 0;
};

void FailPointInjection::pauseFailPoint(const String & fail_point_name)
{
    fiu_do_on(fail_point_name.c_str(), FailPointInjection::notifyPauseAndWaitForResume(fail_point_name););
}

bool FailPointInjection::hasAnyFailPointBeenRegistered()
{
    return atomic_load_explicit(&has_any_failpoint_been_registered, memory_order_relaxed) != 0;
}

void FailPointInjection::enableFailPoint(const String & fail_point_name)
{
    for (const auto & entry : FailPointList::entries())
    {
        if (fail_point_name != entry.name)
            continue;
        const bool once = entry.type == FailPointType::Once || entry.type == FailPointType::PauseableOnce;
        const bool pause = entry.type == FailPointType::PauseableOnce || entry.type == FailPointType::Pauseable;
        /* FIU_ONETIME -- Only fail once; the point of failure will be automatically disabled afterwards.*/
        fiu_enable(entry.name, 1, nullptr, once ? FIU_ONETIME : 0);
        if (pause)
        {
            std::lock_guard lock(mu);
            fail_point_wait_channels.try_emplace(entry.name, std::make_shared<FailPointChannel>());
        }
        return;
    }

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot find fail point {}", fail_point_name);
}

static bool isRegisteredFailPoint(const String & fail_point_name)
{
    return std::ranges::any_of(FailPointList::entries(), [&](const auto & entry) { return fail_point_name == entry.name; });
}

void FailPointInjection::disableFailPoint(const String & fail_point_name)
{
    /// Registration is deliberately the only check: disabling a registered fail point that is
    /// not currently enabled must stay a silent no-op, because callers do idempotent cleanup.
    if (!isRegisteredFailPoint(fail_point_name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot find fail point {}", fail_point_name);

    std::lock_guard lock(mu);
    if (auto iter = fail_point_wait_channels.find(fail_point_name); iter != fail_point_wait_channels.end())
    {
        /// Increment resume_epoch to wake up all waiting threads.
        ++iter->second->resume_epoch;
        iter->second->disabled = true;
        iter->second->resume_cv.notify_all();
        iter->second->pause_cv.notify_all();
        fail_point_wait_channels.erase(iter);
    }
    fiu_disable(fail_point_name.c_str());
}

void FailPointInjection::disableAllFailPoints()
{
    std::lock_guard lock(mu);

    /// Wake whoever is blocked on a pauseable failpoint first, the same way
    /// `disableFailPoint` does: after this call nothing may still be parked.
    for (auto & [_, channel] : fail_point_wait_channels)
    {
        ++channel->resume_epoch;
        channel->disabled = true;
        channel->resume_cv.notify_all();
        channel->pause_cv.notify_all();
    }
    fail_point_wait_channels.clear();

    /// `fiu_disable` on a failpoint that is not enabled is a no-op, so walk the whole
    /// registry rather than asking `fiu_status` which of them to skip.
    for (const auto & entry : FailPointList::entries())
        fiu_disable(entry.name);
}

void FailPointInjection::notifyFailPoint(const String & fail_point_name)
{
    /// Reported separately from the missing channel below, so a typo is not described as a
    /// registered fail point that nothing is waiting on.
    if (!isRegisteredFailPoint(fail_point_name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot find fail point {}", fail_point_name);

    std::lock_guard lock(mu);
    if (auto iter = fail_point_wait_channels.find(fail_point_name); iter != fail_point_wait_channels.end())
    {
        /// Increment resume_epoch to mark a new notification cycle
        ++iter->second->resume_epoch;
        iter->second->resume_cv.notify_all();
    }
    else
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot find channel for fail point {}", fail_point_name);
    }
}

void FailPointInjection::notifyPauseAndWaitForResume(const String & fail_point_name)
{
    std::unique_lock lock(mu);
    auto iter = fail_point_wait_channels.find(fail_point_name);
    if (iter == fail_point_wait_channels.end())
        return;

    auto channel = iter->second;
    size_t my_resume_epoch = channel->resume_epoch;

    /// Signal that a thread has reached and paused at this failpoint
    ++channel->pause_epoch;
    ++channel->paused_count;
    channel->pause_cv.notify_all();

    /// Wait for resume_epoch to be incremented by notify or disable
    channel->resume_cv.wait(lock, [&] {
        return channel->resume_epoch > my_resume_epoch;
    });
    --channel->paused_count;
}

bool FailPointInjection::waitForPause(const String & fail_point_name, std::optional<UInt64> timeout_ms)
{
    /// A mistyped name would otherwise return at once and silently drop the synchronisation the
    /// caller asked for, turning a deterministic test into a race. A registered fail point with no
    /// channel still returns, because it is simply not paused.
    if (!isRegisteredFailPoint(fail_point_name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot find fail point {}", fail_point_name);

    std::unique_lock lock(mu);
    auto iter = fail_point_wait_channels.find(fail_point_name);
    if (iter == fail_point_wait_channels.end())
        return false;

    auto channel = iter->second;

    /// The wait predicate must also wake on a disable, otherwise disabling a fail point that no
    /// thread ever pauses on would leave the waiter blocking forever (e.g. `SYSTEM WAIT FAILPOINT`).
    /// But the *returned* success value must report only a real pause: a disable bumps `resume_epoch`
    /// and sets `disabled` without touching `pause_epoch`, so `pause_epoch > resume_epoch` alone tells
    /// the caller a thread actually re-paused since the most recent resume. Reporting a wake caused
    /// solely by a disable as success would make "someone disabled the failpoint" indistinguishable
    /// from "the target really paused there", recreating the false positive this boolean API exists
    /// to remove.
    bool paused = false;
    auto paused_or_disabled = [&] {
        if (channel->pause_epoch > channel->resume_epoch)
        {
            paused = true;
            return true;
        }
        return channel->disabled;
    };

    /// Wait until a thread has paused at this failpoint after the most recent resume, or the failpoint
    /// is disabled. `timeout_ms` bounds the wait so a caller cannot hang forever if the target never
    /// reaches the failpoint.
    /// Returns whether the pause was actually reached (as opposed to a timeout or a premature disable).
    if (timeout_ms)
        channel->pause_cv.wait_until(
            lock,
            std::chrono::steady_clock::now() + std::chrono::milliseconds(*timeout_ms),
            paused_or_disabled);
    else
        channel->pause_cv.wait(lock, paused_or_disabled);

    return paused;
}

void FailPointInjection::waitForResume(const String & fail_point_name)
{
    /// Same as `waitForPause`: an unknown name must not look like an already finished wait.
    if (!isRegisteredFailPoint(fail_point_name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot find fail point {}", fail_point_name);

    std::unique_lock lock(mu);
    auto iter = fail_point_wait_channels.find(fail_point_name);
    if (iter == fail_point_wait_channels.end())
        return;

    auto channel = iter->second;
    size_t my_resume_epoch = channel->resume_epoch;

    /// Wait for resume_epoch to be incremented by notify or disable
    channel->resume_cv.wait(lock, [&] {
        return channel->resume_epoch > my_resume_epoch;
    });
}

std::vector<FailPointInjection::FailPointInfo> FailPointInjection::getFailPoints()
{
    std::vector<FailPointInfo> result;

    /// Snapshot channel pause state under the lock. Done once before iterating, not inside
    /// the SUB_M macro, to avoid repeated lock/unlock cycles. A failpoint with no channel
    /// entry is not paused.
    std::unordered_map<String, bool> paused_state;
    {
        std::lock_guard lock(mu);
        for (const auto & [name, channel] : fail_point_wait_channels)
            paused_state[name] = channel->paused_count > 0;
    }

    for (const auto & entry : FailPointList::entries())
        result.push_back(FailPointInfo{
            .name = entry.name,
            .type = entry.type,
            .enabled = fiu_status(entry.name) != 0,
            .paused = paused_state.contains(entry.name) && paused_state.at(entry.name)});

    return result;
}

#else // USE_LIBFIU

/// These are hooks in regular code paths, so they must be no-ops rather than throw.
/// In particular, `disableFailPoint` is called unconditionally during quorum cleanup
/// in `StorageReplicatedMergeTree` and `ReplicatedMergeTreeRestartingThread`.

void FailPointInjection::pauseFailPoint(const String &)
{
}

void FailPointInjection::notifyPauseAndWaitForResume(const String &)
{
}

void FailPointInjection::disableFailPoint(const String &)
{
}

void FailPointInjection::disableAllFailPoints()
{
}

bool FailPointInjection::hasAnyFailPointBeenRegistered()
{
    return false;
}

/// The rest are only reachable through SYSTEM ... FAILPOINT queries (whose interpreter
/// already throws in builds without libfiu), and pretending to succeed would leave the
/// caller waiting for a fail point that can never fire.

[[noreturn]] static void throwDisabled()
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Fail points are disabled because ClickHouse was built without libfiu");
}

void FailPointInjection::enableFailPoint(const String &)
{
    throwDisabled();
}

void FailPointInjection::notifyFailPoint(const String &)
{
    throwDisabled();
}

bool FailPointInjection::waitForPause(const String &, std::optional<UInt64>)
{
    throwDisabled();
}

void FailPointInjection::waitForResume(const String &)
{
    throwDisabled();
}

std::vector<FailPointInjection::FailPointInfo> FailPointInjection::getFailPoints()
{
    std::vector<FailPointInfo> result;

    return result;
}

#endif // USE_LIBFIU

}
