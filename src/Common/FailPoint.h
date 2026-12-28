#pragma once

#include <Core/Types.h>

/// `fiu.h` includes `<stdatomic.h>` inside `extern "C"`, which compiles only if `<atomic>` comes first.
#include <atomic>
#include <mutex>
#include <optional>

#include "config.h"

#if USE_LIBFIU

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdocumentation"
#pragma clang diagnostic ignored "-Wreserved-macro-identifier"
#  include <fiu.h>
#  include <fiu-control.h>
#pragma clang diagnostic pop

#else // USE_LIBFIU

// stubs from fiu-local.h
// The code under a failpoint is kept in a dead branch instead of being dropped, so that the variables and functions
// used only there are not reported as unused. The extra parentheses tell the compiler that the code is dead on purpose
// (otherwise `-Wunreachable-code` reports it).
#define fiu_init(flags) 0
#define fiu_fail(name) (0)
#define fiu_failinfo() NULL
#define fiu_do_on(name, action) do { if ((false)) { action; } } while (0)
#define fiu_exit_on(name)
#define fiu_return_on(name, retval) do { if ((false)) { return retval; } } while (0)

#endif // USE_LIBFIU

#include <unordered_map>


namespace DB
{

/// This is a simple named failpoint library inspired by https://github.com/pingcap/tiflash
/// The usage is simple:
/// 1. define failpoint with a 'failpoint_name' in FailPoint.cpp
/// 2. inject failpoint in normal code
///   2.1 use fiu_do_on which can inject any code blocks, when it is a regular-triggered / once-triggered failpoint
///   2.2 use pauseFailPoint when it is a pausable failpoint
/// 3. in test file, we can use system failpoint enable/disable 'failpoint_name'

struct FailPointChannel;

class FailPointInjection
{
public:
    /// Classification of failpoints by trigger behavior.
    ///
    /// Failpoints are registered via the APPLY_FOR_FAILPOINTS macro in FailPoint.cpp,
    /// which groups them into four categories. Each category uses a different callback
    /// (ONCE, REGULAR, PAUSEABLE_ONCE, PAUSEABLE) that determines how the failpoint
    /// fires at runtime.
    enum class FailPointType : uint8_t
    {
        /// Triggers exactly once when hit, then automatically disables itself.
        /// Useful for injecting a transient error into an operation that retries.
        Once = 0,

        /// Triggers every time the failpoint is hit, until explicitly disabled.
        /// Useful for simulating persistent failures (e.g., every ZooKeeper write fails).
        Regular = 1,

        /// Blocks the calling thread once (via pauseFailPoint), then automatically
        /// disables itself after being resumed with notifyFailPoint / disableFailPoint.
        PauseableOnce = 2,

        /// Blocks the calling thread every time it is hit, until resumed.
        /// The failpoint remains enabled after resume, so the next hit will block again.
        Pauseable = 3,
    };

    /// Snapshot of a single failpoint's registration and runtime state.
    /// Returned by getFailPoints() for introspection (e.g., the system.fail_points table).
    struct FailPointInfo
    {
        /// The failpoint identifier as declared in APPLY_FOR_FAILPOINTS (e.g., "replicated_merge_tree_commit_zk_fail_after_op").
        String name;

        /// Category that governs how the failpoint fires (see FailPointType).
        FailPointType type;

        /// Whether the failpoint is currently active (i.e., present in fail_point_wait_channels).
        bool enabled;

        /// Whether at least one thread is currently paused at this failpoint.
        /// Based on a live count of paused threads, not on epoch comparison.
        bool paused;
    };

    /** Block the calling thread at a pauseable failpoint until notifyFailPoint()
      * or disableFailPoint() is called for the same @p fail_point_name.
      * Has no effect if the failpoint is not currently enabled.
      */
    static void pauseFailPoint(const String & fail_point_name);

    /** Fast-path check used to avoid even local failpoint guards when no failpoint
      * is enabled.
      */
    static bool hasAnyFailPointBeenRegistered();

    /** Activate a failpoint so that subsequent hits (via fiu_do_on / pauseFailPoint)
      * will take effect. Creates a FailPointChannel in fail_point_wait_channels.
      * No-op if the failpoint is already enabled.
      */
    static void enableFailPoint(const String & fail_point_name);

    /** Deactivate a failpoint and resume any threads currently blocked on it.
      * Removes the FailPointChannel from fail_point_wait_channels.
      * No-op if the failpoint is not currently enabled.
      */
    static void disableFailPoint(const String & fail_point_name);

    /** Deactivate every failpoint and resume any threads currently blocked on one.
      * The state a `SYSTEM ENABLE FAILPOINT` leaves behind is server-wide, so this is what
      * a test harness needs to hand the next test a server that injects nothing - without
      * having to know which failpoints the previous test armed.
      */
    static void disableAllFailPoints();

    /** Resume all threads currently blocked on a pauseable failpoint without
      * disabling it. For Pauseable failpoints the next hit will block again;
      * for PauseableOnce the failpoint auto-disables after resume.
      */
    static void notifyFailPoint(const String & fail_point_name);

    /** Notify test code that this thread has paused, then wait for resume notification.
      */
    static void notifyPauseAndWaitForResume(const String & fail_point_name);

    /**
      * IMPORTANT DIFFERENCE between waitForPause() and waitForResume():
      *
      * waitForPause():
      *   - Checks STATE (pause_epoch > resume_epoch)
      *   - Can be called AFTER target pauses
      *   - Example: target pauses at T=1, you call waitForPause() at T=5, returns immediately
      *
      * waitForResume():
      *   - Waits for EVENT (resume_epoch increment)
      *   - Must be called BEFORE notify
      *   - Example: notify at T=1, you call waitForResume() at T=5, will timeout
      *
      * This asymmetry exists because:
      * - Pause is a PERSISTENT STATE: threads remain paused until notified
      * - Resume is a TRANSIENT EVENT: happens once when notify is called
     */

    /** Wait for target code to reach and pause at the failpoint.
      *
      * This function waits until at least one thread has reached the failpoint and paused.
      * It checks the current state (pause_epoch > resume_epoch), so it can be called AFTER
      * the target thread has already paused - it will return immediately if threads are already paused.
      *
      * Typical usage pattern:
      *
      * Test code:
      *   SYSTEM ENABLE FAILPOINT fp;
      *   // Trigger background operation (e.g., ALTER TABLE, MERGE, etc.)
      *   SYSTEM WAIT FAILPOINT fp PAUSE;  // Wait for operation to reach failpoint
      *   // Now safe to inspect intermediate state
      *   SELECT ... FROM system.mutations;
      *   SYSTEM NOTIFY FAILPOINT fp;      // Let operation continue
      *
      * Target code:
      *   FailPointInjection::pauseFailPoint(FailPoints::fp);  // Pauses here until notified
      *
      * Key characteristics:
      * - Checks CURRENT STATE: returns immediately if pause_epoch > resume_epoch
      * - Can be called after target thread has already paused
      * - Thread-safe: multiple test threads can wait simultaneously
      */
    /// `timeout_ms`, when set, bounds the wait so a caller cannot hang forever if the target never
    /// reaches the failpoint (e.g. the operation errored out earlier). When unset, waits indefinitely
    /// as before.
    /// Returns `true` only if a thread actually reached and paused at the failpoint; `false` if the
    /// wait timed out, the failpoint was never paused, or the failpoint was disabled in the meantime
    /// (the wait wakes on a disable so it cannot hang, but a disable is not reported as a real pause).
    /// This lets a caller distinguish a genuine pause from a timeout or a premature disable.
    static bool waitForPause(const String & fail_point_name, std::optional<UInt64> timeout_ms = {});

    /** Wait for the failpoint to be notified and threads to resume.
      *
      * This function waits until the failpoint's resume_epoch is incremented, which happens
      * when notifyFailPoint() or disableFailPoint() is called. Unlike waitForPause(), this
      * function waits for an EVENT (epoch change), not a state. This means it must be called
      * BEFORE the notify happens, otherwise it will miss the event and timeout.
      *
      * Typical usage pattern:
      *
      * Test code:
      *   SYSTEM ENABLE FAILPOINT fp;
      *   // Trigger background operation
      *   SYSTEM WAIT FAILPOINT fp PAUSE;       // Wait for pause
      *
      *   // Start waiting for resume BEFORE notifying
      *   SYSTEM WAIT FAILPOINT fp RESUME       // Must wait for resume event in another session
      *
      *   SYSTEM NOTIFY FAILPOINT fp;           // Trigger resume event
      *
      * Key characteristics:
      * - Waits for EVENT: must be called BEFORE notifyFailPoint()
      * - Records current resume_epoch, waits for it to increment
      * - Will timeout if notify was already called before wait starts
      */
    static void waitForResume(const String & fail_point_name);

    /** Return a snapshot of every registered failpoint with its type and enabled status.
      *
      * Iterates over all four categories declared in APPLY_FOR_FAILPOINTS and checks
      * fail_point_wait_channels under the mutex to determine whether each failpoint is
      * currently active. Used by StorageSystemFailPoints to populate system.fail_points.
      *
      * Thread-safe: acquires FailPointInjection::mu internally.
      */
    static std::vector<FailPointInfo> getFailPoints();

private:
    /// Guards all accesses to fail_point_wait_channels.
    static std::mutex mu;

    /// Maps enabled failpoint names to their channels.
    /// A failpoint is considered enabled if and only if it has an entry here.
    /// Channels carry the condition variables used by pauseable failpoints to
    /// block / resume threads and track pause_epoch / resume_epoch.
    static std::unordered_map<String, std::shared_ptr<FailPointChannel>> fail_point_wait_channels;
};
}
