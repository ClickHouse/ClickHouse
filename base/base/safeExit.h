#pragma once

/// What to do about the LeakSanitizer check before exiting.
enum class LeakCheck
{
    /// Run it. The default: a caller that exits with no other thread running.
    Run,
    /// Skip it, and say so on stderr. For callers that exit while other threads still run: LSan
    /// stops the world and classifies chunks those threads still own, so it reports leaks it
    /// cannot attribute.
    SkipAndReport,
    /// Skip it silently. As above, but for callers that do not redirect stderr, where a notice
    /// would land in program output and be read as a test failure.
    SkipQuietly,
};

/// _exit() with a workaround for TSan.
[[noreturn]] void safeExit(int code, LeakCheck leak_check = LeakCheck::Run);

/// Sets a function that `safeExit` calls before exiting. `_exit` skips the `atexit` callbacks, so the state that
/// outlives the process and has to be given back even on an immediate exit is restored through this: the code pages
/// and the modes of the Windows console, which belong to the console shared with the parent process.
/// The function can be called from any thread, and concurrently with a normal exit that does the same from `atexit`,
/// so it must be idempotent, and it must not allocate or take a lock.
void setSafeExitCallback(void (*callback)());
