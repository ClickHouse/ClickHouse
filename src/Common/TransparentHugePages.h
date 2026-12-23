#pragma once

#include <cstdint>

namespace Poco
{
class Logger;
}

namespace DB
{

/// What the process does about transparent huge pages (THP). Controlled by the `transparent_huge_pages` server setting.
enum class TransparentHugePagesMode : uint8_t
{
    /// Leave THP as the system configures it, in `/sys/kernel/mm/transparent_hugepage/enabled`.
    System,
    /// Disable THP for the process with `prctl(PR_SET_THP_DISABLE)`, even if the system mode is `always`.
    /// On Linux 6.18 and newer, memory that explicitly requests THP with `madvise(MADV_HUGEPAGE)` can still use it.
    /// Inherited by child processes.
    Disabled,
};

/// Apply the mode to the current process and log what was done. Does nothing for `System`.
/// Throws if `Disabled` is requested on Linux and the call fails. On other platforms, logs a warning and does nothing.
void applyTransparentHugePagesMode(TransparentHugePagesMode mode, Poco::Logger * log);

}
