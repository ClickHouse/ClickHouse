#include <Common/TransparentHugePages.h>

#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>

#include "config.h"

#if defined(OS_LINUX)
#    include <cerrno>
#    include <sys/prctl.h>

/// Added in Linux 6.18, missing in older headers.
#    if !defined(PR_THP_DISABLE_EXCEPT_ADVISED)
#        define PR_THP_DISABLE_EXCEPT_ADVISED (1 << 1)
#    endif
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int SYSTEM_ERROR;
}

void applyTransparentHugePagesMode(TransparentHugePagesMode mode, [[maybe_unused]] Poco::Logger * log)
{
    if (mode == TransparentHugePagesMode::System)
        return;

#if defined(OS_LINUX)
    if (0 == prctl(PR_SET_THP_DISABLE, 1, PR_THP_DISABLE_EXCEPT_ADVISED, 0, 0))
    {
        LOG_INFO(log, "Transparent huge pages are disabled for this process, except for memory that requests them with madvise");
        return;
    }

    /// Kernels older than 6.18 reject the flag with EINVAL. They can only disable THP completely.
    if (errno != EINVAL)
        throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Cannot disable transparent huge pages with prctl(PR_SET_THP_DISABLE, PR_THP_DISABLE_EXCEPT_ADVISED)");

    if (0 != prctl(PR_SET_THP_DISABLE, 1, 0, 0, 0))
        throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Cannot disable transparent huge pages with prctl(PR_SET_THP_DISABLE)");

    LOG_INFO(log, "Transparent huge pages are completely disabled for this process");
#else
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Disabling transparent huge pages is supported only on Linux");
#endif
}

}
