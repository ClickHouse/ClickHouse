#include <sys/mman.h>
#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <Common/memory.h>
#include <base/getPageSize.h>

#ifdef OS_LINUX
#if !defined(MADV_GUARD_INSTALL)
#define MADV_GUARD_INSTALL 102
#endif

#if !defined(MADV_GUARD_REMOVE)
#define MADV_GUARD_REMOVE 103
#endif

/// `MADV_GUARD_INSTALL` is in Linux since 6.13. The kernel is asked directly instead of comparing the versions,
/// so the answer is also right for a kernel with backports and for an environment that implements
/// the system calls itself: both can report any version.
static bool supportsLightweightGuardPages()
{
    const size_t page_size = getPageSize();
    void * page = mmap(nullptr, page_size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (page == MAP_FAILED)
        return false;
    const bool supported = 0 == madvise(page, page_size, MADV_GUARD_INSTALL);
    munmap(page, page_size);
    return supported;
}
#endif // OS_LINUX

bool memoryGuardIsLightweight()
{
#ifdef OS_LINUX
    /// Not a variable of the namespace scope: a guard page can be requested during the initialization of another translation unit.
    static const bool supported = supportsLightweightGuardPages();
    return supported;
#else
    return false;
#endif
}

namespace DB::ErrorCodes
{
    extern const int SYSTEM_ERROR;
}

/// Uses MADV_GUARD_INSTALL if available, or mprotect() if not
void memoryGuardInstall(void *addr, size_t len)
{
#ifdef OS_LINUX
    if (memoryGuardIsLightweight())
    {
        if (madvise(addr, len, MADV_GUARD_INSTALL))
            throw DB::ErrnoException(DB::ErrorCodes::SYSTEM_ERROR, "Cannot madvise(MADV_GUARD_INSTALL)");
    }
    else
#endif
    {
        if (mprotect(addr, len, PROT_NONE))
            throw DB::ErrnoException(DB::ErrorCodes::SYSTEM_ERROR, "Cannot mprotect(PROT_NONE)");
    }
}

/// Uses MADV_GUARD_REMOVE if available, or mprotect() if not
void memoryGuardRemove(void *addr, size_t len)
{
#ifdef OS_LINUX
    if (memoryGuardIsLightweight())
    {
        if (madvise(addr, len, MADV_GUARD_REMOVE))
            throw DB::ErrnoException(DB::ErrorCodes::SYSTEM_ERROR, "Cannot madvise(MADV_GUARD_REMOVE)");
    }
    else
#endif
    {
        if (mprotect(addr, len, PROT_READ|PROT_WRITE))
            throw DB::ErrnoException(DB::ErrorCodes::SYSTEM_ERROR, "Cannot mprotect(PROT_READ | PROT_WRITE)");
    }
}
