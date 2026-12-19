#if defined(OS_WINDOWS)
#include <Poco/UnWindows.h>
#else
#include <sys/mman.h>
#include <unistd.h>
#endif
#include <atomic>
#include <cerrno>
#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <Common/PipeFDs.h>
#include <Common/memory.h>
#include <base/getPageSize.h>
#include <base/scope_guard.h>

#ifdef OS_LINUX
#if !defined(MADV_GUARD_INSTALL)
#define MADV_GUARD_INSTALL 102
#endif

#if !defined(MADV_GUARD_REMOVE)
#define MADV_GUARD_REMOVE 103
#endif

#endif // OS_LINUX

namespace DB::ErrorCodes
{
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int SYSTEM_ERROR;
}

/// `MADV_GUARD_INSTALL` is in Linux since 6.13. The kernel is asked directly instead of comparing the versions,
/// and the effect is checked, so the answer is also right for a kernel with backports and for an environment
/// that implements the system calls itself: both can report any version.
///
/// The answer is remembered only when it is certain. A lack of memory at the moment of the check does not tell
/// if the kernel can do it: it is an error for the caller, as when a guard page cannot be installed,
/// and the next call asks again.
bool memoryGuardIsLightweight()
{
#ifdef OS_LINUX
    enum : int8_t
    {
        unknown = -1,
        no = 0,
        yes = 1,
    };

    /// Not a variable of the namespace scope: a guard page can be requested during the initialization of another translation unit.
    static std::atomic<int8_t> answer{unknown};

    if (int8_t known = answer.load(std::memory_order_relaxed); known != unknown)
        return known == yes;

    const size_t page_size = getPageSize();
    void * page = mmap(nullptr, page_size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (page == MAP_FAILED)
        throw DB::ErrnoException(DB::ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Cannot mmap a page to check if MADV_GUARD_INSTALL is supported");

    SCOPE_EXIT({ munmap(page, page_size); });

    if (0 != madvise(page, page_size, MADV_GUARD_INSTALL))
    {
        if (errno == ENOMEM || errno == EAGAIN)
            throw DB::ErrnoException(DB::ErrorCodes::SYSTEM_ERROR, "Cannot check if MADV_GUARD_INSTALL is supported");

        /// Any other error is the answer of the kernel that it does not do it (EINVAL before Linux 6.13).
        answer.store(no, std::memory_order_relaxed);
        return false;
    }

    /// The success of `madvise` is not enough: an emulator can accept every advice and do nothing (QEMU in user mode does),
    /// and then the page is not protected. So look if the page became inaccessible. The kernel reads the byte on behalf
    /// of the process, so for a guard page it is the error EFAULT of a system call instead of a fatal signal.
    DB::PipeFDs pipe;
    const ssize_t written = write(pipe.fds_rw[1], page, 1);

    if (written != 1 && errno != EFAULT)
        throw DB::ErrnoException(DB::ErrorCodes::SYSTEM_ERROR, "Cannot check if MADV_GUARD_INSTALL is supported");

    const bool effective = written != 1;
    answer.store(effective ? yes : no, std::memory_order_relaxed);
    return effective;
#else
    return false;
#endif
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
#if defined(OS_WINDOWS)
        DWORD previous = 0;
        if (!VirtualProtect(addr, len, PAGE_NOACCESS, &previous))
            throw DB::Exception(
                DB::ErrorCodes::SYSTEM_ERROR, "Cannot VirtualProtect(PAGE_NOACCESS), error code: {}", GetLastError());
#else
        if (mprotect(addr, len, PROT_NONE))
            throw DB::ErrnoException(DB::ErrorCodes::SYSTEM_ERROR, "Cannot mprotect(PROT_NONE)");
#endif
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
#if defined(OS_WINDOWS)
        DWORD previous = 0;
        if (!VirtualProtect(addr, len, PAGE_READWRITE, &previous))
            throw DB::Exception(
                DB::ErrorCodes::SYSTEM_ERROR, "Cannot VirtualProtect(PAGE_READWRITE), error code: {}", GetLastError());
#else
        if (mprotect(addr, len, PROT_READ|PROT_WRITE))
            throw DB::ErrnoException(DB::ErrorCodes::SYSTEM_ERROR, "Cannot mprotect(PROT_READ | PROT_WRITE)");
#endif
    }
}
