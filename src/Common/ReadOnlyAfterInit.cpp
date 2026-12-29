#include <Common/ReadOnlyAfterInit.h>

#include <algorithm>
#include <atomic>

#if defined(__linux__)
#include <sys/mman.h>
#include <unistd.h>

/// The bounds of the `.ro_after_init` section, defined by the linker script `programs/ro_after_init.ld`.
/// In a binary linked without the script both are null.
extern "C"
{
extern char clickhouse_ro_after_init_start[] __attribute__((weak, visibility("hidden")));
extern char clickhouse_ro_after_init_end[] __attribute__((weak, visibility("hidden")));
}
#endif

namespace DB
{

namespace
{

std::atomic<bool> report_only{false};
std::atomic<uintptr_t> page_size{4096};

constexpr size_t max_violations = 65536;
std::atomic<uintptr_t> violations[max_violations];
std::atomic<size_t> num_violations{0};

#if defined(__linux__)
char * sectionBegin()
{
    char * volatile res = clickhouse_ro_after_init_start;
    return res;
}

char * sectionEnd()
{
    char * volatile res = clickhouse_ro_after_init_end;
    return res;
}
#endif

}

ssize_t sealReadOnlyAfterInit()
{
#if defined(__linux__)
    char * begin = sectionBegin();
    char * end = sectionEnd();
    if (!begin || end <= begin)
        return 0;
    page_size.store(static_cast<uintptr_t>(sysconf(_SC_PAGESIZE)), std::memory_order_relaxed);
    if (0 != mprotect(begin, end - begin, PROT_READ))
        return -1;
    return end - begin;
#else
    return 0;
#endif
}

bool isReadOnlyAfterInitAddress(const void * address)
{
#if defined(__linux__)
    const char * begin = sectionBegin();
    return begin && static_cast<const char *>(address) >= begin && static_cast<const char *>(address) < sectionEnd();
#else
    (void)address;
    return false;
#endif
}

void setReadOnlyAfterInitReportOnly(bool value)
{
    report_only.store(value, std::memory_order_relaxed);
}

bool handleReadOnlyAfterInitViolation(const void * address)
{
#if defined(__linux__)
    if (!report_only.load(std::memory_order_relaxed) || !isReadOnlyAfterInitAddress(address))
        return false;

    uintptr_t page = reinterpret_cast<uintptr_t>(address) & ~(page_size.load(std::memory_order_relaxed) - 1);
    if (0 != mprotect(reinterpret_cast<void *>(page), page_size.load(std::memory_order_relaxed), PROT_READ | PROT_WRITE))
        return false;

    size_t index = num_violations.fetch_add(1, std::memory_order_relaxed);
    if (index < max_violations)
        violations[index].store(
            reinterpret_cast<uintptr_t>(address) - reinterpret_cast<uintptr_t>(sectionBegin()), std::memory_order_relaxed);
    return true;
#else
    (void)address;
    return false;
#endif
}

size_t getReadOnlyAfterInitViolations(size_t from, uintptr_t * offsets, size_t max_offsets)
{
    size_t total = std::min(num_violations.load(std::memory_order_relaxed), max_violations);
    for (size_t i = from; i < total && i - from < max_offsets; ++i)
        offsets[i - from] = violations[i].load(std::memory_order_relaxed);
    return total;
}

}
