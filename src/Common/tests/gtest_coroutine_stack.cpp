#include <Common/CoroutineStack.h>
#include <Common/memory.h>
#include <base/MemorySanitizer.h>
#include <base/defines.h>
#include <base/errnoToString.h>
#include <base/getPageSize.h>

#include <gtest/gtest.h>

#include <cerrno>
#include <fstream>
#include <string>
#include <vector>
#include <sys/mman.h>
#include <unistd.h>

namespace
{

using GuardPage = CoroutineStack::GuardPage;

/// The allocators of sanitizers keep the freed blocks in a quarantine and map every large block separately.
#if defined(ADDRESS_SANITIZER) || defined(MEMORY_SANITIZER) || defined(THREAD_SANITIZER)
constexpr bool sanitizer_allocator = true;
#else
constexpr bool sanitizer_allocator = false;
#endif

/// The kernel reads the byte on behalf of the process, so for a guard page
/// it is the error EFAULT of a system call instead of a fatal signal.
bool isAccessible(const char * address)
{
    int fds[2];
    if (0 != ::pipe(fds))
    {
        ADD_FAILURE() << "Cannot create a pipe: " << errnoToString();
        return false;
    }

    /// The guard page was never written to; only the access to it is checked.
    __msan_unpoison(address, 1);
    const ssize_t written = ::write(fds[1], address, 1);
    const int write_errno = errno;
    ::close(fds[0]);
    ::close(fds[1]);

    if (written == 1)
        return true;

    EXPECT_EQ(write_errno, EFAULT) << errnoToString(write_errno);
    return false;
}

/// Asks the kernel independently of `memoryGuardIsLightweight`, to notice when that one is wrong.
bool kernelHasGuardInstall()
{
#if defined(OS_LINUX)
    static constexpr int madv_guard_install = 102;

    const size_t page_size = getPageSize();
    void * page = ::mmap(nullptr, page_size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (page == MAP_FAILED)
    {
        ADD_FAILURE() << "Cannot mmap a page: " << errnoToString();
        return false;
    }

    /// An emulator can accept the advice and do nothing, so look at the effect as well.
    const bool supported = 0 == ::madvise(page, page_size, madv_guard_install) && !isAccessible(static_cast<const char *>(page));
    ::munmap(page, page_size);
    return supported;
#else
    return false;
#endif
}

/// Whether a stack of the default size gives its lowest page to the guard page.
bool defaultStackGivesPageAway()
{
    return CoroutineStack::default_stack_size / getPageSize() >= 16;
}

void checkLayout(GuardPage guard_page)
{
    const size_t page_size = getPageSize();

    CoroutineStack stack(CoroutineStack::default_stack_size, guard_page);
    boost::context::stack_context context = stack.allocate();

    char * allocation = static_cast<char *>(context.sp) - context.size;
    const CoroutineStack::Bounds bounds = stack.lastAllocatedBounds();

    /// The frames occupy the allocation up to its end, where the stack begins.
    EXPECT_EQ(bounds.lowest + bounds.size, static_cast<const char *>(context.sp));

    char * lowest_usable = allocation + (bounds.lowest - allocation);
    *lowest_usable = 1;
    EXPECT_TRUE(isAccessible(lowest_usable));

    const bool additional = guard_page == GuardPage::Additional || (guard_page == GuardPage::Lowest && !defaultStackGivesPageAway());

    if (guard_page == GuardPage::None)
    {
        EXPECT_EQ(context.size, CoroutineStack::default_stack_size);
        EXPECT_EQ(bounds.lowest, allocation);
    }
    else
    {
        if (additional)
        {
            /// One more page below a stack of the requested size.
            EXPECT_EQ(context.size, CoroutineStack::default_stack_size + page_size);
            EXPECT_EQ(bounds.size, CoroutineStack::default_stack_size);
        }
        else
        {
            /// The allocation (and its size class in the allocator) is the same as without the guard page.
            EXPECT_EQ(context.size, CoroutineStack::default_stack_size);
            EXPECT_EQ(bounds.size, CoroutineStack::default_stack_size - page_size);
        }

        EXPECT_EQ(bounds.lowest, allocation + page_size);
        EXPECT_FALSE(isAccessible(allocation));
        EXPECT_FALSE(isAccessible(allocation + page_size - 1));
    }

    stack.deallocate(context);
}

/// Whether the page is in a mapping (it may be not resident).
bool isMapped(const char * address)
{
    /// The type of the vector of `mincore` is `unsigned char` in Linux and `char` in the other systems.
#if defined(OS_LINUX)
    unsigned char residency = 0;
#else
    char residency = 0;
#endif
    return 0 == ::mincore(const_cast<char *>(address), getPageSize(), &residency) || errno != ENOMEM;
}

size_t countMappings()
{
    std::ifstream maps("/proc/self/maps");
    size_t count = 0;
    std::string line;
    while (std::getline(maps, line))
        ++count;
    return count;
}

/// The guard page is removed when the stack is freed, so that the next owner of the memory can use all of it.
void checkRemoval(GuardPage guard_page)
{
    /// The check looks at the memory after it is freed, which the sanitizers do not allow.
    if (sanitizer_allocator)
        GTEST_SKIP() << "Not for the allocators of sanitizers";

    static constexpr size_t num_stacks = 64;

    CoroutineStack stack(CoroutineStack::default_stack_size, guard_page);
    std::vector<boost::context::stack_context> contexts;
    for (size_t i = 0; i < num_stacks; ++i)
        contexts.push_back(stack.allocate());

    std::vector<const char *> freed;
    for (auto & context : contexts)
    {
        freed.push_back(static_cast<const char *>(context.sp) - context.size);
        stack.deallocate(context);
    }

    /// An allocator that keeps the freed block mapped also keeps a guard page that was left in it.
    /// An allocator that unmaps the block (and maybe maps another one at the same address) tells nothing.
    size_t still_mapped = 0;
    for (const char * allocation : freed)
    {
        if (!isMapped(allocation))
            continue;

        ++still_mapped;
        EXPECT_TRUE(isAccessible(allocation));
    }

    if (still_mapped == 0)
        GTEST_SKIP() << "The allocator does not keep the freed stacks mapped";
}

}

TEST(CoroutineStack, DefaultGuardPage)
{
#ifdef DEBUG_OR_SANITIZER_BUILD
    EXPECT_EQ(CoroutineStack::defaultGuardPage(), GuardPage::Additional);
#else
    /// Release builds have the guard page exactly where the kernel can install it without splitting the mapping.
    EXPECT_EQ(CoroutineStack::defaultGuardPage(), kernelHasGuardInstall() ? GuardPage::Lowest : GuardPage::None);
#endif

    EXPECT_EQ(memoryGuardIsLightweight(), kernelHasGuardInstall());
}

TEST(CoroutineStack, NoGuardPage)
{
    checkLayout(GuardPage::None);
}

TEST(CoroutineStack, AdditionalGuardPage)
{
    checkLayout(GuardPage::Additional);
}

/// What release builds use. It is requested explicitly, so it is tested in every build.
TEST(CoroutineStack, LowestGuardPage)
{
    checkLayout(GuardPage::Lowest);
}

TEST(CoroutineStack, AdditionalGuardPageIsRemoved)
{
    checkRemoval(GuardPage::Additional);
}

TEST(CoroutineStack, LowestGuardPageIsRemoved)
{
    checkRemoval(GuardPage::Lowest);
}

/// The reason to have the guard page in release builds only with `MADV_GUARD_INSTALL`:
/// a guard page installed with `mprotect` adds two mappings for every live stack.
TEST(CoroutineStack, LightweightGuardPageDoesNotSplitMapping)
{
    if (!memoryGuardIsLightweight())
        GTEST_SKIP() << "The kernel does not have MADV_GUARD_INSTALL";

    /// The comparison below needs an allocator that gives the freed blocks again.
    if (sanitizer_allocator)
        GTEST_SKIP() << "Not for the allocators of sanitizers";

    static constexpr size_t num_stacks = 64;

    auto mappings_with_live_stacks = [&](GuardPage guard_page)
    {
        CoroutineStack stack(CoroutineStack::default_stack_size, guard_page);
        std::vector<boost::context::stack_context> contexts;
        for (size_t i = 0; i < num_stacks; ++i)
            contexts.push_back(stack.allocate());

        const size_t mappings = countMappings();

        for (auto & context : contexts)
            stack.deallocate(context);
        return mappings;
    };

    /// The first round also lets the allocator map the memory that the second round uses again.
    const size_t without_guard_page = mappings_with_live_stacks(GuardPage::None);
    const size_t with_guard_page = mappings_with_live_stacks(GuardPage::Lowest);

    EXPECT_LT(with_guard_page, without_guard_page + num_stacks);
}

/// A stack of a few pages does not give a page away, so the guard page is added to it.
TEST(CoroutineStack, LowestGuardPageOfSmallStack)
{
    const size_t page_size = getPageSize();

    CoroutineStack stack(page_size, GuardPage::Lowest);
    boost::context::stack_context context = stack.allocate();

    const char * allocation = static_cast<const char *>(context.sp) - context.size;
    const CoroutineStack::Bounds bounds = stack.lastAllocatedBounds();

    EXPECT_EQ(context.size, 2 * page_size);
    EXPECT_EQ(bounds.size, page_size);
    EXPECT_EQ(bounds.lowest, allocation + page_size);
    EXPECT_FALSE(isAccessible(allocation));

    stack.deallocate(context);
}
