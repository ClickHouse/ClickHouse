#include <Common/CoroutineStack.h>
#include <Common/memory.h>
#include <base/MemorySanitizer.h>
#include <base/defines.h>
#include <base/errnoToString.h>
#include <base/getPageSize.h>

#include <gtest/gtest.h>

#include <cerrno>
#include <unordered_set>
#include <vector>
#include <sys/mman.h>
#include <unistd.h>

namespace
{

using GuardPage = CoroutineStack::GuardPage;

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

    const bool supported = 0 == ::madvise(page, page_size, madv_guard_install);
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

/// The guard page is removed when the stack is freed, so that the next owner of the memory can use all of it.
void checkRemoval(GuardPage guard_page)
{
    const size_t page_size = getPageSize();
    static constexpr size_t num_stacks = 64;

    CoroutineStack stack(CoroutineStack::default_stack_size, guard_page);
    std::vector<boost::context::stack_context> contexts;
    for (size_t i = 0; i < num_stacks; ++i)
        contexts.push_back(stack.allocate());

    const size_t size = contexts.front().size;
    std::unordered_set<const void *> freed;
    for (auto & context : contexts)
    {
        freed.insert(static_cast<const char *>(context.sp) - context.size);
        stack.deallocate(context);
    }

    /// Only a block that the allocator gives again can tell if its guard page was removed.
    size_t reused = 0;
    std::vector<void *> blocks;
    for (size_t i = 0; i < num_stacks; ++i)
    {
        void * block = ::aligned_alloc(page_size, size);
        ASSERT_NE(block, nullptr);
        blocks.push_back(block);

        if (freed.contains(block))
        {
            ++reused;
            EXPECT_TRUE(isAccessible(static_cast<const char *>(block)));
        }
    }

    for (void * block : blocks)
        ::free(block);

    /// For example, the allocators of sanitizers keep the freed blocks in a quarantine.
    if (reused == 0)
        GTEST_SKIP() << "The allocator did not reuse the freed stacks";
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
