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
#include <unistd.h>

namespace
{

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

}

TEST(CoroutineStack, GuardPage)
{
    const size_t page_size = getPageSize();

    CoroutineStack stack;
    boost::context::stack_context context = stack.allocate();

    char * allocation = static_cast<char *>(context.sp) - context.size;
    const CoroutineStack::Bounds bounds = stack.lastAllocatedBounds();

    /// The frames occupy the allocation up to its end, where the stack begins.
    EXPECT_EQ(bounds.lowest + bounds.size, static_cast<const char *>(context.sp));

    char * lowest_usable = allocation + (bounds.lowest - allocation);
    *lowest_usable = 1;
    EXPECT_TRUE(isAccessible(lowest_usable));

#ifdef DEBUG_OR_SANITIZER_BUILD
    /// One more page below a stack of the requested size.
    EXPECT_EQ(bounds.size, CoroutineStack::default_stack_size);
    EXPECT_EQ(context.size, CoroutineStack::default_stack_size + page_size);
    const bool has_guard_page = true;
#else
    const bool has_guard_page = memoryGuardIsLightweight();

    /// With small pages the guard page is taken from the stack, so the allocation
    /// (and its size class in the allocator) is the same with and without the guard page.
    if (page_size == 4096)
        EXPECT_EQ(context.size, CoroutineStack::default_stack_size);
#endif

    if (has_guard_page)
    {
        EXPECT_EQ(bounds.lowest, allocation + page_size);
        EXPECT_FALSE(isAccessible(allocation));
        EXPECT_FALSE(isAccessible(allocation + page_size - 1));
    }
    else
    {
        EXPECT_EQ(bounds.lowest, allocation);
    }

    stack.deallocate(context);
}

/// The guard page is removed when the stack is freed, so that the next owner of the memory can use all of it.
TEST(CoroutineStack, GuardPageIsRemoved)
{
    const size_t page_size = getPageSize();
    static constexpr size_t num_stacks = 64;

    CoroutineStack stack;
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

/// A stack of a single page cannot give a page away, so the guard page is added to it.
TEST(CoroutineStack, GuardPageOfSmallStack)
{
    const size_t page_size = getPageSize();

    CoroutineStack stack(page_size);
    boost::context::stack_context context = stack.allocate();
    const CoroutineStack::Bounds bounds = stack.lastAllocatedBounds();

    EXPECT_EQ(bounds.size, page_size);
    EXPECT_EQ(bounds.lowest + bounds.size, static_cast<const char *>(context.sp));

    stack.deallocate(context);
}
