#pragma once

/// Not implemented on Windows (see `CoroutineStack.cpp`): it rests on `getrlimit` for the stack
/// size and on mmap guard pages, and its only consumer, `AsyncTaskExecutor`, is not built there
/// either. `boost::context` itself does support Windows - see the PE assembly variants selected in
/// contrib/boost-cmake - so this is about the stack allocator, not about fibers being impossible.
///
/// The declaration stays visible on Windows, because `StackfulCoroutine` names it, and
/// `StackfulCoroutine` is built everywhere: `checkStackSize` asks it for the current coroutine.
/// Nothing constructs a `CoroutineStack` there.
#include <boost/context/stack_context.hpp>

#include <cstddef>
#include <cstdint>

/// This is an implementation of allocator for coroutine stack.
/// The reference implementation is protected_fixedsize_stack from boost::context.
/// This implementation additionally track memory usage. It is the main reason why it is needed.
class CoroutineStack
{
public:
    /// NOTE: If you see random segfaults in CI and stack starts from boost::context::...coroutine...
    /// probably it worth to try to increase stack size for coroutines.
    ///
    /// Current value is just enough for all tests in our CI. It's not selected in some special
    /// way. We will have 80 pages with 4KB page size.
    ///
    static constexpr size_t default_stack_size = 320 * 1024; /// 64KB was not enough for tests

    /// A guard page below the stack turns an overflow of the stack into a fault at the instruction that overflows it.
    /// Without the guard page the frames continue into the memory below the stack, and what fails afterwards
    /// (another query, another thread, with a stack trace that is unrelated or cannot be obtained) does not point to the cause.
    enum class GuardPage : uint8_t
    {
        None,
        /// One more page, allocated below the stack.
        Additional,
        /// The lowest page of the stack, so that the allocation is the same as without the guard page.
        /// A stack of a few pages gets an additional page instead.
        Lowest,
    };

    /// `Additional` in debug and sanitizer builds. In release builds, `Lowest` where the kernel has
    /// `MADV_GUARD_INSTALL`, and `None` where it does not.
    [[nodiscard]] static GuardPage defaultGuardPage();

    /// Address range a coroutine's frames may occupy: the allocation minus the guard page.
    struct Bounds
    {
        const char * lowest = nullptr;
        size_t size = 0;
    };

    explicit CoroutineStack(size_t stack_size_ = default_stack_size);
    CoroutineStack(size_t stack_size_, GuardPage guard_page_);

    boost::context::stack_context allocate();
    void deallocate(boost::context::stack_context & sctx) const;

    /// Empty before the first `allocate`.
    [[nodiscard]] Bounds lastAllocatedBounds() const { return last_allocated_bounds; }

private:
    const size_t stack_size;
    const size_t page_size;
    /// The copies of the allocator that deallocate the stack have it as well.
    const GuardPage guard_page;
    Bounds last_allocated_bounds;
};
