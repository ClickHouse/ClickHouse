#pragma once

/// Convenience header that provides ThreadGroupSwitcher and getCurrentThreadGroup
/// without pulling in the full CurrentThread.h (which includes ThreadStatus.h).

#include <functional>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>
#include <boost/core/noncopyable.hpp>
#include <Common/ServerOwnedMemory.h>
#include <Common/setThreadName.h>

namespace DB
{

class ThreadGroup;
using ThreadGroupPtr = std::shared_ptr<ThreadGroup>;

class ThreadStatus;

/// Returns the thread group of the current thread, or nullptr if not attached.
/// This is equivalent to CurrentThread::getGroup() but avoids including CurrentThread.h.
ThreadGroupPtr getCurrentThreadGroup();

/// Whether the current thread has a `ThreadStatus`, so that it can attach to a group.
bool hasThreadStatus();

/**
 * RAII wrapper that switches the thread group and the thread name for the duration of a scope.
 *
 * Typically used for inheriting thread group when scheduling tasks on a thread pool, see `attachedJob`.
 */
class ThreadGroupSwitcher : private boost::noncopyable
{
public:
    /// thread_group_: nullptr or the current group means no group switch.
    /// thread_name: UNKNOWN means no rename.
    /// allow_existing_group:
    ///  * If false, asserts that the thread is not already attached to a different group.
    ///    Use this when running a task in a thread pool.
    ///  * If true, remembers the current group and restores it in the destructor.
    ThreadGroupSwitcher(ThreadGroupPtr thread_group_, ThreadName thread_name, bool allow_existing_group = false) noexcept;
    ~ThreadGroupSwitcher();

private:
    void restorePrevThreadName() noexcept;

    ThreadStatus * prev_thread = nullptr;
    ThreadGroupPtr prev_thread_group;
    ThreadGroupPtr thread_group;
    std::optional<ThreadNamePair> prev_thread_name;
};


/// A job of a thread pool with its name: the pool names the span of the job in the trace after it.
struct NamedJob
{
    ThreadName name;
    std::function<void()> function;
};

/// A pool job that runs `f` attached to the thread group of the scheduling thread, like
///   pool->scheduleOrThrow(attachedJob(ThreadName::X, [captures] { ... }));
/// `f` is destroyed attached as well, so what it captured is released by the query it belongs to, also when the job is
/// dropped without running. The job and its state are the server's, so they cost no query memory themselves.
template <typename F>
auto attachedJob(ThreadName thread_name, F && f)
{
    struct State
    {
        ThreadGroupPtr thread_group;
        std::optional<std::decay_t<F>> f;
        ThreadName thread_name{};

        ~State()
        {
            /// Not run: dropped by the pool, or after a failed schedule on the scheduling thread, where this does nothing.
            /// A thread without a `ThreadStatus` cannot attach, and releases it as it is.
            if (!f || !hasThreadStatus())
                return;
            ThreadGroupSwitcher switcher(std::move(thread_group), thread_name, /*allow_existing_group=*/ true);
            f.reset();
        }
    };
    auto job_state = std::allocate_shared<State>(ServerOwnedAllocator<State>{}, getCurrentThreadGroup(), std::forward<F>(f), thread_name);
    return NamedJob{thread_name, makeServerOwnedJob([state = std::move(job_state)]
    {
        ThreadGroupSwitcher switcher(std::move(state->thread_group), state->thread_name);
        auto local = std::move(*state->f);
        state->f.reset();
        local();
    })};
}

}
