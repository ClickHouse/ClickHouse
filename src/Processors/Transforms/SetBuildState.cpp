#include <Processors/Transforms/SetBuildState.h>

#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadStatus.h>
#include <Common/logger_useful.h>

#include <chrono>


namespace ProfileEvents
{
    extern const Event SetsBuiltFromSubquery;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_EXCEPTION;
}

namespace FailPoints
{
    extern const char prepared_sets_build_ordered_set_inplace_fail[];
}

SetBuildState::SetBuildState(
    SetAndKeyPtr set_and_key_,
    PreparedSetsCachePtr prepared_sets_cache_,
    bool recoverable_build_,
    SetSpillSettings spill_settings_)
    : set_and_key(std::move(set_and_key_))
    , prepared_sets_cache(std::move(prepared_sets_cache_))
    , recoverable_build(recoverable_build_)
    , spill_settings(std::move(spill_settings_))
{
}

SetBuildState::~SetBuildState()
{
    if (promise_to_build)
    {
        /// An unfulfilled promise means the build was abandoned, not that it failed: publish the
        /// retryable "no set" outcome. `setException` resets the promise after storing a real error.
        try
        {
            promise_to_build->set_value(nullptr);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to set_value for promise");
        }
    }
}

void SetBuildState::start()
{
    std::lock_guard lock(mutex);
    watch.restart();

    /// Lookup the set in the cache if we don't need to build table.
    if (prepared_sets_cache && !set_and_key->external_table)
        findInCacheOrPromiseToBuild();

    if (!buildsSet())
        return;

    LOG_TRACE(log, "Creating set, key: {}", set_and_key->key);
    set_and_key->set->setSpillSettings(std::move(spill_settings));
    set_and_key->spill_state->bind(set_and_key->set);
}

bool SetBuildState::completeSet(const std::function<void()> & finish_set)
{
    /// Simulate a silent in-place build failure: stop as if the pipeline never reached `generate`, leaving the set
    /// not created (as a subquery timeout with `overflow_mode = 'break'` does). Only a recoverable build may be
    /// abandoned, and the check precedes the injection so another build cannot spend the one shot.
    if (recoverable_build)
    {
        fiu_do_on(FailPoints::prepared_sets_build_ordered_set_inplace_fail,
        {
            return false;
        });
    }

    finish_set();
    ProfileEvents::increment(ProfileEvents::SetsBuiltFromSubquery);

    std::lock_guard lock(mutex);
    if (promise_to_build)
    {
        promise_to_build->set_value(set_and_key->set);
        promise_to_build.reset();
    }
    return true;
}

void SetBuildState::setException(std::exception_ptr exception)
{
    std::lock_guard lock(mutex);
    if (!promise_to_build)
        return;

    try
    {
        /// Cancellation abandons this task's build so another task can retry it.
        if (CurrentThread::isInitialized() && CurrentThread::get().isQueryCanceled())
            promise_to_build->set_value(nullptr);
        else
            promise_to_build->set_exception(exception);
        promise_to_build.reset();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to set_exception for promise");
    }
}

void SetBuildState::logResult() const
{
    auto seconds = static_cast<double>(watch.elapsedNanoseconds()) / 1e9;
    const UInt64 rows = read_rows;

    if (set_from_cache)
    {
        LOG_DEBUG(log, "Got set from cache in {:.3f} sec.", seconds);
    }
    else if (rows != 0)
    {
        if (set_and_key->set)
            LOG_DEBUG(log, "Created Set with {} entries from {} rows in {:.3f} sec.", set_and_key->set->getTotalRowCount(), rows, seconds);
        if (set_and_key->external_table)
            LOG_DEBUG(log, "Created Table with {} rows in {:.3f} sec.", rows, seconds);
    }
    else
    {
        LOG_DEBUG(log, "Subquery has empty result.");
    }
}

void SetBuildState::findInCacheOrPromiseToBuild()
{
    /// Try to find the set in the cache and wait for it to be built.
    /// Retry if the set from cache fails to be built.
    while (true)
    {
        try
        {
            /// A cancelled task must not take over an abandoned build.
            CurrentThread::checkIfNotCancelled();
            auto from_cache = prepared_sets_cache->findOrPromiseToBuild(set_and_key->key);
            if (from_cache.index() == 0)
            {
                LOG_TRACE(log, "Building set, key: {}", set_and_key->key);
                promise_to_build = std::move(std::get<0>(from_cache));
            }
            else
            {
                LOG_TRACE(log, "Waiting for set to be built by another thread, key: {}", set_and_key->key);
                SharedSet set_built_by_another_thread = std::move(std::get<1>(from_cache));
                while (set_built_by_another_thread.wait_for(std::chrono::milliseconds(100)) != std::future_status::ready)
                    CurrentThread::checkIfNotCancelled();
                const SetPtr & ready_set = set_built_by_another_thread.get();

                /// The set may have become ready after this task was cancelled.
                CurrentThread::checkIfNotCancelled();
                if (!ready_set)
                {
                    LOG_TRACE(log, "Failed to use set from cache, key: {}", set_and_key->key);
                    continue;
                }

                set_and_key->set = ready_set;
                set_from_cache = true;
            }
            break;
        }
        /// Exception that is thrown by the shared_future::get() is shared across all waiters and cannot be modified from multiple threads.
        /// Re-create exception to allow later concurrent modify (i.e. addMessage() during pipeline execution)
        ///
        /// Note, that findOrPromiseToBuild() can also call shared_future::get()
        catch (const Exception & e)
        {
            throw Exception(e);
        }
        catch (...)
        {
            throw Exception::createRuntime(ErrorCodes::UNKNOWN_EXCEPTION, getExceptionMessage(std::current_exception(), /* with_stacktrace= */ false));
        }
    }
}

}
