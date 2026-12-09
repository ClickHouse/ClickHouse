#pragma once

#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>
#include <Common/Logger.h>
#include <Common/Stopwatch.h>

#include <atomic>
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>


namespace DB
{

/// The state of the build of one set from a subquery, which the processors that fill the set share: a
/// `CreatingSetsTransform`, which fills the set alone, or the `AdaptiveCreatingSetsTransform` of each stream
/// of a parallel build. The first processor to work starts the build (`start`), which takes the set from the
/// prepared sets cache when another thread has built it or builds it. Each processor counts the rows of its
/// stream. The processor that finishes the set completes the build (`completeSet`), and a processor that
/// fails gives its exception to the threads that wait for the set in the cache (`setException`). A build that
/// is abandoned gives them no set, so that they build it again.
class SetBuildState
{
public:
    /// Gives `spill_settings` to the local set after the cache lookup selects it for building.
    SetBuildState(
        SetAndKeyPtr set_and_key_,
        PreparedSetsCachePtr prepared_sets_cache_,
        bool recoverable_build_,
        SetSpillSettings spill_settings_);

    ~SetBuildState();

    /// Starts the build, for the first processor that calls it, and waits until it has started for the
    /// others. It takes the set from the cache when another thread has built it or builds it, and otherwise
    /// prepares the set of this query to be filled.
    void start();

    /// Whether the processors fill the set of this query. Otherwise the set has only an external table to
    /// fill, or it comes from the cache. It is known after `start`.
    [[nodiscard]] bool buildsSet() const { return set_and_key->set && !set_from_cache; }

    /// Whether another thread built the set. It is known after `start`.
    [[nodiscard]] bool isSetFromCache() const { return set_from_cache; }

    /// Gives the set its keys with `finish_set`, and the set to the threads that wait for it in the cache.
    /// Returns false when the build is abandoned instead.
    [[nodiscard]] bool completeSet(const std::function<void()> & finish_set);

    /// Gives the exception of a failed build to the threads that wait for the set in the cache.
    void setException(std::exception_ptr exception);

    /// Logs how the subquery ended: the set from the cache, the keys of the set and the rows of the external
    /// table, or an empty result.
    void logResult() const;

    const SetAndKeyPtr set_and_key;
    /// The rows that the processors read, for the log.
    std::atomic<UInt64> read_rows{0};

private:
    /// Asks the cache for the set. Either another thread has built the set or builds it, and the set of this
    /// query becomes that one, or this build gets the promise to give the set to the cache.
    void findInCacheOrPromiseToBuild();

    const PreparedSetsCachePtr prepared_sets_cache;
    /// See `CreatingSetStep::recoverable_build`.
    const bool recoverable_build;
    SetSpillSettings spill_settings;

    /// The time since the build started, for the log.
    Stopwatch watch;
    /// Whether another thread built the set. `start` decides it.
    bool set_from_cache = false;

    /// Protects `started` and the promise, which a processor that fails gives an exception while another
    /// completes the set.
    std::mutex mutex;
    bool started = false;
    std::optional<std::promise<SetPtr>> promise_to_build;

    LoggerPtr log = getLogger("CreatingSetsTransform");
};

}
