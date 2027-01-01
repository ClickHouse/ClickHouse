#pragma once

#include <IO/StorageCredentials.h>
#include <Common/Logger_fwd.h>
#include <Common/MultiVersion.h>
#include <base/defines.h>

#include <chrono>
#include <functional>
#include <memory>
#include <mutex>

namespace DB
{

/// The current credentials of an object storage, which are replaced with new ones from their source:
/// - ahead of their expiration, if it is known. One request asks the source, and the others keep using the current credentials;
/// - after the storage rejects them. All requests that were rejected wait for the new ones.
/// Only a rejection means that the credentials are not valid. The expiration is a hint that lets most requests avoid it,
/// so a failed refresh ahead of the expiration does not fail the request.
/// This is the only place that decides when to refresh, so clients of all storages share it.
class StorageCredentialsProvider
{
public:
    using TimePoint = std::chrono::system_clock::time_point;
    using Clock = std::function<TimePoint()>;

    StorageCredentialsProvider(
        StorageCredentials initial_credentials, CredentialsSourcePtr source_, Clock clock_ = std::chrono::system_clock::now);

    /// The credentials for a request. Refreshes them first if they expire soon. Does not wait for a refresh of another request:
    /// if the old credentials get rejected, `refreshRejected` waits for it.
    [[nodiscard]] StorageCredentials get();

    /// Changes with every refresh. Take it before the request, to tell in `refreshRejected` which credentials were rejected.
    [[nodiscard]] UInt64 getGeneration() const;

    /// Call it when the storage rejected the credentials of `rejected_generation`. Returns whether to repeat the request, that is,
    /// whether there are newer credentials. Requests them only if no concurrent request did. Exceptions of the source propagate.
    [[nodiscard]] bool refreshRejected(UInt64 rejected_generation);

private:
    struct State
    {
        State(StorageCredentials credentials_, UInt64 generation_, TimePoint now);

        const StorageCredentials credentials;
        const UInt64 generation;
        /// When to refresh ahead of the expiration. `TimePoint::max` if never.
        const TimePoint refresh_at;
    };

    void refreshIfExpiresSoon();
    [[nodiscard]] bool expiresSoon() const;

    /// Returns whether the source gave new credentials.
    [[nodiscard]] bool refresh() TSA_REQUIRES(refresh_mutex);

    const Clock clock;

    /// Replaced only under `refresh_mutex`.
    MultiVersion<State> state;

    /// Held while the source is asked for new credentials, so that concurrent rejected requests wait for them
    /// instead of asking too. Readers of `state` do not take it.
    std::mutex refresh_mutex;
    const CredentialsSourcePtr source TSA_PT_GUARDED_BY(refresh_mutex);

    const LoggerPtr log;
};

using StorageCredentialsProviderPtr = std::shared_ptr<StorageCredentialsProvider>;

}
