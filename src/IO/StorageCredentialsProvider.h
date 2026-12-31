#pragma once

#include <IO/StorageCredentials.h>
#include <Common/MultiVersion.h>
#include <base/defines.h>

#include <memory>
#include <mutex>

namespace DB
{

/// The current credentials of an object storage, which are replaced with new ones from their source when the storage rejects them.
/// This is the only place that decides when to refresh, so clients of all storages share it, and a policy such as
/// a refresh before the expiration belongs here.
class StorageCredentialsProvider
{
public:
    StorageCredentialsProvider(StorageCredentials initial_credentials, CredentialsSourcePtr source_);

    /// Does not wait for a refresh that is in progress. A request with the old credentials waits for it in `refreshRejected`.
    [[nodiscard]] StorageCredentials get() const;

    /// Changes with every refresh. Take it before the request, to tell in `refreshRejected` which credentials were rejected.
    [[nodiscard]] UInt64 getGeneration() const;

    /// Call it when the storage rejected the credentials of `rejected_generation`. Returns whether to repeat the request, that is,
    /// whether there are newer credentials. Requests them only if no concurrent request did. Exceptions of the source propagate.
    [[nodiscard]] bool refreshRejected(UInt64 rejected_generation);

private:
    struct State
    {
        StorageCredentials credentials;
        UInt64 generation = 0;
    };

    /// Replaced only under `refresh_mutex`.
    MultiVersion<State> state;

    /// Held while the source is asked for new credentials, so that concurrent rejected requests wait for them
    /// instead of asking too. Readers of `state` do not take it.
    std::mutex refresh_mutex;
    const CredentialsSourcePtr source TSA_PT_GUARDED_BY(refresh_mutex);
};

using StorageCredentialsProviderPtr = std::shared_ptr<StorageCredentialsProvider>;

}
