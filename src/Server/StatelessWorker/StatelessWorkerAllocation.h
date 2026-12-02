#pragma once

#include <cstdint>
#include <string>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <vector>
#include <boost/core/noncopyable.hpp>
#include <base/types.h>
#include <Common/MapWithMemoryTracking.h>
#include <base/defines.h>
#include <Server/StatelessWorker/StatelessWorkerAllocation_fwd.h>
#include <Server/StatelessWorker/IStatelessWorkersProvider.h>

namespace DB
{

class DiscoveryStatelessWorkersProvider;
class StaticStatelessWorkersProvider;

/// How to reach one stateless worker: `stateless_worker_port` for task dispatch and
/// `streaming_exchange_port` for exchange streams; zero means the server default.
struct StatelessWorkerAddress
{
    std::string host;
    uint16_t stateless_worker_port = 0;
    uint16_t streaming_exchange_port = 0;
    /// Empty when the worker reported no versions.
    StatelessWorkerProtocolVersions protocol_versions;
};

/// What the workers of an allocation can run, checked once per allocation.
struct StatelessWorkersCompatibility
{
    /// Why the workers cannot run this server's tasks; empty when they can.
    std::string incompatibility;
    /// The serialization version to write for every query plan step.
    MapWithMemoryTracking<std::string, UInt64, std::less<>> plan_step_versions;
};

/// Per-query RAII handle over the workers a provider handed out; the destructor returns them to
/// the provider. Holds the worker addresses for the caller to dial.
class StatelessWorkerAllocation : private boost::noncopyable
{
public:
    ~StatelessWorkerAllocation();

    [[nodiscard]] const std::vector<StatelessWorkerAddress> & getAddresses() const { return addresses; }

    /// The token to present when dialing the workers, read from the provider on every call so a rotated
    /// token is picked up. Empty for a static allocation.
    [[nodiscard]] std::string getAuthToken() const;

    bool reportsProtocolVersions() const;

    /// Calls `check` on the first call and returns its cached result afterwards.
    StatelessWorkersCompatibility getCompatibility(const std::function<StatelessWorkersCompatibility()> & check) const;
    /// The cached result, if `getCompatibility` was called.
    std::optional<StatelessWorkersCompatibility> tryGetCompatibility() const;

private:
    friend class DiscoveryStatelessWorkersProvider;
    friend class StaticStatelessWorkersProvider;
    StatelessWorkerAllocation(
        StatelessWorkersProviderPtr provider_,
        std::vector<std::string> worker_ids_,
        std::vector<StatelessWorkerAddress> addresses_);

    StatelessWorkersProviderPtr provider;
    std::vector<std::string> worker_ids;     /// For release() -> provider refcounts
    std::vector<StatelessWorkerAddress> addresses; /// For getAddresses() -> caller
    mutable std::mutex compatibility_mutex;
    mutable std::optional<StatelessWorkersCompatibility> compatibility TSA_GUARDED_BY(compatibility_mutex);
};

}
