#pragma once

#include <Common/Logger.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/Common.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>

#include <functional>
#include <optional>
#include <type_traits>

namespace DB
{

/// What a read-back tells about a write whose answer was lost.
enum class LostWrite
{
    Applied,
    NotApplied,
    Unclear,
};

/// Repeats the Keeper operations of one catalog call on a new session when the session is lost.
/// All operations of one object share a time budget of a few seconds, so the server answers before the client times out.
class IcebergRESTCatalogKeeperRetries
{
public:
    IcebergRESTCatalogKeeperRetries(const char * name, LoggerPtr log_, zkutil::GetZooKeeper get_zookeeper_);

    /// Returns `f(zookeeper)`. `f` must be safe to repeat.
    template <typename F>
    auto read(F && f)
    {
        std::optional<std::invoke_result_t<F &, const zkutil::ZooKeeperPtr &>> result;
        retries.retryLoop([&] { result.emplace(f(get_zookeeper())); }, [&] { stopIfOutOfTime(); });
        return std::move(*result);
    }

    using ReadBack = std::function<LostWrite(const zkutil::ZooKeeperPtr &)>;

    /// `ZooKeeper::tryMulti` that survives a lost session. Before each retry `read_back` tells if the lost attempt was applied.
    /// A returned conflict code means that this transaction was not applied and never will be.
    /// Throws the exception of the lost attempt if the outcome is unknown.
    Coordination::Error tryMulti(const Coordination::Requests & ops, Coordination::Responses & responses, const ReadBack & read_back);

private:
    void stopIfOutOfTime();

    const LoggerPtr log;
    const zkutil::GetZooKeeper get_zookeeper;
    const Stopwatch watch;
    ZooKeeperRetriesControl retries;
};

}
