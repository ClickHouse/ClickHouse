#include <Server/IcebergRESTCatalog/IcebergRESTCatalogKeeperRetries.h>

#include <Common/Exception.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/logger_useful.h>
#include <base/EnumReflection.h>

namespace DB
{

namespace
{

constexpr UInt64 MAX_RETRIES = 10;
constexpr UInt64 INITIAL_BACKOFF_MS = 100;
constexpr UInt64 MAX_BACKOFF_MS = 1000;
constexpr UInt64 MAX_RETRY_TIME_MS = 8000;

}

IcebergRESTCatalogKeeperRetries::IcebergRESTCatalogKeeperRetries(
    const char * name, LoggerPtr log_, zkutil::GetZooKeeper get_zookeeper_)
    : log(std::move(log_))
    , get_zookeeper(std::move(get_zookeeper_))
    , retries(name, log, ZooKeeperRetriesInfo(MAX_RETRIES, INITIAL_BACKOFF_MS, MAX_BACKOFF_MS, /*query_status_=*/ nullptr))
{
}

void IcebergRESTCatalogKeeperRetries::stopIfOutOfTime()
{
    if (watch.elapsedMilliseconds() >= MAX_RETRY_TIME_MS)
        retries.stopRetries();
}

Coordination::Error IcebergRESTCatalogKeeperRetries::tryMulti(
    const Coordination::Requests & ops, Coordination::Responses & responses, const ReadBack & read_back)
{
    std::exception_ptr lost_session;
    auto code = Coordination::Error::ZOK;

    const auto give_up = [&]
    {
        retries.stopRetries();
        std::rethrow_exception(lost_session);
    };

    const auto lost_write_applied = [&](const zkutil::ZooKeeperPtr & zookeeper)
    {
        const auto state = read_back(zookeeper);
        LOG_INFO(log, "Outcome of a lost Keeper transaction: {}", state);
        if (state == LostWrite::Unclear)
            give_up();
        return state == LostWrite::Applied;
    };

    const auto attempt = [&]
    {
        const auto zookeeper = get_zookeeper();
        if (lost_session && lost_write_applied(zookeeper))
        {
            code = Coordination::Error::ZOK;
            return;
        }

        try
        {
            code = zookeeper->tryMulti(ops, responses);
        }
        catch (const zkutil::KeeperException & e)
        {
            if (Coordination::isHardwareError(e.code))
                lost_session = std::current_exception();
            throw;
        }

        if (code == Coordination::Error::ZOK || !lost_session)
            return;

        /// Keeper can apply the lost attempt after the read-back above. Then this conflict is with our own write.
        if (lost_write_applied(zookeeper))
            code = Coordination::Error::ZOK;
        /// Only a changed version rules out the lost attempt for good. After another conflict Keeper could still apply it later.
        else if (code != Coordination::Error::ZBADVERSION)
            give_up();
    };

    try
    {
        retries.retryLoop(attempt, [&] { stopIfOutOfTime(); });
    }
    catch (...)
    {
        if (!lost_session)
            throw;
        /// Whatever failed later, the outcome of the lost attempt is unknown.
        tryLogCurrentException(log, "The outcome of a Keeper transaction is unknown because its session was lost", LogsLevel::warning);
        std::rethrow_exception(lost_session);
    }
    return code;
}

}
