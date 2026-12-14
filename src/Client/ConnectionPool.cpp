#include <Client/ConnectionPool.h>
#include <Common/Exception.h>
#include <Core/Settings.h>
#include <IO/WriteHelpers.h>

#include <boost/functional/hash.hpp>


namespace DB
{
namespace Setting
{
    extern const SettingsMilliseconds connection_pool_max_wait_ms;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

IConnectionPool::IConnectionPool(String host_, UInt16 port_, String default_database_, Priority config_priority_)
    : host(host_), port(port_), address(host + ":" + toString(port_)), default_database(std::move(default_database_)), config_priority(config_priority_)
{
}

ForbiddenConnectionPool::ForbiddenConnectionPool(
    String host_, UInt16 port_, String default_database_, Priority config_priority_, String reason_)
    : IConnectionPool(std::move(host_), port_, std::move(default_database_), config_priority_)
    , reason(std::move(reason_))
{
}

IConnectionPool::Entry ForbiddenConnectionPool::get(const ConnectionTimeouts &)
{
    throwForbidden();
}

IConnectionPool::Entry ForbiddenConnectionPool::get(const ConnectionTimeouts &, const Settings &)
{
    throwForbidden();
}

IConnectionPool::Entry ForbiddenConnectionPool::getUnchecked(const ConnectionTimeouts &, const Settings &)
{
    throwForbidden();
}

void ForbiddenConnectionPool::throwForbidden() const
{
    throw Exception::createRuntime(ErrorCodes::BAD_ARGUMENTS, reason);
}

Poco::Timespan::TimeDiff connectionPoolMaxWaitMilliseconds(const Settings & settings)
{
    /// `connection_pool_max_wait_ms` documents 0 as an infinite timeout and is unsigned, so a
    /// negative value cannot be written. `PoolBase::get` spells "infinite" as a negative timeout,
    /// hence the translation: without it 0 selects a zero-length wait and the retry loop spins.
    const Int64 wait_ms = settings[Setting::connection_pool_max_wait_ms].totalMilliseconds();
    return wait_ms > 0 ? wait_ms : -1;
}


ConnectionPoolPtr ConnectionPoolFactory::get(
    unsigned max_connections,
    String host,
    UInt16 port,
    String default_database,
    String user,
    std::string_view password,
    String proto_send_chunked,
    String proto_recv_chunked,
    String quota_key,
    String cluster,
    std::string_view cluster_secret,
    String client_name,
    Protocol::Compression compression,
    Protocol::Secure secure,
    String bind_host,
    Priority priority)
{
    Key key{
        max_connections, host, port, default_database, user, SecretString(password), proto_send_chunked, proto_recv_chunked, quota_key, cluster, SecretString(cluster_secret), client_name, compression, secure, bind_host, priority};

    std::lock_guard lock(mutex);
    auto [it, inserted] = pools.emplace(key, ConnectionPoolPtr{});
    if (!inserted)
        if (auto res = it->second.lock())
            return res;

    ConnectionPoolPtr ret
    {
        new ConnectionPool(
            max_connections,
            host,
            port,
            default_database,
            user,
            password,
            proto_send_chunked,
            proto_recv_chunked,
            quota_key,
            cluster,
            cluster_secret,
            client_name,
            compression,
            secure,
           bind_host,
            priority),
        [key, this](auto ptr)
        {
            {
                std::lock_guard another_lock(mutex);
                pools.erase(key);
            }
            delete ptr;
        }
    };
    it->second = ConnectionPoolWeakPtr(ret);
    return ret;
}

size_t ConnectionPoolFactory::KeyHash::operator()(const ConnectionPoolFactory::Key & k) const
{
    using boost::hash_combine;
    using boost::hash_value;
    size_t seed = 0;
    hash_combine(seed, hash_value(k.max_connections));
    hash_combine(seed, hash_value(k.host));
    hash_combine(seed, hash_value(k.port));
    hash_combine(seed, hash_value(k.default_database));
    hash_combine(seed, hash_value(k.user));
    hash_combine(seed, hash_value(std::string_view(k.password)));
    hash_combine(seed, hash_value(k.cluster));
    hash_combine(seed, hash_value(std::string_view(k.cluster_secret)));
    hash_combine(seed, hash_value(k.client_name));
    hash_combine(seed, hash_value(k.compression));
    hash_combine(seed, hash_value(k.secure));
    hash_combine(seed, hash_value(k.bind_host));
    hash_combine(seed, hash_value(k.priority.value));
    return seed;
}


ConnectionPoolFactory & ConnectionPoolFactory::instance()
{
    static ConnectionPoolFactory ret;
    return ret;
}

}
