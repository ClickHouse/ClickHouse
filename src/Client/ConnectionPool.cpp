#include <Client/ConnectionPool.h>
#include <Core/Settings.h>
#include <IO/WriteHelpers.h>

#include <boost/functional/hash.hpp>


namespace DB
{
namespace Setting
{
    extern const SettingsMilliseconds connection_pool_max_wait_ms;
}

IConnectionPool::IConnectionPool(String host_, UInt16 port_, String default_database_, Priority config_priority_)
    : host(std::move(host_)), port(port_), address(host + ":" + toString(port_)), default_database(std::move(default_database_)), config_priority(config_priority_)
{
}

ConnectionPool::ConnectionPool(
    unsigned max_connections_,
    const String & host_,
    UInt16 port_,
    const String & default_database_,
    const String & user_,
    std::string_view password_,
    const String & proto_send_chunked_,
    const String & proto_recv_chunked_,
    const String & quota_key_,
    const String & cluster_,
    std::string_view cluster_secret_,
    const String & client_name_,
    Protocol::Compression compression_,
    Protocol::Secure secure_,
    const String & bind_host_,
    Priority config_priority_,
    Connection::SocketFactory socket_factory_)
    : IConnectionPool(host_, port_, default_database_, config_priority_)
    , Base(max_connections_, getLogger("ConnectionPool (" + host_ + ":" + toString(port_) + ")"), /* pool_outlives_query_ = */ true)
    , user(user_)
    , password(password_)
    , proto_send_chunked(proto_send_chunked_)
    , proto_recv_chunked(proto_recv_chunked_)
    , quota_key(quota_key_)
    , cluster(cluster_)
    , cluster_secret(cluster_secret_)
    , client_name(client_name_)
    , compression(compression_)
    , secure(secure_)
    , bind_host(bind_host_)
    , socket_factory(std::move(socket_factory_))
{
}

std::string ConnectionPool::getDescription() const
{
    return host + ":" + toString(port);
}


ConnectionPoolPtr ConnectionPoolFactory::get(
    unsigned max_connections,
    const String & host,
    UInt16 port,
    const String & default_database,
    const String & user,
    std::string_view password,
    const String & proto_send_chunked,
    const String & proto_recv_chunked,
    const String & quota_key,
    const String & cluster,
    std::string_view cluster_secret,
    const String & client_name,
    Protocol::Compression compression,
    Protocol::Secure secure,
    const String & bind_host,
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

IConnectionPool::Entry ConnectionPool::get(const DB::ConnectionTimeouts& timeouts, const DB::Settings& settings)
{
    Entry entry = getUnchecked(timeouts, settings);
    entry->forceConnected(timeouts);
    return entry;
}

IConnectionPool::Entry ConnectionPool::getUnchecked(const DB::ConnectionTimeouts&, const DB::Settings& settings)
{
    /// `connection_pool_max_wait_ms` documents 0 as an infinite timeout and is unsigned, so a
    /// negative value cannot be written. `PoolBase::get` spells "infinite" as a negative timeout,
    /// hence the translation: without it 0 selects a zero-length wait and the retry loop spins.
    const Int64 wait_ms = settings[Setting::connection_pool_max_wait_ms].totalMilliseconds();
    return Base::get(wait_ms > 0 ? wait_ms : -1);
}

}
