#include <Client/ThisServerHelloNonces.h>

#include <Common/UnorderedMapWithMemoryTracking.h>

#include <mutex>


namespace DB
{

namespace
{

struct Registry
{
    std::mutex mutex;
    /// Two connections can get the same nonce, so each one is counted.
    UnorderedMapWithMemoryTracking<UInt64, size_t> counts;
};

Registry & getRegistry()
{
    /// Never destroyed: a connection can still be closing when static objects are destroyed at exit.
    static Registry * registry = new Registry;
    return *registry;
}

}

ThisServerHelloNonces::Registration::Registration(UInt64 nonce_)
    : nonce(nonce_)
{
    auto & registry = getRegistry();
    std::lock_guard lock(registry.mutex);
    ++registry.counts[nonce];
}

ThisServerHelloNonces::Registration::~Registration()
{
    auto & registry = getRegistry();
    std::lock_guard lock(registry.mutex);
    auto it = registry.counts.find(nonce);
    if (--it->second == 0)
        registry.counts.erase(it);
}

bool ThisServerHelloNonces::contains(UInt64 nonce)
{
    auto & registry = getRegistry();
    std::lock_guard lock(registry.mutex);
    return registry.counts.contains(nonce);
}

}
