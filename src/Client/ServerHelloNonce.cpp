#include <Client/ServerHelloNonce.h>

#include <Common/UnorderedMapWithMemoryTracking.h>

#include <mutex>


namespace DB
{

namespace
{

/// The mutex and the map are never destroyed: a connection can still be closing when static objects are destroyed at exit.

std::mutex & getMutex()
{
    static auto * mutex = new std::mutex;
    return *mutex;
}

/// Two connections can get the same nonce, so each one is counted.
UnorderedMapWithMemoryTracking<UInt64, size_t> & getCounts()
{
    static auto * counts = new UnorderedMapWithMemoryTracking<UInt64, size_t>;
    return *counts;
}

}

ServerHelloNonce::ServerHelloNonce(UInt64 nonce_)
    : nonce(nonce_)
{
    std::lock_guard lock(getMutex());
    ++getCounts()[nonce];
}

ServerHelloNonce::~ServerHelloNonce()
{
    std::lock_guard lock(getMutex());
    auto & counts = getCounts();
    auto it = counts.find(nonce);
    if (--it->second == 0)
        counts.erase(it);
}

bool ServerHelloNonce::isRegistered(UInt64 nonce)
{
    std::lock_guard lock(getMutex());
    return getCounts().contains(nonce);
}

}
