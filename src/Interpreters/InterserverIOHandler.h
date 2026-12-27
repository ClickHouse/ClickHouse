#pragma once

#include <Interpreters/InterserverCredentials.h>
#include <Common/ActionBlocker.h>
#include <Common/Exception.h>
#include <Common/SharedMutex.h>
#include <IO/ReadBuffer.h>
#include <base/types.h>

#include <map>
#include <mutex>

namespace zkutil
{
    class ZooKeeper;
    using ZooKeeperPtr = std::shared_ptr<ZooKeeper>;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int DUPLICATE_INTERSERVER_IO_ENDPOINT;
}

class HTMLForm;
class HTTPServerRequest;
class HTTPServerResponse;
class ReadBuffer;
class WriteBuffer;

/** Query processor from other servers.
  */
class InterserverIOEndpoint
{
public:
    virtual std::string getId(const std::string & path) const = 0;
    /// Called for every request before `processQuery`. Throws `REQUIRED_PASSWORD` to reject the request.
    /// Returns the authenticated principal, which is empty for the interserver Basic credentials.
    virtual String authenticate(const HTTPServerRequest & request, const InterserverCredentials * server_credentials) const
    {
        InterserverCredentials::checkBasicAuthentication(request, server_credentials);
        return {};
    }

    /// `principal` is the result of `authenticate`.
    virtual void processQuery(const String & principal, const HTMLForm & params, ReadBufferPtr body, WriteBuffer & out, HTTPServerResponse & response) = 0;

    virtual ~InterserverIOEndpoint() = default;

    /// You need to stop the data transfer if blocker is activated.
    ActionBlocker blocker;
    SharedMutex rwlock;
};

using InterserverIOEndpointPtr = std::shared_ptr<InterserverIOEndpoint>;


/** Here you can register a service that processes requests from other servers.
  * Used to transfer chunks in ReplicatedMergeTree.
  */
class InterserverIOHandler
{
public:
    void addEndpoint(const String & name, InterserverIOEndpointPtr endpoint)
    {
        std::lock_guard lock(mutex);
        bool inserted = endpoint_map.try_emplace(name, std::move(endpoint)).second;
        if (!inserted)
            throw Exception(ErrorCodes::DUPLICATE_INTERSERVER_IO_ENDPOINT, "Duplicate interserver IO endpoint: {}", name);
    }

    bool removeEndpointIfExists(const String & name)
    {
        std::lock_guard lock(mutex);
        return endpoint_map.erase(name);
    }

    /// Non-throwing `getEndpoint`: returns nullptr if no endpoint is registered under `name`.
    InterserverIOEndpointPtr tryGetEndpoint(const String & name) const
    {
        std::lock_guard lock(mutex);
        auto it = endpoint_map.find(name);
        return it == endpoint_map.end() ? nullptr : it->second;
    }

private:
    using EndpointMap = std::map<String, InterserverIOEndpointPtr>;

    EndpointMap endpoint_map;
    mutable std::mutex mutex;
};

}
