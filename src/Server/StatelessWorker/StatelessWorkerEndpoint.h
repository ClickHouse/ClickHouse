#pragma once

#include <Interpreters/InterserverIOHandler.h>
#include <boost/noncopyable.hpp>
#include <base/types.h>

namespace DB
{

class StatelessTaskExecutor;

/// Endpoint for serving merge requests.
class StatelessWorkerEndpoint final : public InterserverIOEndpoint, private boost::noncopyable
{
public:
    StatelessWorkerEndpoint(size_t max_threads, size_t max_free_threads, size_t queue_size);
    ~StatelessWorkerEndpoint() override;

    std::string getId(const std::string & path) const override;
    void processQuery(const String & principal, const HTMLForm & params, ReadBufferPtr body, WriteBuffer & out, HTTPServerResponse & response) override;
    void shutdown();

private:
    const std::string endpoint_name;
    LoggerPtr log;
    std::shared_ptr<StatelessTaskExecutor> task_runner;
};

}
