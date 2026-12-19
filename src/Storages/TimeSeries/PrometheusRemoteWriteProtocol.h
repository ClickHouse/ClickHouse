#pragma once

#include "config.h"
#if USE_PROMETHEUS_PROTOBUFS

#include <Common/Logger_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>

#include <string_view>


namespace DB
{
class StorageTimeSeries;

/// Helper class to support the prometheus remote write protocol.
class PrometheusRemoteWriteProtocol : WithMutableContext
{
public:
    PrometheusRemoteWriteProtocol(StoragePtr time_series_storage_, const ContextMutablePtr & context_);
    ~PrometheusRemoteWriteProtocol();

    /// Writes a request: `body` is a serialized message `prometheus.WriteRequest`.
    /// Throws `BAD_ARGUMENTS` if `body` is not such a message.
    void write(std::string_view body);

private:
    std::shared_ptr<StorageTimeSeries> time_series_storage;
    LoggerPtr log;
};

}

#endif
