#pragma once

#include "config.h"
#if USE_PROMETHEUS_PROTOBUFS

#include <Common/Logger_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <prompb/remote.pb.h>


namespace DB
{
class StorageTimeSeries;

/// Helper class to support the prometheus remote write protocol.
/// The elements of a `WriteRequest` are added one by one as the request is parsed, so that only the block to insert
/// is built from them and the whole request is never held as protobuf messages.
class PrometheusRemoteWriteProtocol : WithMutableContext
{
public:
    PrometheusRemoteWriteProtocol(StoragePtr time_series_storage_, const ContextMutablePtr & context_);
    ~PrometheusRemoteWriteProtocol();

    /// Adds an element of the field `timeseries` of the request.
    void addTimeSeries(const prometheus::TimeSeries & time_series);

    /// Adds an element of the field `metadata` of the request.
    void addMetricMetadata(const prometheus::MetricMetadata & metric_metadata);

    /// Writes what was added.
    void write();

private:
    struct Request;

    std::shared_ptr<StorageTimeSeries> time_series_storage;
    LoggerPtr log;
    std::unique_ptr<Request> request;
};

}

#endif
