#pragma once

#include "config.h"
#if USE_PROMETHEUS_PROTOBUFS

#include <Common/Logger_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <prompb/remote.pb.h>

namespace io::prometheus::write::v2
{
class Request;
}


namespace DB
{
class StorageTimeSeries;

/// Helper class to support the prometheus remote write protocol.
class PrometheusRemoteWriteProtocol : WithMutableContext
{
public:
    PrometheusRemoteWriteProtocol(StoragePtr time_series_storage_, const ContextMutablePtr & context_);
    ~PrometheusRemoteWriteProtocol();

    /// Writes a remote-write 1.0 request.
    void write(
        const google::protobuf::RepeatedPtrField<prometheus::TimeSeries> & time_series,
        const google::protobuf::RepeatedPtrField<prometheus::MetricMetadata> & metrics_metadata);

    /// How many samples of a remote-write 2.0 request are written: the response tells it to the sender.
    struct WrittenCounts
    {
        size_t samples = 0;
        size_t histograms = 0;
        /// The histogram samples which are not written because the table stores no histograms.
        size_t dropped_histograms = 0;
    };

    /// Writes a remote-write 2.0 request. Throws `BAD_ARGUMENTS` and writes nothing if the request is invalid
    /// or has something a `TimeSeries` table doesn't store: exemplars, start timestamps.
    WrittenCounts write(const io::prometheus::write::v2::Request & request);

private:
    std::shared_ptr<StorageTimeSeries> time_series_storage;
    LoggerPtr log;
};

}

#endif
