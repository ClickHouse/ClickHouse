#pragma once

#include "config.h"
#if USE_PROMETHEUS_PROTOBUFS

#include <Common/Logger_fwd.h>
#include <Core/Block_fwd.h>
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

    void write(
        const google::protobuf::RepeatedPtrField<prometheus::TimeSeries> & time_series,
        const google::protobuf::RepeatedPtrField<prometheus::MetricMetadata> & metrics_metadata);

    struct WrittenCounts
    {
        size_t samples = 0;
        size_t histograms = 0;
        /// Not written, the table stores no histograms.
        size_t dropped_histograms = 0;
        /// Not written, a `TimeSeries` table stores no exemplars.
        size_t dropped_exemplars = 0;
    };

    /// Writes a remote-write 2.0 request.
    /// Sets `insert_started` before the insert. An insert which fails can leave a part of the request in the table.
    WrittenCounts write(const io::prometheus::write::v2::Request & request, bool & insert_started);

private:
    void insert(
        Block block, size_t num_time_series, size_t num_metrics_metadata, size_t num_dropped_histograms, size_t num_dropped_exemplars);

    std::shared_ptr<StorageTimeSeries> time_series_storage;
    LoggerPtr log;
};

}

#endif
