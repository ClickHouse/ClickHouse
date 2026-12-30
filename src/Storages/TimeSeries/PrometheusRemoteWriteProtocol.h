#pragma once

#include "config.h"
#if USE_PROMETHEUS_PROTOBUFS

#include <Common/Logger_fwd.h>
#include <Core/Block.h>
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

    /// The numbers of the elements of a request.
    struct Counts
    {
        size_t time_series = 0;
        size_t metrics_metadata = 0;
        size_t samples = 0;
        size_t histograms = 0;
        /// Not written, the table stores no histograms.
        size_t dropped_histograms = 0;
        /// Not written, a `TimeSeries` table stores no exemplars.
        size_t dropped_exemplars = 0;
    };

    struct PreparedRequest
    {
        Block block;
        Counts counts;
    };

    /// Converts a request to a block. Writes nothing.
    [[nodiscard]] PreparedRequest prepare(const prometheus::WriteRequest & request) const;
    [[nodiscard]] PreparedRequest prepare(const io::prometheus::write::v2::Request & request) const;

    /// A write which fails can leave a part of the request in the table.
    void write(PreparedRequest request);

private:
    std::shared_ptr<StorageTimeSeries> time_series_storage;
    LoggerPtr log;
};

}

#endif
