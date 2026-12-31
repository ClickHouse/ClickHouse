#pragma once

#include "config.h"
#if USE_PROMETHEUS_PROTOBUFS

#include <Common/Logger_fwd.h>
#include <Core/Block.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <prompb/remote.pb.h>

#include <functional>
#include <memory>

namespace io::prometheus::write::v2
{
class Request;
}


namespace DB
{
class StorageTimeSeries;
struct TimeSeriesPrecalculatedIDs;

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

        /// If set, the block has no labels for the time series already written to the "tags" table.
        std::shared_ptr<TimeSeriesPrecalculatedIDs> ids;

        /// Converts the request again, with all the labels.
        std::function<Block()> make_block_with_all_labels;
    };

    /// Converts a request to a block. Writes nothing. The request must live until `write` returns.
    [[nodiscard]] PreparedRequest prepare(const prometheus::WriteRequest & request) const;
    [[nodiscard]] PreparedRequest prepare(const io::prometheus::write::v2::Request & request) const;

    /// A write which fails can leave a part of the request in the table.
    void write(PreparedRequest request);

private:
    [[nodiscard]] PreparedRequest prepareImpl(const prometheus::WriteRequest & request, bool look_up_known_series) const;
    [[nodiscard]] PreparedRequest prepareImpl(const io::prometheus::write::v2::Request & request, bool look_up_known_series) const;

    std::shared_ptr<StorageTimeSeries> time_series_storage;
    LoggerPtr log;
};

}

#endif
