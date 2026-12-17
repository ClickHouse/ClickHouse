#pragma once

#include "config.h"
#if USE_PROMETHEUS_PROTOBUFS

#include <Core/Block.h>
#include <prompb/types.pb.h>

#include <memory>


namespace DB
{
class StorageTimeSeries;
struct StorageInMemoryMetadata;

/// Builds the outer column `histograms` of a TimeSeries table (see TimeSeriesHistogramsColumns) from the histogram samples
/// of the time series of a remote-write request selected for writing, added one by one as the request is parsed: one row per
/// time series, then `num_metadata_rows` rows without histograms (see PrometheusRemoteWriteProtocol). The table must store
/// histogram samples, see `dropPrometheusHistograms` for the others.
///
/// Stores every histogram as sent: the `count` arm decides the flavour (Prometheus's `IsFloatHistogram`), the integer bucket deltas
/// become absolute `Int64` counts, the float counts are copied, and the spans of a side become pairs of the bucket index and the
/// count, empty buckets included. Only what the columns can't represent is rejected here with INCORRECT_DATA: spans not matching
/// their buckets, values out of range. Prometheus's other `Histogram.Validate` checks are in the sink (see `validateTimeSeriesHistograms`).
class PrometheusHistogramsBlockBuilder
{
public:
    explicit PrometheusHistogramsBlockBuilder(const StorageInMemoryMetadata & metadata);
    ~PrometheusHistogramsBlockBuilder();

    /// Adds the row of a time series with its histogram samples.
    void add(const google::protobuf::RepeatedPtrField<prometheus::Histogram> & histograms);

    /// Returns the block, an empty one if the time series have no histogram samples.
    Block finish(size_t num_metadata_rows);

private:
    struct State;
    std::unique_ptr<State> state;
};

/// Drops the histogram samples of a remote-write request to a table storing no histograms (a table of a version older than
/// `TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS`): counts them in `PrometheusRemoteWriteDroppedHistograms` and logs
/// a warning. Rejecting the request would make the sender drop its float samples too, so the rest of the request is written.
void dropPrometheusHistograms(size_t num_histograms, const StorageTimeSeries & time_series_storage);

}

#endif
