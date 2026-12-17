#pragma once

#include "config.h"
#if USE_PROMETHEUS_PROTOBUFS

#include <Core/Block.h>
#include <prompb/types.pb.h>

#include <span>

namespace io::prometheus::write::v2
{
class TimeSeries;
}


namespace DB
{
class StorageTimeSeries;
struct StorageInMemoryMetadata;

/// Builds the outer column `histograms` of a TimeSeries table (see TimeSeriesHistogramsColumns) from the histogram samples
/// of the time series of a remote-write request selected for writing: one row per time series, then `num_metadata_rows` rows
/// without histograms (see PrometheusRemoteWriteProtocol). The table must store histogram samples, see `dropPrometheusHistograms`
/// for the others. Returns an empty block if the time series have no histogram samples.
///
/// Stores every histogram as sent: the `count` arm decides the flavour (Prometheus's `IsFloatHistogram`), the integer bucket deltas
/// become absolute `Int64` counts, the float counts are copied, and the spans of a side become pairs of the bucket index and the
/// count, empty buckets included. Only what the columns can't represent is rejected here with INCORRECT_DATA: spans not matching
/// their buckets, values out of range. Prometheus's other `Histogram.Validate` checks are in the sink (see `validateTimeSeriesHistograms`).
///
/// The time series are the ones of a remote-write 1.0 request or of a remote-write 2.0 request.
Block makePrometheusHistogramsBlock(
    std::span<const prometheus::TimeSeries * const> time_series,
    size_t num_metadata_rows,
    const StorageInMemoryMetadata & metadata);
Block makePrometheusHistogramsBlock(
    std::span<const io::prometheus::write::v2::TimeSeries * const> time_series,
    size_t num_metadata_rows,
    const StorageInMemoryMetadata & metadata);

/// Drops `num_histograms` histogram samples of a remote-write request to a table storing no histograms (a table of a version
/// older than `TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS`): counts them in `PrometheusRemoteWriteDroppedHistograms` and logs
/// a warning. The rest of the request is written: rejecting it would make a remote-write 1.0 sender drop its float samples too.
void dropPrometheusHistograms(size_t num_histograms, const StorageTimeSeries & time_series_storage);

}

#endif
