#pragma once

#include "config.h"
#if USE_PROMETHEUS_PROTOBUFS

#include <Common/PODArray.h>
#include <base/types.h>
#include <prompb/remote.pb.h>

#include <span>
#include <string_view>


namespace DB
{

/// A request of the Prometheus remote-write 1.0 protocol (a serialized message `prometheus.WriteRequest`) parsed in place.
///
/// The labels and the float samples of the time series make almost all of a request. They are not converted to protobuf
/// messages: the names and the values of the labels are parts of the body of the request, which must outlive this object.
/// The rest of a request (the histogram samples, the exemplars and the metrics metadata) is parsed by the generated code.
///
/// The same bodies are accepted as the generated parser of `prometheus.WriteRequest` accepts.
class PrometheusRemoteWriteRequest
{
public:
    struct Label
    {
        std::string_view name;
        std::string_view value;
    };

    struct Sample
    {
        Float64 value = 0;
        /// Milliseconds since the epoch.
        Int64 timestamp = 0;
    };

    struct TimeSeries
    {
        std::span<const Label> labels;
        std::span<const Sample> samples;
        /// A message which has only the histogram samples of the time series.
        const prometheus::TimeSeries * histograms = nullptr;
        size_t num_exemplars = 0;
    };

    /// Parses the body of a request. Throws `BAD_ARGUMENTS` if the body is not a serialized `prometheus.WriteRequest`.
    explicit PrometheusRemoteWriteRequest(std::string_view body);

    size_t getNumTimeSeries() const { return time_series.size(); }
    TimeSeries getTimeSeries(size_t index) const;

    const google::protobuf::RepeatedPtrField<prometheus::MetricMetadata> & getMetricsMetadata() const { return metadata->metadata(); }

    /// The number of the histogram samples and the number of the exemplars in all the time series.
    size_t getNumHistograms() const { return num_histograms; }
    size_t getNumExemplars() const { return num_exemplars; }

private:
    /// The labels and the samples of a time series are the elements of `labels` and `samples`
    /// from the end of the previous time series to `labels_end` and `samples_end`.
    struct TimeSeriesInfo
    {
        size_t labels_end = 0;
        size_t samples_end = 0;
        const prometheus::TimeSeries * histograms = nullptr;
        size_t num_exemplars = 0;
    };

    void parseTimeSeries(std::string_view message, int depth);

    PODArray<Label> labels;
    PODArray<Sample> samples;
    PODArray<TimeSeriesInfo> time_series;
    size_t num_histograms = 0;
    size_t num_exemplars = 0;

    /// Owns the messages made by the generated code.
    google::protobuf::Arena arena;
    /// A message which has only the metrics metadata of the request.
    prometheus::WriteRequest * metadata = nullptr;
    /// Exemplars are not stored: each one is parsed here to check it and is dropped.
    prometheus::Exemplar * exemplar = nullptr;
};

}

#endif
