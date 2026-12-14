#pragma once

#include <Parsers/Prometheus/TimeSeriesVersion.h>


namespace DB
{

struct TimeSeriesColumnNames
{
    /// The "samples" table contains time series:
    static constexpr const char * ID = "id";

    /// A row of the "samples" table of a table of version MIN_WITH_BUCKETED_SAMPLES or later contains the samples of one time series
    /// within one time bucket as a sorted array of tuples (timestamp, value) in the column `samples` (the same name as the outer column,
    /// see below); `bucket` is the end of the bucket (its start in tables of versions before MIN_WITH_END_INCLUSIVE_BUCKETS).
    /// The tables of earlier versions store one sample per row in the columns `timestamp` and `value`.
    static constexpr const char * Bucket = "bucket";

    /// The columns `timestamp` and `value` of the "samples" table of a table of an earlier version,
    /// also the columns returned by `prometheusQuery` and `prometheusQueryRange` for a scalar or an instant vector.
    static constexpr const char * Timestamp = "timestamp";
    static constexpr const char * Value = "value";

    /// The "tags" table contains identifiers for each combination of a metric name with corresponding tags (labels):

    /// The default expression specified for the "id" column contains an expression for calculating an identifier of a time series by a metric name and tags.
    static constexpr const char * MetricName = "metric_name";

    /// Contains all tags, including the "__name__" tag with the name of a metric and the tags
    /// which also have corresponding columns specified in the "tags_to_columns" setting.
    /// (In tables created by older versions this column contains only tags without corresponding columns
    /// and without the metric name, so reading must be able to handle both cases.)
    static constexpr const char * Tags = "tags";

    /// The "time ranges" table contains the time range of each time series (tables of earlier versions kept these columns
    /// in the "tags" table). The "samples" table of a table with buckets of samples contains the time range of each row.
    static constexpr const char * MinTime = "min_time";
    static constexpr const char * MaxTime = "max_time";

    /// The "metric families" table contains general information (metadata) about metric families:
    static constexpr const char * MetricFamily = "metric_family";
    static constexpr const char * Type = "type";
    static constexpr const char * Unit = "unit";
    static constexpr const char * Help = "help";

    /// The outer column with (timestamp, value) pairs of a time series, also returned by `prometheusQuery` and `prometheusQueryRange`,
    /// and the column of `timeSeriesSelector` with the sorted samples of a time series.
    /// It's named `time_series` in tables of versions before 3, see `getOuterSamples`.
    static constexpr const char * Samples = "samples";
    static constexpr const char * TimeSeries = "time_series";

    /// The column of the "samples" table of a table of version MIN_WITH_NATIVE_HISTOGRAMS or later with the native histogram
    /// samples of one time series within one time bucket, sorted by timestamp, in the same row as the float samples (see class
    /// TimeSeriesHistogramsColumns for its elements), also the outer column of the TimeSeries table with the histogram samples and the
    /// column of `timeSeriesSelector` with them. Tables of earlier versions have neither.
    static constexpr const char * Histograms = "histograms";

    /// The column of an instant vector returned by `prometheusQuery` over a table of version MIN_WITH_NATIVE_HISTOGRAMS or later with
    /// the sample of the row if it's a histogram, otherwise NULL (see TimeSeriesHistogramsColumns::getPayloadTupleType). A range vector
    /// has the column `histograms` instead.
    static constexpr const char * Histogram = "histogram";

    /// Internal columns used by steps of prometheus query evaluation.
    /// The function prometheusQuery() doesn't output them.
    static constexpr const char * Group = "group";
    static constexpr const char * NewGroup = "new_group";
    static constexpr const char * OriginalGroup = "original_group";
    static constexpr const char * ExtraLabelsGroup = "extra_labels_group";
    static constexpr const char * JoinGroup = "join_group";
    static constexpr const char * JoinPresence = "join_presence";
    static constexpr const char * Values = "values";
    static constexpr const char * ValuesAndHistograms = "values_and_histograms";
    static constexpr const char * NativeQuantiles = "native_quantiles";
    static constexpr const char * NativeFractions = "native_fractions";
    static constexpr const char * ClassicValues = "classic_values";
    static constexpr const char * NativeValues = "native_values";
    static constexpr const char * GroupAndValues = "group_and_values";
    static constexpr const char * BucketUpperBound = "bucket_upper_bound";
    static constexpr const char * ValueCounts = "value_counts";
    static constexpr const char * SelectedGroups = "selected_groups";
    static constexpr const char * StepsMask = "steps_mask";

    /// Old names kept for compatibility:

    /// The name of the column with the name of a metric family in the "metric families" target table of tables
    /// of versions before 6, see `getInnerMetricFamily`.
    static constexpr const char * MetricFamilyName = "metric_family_name";

    /// Tables created by older versions declare it as an ephemeral column and used to fill it
    /// with all tags except the "__name__" tag, so identifiers generated for the same time series
    /// can differ from those generated by older versions.
    static constexpr const char * AllTags = "all_tags";

    /// Returns the name of the outer column with samples for a TimeSeries table of the specified version.
    static constexpr const char * getOuterSamples(UInt64 version)
    {
        return (version >= TimeSeriesVersion::MIN_WITH_SAMPLES_OUTER_COLUMN) ? Samples : TimeSeries;
    }

    /// Returns the name of the column with the name of a metric family in the "metric families" target table
    /// for a TimeSeries table of the specified version.
    static constexpr const char * getInnerMetricFamily(UInt64 version)
    {
        return (version >= TimeSeriesVersion::MIN_WITH_METRIC_FAMILY_INNER_COLUMN) ? MetricFamily : MetricFamilyName;
    }
};

}
