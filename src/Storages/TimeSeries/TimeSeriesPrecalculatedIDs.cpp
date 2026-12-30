#include <Storages/TimeSeries/TimeSeriesPrecalculatedIDs.h>

#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/PODArray.h>
#include <Common/ProfileEvents.h>
#include <Common/assert_cast.h>
#include <Core/Block.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/TimeSeriesDefaultIDCalculator.h>
#include <Storages/TimeSeries/TimeSeriesSettings.h>
#include <Storages/TimeSeries/TimeSeriesTagNames.h>


namespace ProfileEvents
{
    extern const Event PrometheusRemoteWriteKnownTimeSeries;
    extern const Event TimeSeriesTagsDeduplicationCacheHits;
}

namespace DB
{

namespace
{
    /// A request with at least this many series is looked up only if at least half of its probed series are known:
    /// the lookup of a request with mostly new series would cost more than it saves.
    constexpr size_t MIN_SERIES_TO_PROBE = 256;
    constexpr size_t NUM_PROBES = 32;
    constexpr size_t MIN_KNOWN_PROBES = NUM_PROBES / 2;

    /// A view gets the rows of the INSERT, so they must have their labels.
    bool hasDependentViews(const StorageTimeSeries & storage)
    {
        return !DatabaseCatalog::instance().getDependentViews(storage.getStorageID()).empty();
    }

    /// The approximate size of the labels in the outer column `tags`. The metric name is not there.
    size_t getLabelsBytes(const std::vector<std::pair<std::string_view, std::string_view>> & labels)
    {
        size_t res = 0;
        for (const auto & [name, value] : labels)
        {
            /// The names are dictionary-encoded, with one byte per name.
            if (name != TimeSeriesTagNames::MetricName)
                res += 1 + value.size() + sizeof(ColumnString::Offset);
        }
        return res;
    }

    struct LookupResult
    {
        /// The identifiers of the series passing the filter.
        ColumnPtr ids;
        PaddedPODArray<UInt8> known;
        size_t num_known_series = 0;
        size_t num_known_rows = 0;
        size_t labels_bytes_of_known_series = 0;
    };
}


std::shared_ptr<TimeSeriesPrecalculatedIDs> tryPrecalculateTimeSeriesIDs(
    const StorageTimeSeries & storage,
    const ContextPtr & context,
    size_t num_series,
    const TimestampsArrays & timestamps_arrays,
    const DataTypePtr & timestamp_type,
    const GetTimeSeriesLabels & get_labels,
    PaddedPODArray<UInt8> & known)
{
    /// Taken before the settings are read: a change of the generator replaces the cache, so an outdated `id` never comes with a new cache.
    auto cache = storage.getTagsDeduplicationCache();
    if (!cache || !num_series || hasDependentViews(storage))
        return nullptr;

    const auto settings = storage.getStorageSettings();
    const auto tags_metadata = storage.getTargetTable(ViewTarget::Tags, context)->getInMemoryMetadataPtr(context, false);
    const auto id_generator = getTimeSeriesIDGenerator(*settings, *tags_metadata, storage.getStorageID());
    if (!id_generator.is_default)
        return nullptr;

    const Decimal64 tags_bucket_step = getTimeSeriesTagsBucketStep(*settings, *timestamp_type);

    const auto look_up = [&](const PaddedPODArray<UInt8> & filter)
    {
        TimeSeriesDefaultIDCalculator id_calculator{id_generator.id_type};
        auto series_column = ColumnUInt64::create();
        PaddedPODArray<UInt64> labels_bytes;
        labels_bytes.resize_fill(num_series);

        std::vector<std::pair<std::string_view, std::string_view>> labels;
        for (size_t i = 0; i != num_series; ++i)
        {
            if (!filter[i])
                continue;
            labels.clear();
            get_labels(i, labels);
            sortTagsAndRemoveDuplicates(labels);
            id_calculator.add(labels);
            labels_bytes[i] = getLabelsBytes(labels);
            series_column->insertValue(i);
        }

        LookupResult res;
        res.ids = id_calculator.finish();

        /// The rows of the "tags" table, with the key columns as in `TimeSeriesSink`.
        static constexpr auto series_column_name = "series";
        Block rows;
        rows.insert(ColumnWithTypeAndName{res.ids, id_generator.id_type, TimeSeriesColumnNames::ID});
        rows.insert(ColumnWithTypeAndName{std::move(series_column), make_intrusive<DataTypeUInt64>(), series_column_name});
        std::vector<size_t> key_column_indices{rows.getPositionByName(TimeSeriesColumnNames::ID)};
        if (tags_bucket_step.value)
        {
            rows = splitTagsBlockByBuckets(rows, filter, timestamps_arrays, timestamp_type, tags_bucket_step, settings->hasEndInclusiveBuckets());
            key_column_indices.push_back(rows.getPositionByName(TimeSeriesColumnNames::Bucket));
        }
        const auto found = cache->findWrittenKeys(rows, key_column_indices);
        const auto & series_of_rows = assert_cast<const ColumnUInt64 &>(*rows.getByName(series_column_name).column).getData();

        /// The rows of a series are adjacent.
        res.known.resize_fill(num_series);
        for (size_t row = 0; row != found.size(); ++row)
        {
            const size_t i = series_of_rows[row];
            const bool is_first_row = (row == 0) || (series_of_rows[row - 1] != i);
            res.known[i] = found[row] && (is_first_row || res.known[i]);
        }

        for (const size_t i : series_of_rows)
            res.num_known_rows += res.known[i];
        for (size_t i = 0; i != num_series; ++i)
        {
            if (res.known[i])
            {
                ++res.num_known_series;
                res.labels_bytes_of_known_series += labels_bytes[i];
            }
        }
        return res;
    };

    PaddedPODArray<UInt8> filter;
    if (num_series >= MIN_SERIES_TO_PROBE)
    {
        filter.resize_fill(num_series);
        for (size_t probe = 0; probe != NUM_PROBES; ++probe)
            filter[probe * num_series / NUM_PROBES] = 1;
        if (look_up(filter).num_known_series < MIN_KNOWN_PROBES)
            return nullptr;
    }

    filter.assign(num_series, static_cast<UInt8>(1));
    auto result = look_up(filter);

    ProfileEvents::increment(ProfileEvents::TimeSeriesTagsDeduplicationCacheHits, result.num_known_rows);
    ProfileEvents::increment(ProfileEvents::PrometheusRemoteWriteKnownTimeSeries, result.num_known_series);

    known = std::move(result.known);
    return std::make_shared<TimeSeriesPrecalculatedIDs>(TimeSeriesPrecalculatedIDs{
        .ids = std::move(result.ids),
        .id_type = id_generator.id_type,
        .cache = std::move(cache),
        .num_known_series = result.num_known_series,
        .omitted_bytes = result.labels_bytes_of_known_series});
}


bool addPrecalculatedTimeSeriesIDsToFlush(
    const std::shared_ptr<TimeSeriesPrecalculatedIDs> & ids,
    const StorageTimeSeries & storage,
    Chunk::ChunkInfoCollection & chunk_infos,
    size_t first_row)
{
    if (ids->num_known_series && ((storage.getTagsDeduplicationCache() != ids->cache) || hasDependentViews(storage)))
        return false;

    auto info = chunk_infos.get<TimeSeriesPrecalculatedIDsInfo>();
    if (!info)
    {
        info = std::make_shared<TimeSeriesPrecalculatedIDsInfo>();
        chunk_infos.add(info);
    }
    info->parts.push_back({.ids = ids, .first_row = first_row});
    ids->in_flush = true;
    return true;
}

}
