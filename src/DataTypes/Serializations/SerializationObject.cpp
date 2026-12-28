#include <DataTypes/Serializations/SerializationObject.h>
#include <Formats/FormatSettings.h>
#include <Formats/JSONRoundTripFormatSettings.h>
#include <DataTypes/Serializations/SerializationString.h>
#include <DataTypes/Serializations/DeserializationTask.h>
#include <DataTypes/Serializations/SerializationObjectHelpers.h>
#include <DataTypes/Serializations/SerializationObjectSharedData.h>
#include <DataTypes/Serializations/SerializationDynamicHelpers.h>


#include <algorithm>
#include <unordered_set>

#include <Columns/ColumnObject.h>
#include <Columns/ObjectSharedDataPathsStatistics.h>
#include <Core/Defines.h>
#include <Core/MergeTreeSerializationEnums.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeArray.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/ThreadPool.h>
#include <Common/CurrentThread.h>
#include <Common/setThreadName.h>
#include <Common/ThreadGroupSwitcher.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace
{

/// The count is untrusted, so use it only as a capped hint; the caller appends paths as it reads them.
template <typename Container>
void reserveOrThrowTooManyPaths(Container & container, size_t num_paths)
{
    if (num_paths > container.max_size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "JSON/Object column has too many paths: {}", num_paths);
    container.reserve(std::min(num_paths, DEFAULT_NATIVE_BINARY_MAX_NUM_COLUMNS));
}

void throwIfInvalidNumberOfBuckets(size_t num_buckets)
{
    if (num_buckets == 0 || num_buckets > MAX_OBJECT_SHARED_DATA_BUCKETS)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "JSON/Object column has an invalid number of shared data buckets: {} (must be in the range [1, {}])",
            num_buckets, MAX_OBJECT_SHARED_DATA_BUCKETS);
}

/// Paths in shared data must be sorted and unique in each row, and must not repeat a typed path.
void checkSharedDataPaths(const ColumnObject & column_object, size_t offset)
{
    const auto & typed_paths = column_object.getTypedPaths();
    const auto shared_data_offsets = column_object.getSharedDataOffsets();
    const auto * shared_data_paths = column_object.getSharedDataPathsAndValues().first;
    for (size_t i = offset; i < shared_data_offsets.size(); ++i)
    {
        size_t start = shared_data_offsets[static_cast<ssize_t>(i) - 1];
        size_t end = shared_data_offsets[i];
        for (size_t j = start; j < end; ++j)
        {
            auto path = shared_data_paths->getDataAt(j);
            if (!typed_paths.empty() && typed_paths.contains(path))
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Path {} is present in shared data of an Object column, but it is a typed path in the type of the column",
                    path);

            if (j > start && shared_data_paths->getDataAt(j - 1) >= path)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Paths in shared data of an Object column are not sorted or have duplicates (at path {})",
                    path);
        }
    }
}

}

SerializationObject::SerializationObject(
    const DataTypeObject::TypedPathsMap & typed_paths_types_,
    const std::unordered_map<String, SerializationPtr> & typed_paths_serializations_,
    const std::unordered_set<String> & shared_typed_paths_,
    const DataTypeObject::PathsToSkipPtr & paths_to_skip_,
    const DataTypePtr & dynamic_type_,
    const SerializationPtr & dynamic_serialization_,
    const SerializationPtr & source_serialization_)
    : typed_paths_types(typed_paths_types_)
    , typed_paths_serializations(typed_paths_serializations_)
    , paths_to_skip(paths_to_skip_)
    , dynamic_type(dynamic_type_)
    , dynamic_serialization(dynamic_serialization_)
    , source_serialization(source_serialization_)
{
    /// We will need sorted order of typed paths to serialize them in order for consistency.
    sorted_typed_paths.reserve(typed_paths_serializations.size());
    for (const auto & [path, _] : typed_paths_types)
        sorted_typed_paths.emplace_back(path);

    std::sort(sorted_typed_paths.begin(), sorted_typed_paths.end());

    for (const auto & path : sorted_typed_paths)
    {
        if (shared_typed_paths_.contains(path))
            shared_typed_paths.push_back({path, typed_paths_types.at(path), typed_paths_serializations.at(path)});
        else
            sorted_own_typed_paths.push_back(path);
    }

    if (!shared_typed_paths.empty())
        typed_shared_data_serialization = SerializationObjectTypedSharedData::create(shared_typed_paths);
}

void SerializationObject::checkPathIsNotReserved(const String & path) const
{
    if (source_serialization && DataTypeObject::isSourceSubcolumnPath(path))
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Path '{}' is not allowed in JSON types with 'with_source=1' because the name '{}' and paths nested in it are reserved for the subcolumn with JSON source",
            path,
            DataTypeObject::SOURCE_SUBCOLUMN_NAME);
}

void SerializationObject::checkSharedDataPathsAreNotReserved(const ColumnObject & column_object, size_t prev_size) const
{
    if (!source_serialization)
        return;

    const auto [shared_data_paths, _] = column_object.getSharedDataPathsAndValues();
    const auto & offsets = column_object.getSharedDataOffsets();
    /// The first path of a row in [lo, hi) that is not smaller than `key`.
    auto lower_bound = [&](size_t lo, size_t hi, std::string_view key)
    {
        while (lo != hi)
        {
            size_t mid = lo + (hi - lo) / 2;
            if (shared_data_paths->getDataAt(mid) < key)
                lo = mid + 1;
            else
                hi = mid;
        }
        return lo;
    };

    static const String name = DataTypeObject::SOURCE_SUBCOLUMN_NAME;
    static const String nested_prefix = name + ".";
    for (size_t row = prev_size; row != offsets.size(); ++row)
    {
        /// The paths of a row are sorted, but other paths can sort between the name and the paths nested
        /// in it (`__source-x` < `__source.x`), so both are looked up.
        size_t start = offsets[static_cast<ssize_t>(row) - 1];
        size_t end = offsets[row];
        size_t pos = lower_bound(start, end, name);
        if (pos != end && shared_data_paths->getDataAt(pos) == name)
            checkPathIsNotReserved(name);
        pos = lower_bound(pos, end, nested_prefix);
        if (pos != end && shared_data_paths->getDataAt(pos).starts_with(nested_prefix))
            checkPathIsNotReserved(String(shared_data_paths->getDataAt(pos)));
    }
}

SerializationObject::SerializationVersion::SerializationVersion(UInt64 version) : value(static_cast<Value>(version))
{
    checkVersion(version);
}

SerializationObject::SerializationVersion::SerializationVersion(MergeTreeObjectSerializationVersion version)
{
    switch (version)
    {
        case MergeTreeObjectSerializationVersion::V1:
            value = V1;
            break;
        case MergeTreeObjectSerializationVersion::V2:
            value = V2;
            break;
        case MergeTreeObjectSerializationVersion::V3:
            value = V3;
            break;
    }
}

void SerializationObject::SerializationVersion::checkVersion(UInt64 version)
{
    if (version != V1 && version != V2 && version != V3 && version != STRING && version != FLATTENED)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid version for Object structure serialization: {}", version);
}

void SerializationObject::SerializationVersion::checkVersion(UInt64 version, bool native_format)
{
    checkVersion(version);

    if (native_format && version == V3)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Version {} of Object structure serialization is written only into MergeTree data parts and is not allowed in Native format",
            version);

    if (!native_format && (version == STRING || version == FLATTENED))
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Version {} of Object structure serialization is written only in Native format and is not allowed in MergeTree data part",
            version);
}

struct SerializeBinaryBulkStateObject: public ISerialization::SerializeBinaryBulkState
{
    SerializationObject::SerializationVersion serialization_version;
    std::vector<String> sorted_dynamic_paths;
    std::unordered_map<String, ISerialization::SerializeBinaryBulkStatePtr> typed_path_states;
    std::unordered_map<String, ISerialization::SerializeBinaryBulkStatePtr> dynamic_path_states;
    ISerialization::SerializeBinaryBulkStatePtr shared_data_state;
    SerializationPtr shared_data_serialization;
    ISerialization::SerializeBinaryBulkStatePtr source_state;
    /// The shared typed paths go into the typed shared data only inside data parts.
    bool use_typed_shared_data = false;
    ISerialization::SerializeBinaryBulkStatePtr typed_shared_data_state;
    /// Dynamic paths statistics.
    ColumnObject::Statistics statistics;
    /// If true, statistics will be recalculated during serialization.
    bool recalculate_statistics = false;
    /// Counts the shared data paths when statistics are recalculated.
    std::optional<ObjectSharedDataPathsCounter> shared_data_paths_counter;

    /// For flattened serialization only. string_views reference path data inside the Object column
    /// (shared data paths and dynamic paths map keys), which stays alive during serialization.
    std::vector<std::pair<std::string_view, ColumnPtr>> flattened_paths;

    explicit SerializeBinaryBulkStateObject(SerializationObject::SerializationVersion serialization_version_)
        : serialization_version(serialization_version_)
    {
    }
};

struct DeserializeBinaryBulkStateObject : public ISerialization::DeserializeBinaryBulkState
{
    std::unordered_map<String, ISerialization::DeserializeBinaryBulkStatePtr> typed_path_states;
    std::unordered_map<String, ISerialization::DeserializeBinaryBulkStatePtr> dynamic_path_states;
    ISerialization::DeserializeBinaryBulkStatePtr shared_data_state;
    SerializationPtr shared_data_serialization;
    ISerialization::DeserializeBinaryBulkStatePtr structure_state;
    ISerialization::DeserializeBinaryBulkStatePtr source_state;
    /// The shared typed paths are read from the typed shared data only inside data parts.
    bool use_typed_shared_data = false;
    ISerialization::DeserializeBinaryBulkStatePtr typed_shared_data_state;

    ISerialization::DeserializeBinaryBulkStatePtr cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext & context) const override
    {
        auto new_state = std::make_shared<DeserializeBinaryBulkStateObject>(*this);

        new_state->typed_path_states.reserve(typed_path_states.size());
        for (const auto & [path, path_state] : typed_path_states)
            new_state->typed_path_states[path] = path_state ? path_state->clone(context) : nullptr;

        new_state->dynamic_path_states.reserve(dynamic_path_states.size());
        for (const auto & [path, path_state] : dynamic_path_states)
            new_state->dynamic_path_states[path] = path_state ? path_state->clone(context) : nullptr;

        new_state->shared_data_state = shared_data_state ? shared_data_state->clone(context) : nullptr;
        new_state->structure_state = structure_state ? structure_state->clone(context) : nullptr;
        new_state->source_state = source_state ? source_state->clone(context) : nullptr;
        new_state->typed_shared_data_state = typed_shared_data_state ? typed_shared_data_state->clone(context) : nullptr;

        return new_state;
    }
};

void SerializationObject::enumerateStreams(EnumerateStreamsSettings & settings, const StreamCallback & callback, const SubstreamData & data) const
{
    settings.path.push_back(Substream::ObjectStructure);
    callback(settings.path);
    settings.path.pop_back();

    const auto * column_object = data.column ? &assert_cast<const ColumnObject &>(*data.column) : nullptr;
    const auto * type_object = data.type ? &assert_cast<const DataTypeObject &>(*data.type) : nullptr;
    const auto * deserialize_state = data.deserialize_state ? checkAndGetState<DeserializeBinaryBulkStateObject>(data.deserialize_state) : nullptr;
    const auto * structure_state = deserialize_state ? checkAndGetState<DeserializeBinaryBulkStateObjectStructure>(deserialize_state->structure_state) : nullptr;

    /// The source subcolumn is not a path, it's a separate String column that is enumerated
    /// (and serialized) before the object data.
    if (source_serialization)
    {
        auto source_data = SubstreamData(source_serialization)
                               .withType(DataTypeObject::getTypeOfSource())
                               .withColumn(column_object ? column_object->getSourcePtr() : nullptr)
                               .withSerializationInfo(data.serialization_info)
                               .withDeserializeState(deserialize_state ? deserialize_state->source_state : nullptr);
        source_serialization->enumerateStreams(settings, callback, source_data);
    }

    settings.path.push_back(Substream::ObjectData);

    /// First, iterate over typed paths in sorted order, we will always serialize them.
    /// The shared typed paths are enumerated by the typed shared data below.
    /// A typed path is a dynamic subcolumn of the type (DataTypeObject::getDynamicSubcolumnInfo), so callers that
    /// handle dynamic subcolumns separately skip its streams like those of a dynamic path.
    for (const auto & path : sorted_own_typed_paths)
    {
        if (!settings.enumerate_dynamic_streams)
            break;

        settings.path.push_back(Substream::ObjectTypedPath);
        settings.path.back().object_path_name = path;
        const auto & serialization = typed_paths_serializations.at(path);
        auto path_data = SubstreamData(serialization)
                                .withType(type_object ? type_object->getTypedPaths().at(path) : nullptr)
                                .withColumn(column_object ? column_object->getTypedPaths().at(path) : nullptr)
                                .withSerializationInfo(data.serialization_info)
                                .withDeserializeState(deserialize_state ? deserialize_state->typed_path_states.at(path) : nullptr);
        settings.path.back().data = path_data;
        serialization->enumerateStreams(settings, callback, path_data);
        settings.path.pop_back();
    }

    /// If column or deserialization state was provided, iterate over dynamic paths,
    if (settings.enumerate_dynamic_streams && (column_object || structure_state))
    {
        /// Enumerate dynamic paths in sorted order for consistency.
        const auto * dynamic_paths = column_object ? &column_object->getDynamicPaths() : nullptr;
        std::shared_ptr<VectorWithMemoryTracking<String>> sorted_dynamic_paths;
        /// If we have deserialize_state we can take sorted dynamic paths list from it.
        if (structure_state)
        {
            sorted_dynamic_paths = structure_state->sorted_dynamic_paths;
        }
        else
        {
            sorted_dynamic_paths = std::make_shared<VectorWithMemoryTracking<String>>();
            sorted_dynamic_paths->reserve(dynamic_paths->size());
            for (const auto & [path, _] : *dynamic_paths)
                sorted_dynamic_paths->push_back(path);
            std::sort(sorted_dynamic_paths->begin(), sorted_dynamic_paths->end());
        }

        for (const auto & path : *sorted_dynamic_paths)
        {
            settings.path.push_back(Substream::ObjectDynamicPath);
            settings.path.back().object_path_name = path;
            auto path_data = SubstreamData(dynamic_serialization)
                                 .withType(dynamic_type)
                                 .withColumn(dynamic_paths ? dynamic_paths->at(path) : nullptr)
                                 .withSerializationInfo(data.serialization_info)
                                 .withDeserializeState(deserialize_state ? deserialize_state->dynamic_path_states.at(path) : nullptr);
            settings.path.back().data = path_data;
            dynamic_serialization->enumerateStreams(settings, callback, path_data);
            settings.path.pop_back();
        }

        settings.path.push_back(Substream::ObjectSharedData);
        SerializationPtr shared_data_serialization;
        if (deserialize_state)
        {
            shared_data_serialization = deserialize_state->shared_data_serialization;
        }
        else
        {
            SerializationVersion serialization_version(settings.object_serialization_version);
            SerializationObjectSharedData::SerializationVersion shared_data_serialization_version(SerializationObjectSharedData::SerializationVersion::MAP);
            size_t num_buckets = 1;
            /// Only in V3 Object serialization we can choose different shared data serialization. In V1 and V2 we should use MAP without buckets.
            if (serialization_version.value == SerializationVersion::V3)
            {
                shared_data_serialization_version = SerializationObjectSharedData::SerializationVersion(settings.object_shared_data_serialization_version);
                /// Avoid creating buckets in shared data for Wide part if shared data is empty.
                if (settings.data_part_type != MergeTreeDataPartType::Wide || column_object->hasSharedDataPathsStatistics())
                    num_buckets = settings.object_shared_data_buckets;
            }

            shared_data_serialization = SerializationObjectSharedData::create(shared_data_serialization_version, dynamic_type, dynamic_serialization, num_buckets);
        }

        auto shared_data_substream_data = SubstreamData(shared_data_serialization)
                                              .withType(DataTypeObject::getTypeOfSharedData())
                                              .withColumn(column_object ? column_object->getSharedDataPtr() : nullptr)
                                              .withSerializationInfo(data.serialization_info)
                                              .withDeserializeState(deserialize_state ? deserialize_state->shared_data_state : nullptr);
        shared_data_serialization->enumerateStreams(settings, callback, shared_data_substream_data);
        settings.path.pop_back();
    }

    /// The streams of the typed shared data depend on the type and the part's layout, not on the data.
    if (typed_shared_data_serialization)
    {
        settings.path.push_back(Substream::ObjectTypedSharedData);
        auto typed_shared_data_substream_data = SubstreamData(typed_shared_data_serialization)
                                                    .withType(data.type)
                                                    .withColumn(data.column)
                                                    .withSerializationInfo(data.serialization_info)
                                                    .withDeserializeState(deserialize_state ? deserialize_state->typed_shared_data_state : nullptr);
        typed_shared_data_serialization->enumerateStreams(settings, callback, typed_shared_data_substream_data);
        settings.path.pop_back();
    }

    settings.path.pop_back();
}

void SerializationObject::serializeBinaryBulkStatePrefix(
    const IColumn & column,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    const auto & column_object = assert_cast<const ColumnObject &>(column);
    const auto & typed_paths = column_object.getTypedPaths();
    const auto & dynamic_paths = column_object.getDynamicPaths();
    const auto & shared_data = column_object.getSharedDataPtr();

    settings.path.push_back(Substream::ObjectStructure);
    auto * stream = settings.getter(settings.path);
    settings.path.pop_back();

    if (!stream)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Missing stream for Object column structure during serialization of binary bulk state prefix");

    /// Choose the serialization type.
    SerializationVersion serialization_version(settings.object_serialization_version);
    /// Check if we are writing data in Native format and have STRING or FLATTENED serializations enabled.
    if (settings.native_format && settings.format_settings && settings.format_settings->native.write_json_as_string)
        serialization_version = SerializationVersion(SerializationVersion::STRING);
    else if (settings.native_format && settings.format_settings && settings.format_settings->native.use_flattened_dynamic_and_json_serialization)
        serialization_version = SerializationVersion(SerializationVersion::FLATTENED);

    /// Write selected serialization version.
    writeBinaryLittleEndian(static_cast<UInt64>(serialization_version.value), *stream);

    auto object_state = std::make_shared<SerializeBinaryBulkStateObject>(serialization_version);
    if (serialization_version.value == SerializationVersion::STRING)
    {
        state = std::move(object_state);
        return;
    }

    if (source_serialization)
    {
        if (!column_object.hasSource())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Object column {} doesn't have the source column", column_object.getName());
        source_serialization->serializeBinaryBulkStatePrefix(*column_object.getSourcePtr(), settings, object_state->source_state);
    }

    if (serialization_version.value == SerializationVersion::FLATTENED)
    {
        object_state->flattened_paths = flattenPaths(column_object);
        /// Write the list of flattened paths.
        writeVarUInt(object_state->flattened_paths.size(), *stream);
        for (const auto & [path, _] : object_state->flattened_paths)
            writeStringBinary(path, *stream);

        /// Wrote prefixes for typed paths. They are not included in flattened paths because they have custom serializations.
        settings.path.push_back(Substream::ObjectData);
        for (const auto & path : sorted_typed_paths)
        {
            settings.path.push_back(Substream::ObjectTypedPath);
            settings.path.back().object_path_name = path;
            typed_paths_serializations.at(path)->serializeBinaryBulkStatePrefix(*typed_paths.at(path), settings, object_state->typed_path_states[path]);
            settings.path.pop_back();
        }

        /// Write prefixes for flattened paths.
        for (const auto & [path, path_column] : object_state->flattened_paths)
        {
            settings.path.push_back(Substream::ObjectDynamicPath);
            settings.path.back().object_path_name = path;
            dynamic_serialization->serializeBinaryBulkStatePrefix(*path_column, settings, object_state->dynamic_path_states[String(path)]);
            settings.path.pop_back();
        }
        settings.path.pop_back();

        state = std::move(object_state);
        return;
    }

    /// Write all dynamic paths in sorted order.
    object_state->sorted_dynamic_paths.reserve(dynamic_paths.size());
    for (const auto & [path, _] : dynamic_paths)
        object_state->sorted_dynamic_paths.push_back(path);
    std::sort(object_state->sorted_dynamic_paths.begin(), object_state->sorted_dynamic_paths.end());

    /// In V1 version we had max_dynamic_paths parameter written, but now we need only actual number of dynamic paths.
    /// For compatibility we need to write V1 version sometimes, but we should write number of dynamic paths instead of
    /// max_dynamic_paths (because now max_dynamic_paths can be different in different serialized columns).
    if (serialization_version.value == SerializationVersion::V1)
        writeVarUInt(object_state->sorted_dynamic_paths.size(), *stream);

    writeVarUInt(object_state->sorted_dynamic_paths.size(), *stream);
    for (const auto & path : object_state->sorted_dynamic_paths)
        writeStringBinary(path, *stream);

    const size_t max_shared_data_paths
        = settings.object_shared_data_max_paths_in_statistics.value_or(ColumnObject::Statistics::DEFAULT_MAX_SHARED_DATA_PATHS);

    SerializationObjectSharedData::SerializationVersion shared_data_serialization_version(SerializationObjectSharedData::SerializationVersion::MAP);
    size_t shared_data_buckets = 1;
    /// In V3 serialization we can choose different serialize version of shared data serialization and number of buckets if this serialization supports it.
    /// We need to write selected serialization version and the number of buckets to be able to deserialize it back.
    if (serialization_version.value == SerializationVersion::V3)
    {
        shared_data_serialization_version = SerializationObjectSharedData::SerializationVersion(settings.object_shared_data_serialization_version);
        writeVarUInt(static_cast<UInt64>(shared_data_serialization_version.value), *stream);
        /// If serialization supports buckets, write number of buckets that will be used.
        if (shared_data_serialization_version.value == SerializationObjectSharedData::SerializationVersion::MAP_WITH_BUCKETS
            || shared_data_serialization_version.value == SerializationObjectSharedData::SerializationVersion::ADVANCED
            || shared_data_serialization_version.value == SerializationObjectSharedData::SerializationVersion::ADVANCED_CHUNKED)
        {
            /// Avoid creating buckets for Wide part if shared data is empty.
            if (settings.data_part_type != MergeTreeDataPartType::Wide || column_object.hasSharedDataPathsStatistics())
                shared_data_buckets = settings.object_shared_data_buckets;

            writeVarUInt(shared_data_buckets, *stream);
        }
    }

    /// Write statistics in prefix if needed.
    if (settings.write_statistics == SerializeBinaryBulkSettings::StatisticsMode::PREFIX)
    {
        const auto statistics = column_object.getOrCalculateStatistics(max_shared_data_paths);
        /// Statistics taken from the sources have more paths than the limit if it was lowered since they were built.
        const auto * shared_data_paths_statistics = &statistics->shared_data_paths_statistics;
        ColumnObject::Statistics::SharedDataPathsStatistics trimmed_shared_data_paths_statistics;
        if (shared_data_paths_statistics->size() > max_shared_data_paths)
        {
            trimmed_shared_data_paths_statistics = *shared_data_paths_statistics;
            keepMostFrequentSharedDataPaths(trimmed_shared_data_paths_statistics, max_shared_data_paths);
            shared_data_paths_statistics = &trimmed_shared_data_paths_statistics;
        }

        /// First, write statistics for dynamic paths.

        /// In V3 serialization write flag that statistics is not empty.
        /// It is needed to be able to write empty statistics if needed.
        if (serialization_version.value == SerializationVersion::V3)
            writeBinary(true, *stream);

        /// Statistics should always have entries for all dynamic paths, but just in case
        /// use `find` instead of `at` to avoid exceptions in release builds.
        for (const auto & path : object_state->sorted_dynamic_paths)
        {
            auto it = statistics->dynamic_paths_statistics.find(path);
            chassert(it != statistics->dynamic_paths_statistics.end());
            writeVarUInt(it != statistics->dynamic_paths_statistics.end() ? it->second : 0, *stream);
        }

        /// Second, write statistics for paths in shared data.
        writeVarUInt(shared_data_paths_statistics->size(), *stream);
        for (const auto & [path, size] : *shared_data_paths_statistics)
        {
            writeStringBinary(path, *stream);
            writeVarUInt(size, *stream);
        }
    }
    /// In Compact parts we write full statistics only in the first granule to avoid writing it on every granule.
    /// For other granules we write empty statistics.
    else if (settings.write_statistics == SerializeBinaryBulkSettings::StatisticsMode::PREFIX_EMPTY)
    {
        /// V3 serialization supports empty statistics flag just write 0.
        if (serialization_version.value == SerializationVersion::V3)
        {
            writeBinary(false, *stream);
        }
        /// Otherwise serialize the minimum version of statistics.
        else
        {
            /// Write 0 for each dynamic path.
            for (size_t i = 0; i != object_state->sorted_dynamic_paths.size(); ++i)
                writeVarUInt(0, *stream);

            /// Write 0 elements for shared data statistics.
            writeVarUInt(0, *stream);
        }
    }
    /// Otherwise statistics will be written in the suffix, in this case we will recalculate
    /// statistics during serialization to make it more precise.
    else if (settings.write_statistics == SerializeBinaryBulkSettings::StatisticsMode::SUFFIX)
    {
        object_state->recalculate_statistics = true;
        object_state->shared_data_paths_counter.emplace(max_shared_data_paths);
    }

    settings.path.push_back(Substream::ObjectData);

    /// Only data parts have the marks and callbacks the typed shared data needs; the Native-only versions returned above.
    object_state->use_typed_shared_data = typed_shared_data_serialization && settings.data_part_type != MergeTreeDataPartType::Unknown;
    for (const auto & path : getTypedPathsToSerialize(object_state->use_typed_shared_data))
    {
        settings.path.push_back(Substream::ObjectTypedPath);
        settings.path.back().object_path_name = path;
        typed_paths_serializations.at(path)->serializeBinaryBulkStatePrefix(*typed_paths.at(path), settings, object_state->typed_path_states[path]);
        settings.path.pop_back();
    }

    for (const auto & path : object_state->sorted_dynamic_paths)
    {
        settings.path.push_back(Substream::ObjectDynamicPath);
        settings.path.back().object_path_name = path;
        dynamic_serialization->serializeBinaryBulkStatePrefix(*dynamic_paths.at(path), settings, object_state->dynamic_path_states[path]);
        settings.path.pop_back();
    }

    settings.path.push_back(Substream::ObjectSharedData);
    object_state->shared_data_serialization = SerializationObjectSharedData::create(shared_data_serialization_version, dynamic_type, dynamic_serialization, shared_data_buckets);
    object_state->shared_data_serialization->serializeBinaryBulkStatePrefix(*shared_data, settings, object_state->shared_data_state);
    settings.path.pop_back();

    if (object_state->use_typed_shared_data)
    {
        settings.path.push_back(Substream::ObjectTypedSharedData);
        typed_shared_data_serialization->serializeBinaryBulkStatePrefix(column_object, settings, object_state->typed_shared_data_state);
        settings.path.pop_back();
    }

    settings.path.pop_back();

    state = std::move(object_state);
}

void SerializationObject::checkPathIsNotTyped(const String & path, bool native_format) const
{
    /// Such a path would be stored in the column twice, giving the object two values under one key.
    if (typed_paths_serializations.contains(path))
        throw Exception(
            native_format ? ErrorCodes::INCORRECT_DATA : ErrorCodes::CORRUPTED_DATA,
            "Path {} of an Object column is stored as a dynamic path, but it is a typed path in the type of the column",
            path);
}

void SerializationObject::deserializeBinaryBulkStatePrefix(
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsDeserializeStatesCache * cache) const
{
    auto structure_state = deserializeObjectStructureStatePrefix(settings, cache);
    if (!structure_state)
        return;

    auto object_state = std::make_shared<DeserializeBinaryBulkStateObject>();
    object_state->structure_state = std::move(structure_state);

    auto * structure_state_concrete = checkAndGetState<DeserializeBinaryBulkStateObjectStructure>(object_state->structure_state);
    if (structure_state_concrete->serialization_version.value == SerializationVersion::STRING)
    {
        state = std::move(object_state);
        return;
    }

    /// Safety check for a corrupted data part or a malformed Native block.
    if (structure_state_concrete->serialization_version.value == SerializationVersion::FLATTENED)
    {
        for (const auto & path : structure_state_concrete->flattened_paths)
            checkPathIsNotTyped(path, settings.native_format);
    }
    else
    {
        for (const auto & path : *structure_state_concrete->sorted_dynamic_paths)
            checkPathIsNotTyped(path, settings.native_format);
    }

    if (source_serialization)
    {
        /// Reject a reserved path only in a Native block from a client. A data part is read without this
        /// check to keep reads fast, and a part that carries a reserved path is harmless: the source is a
        /// separate stream, so the path is only shadowed by the source subcolumn.
        if (settings.native_format)
        {
            if (structure_state_concrete->sorted_dynamic_paths)
            {
                for (const auto & path : *structure_state_concrete->sorted_dynamic_paths)
                    checkPathIsNotReserved(path);
            }
            for (const auto & path : structure_state_concrete->flattened_paths)
                checkPathIsNotReserved(path);
        }

        source_serialization->deserializeBinaryBulkStatePrefix(settings, object_state->source_state, cache);
    }

    settings.path.push_back(Substream::ObjectData);

    /// Check if we need to start prefetches of streams containing prefixes before deserializing.
    if (settings.prefixes_prefetch_callback)
    {
        EnumerateStreamsSettings enumerate_settings;
        enumerate_settings.path = settings.path;
        auto enumerate_callback = [&](const SubstreamPath & path)
        {
            if (hasPrefix(path))
                settings.prefixes_prefetch_callback(path);
        };

        for (const auto & path : *structure_state_concrete->sorted_dynamic_paths)
        {
            enumerate_settings.path.push_back(Substream::ObjectDynamicPath);
            enumerate_settings.path.back().object_path_name = path;
            dynamic_serialization->enumerateStreams(enumerate_settings, enumerate_callback, SubstreamData(dynamic_serialization));
            enumerate_settings.path.pop_back();
        }
    }

    /// Only data parts have the typed shared data; the Native-only versions never run inside parts.
    object_state->use_typed_shared_data = typed_shared_data_serialization && settings.data_part_type != MergeTreeDataPartType::Unknown;
    for (const auto & path : getTypedPathsToSerialize(object_state->use_typed_shared_data))
    {
        settings.path.push_back(Substream::ObjectTypedPath);
        settings.path.back().object_path_name = path;
        typed_paths_serializations.at(path)->deserializeBinaryBulkStatePrefix(settings, object_state->typed_path_states[path], cache);
        settings.path.pop_back();
    }

    if (structure_state_concrete->serialization_version.value == SerializationVersion::FLATTENED)
    {
        for (const auto & path : structure_state_concrete->flattened_paths)
        {
            settings.path.push_back(Substream::ObjectDynamicPath);
            settings.path.back().object_path_name = path;
            dynamic_serialization->deserializeBinaryBulkStatePrefix(settings, object_state->dynamic_path_states[path], cache);
            settings.path.pop_back();
        }

        settings.path.pop_back();
        state = std::move(object_state);
        return;
    }

    if (settings.prefixes_deserialization_thread_pool && !structure_state_concrete->sorted_dynamic_paths->empty())
    {
        /// Split deserialization of prefixes into several tasks and execute them in parallel inside thread pool.
        size_t num_tasks = std::min(settings.prefixes_deserialization_thread_pool->getMaxThreads(), structure_state_concrete->sorted_dynamic_paths->size());
        std::vector<std::shared_ptr<DeserializationTask>> tasks;
        tasks.reserve(num_tasks);
        /// We need to create a copy of states cache for each task, because it's not thread-safe.
        /// We will merge them together with the original cache later.
        std::vector<std::unique_ptr<SubstreamsDeserializeStatesCache>> caches;
        caches.reserve(num_tasks);

        /// Create an entry for each dynamic path state beforehand.
        for (const auto & path : *structure_state_concrete->sorted_dynamic_paths)
            object_state->dynamic_path_states[path] = nullptr;

        size_t task_size = std::max(structure_state_concrete->sorted_dynamic_paths->size() / num_tasks, 1uz);

        /// Ensure all already-scheduled tasks are drained on any exit path (including exceptions),
        /// so pool threads do not dereference dangling references to stack locals.
        SCOPE_EXIT(
            for (const auto & task : tasks)
                task->tryExecute();
            for (const auto & task : tasks)
                task->wait();
        );

        for (size_t i = 0; i != num_tasks; ++i)
        {
            auto cache_copy = cache ? std::make_unique<SubstreamsDeserializeStatesCache>(*cache) : nullptr;
            size_t batch_start = i * task_size;
            size_t batch_end = (i + 1) == num_tasks ? structure_state_concrete->sorted_dynamic_paths->size() : (i + 1) * task_size;
            auto deserialize = [&, batch_start, batch_end, cache_ptr = cache_copy.get()]()
            {
                auto settings_copy = settings;
                for (size_t j = batch_start; j != batch_end; ++j)
                {
                    settings_copy.path.push_back(Substream::ObjectDynamicPath);
                    settings_copy.path.back().object_path_name = (*structure_state_concrete->sorted_dynamic_paths)[j];
                    dynamic_serialization->deserializeBinaryBulkStatePrefix(settings_copy, object_state->dynamic_path_states.at((*structure_state_concrete->sorted_dynamic_paths)[j]), cache_ptr);
                    settings_copy.path.pop_back();
                }
            };

            auto task = std::make_shared<DeserializationTask>(std::move(deserialize));
            static_cast<void>(settings.prefixes_deserialization_thread_pool->trySchedule(
                attachedJob(ThreadName::PREFIX_READER, [task_ptr = task] { task_ptr->tryExecute(); })));

            tasks.push_back(task);
            caches.push_back(std::move(cache_copy));
        }

        /// Now when all tasks were put into thread pool, we can try to steal and execute some tasks.
        for (const auto & task : tasks)
            task->tryExecute();

        /// Now all tasks are either executing by thread pool or were already executed by this thread.
        /// Wait for all tasks to be executed.
        std::exception_ptr exception;
        for (const auto & task : tasks)
        {
            if (auto e = task->wait())
                exception = e;
        }

        /// Rethrow exception if any.
        if (exception)
            std::rethrow_exception(exception);

        /// If we have states cache, merge all copied caches from tasks into the original cache.
        if (cache)
        {
            for (const auto & cache_copy : caches)
                cache->merge(*cache_copy);
        }
    }
    else
    {
        for (const auto & path : *structure_state_concrete->sorted_dynamic_paths)
        {
            settings.path.push_back(Substream::ObjectDynamicPath);
            settings.path.back().object_path_name = path;
            dynamic_serialization->deserializeBinaryBulkStatePrefix(settings, object_state->dynamic_path_states[path], cache);
            settings.path.pop_back();
        }
    }

    settings.path.push_back(Substream::ObjectSharedData);
    object_state->shared_data_serialization = SerializationObjectSharedData::create(structure_state_concrete->shared_data_serialization_version, dynamic_type, dynamic_serialization, structure_state_concrete->shared_data_buckets);
    object_state->shared_data_serialization->deserializeBinaryBulkStatePrefix(settings, object_state->shared_data_state, cache);
    settings.path.pop_back();

    if (object_state->use_typed_shared_data)
    {
        settings.path.push_back(Substream::ObjectTypedSharedData);
        typed_shared_data_serialization->deserializeBinaryBulkStatePrefix(settings, object_state->typed_shared_data_state, cache);
        settings.path.pop_back();
    }

    settings.path.pop_back();

    state = std::move(object_state);
}

ISerialization::DeserializeBinaryBulkStatePtr SerializationObject::deserializeObjectStructureStatePrefix(
    DeserializeBinaryBulkSettings & settings, SubstreamsDeserializeStatesCache * cache)
{
    settings.path.push_back(Substream::ObjectStructure);

    DeserializeBinaryBulkStatePtr state = nullptr;
    /// Check if we already deserialized this state. It can happen when we read both object column and its subcolumns.
    if (auto cached_state = getFromSubstreamsDeserializeStatesCache(cache, settings.path))
    {
        state = cached_state;
    }
    else if (auto * structure_stream = settings.getter(settings.path))
    {
        /// Read structure serialization version.
        UInt64 serialization_version = 0;
        readBinaryLittleEndian(serialization_version, *structure_stream);
        SerializationVersion::checkVersion(serialization_version, settings.native_format);
        auto structure_state = std::make_shared<DeserializeBinaryBulkStateObjectStructure>(serialization_version);
        if (structure_state->serialization_version.value == SerializationVersion::FLATTENED)
        {
            /// Read the list of flattened paths.
            size_t paths_size = 0;
            readVarUInt(paths_size, *structure_stream);
            reserveOrThrowTooManyPaths(structure_state->flattened_paths, paths_size);
            for (size_t i = 0; i != paths_size; ++i)
            {
                String path;
                readStringBinaryGrowing(path, *structure_stream);
                structure_state->flattened_paths.push_back(std::move(path));
            }

            /// The same path twice would be added to the column twice, as a dynamic path and into shared
            /// data. The views are taken after the list is complete: the capped `reserve` above means the
            /// vector can still grow while it is read, which would invalidate views of short (SSO) paths.
            std::unordered_set<std::string_view> unique_paths;
            unique_paths.reserve(structure_state->flattened_paths.size());
            for (const auto & path : structure_state->flattened_paths)
            {
                if (!unique_paths.insert(path).second)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Duplicate path {} in the list of paths of a flattened Object column", path);
            }
        }
        else if (structure_state->serialization_version.value == SerializationVersion::STRING)
        {
            /// Do nothing
        }
        else
        {
            if (structure_state->serialization_version.value == SerializationVersion::V1)
            {
                /// Skip max_dynamic_paths parameter in V1 serialization version.
                size_t max_dynamic_paths = 0;
                readVarUInt(max_dynamic_paths, *structure_stream);
            }

            /// Read the sorted list of dynamic paths.
            size_t dynamic_paths_size = 0;
            readVarUInt(dynamic_paths_size, *structure_stream);
            structure_state->sorted_dynamic_paths = std::make_shared<VectorWithMemoryTracking<String>>();
            reserveOrThrowTooManyPaths(*structure_state->sorted_dynamic_paths, dynamic_paths_size);
            for (size_t i = 0; i != dynamic_paths_size; ++i)
            {
                String path;
                readStringBinaryGrowing(path, *structure_stream);
                structure_state->sorted_dynamic_paths->push_back(std::move(path));
            }
            structure_state->dynamic_paths.insert(structure_state->sorted_dynamic_paths->begin(), structure_state->sorted_dynamic_paths->end());
            /// A duplicate would leave the column with fewer dynamic paths than the data has.
            if (structure_state->dynamic_paths.size() != structure_state->sorted_dynamic_paths->size())
                throw Exception(
                    settings.native_format ? ErrorCodes::INCORRECT_DATA : ErrorCodes::CORRUPTED_DATA,
                    "Duplicate path in the list of dynamic paths of an Object column");

            /// If we have V3 Object serialization, read shared data serialization version.
            if (structure_state->serialization_version.value == SerializationVersion::V3)
            {
                UInt64 shared_data_serialization_version = 0;
                readVarUInt(shared_data_serialization_version, *structure_stream);
                structure_state->shared_data_serialization_version = SerializationObjectSharedData::SerializationVersion(shared_data_serialization_version);
                /// If shared serialization version supports buckets, read number of buckets.
                if (structure_state->shared_data_serialization_version.value == SerializationObjectSharedData::SerializationVersion::MAP_WITH_BUCKETS
                    || structure_state->shared_data_serialization_version.value == SerializationObjectSharedData::SerializationVersion::ADVANCED
                    || structure_state->shared_data_serialization_version.value == SerializationObjectSharedData::SerializationVersion::ADVANCED_CHUNKED)
                {
                    readVarUInt(structure_state->shared_data_buckets, *structure_stream);
                    throwIfInvalidNumberOfBuckets(structure_state->shared_data_buckets);
                }
            }

            /// In Wide parts the statistics are the last data in the structure stream, so skipped ones can be left unread.
            /// In other layouts they are followed by other data and must be consumed.
            using StatisticsMode = DeserializeBinaryBulkSettings::StatisticsMode;
            if (settings.read_statistics == StatisticsMode::READ
                || (settings.read_statistics == StatisticsMode::SKIP && settings.data_part_type != MergeTreeDataPartType::Wide))
            {
                bool has_statistics = true;
                /// In V3 version we have additional flag that indicates if we have statistics or not.
                if (structure_state->serialization_version.value == SerializationVersion::V3)
                    readBinary(has_statistics, *structure_stream);
                if (has_statistics)
                {
                    ColumnObject::Statistics statistics;
                    statistics.max_shared_data_paths
                        = settings.object_shared_data_max_paths_in_statistics.value_or(ColumnObject::Statistics::DEFAULT_MAX_SHARED_DATA_PATHS);
                    statistics.dynamic_paths_statistics.reserve(structure_state->sorted_dynamic_paths->size());
                    /// First, read dynamic paths statistics.
                    for (const auto & path : *structure_state->sorted_dynamic_paths)
                        readVarUInt(statistics.dynamic_paths_statistics[path], *structure_stream);

                    /// Second, read shared data paths statistics.
                    size_t size = 0;
                    readVarUInt(size, *structure_stream);
                    reserveOrThrowTooManyPaths(statistics.shared_data_paths_statistics, size);
                    String path;
                    for (size_t i = 0; i != size; ++i)
                    {
                        readStringBinary(path, *structure_stream);
                        readVarUInt(statistics.shared_data_paths_statistics[path], *structure_stream);
                    }

                    if (settings.read_statistics == StatisticsMode::READ)
                        structure_state->statistics = std::make_shared<const ColumnObject::Statistics>(std::move(statistics));
                }
            }
        }

        state = std::move(structure_state);
        addToSubstreamsDeserializeStatesCache(cache, settings.path, state);

        /// We won't read from this stream anymore so we can release it.
        if (settings.release_stream_callback)
            settings.release_stream_callback(settings.path);
    }

    settings.path.pop_back();
    return state;
}

void SerializationObject::serializeBinaryBulkWithMultipleStreams(
    const IColumn & column,
    size_t offset,
    size_t limit,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    auto * object_state = checkAndGetState<SerializeBinaryBulkStateObject>(state);

    if (object_state->serialization_version.value == SerializationVersion::STRING)
    {
        /// Serialize JSON column as single stream of JSON strings.
        settings.path.push_back(Substream::ObjectData);
        auto * data_stream = settings.getter(settings.path);
        settings.path.pop_back();

        if (!data_stream)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Got empty stream for String data in SerializationObject::serializeBinaryBulkWithMultipleStreams");

        size_t end = limit && offset + limit < column.size() ? offset + limit : column.size();
        WriteBufferFromOwnString buf;
        FormatSettings format_settings = settings.format_settings ? *settings.format_settings : FormatSettings{};
        for (size_t i = offset; i != end; ++i)
        {
            serializeText(column, i, buf, format_settings);
            const auto & data = buf.str();
            writeStringBinary(data, *data_stream);
            buf.restart();
        }

        return;
    }

    const auto & column_object = assert_cast<const ColumnObject &>(column);
    const auto & typed_paths = column_object.getTypedPaths();

    if (source_serialization)
        source_serialization->serializeBinaryBulkWithMultipleStreams(*column_object.getSourcePtr(), offset, limit, settings, object_state->source_state);

    if (object_state->serialization_version.value == SerializationVersion::FLATTENED)
    {
        settings.path.push_back(Substream::ObjectData);

        for (const auto & path : sorted_typed_paths)
        {
            settings.path.push_back(Substream::ObjectTypedPath);
            settings.path.back().object_path_name = path;
            typed_paths_serializations.at(path)->serializeBinaryBulkWithMultipleStreams(*typed_paths.at(path), offset, limit, settings, object_state->typed_path_states[path]);
            settings.path.pop_back();
        }

        for (const auto & [path, path_column] : object_state->flattened_paths)
        {
            settings.path.push_back(Substream::ObjectDynamicPath);
            settings.path.back().object_path_name = path;
            dynamic_serialization->serializeBinaryBulkWithMultipleStreams(*path_column, offset, limit, settings, object_state->dynamic_path_states[String(path)]);
            settings.path.pop_back();
        }

        settings.path.pop_back();
        return;
    }

    column_object.validateSubcolumnsSizes();
    const auto & dynamic_paths = column_object.getDynamicPaths();
    const auto & shared_data = column_object.getSharedDataPtr();

    if (column_object.getDynamicPaths().size() != object_state->sorted_dynamic_paths.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mismatch of number of dynamic paths in Object. Expected: {}, Got: {}", object_state->sorted_dynamic_paths.size(), column_object.getDynamicPaths().size());

    settings.path.push_back(Substream::ObjectData);

    for (const auto & path : getTypedPathsToSerialize(object_state->use_typed_shared_data))
    {
        settings.path.push_back(Substream::ObjectTypedPath);
        settings.path.back().object_path_name = path;
        typed_paths_serializations.at(path)->serializeBinaryBulkWithMultipleStreams(*typed_paths.at(path), offset, limit, settings, object_state->typed_path_states[path]);
        settings.path.pop_back();
    }

    const auto * dynamic_serialization_typed = assert_cast<const SerializationDynamic *>(dynamic_serialization.get());
    for (const auto & path : object_state->sorted_dynamic_paths)
    {
        settings.path.push_back(Substream::ObjectDynamicPath);
        settings.path.back().object_path_name = path;
        auto it = dynamic_paths.find(path);
        if (it == dynamic_paths.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Dynamic structure mismatch for Object column: dynamic path '{}' is not found in the column", path);
        if (object_state->recalculate_statistics)
        {
            size_t number_of_non_null_values = 0;
            dynamic_serialization_typed->serializeBinaryBulkWithMultipleStreamsAndCountTotalSizeOfVariants(*it->second, offset, limit, settings, object_state->dynamic_path_states[path], number_of_non_null_values);
            object_state->statistics.dynamic_paths_statistics[path] += number_of_non_null_values;
        }
        else
        {
            dynamic_serialization_typed->serializeBinaryBulkWithMultipleStreams(*it->second, offset, limit, settings, object_state->dynamic_path_states[path]);
        }
        settings.path.pop_back();
    }

    settings.path.push_back(Substream::ObjectSharedData);
    object_state->shared_data_serialization->serializeBinaryBulkWithMultipleStreams(*shared_data, offset, limit, settings, object_state->shared_data_state);
    if (object_state->recalculate_statistics)
    {
        /// Calculate statistics for paths in shared data.
        const auto [shared_data_paths, _] = column_object.getSharedDataPathsAndValues();
        const auto & shared_data_offsets = column_object.getSharedDataOffsets();
        size_t start = shared_data_offsets[static_cast<ssize_t>(offset) - 1];
        size_t end = limit == 0 || offset + limit > shared_data_offsets.size() ? shared_data_paths->size() : shared_data_offsets[static_cast<ssize_t>(offset + limit) - 1];
        for (size_t i = start; i != end; ++i)
            object_state->shared_data_paths_counter->add(shared_data_paths->getDataAt(i));
    }
    settings.path.pop_back();

    if (object_state->use_typed_shared_data)
    {
        settings.path.push_back(Substream::ObjectTypedSharedData);
        typed_shared_data_serialization->serializeBinaryBulkWithMultipleStreams(column_object, offset, limit, settings, object_state->typed_shared_data_state);
        settings.path.pop_back();
    }

    settings.path.pop_back();
}

void SerializationObject::serializeBinaryBulkStateSuffix(
    SerializeBinaryBulkSettings & settings, SerializeBinaryBulkStatePtr & state) const
{
    auto * object_state = checkAndGetState<SerializeBinaryBulkStateObject>(state);
    if (object_state->serialization_version.value == SerializationVersion::STRING)
        return;

    if (source_serialization)
        source_serialization->serializeBinaryBulkStateSuffix(settings, object_state->source_state);

    /// Write statistics in suffix if needed.
    if (settings.write_statistics == SerializeBinaryBulkSettings::StatisticsMode::SUFFIX)
    {
        settings.path.push_back(Substream::ObjectStructure);
        auto * stream = settings.getter(settings.path);
        settings.path.pop_back();

        if (!stream)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Missing stream for Object column structure during serialization of binary bulk state suffix");

        /// In V3 serialization version write flag that statistics is not empty.
        /// It is needed to be able to write empty statistics if needed.
        if (object_state->serialization_version.value == SerializationVersion::V3)
            writeBinary(true, *stream);

        /// First, write dynamic paths statistics.
        for (const auto & path : object_state->sorted_dynamic_paths)
            writeVarUInt(object_state->statistics.dynamic_paths_statistics[path], *stream);

        /// Second, write shared data paths statistics.
        const auto shared_data_paths_statistics = object_state->shared_data_paths_counter
            ? std::move(*object_state->shared_data_paths_counter).getMostFrequentPaths()
            : ColumnObject::Statistics::SharedDataPathsStatistics{};
        writeVarUInt(shared_data_paths_statistics.size(), *stream);
        for (const auto & [path, size] : shared_data_paths_statistics)
        {
            writeStringBinary(path, *stream);
            writeVarUInt(size, *stream);
        }
    }

    settings.path.push_back(Substream::ObjectData);

    for (const auto & path : getTypedPathsToSerialize(object_state->use_typed_shared_data))
    {
        settings.path.push_back(Substream::ObjectTypedPath);
        settings.path.back().object_path_name = path;
        typed_paths_serializations.at(path)->serializeBinaryBulkStateSuffix(settings, object_state->typed_path_states[path]);
        settings.path.pop_back();
    }

    if (object_state->serialization_version.value == SerializationVersion::FLATTENED)
    {
        for (const auto & [path, _] : object_state->flattened_paths)
        {
            settings.path.push_back(Substream::ObjectDynamicPath);
            settings.path.back().object_path_name = path;
            dynamic_serialization->serializeBinaryBulkStateSuffix(settings, object_state->dynamic_path_states[String(path)]);
            settings.path.pop_back();
        }

        settings.path.pop_back();
        return;
    }

    for (const auto & path : object_state->sorted_dynamic_paths)
    {
        settings.path.push_back(Substream::ObjectDynamicPath);
        settings.path.back().object_path_name = path;
        dynamic_serialization->serializeBinaryBulkStateSuffix(settings, object_state->dynamic_path_states[path]);
        settings.path.pop_back();
    }

    settings.path.push_back(Substream::ObjectSharedData);
    object_state->shared_data_serialization->serializeBinaryBulkStateSuffix(settings, object_state->shared_data_state);
    settings.path.pop_back();

    if (object_state->use_typed_shared_data)
    {
        settings.path.push_back(Substream::ObjectTypedSharedData);
        typed_shared_data_serialization->serializeBinaryBulkStateSuffix(settings, object_state->typed_shared_data_state);
        settings.path.pop_back();
    }

    settings.path.pop_back();
}

void SerializationObject::deserializeBinaryBulkWithMultipleStreams(
    IColumn & column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsCache * cache) const
{
    if (!state)
        return;

    auto * object_state = checkAndGetState<DeserializeBinaryBulkStateObject>(state);
    auto * structure_state = checkAndGetState<DeserializeBinaryBulkStateObjectStructure>(object_state->structure_state);
    if (structure_state->serialization_version.value == SerializationVersion::STRING)
    {
        /// Read JSON column as single stream of JSON strings.
        settings.path.push_back(Substream::ObjectData);
        auto * data_stream = settings.getter(settings.path);
        settings.path.pop_back();

        if (!data_stream)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Missing stream for Object data serialization in SerializationObject::deserializeBinaryBulkWithMultipleStreams");

        String data;
        FormatSettings format_settings = settings.format_settings ? *settings.format_settings : FormatSettings{};
        for (size_t i = 0; i != limit; ++i)
        {
            readStringBinaryGrowing(data, *data_stream);
            ReadBufferFromString buf(data);
            deserializeObject(column, data, format_settings);
        }
        return;
    }

    auto & column_object = assert_cast<ColumnObject &>(column);
    auto & typed_paths = column_object.getTypedPaths();
    /// Taken before reading: once read, the source column is shared with the substreams cache.
    IColumn * source_column = column_object.hasSource() ? &column_object.getSourceColumn() : nullptr;

    if (source_serialization)
    {
        if (!source_column)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Object column {} doesn't have the source column", column_object.getName());
        source_serialization->deserializeBinaryBulkWithMultipleStreams(*source_column, limit, settings, object_state->source_state, cache);
    }

    if (structure_state->serialization_version.value == SerializationVersion::FLATTENED)
    {
        const size_t prev_num_rows = column_object.size();

        settings.path.push_back(Substream::ObjectData);
        for (const auto & path : sorted_typed_paths)
        {
            settings.path.push_back(Substream::ObjectTypedPath);
            settings.path.back().object_path_name = path;
            typed_paths_serializations.at(path)->deserializeBinaryBulkWithMultipleStreams(*typed_paths[path], limit, settings, object_state->typed_path_states[path], cache);
            settings.path.pop_back();

            if (typed_paths[path]->size() != prev_num_rows + limit)
                throw Exception(
                    settings.native_format ? ErrorCodes::INCORRECT_DATA : ErrorCodes::CORRUPTED_DATA,
                    "Unexpected size of typed path {} in flattened Object column: {}. Expected size {}",
                    path,
                    typed_paths[path]->size() - prev_num_rows,
                    limit);
        }

        MutableColumns flattened_paths_columns;
        flattened_paths_columns.reserve(structure_state->flattened_paths.size());
        for (const auto & path : structure_state->flattened_paths)
        {
            settings.path.push_back(Substream::ObjectDynamicPath);
            settings.path.back().object_path_name = path;
            flattened_paths_columns.emplace_back(dynamic_type->createColumn());
            dynamic_serialization->deserializeBinaryBulkWithMultipleStreams(*flattened_paths_columns.back(), limit, settings, object_state->dynamic_path_states[path], cache);
            settings.path.pop_back();

            if (flattened_paths_columns.back()->size() != limit)
                throw Exception(
                    settings.native_format ? ErrorCodes::INCORRECT_DATA : ErrorCodes::CORRUPTED_DATA,
                    "Unexpected size of flattened path {} in flattened Object column: {}. Expected size {}",
                    path,
                    flattened_paths_columns.back()->size(),
                    limit);
        }

        if (source_column && source_column->size() != prev_num_rows + limit)
            throw Exception(
                settings.native_format ? ErrorCodes::INCORRECT_DATA : ErrorCodes::LOGICAL_ERROR,
                "Unexpected size of the source column in flattened Object column: {}. Expected size {}",
                source_column->size() - prev_num_rows,
                limit);

        settings.path.pop_back();
        unflattenAndInsertPaths(structure_state->flattened_paths, std::move(flattened_paths_columns), column_object, limit);
        return;
    }

    /// If it's a new object column, set dynamic paths and statistics.
    if (column_object.empty())
    {
        column_object.setMaxDynamicPaths(structure_state->sorted_dynamic_paths->size());
        column_object.setDynamicPaths(*structure_state->sorted_dynamic_paths);
        column_object.setStatistics(structure_state->statistics);
        column_object.fixDynamicStructure();
    }

    auto & dynamic_paths = column_object.getDynamicPaths();
    auto & shared_data = column_object.getSharedDataPtr();

    settings.path.push_back(Substream::ObjectData);
    for (const auto & path : getTypedPathsToSerialize(object_state->use_typed_shared_data))
    {
        settings.path.push_back(Substream::ObjectTypedPath);
        settings.path.back().object_path_name = path;
        typed_paths_serializations.at(path)->deserializeBinaryBulkWithMultipleStreams(*typed_paths[path], limit, settings, object_state->typed_path_states[path], cache);
        settings.path.pop_back();
    }

    for (const auto & path : *structure_state->sorted_dynamic_paths)
    {
        settings.path.push_back(Substream::ObjectDynamicPath);
        settings.path.back().object_path_name = path;
        dynamic_serialization->deserializeBinaryBulkWithMultipleStreams(*dynamic_paths[path], limit, settings, object_state->dynamic_path_states[path], cache);
        settings.path.pop_back();
    }

    size_t shared_data_previous_size = shared_data->size();
    settings.path.push_back(Substream::ObjectSharedData);
    object_state->shared_data_serialization->deserializeBinaryBulkWithMultipleStreams(column_object.getSharedDataColumn(), limit, settings, object_state->shared_data_state, cache);
    settings.path.pop_back();

    /// A Native block can carry a reserved path in the shared data, where the prefix check cannot see it.
    /// Data parts are read without this check to keep reads fast.
    if (settings.native_format && source_serialization)
        checkSharedDataPathsAreNotReserved(column_object, shared_data_previous_size);

    if (object_state->use_typed_shared_data)
    {
        settings.path.push_back(Substream::ObjectTypedSharedData);
        typed_shared_data_serialization->deserializeBinaryBulkWithMultipleStreams(column_object, limit, settings, object_state->typed_shared_data_state, cache);
        settings.path.pop_back();
    }

    settings.path.pop_back();

    /// Verify that all typed paths, dynamic paths and shared data has consistent sizes
    size_t expected_size = shared_data->size();
    for (const auto & [path, path_column] : typed_paths)
    {
        if (path_column->size() != expected_size)
            throw Exception(settings.native_format ? ErrorCodes::INCORRECT_DATA : ErrorCodes::CORRUPTED_DATA, "Unexpected size of typed path {}: {}. Expected size {}", path, path_column->size(), expected_size);
    }

    for (const auto & [path, path_column] : dynamic_paths)
    {
        if (path_column->size() != expected_size)
            throw Exception(settings.native_format ? ErrorCodes::INCORRECT_DATA : ErrorCodes::CORRUPTED_DATA, "Unexpected size of dynamic path {}: {}. Expected size {}", path, path_column->size(), expected_size);
    }

    if (source_column && source_column->size() != expected_size)
        throw Exception(settings.native_format ? ErrorCodes::INCORRECT_DATA : ErrorCodes::LOGICAL_ERROR, "Unexpected size of the source column: {}. Expected size {}", source_column->size(), expected_size);

    if (settings.native_format)
        checkSharedDataPaths(column_object, shared_data_previous_size);

    column_object.repairDuplicatesInDynamicPathsAndSharedData(shared_data_previous_size, settings.native_format);
}

MutableColumnPtr SerializationObject::createColumnWithoutSource() const
{
    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> typed_path_columns;
    typed_path_columns.reserve(typed_paths_types.size());
    for (const auto & [path, type] : typed_paths_types)
        typed_path_columns[path] = type->createColumn();

    return ColumnObject::create(
        std::move(typed_path_columns),
        DataTypeObject::DEFAULT_MAX_DYNAMIC_PATHS,
        assert_cast<const DataTypeDynamic &>(*dynamic_type).getMaxDynamicTypes());
}

void SerializationObject::serializeBinary(const Field & field, WriteBuffer & ostr, const DB::FormatSettings & settings) const
{
    /// The same encoding as `serializeBinary` of a column: a value with the source is its source followed by the
    /// object, and as a string only the text. An object alone gets the text created from it, as `ColumnObject::insert`
    /// does.
    const Object * object_ptr = nullptr;
    if (source_serialization && field.getType() == Field::Types::ObjectWithSource)
    {
        const auto & value = field.safeGet<ObjectWithSource>();
        writeStringBinary(value.getSource(), ostr);
        if (settings.binary.write_json_as_string)
            return;
        object_ptr = &value.getObject();
    }
    else
    {
        if (source_serialization || settings.binary.write_json_as_string)
        {
            auto column = createColumnWithoutSource();
            column->insert(field);
            WriteBufferFromOwnString buf;
            serializeText(*column, 0, buf, source_serialization ? getJSONRoundTripFormatSettings(settings) : settings);
            writeStringBinary(buf.str(), ostr);
            if (settings.binary.write_json_as_string)
                return;
        }
        object_ptr = &field.safeGet<Object>();
    }

    const auto & object = *object_ptr;
    /// Serialize number of paths and then pairs (path, value).
    writeVarUInt(object.size(), ostr);
    for (const auto & [path, value] : object)
    {
        writeStringBinary(path, ostr);
        if (auto it = typed_paths_serializations.find(path); it != typed_paths_serializations.end())
            it->second->serializeBinary(value, ostr, settings);
        else
            dynamic_serialization->serializeBinary(value, ostr, settings);
    }
}

void SerializationObject::serializeBinary(const IColumn & col, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    /// A value with the source is its source followed by the object, as parsing the source does not always give the
    /// object (it depends on the parsing settings, and the object may have been converted since). As a string it is
    /// only the source.
    if (source_serialization)
    {
        writeStringBinary(assert_cast<const ColumnObject &>(col).getSourceColumn().getDataAt(row_num), ostr);
        if (settings.binary.write_json_as_string)
            return;
    }
    else if (settings.binary.write_json_as_string)
    {
        /// Serialize row as JSON string.
        WriteBufferFromOwnString buf;
        serializeText(col, row_num, buf, settings);
        writeStringBinary(buf.str(), ostr);
        return;
    }

    const auto & column_object = assert_cast<const ColumnObject &>(col);
    const auto & typed_paths = column_object.getTypedPaths();
    const auto & dynamic_paths = column_object.getDynamicPaths();
    const auto & shared_data_offsets = column_object.getSharedDataOffsets();
    size_t offset = shared_data_offsets[ssize_t(row_num) - 1];
    size_t end = shared_data_offsets[ssize_t(row_num)];

    /// Calculate number of non-null dynamic paths.
    size_t non_null_dynamic_pats = 0;
    for (const auto & [_, column] : dynamic_paths)
        non_null_dynamic_pats += !column->isNullAt(row_num);
    /// Serialize number of paths and then pairs (path, value).
    writeVarUInt(typed_paths.size() + non_null_dynamic_pats + (end - offset), ostr);

    for (const auto & [path, column] : typed_paths)
    {
        writeStringBinary(path, ostr);
        typed_paths_serializations.at(path)->serializeBinary(*column, row_num, ostr, settings);
    }

    for (const auto & [path, column] : dynamic_paths)
    {
        if (!column->isNullAt(row_num))
        {
            writeStringBinary(path, ostr);
            dynamic_serialization->serializeBinary(*column, row_num, ostr, settings);
        }
    }

    const auto [shared_data_paths, shared_data_values] = column_object.getSharedDataPathsAndValues();
    for (size_t i = offset; i != end; ++i)
    {
        writeStringBinary(shared_data_paths->getDataAt(i), ostr);
        auto value = shared_data_values->getDataAt(i);
        ostr.write(value.data(), value.size());
    }
}

void SerializationObject::deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings & settings) const
{
    String source;
    if (settings.binary.read_json_as_string)
    {
        readStringBinaryGrowing(source, istr);
        auto column = createColumnWithoutSource();
        deserializeObject(*column, source, settings);
        Field object = (*column)[0];
        if (source_serialization)
            field = ObjectWithSource(std::move(object.safeGet<Object>()), std::move(source));
        else
            field = std::move(object);
        return;
    }

    if (source_serialization)
        readStringBinaryGrowing(source, istr);

    Object object;
    size_t number_of_paths = 0;
    readVarUInt(number_of_paths, istr);
    if (settings.binary.max_object_size && number_of_paths > settings.binary.max_object_size)
        throw Exception(
            ErrorCodes::TOO_LARGE_ARRAY_SIZE,
            "Too many paths in a single object: {}. The maximum is: {}. To increase the maximum, use setting "
            "format_binary_max_object_size",
            number_of_paths,
            settings.binary.max_object_size);

    /// Read pairs (path, value).
    for (size_t i = 0; i != number_of_paths; ++i)
    {
        String path;
        readStringBinaryGrowing(path, istr);
        checkPathIsNotReserved(path);
        /// Typed paths are never skipped.
        if (auto it = typed_paths_serializations.find(path); it != typed_paths_serializations.end())
        {
            it->second->deserializeBinary(object[path], istr, settings);
        }
        /// Full match regardless of the setting, see `deserializeBinary` of a column.
        else if (!paths_to_skip->shouldSkip(path, /*partial_match_regexps=*/ false, /*check_parents=*/ true))
        {
            dynamic_serialization->deserializeBinary(object[path], istr, settings);
        }
        else
        {
            /// Skip value of this path.
            Field tmp;
            dynamic_serialization->deserializeBinary(tmp, istr, settings);
        }
    }

    /// Absent typed paths get their defaults, as in the deserialization into a column.
    for (const auto & [path, type] : typed_paths_types)
        object.try_emplace(path, type->getDefault());

    if (source_serialization)
        field = ObjectWithSource(std::move(object), std::move(source));
    else
        field = std::move(object);
}

void SerializationObject::serializeForHashCalculation(const IColumn & column, size_t row_num, WriteBuffer & ostr) const
{
    /// Iterate over paths in sorted order and serialize path and its value.
    const auto & column_object = assert_cast<const ColumnObject &>(column);
    for (auto it = ColumnObject::SortedPathsIterator(column_object, row_num); !it.end(); it.next())
    {
        auto path_info = it.getCurrentPathInfo();
        writeStringBinary(path_info.path, ostr);
        if (path_info.type == ColumnObject::SortedPathsIterator::PathType::TYPED)
        {
            String path = String(path_info.path);
            /// We want to write values of typed paths the same as dynamic paths,
            /// so hash doesn't depend on the typed paths, only on the actual values.
            if (isDynamic(typed_paths_types.at(path)))
            {
                typed_paths_serializations.at(path)->serializeForHashCalculation(*path_info.column, path_info.row, ostr);
            }
            else
            {
                SerializationDynamic::serializeVariantForHashCalculation(
                    *path_info.column,
                    typed_paths_serializations.at(path),
                    typed_paths_types.at(path),
                    path_info.row,
                    ostr);
            }
        }
        else
        {
            dynamic_serialization->serializeForHashCalculation(*path_info.column, path_info.row, ostr);
        }
    }

    /// The source is a part of the value, as in `ColumnObject::compareAt`.
    if (column_object.hasSource())
        writeStringBinary(column_object.getSourceColumn().getDataAt(row_num), ostr);
}

/// Restore column object to the state with previous size.
/// We can use it in case of an exception during deserialization.
void SerializationObject::restoreColumnObject(ColumnObject & column_object, size_t prev_size)
{
    auto & typed_paths = column_object.getTypedPaths();
    auto & dynamic_paths = column_object.getDynamicPaths();
    auto [shared_data_paths, shared_data_values] = column_object.getSharedDataPathsAndValues();
    auto & shared_data_offsets = column_object.getSharedDataOffsets();

    for (auto & [_, column] : typed_paths)
    {
        if (column->size() > prev_size)
            column->popBack(column->size() - prev_size);
    }

    for (auto & [_, column] : dynamic_paths)
    {
        if (column->size() > prev_size)
            column->popBack(column->size() - prev_size);
    }

    if (column_object.hasSource() && column_object.getSourceColumn().size() > prev_size)
        column_object.getSourceColumn().popBack(column_object.getSourceColumn().size() - prev_size);

    if (shared_data_offsets.size() > prev_size)
        shared_data_offsets.resize(prev_size);
    size_t prev_shared_data_offset = shared_data_offsets.back();
    if (shared_data_paths->size() > prev_shared_data_offset)
        shared_data_paths->popBack(shared_data_paths->size() - prev_shared_data_offset);
    if (shared_data_values->size() > prev_shared_data_offset)
        shared_data_values->popBack(shared_data_values->size() - prev_shared_data_offset);
}

void SerializationObject::deserializeBinary(IColumn & col, ReadBuffer & istr, const FormatSettings & settings) const
{
    updateMaxDynamicPathsLimitIfNeeded(col, settings);

    if (settings.binary.read_json_as_string)
    {
        String data;
        readStringBinaryGrowing(data, istr);
        deserializeObject(col, data, settings);
        return;
    }

    /// A value with the source is encoded as its source followed by the object, see `serializeBinary`.
    String source;
    if (source_serialization)
        readStringBinaryGrowing(source, istr);

    auto & column_object = assert_cast<ColumnObject &>(col);
    auto & typed_paths = column_object.getTypedPaths();
    auto & dynamic_paths = column_object.getDynamicPaths();
    auto [shared_data_paths, shared_data_values] = column_object.getSharedDataPathsAndValues();
    auto & shared_data_offsets = column_object.getSharedDataOffsets();

    size_t number_of_paths = 0;
    readVarUInt(number_of_paths, istr);
    if (settings.binary.max_object_size && number_of_paths > settings.binary.max_object_size)
        throw Exception(
            ErrorCodes::TOO_LARGE_ARRAY_SIZE,
            "Too many paths in a single object: {}. The maximum is: {}. To increase the maximum, use setting "
            "format_binary_max_object_size",
            number_of_paths,
            settings.binary.max_object_size);

    std::vector<std::pair<String, String>> paths_and_values_for_shared_data;
    size_t prev_size = column_object.size();
    try
    {
        /// Read pairs (path, value).
        for (size_t i = 0; i != number_of_paths; ++i)
        {
            String path;
            readStringBinaryGrowing(path, istr);
            checkPathIsNotReserved(path);
            /// Typed paths are never skipped. Regexps are matched in full regardless of the setting: binary data
            /// often holds values already parsed under the type (aggregate states, `Dynamic`) and is read with
            /// default settings, and full matching never skips a path that parsing under either mode kept.
            if (typed_paths_serializations.contains(path)
                || !paths_to_skip->shouldSkip(path, /*partial_match_regexps=*/ false, /*check_parents=*/ true))
            {
                /// Check if we have this path in typed paths.
                if (auto typed_it = typed_paths_serializations.find(path); typed_it != typed_paths_serializations.end())
                {
                    auto & typed_column = typed_paths[path];
                    /// Check if we already had this path.
                    if (typed_column->size() > prev_size)
                    {
                        if (!settings.json.type_json_skip_duplicated_paths)
                            throw Exception(ErrorCodes::INCORRECT_DATA, "Found duplicated path during binary deserialization of JSON type: {}. You can enable setting type_json_skip_duplicated_paths to skip duplicated paths during insert", path);

                        /// Skip value of this path.
                        auto tmp_column = typed_column->cloneEmpty();
                        typed_it->second->deserializeBinary(*tmp_column, istr, settings);
                    }
                    else
                    {
                        typed_it->second->deserializeBinary(*typed_column, istr, settings);
                    }
                }
                /// Check if we have this path in dynamic paths.
                else if (auto dynamic_it = dynamic_paths.find(path); dynamic_it != dynamic_paths.end())
                {
                    /// Check if we already had this path.
                    if (dynamic_it->second->size() > prev_size)
                    {
                        if (!settings.json.type_json_skip_duplicated_paths)
                            throw Exception(ErrorCodes::INCORRECT_DATA, "Found duplicated path during binary deserialization of JSON type: {}. You can enable setting type_json_skip_duplicated_paths to skip duplicated paths during insert", path);

                        /// Skip value of this path.
                        auto tmp_column = dynamic_it->second->cloneEmpty();
                        dynamic_serialization->deserializeBinary(*tmp_column, istr, settings);
                    }
                    else
                    {
                        dynamic_serialization->deserializeBinary(*dynamic_it->second, istr, settings);
                    }
                }
                /// Try to add a new dynamic paths.
                else if (auto * dynamic_column = column_object.tryToAddNewDynamicPath(path))
                {
                    dynamic_serialization->deserializeBinary(*dynamic_column, istr, settings);
                }
                /// Otherwise this path should go to shared data.
                else
                {
                    String value;
                    Field field;
                    readParsedValueIntoString(value, istr, [&](ReadBuffer & buf){ dynamic_serialization->deserializeBinary(field, buf, settings); });
                    /// Keep nulls as empty values, so a later duplicate of this path is skipped too.
                    if (field.isNull())
                        value.clear();
                    paths_and_values_for_shared_data.emplace_back(std::move(path), std::move(value));
                }
            }
            else
            {
                /// Skip value of this path.
                Field tmp;
                dynamic_serialization->deserializeBinary(tmp, istr, settings);
            }
        }

        /// Sort by path only, so the first value of a duplicated path is kept.
        std::stable_sort(
            paths_and_values_for_shared_data.begin(),
            paths_and_values_for_shared_data.end(),
            [](const auto & lhs, const auto & rhs) { return lhs.first < rhs.first; });
        for (size_t i = 0; i != paths_and_values_for_shared_data.size(); ++i)
        {
            const auto & [path, value] = paths_and_values_for_shared_data[i];
            if (i != 0 && path == paths_and_values_for_shared_data[i - 1].first)
            {
                if (!settings.json.type_json_skip_duplicated_paths)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Found duplicated path during binary deserialization of JSON type: {}. You can enable setting type_json_skip_duplicated_paths to skip duplicated paths during insert", path);
            }
            /// Don't write nulls into shared data.
            else if (!value.empty())
            {
                shared_data_paths->insertData(path.data(), path.size());
                shared_data_values->insertData(value.data(), value.size());
            }
        }
        shared_data_offsets.push_back(shared_data_paths->size());

        /// Insert default to all remaining typed and dynamic paths.
        for (auto & [path, column] : typed_paths)
        {
            if (column->size() == prev_size)
                typed_paths_types.at(path)->insertDefaultInto(*column);
        }

        for (auto & [_, column] : column_object.getDynamicPathsPtrs())
        {
            if (column->size() == prev_size)
                column->insertDefault();
        }

        if (column_object.hasSource())
            column_object.insertSource(source, settings.json_max_string_column_growth_step);
    }
    catch (...)
    {
        restoreColumnObject(column_object, prev_size);
        throw;
    }
}

void SerializationObject::updateMaxDynamicPathsLimitIfNeeded(IColumn & column, const FormatSettings & format_settings)
{
    if (!format_settings.json.max_dynamic_subcolumns_in_json_type_parsing)
        return;

    /// Not restricted to an empty column: rows inserted before the first parsed object (a default for
    /// an absent field, a null) must not stop the limit from being applied.
    auto & column_object = assert_cast<ColumnObject &>(column);
    /// Lower the upper bound and not just max_dynamic_paths, otherwise aggregating the parsed data
    /// raises the limit back.
    size_t limit = *format_settings.json.max_dynamic_subcolumns_in_json_type_parsing;
    if (limit < column_object.getMaxDynamicPathsUpperBound() && limit >= column_object.getDynamicPaths().size())
        column_object.setMaxDynamicPathsUpperBound(limit);
}

}
