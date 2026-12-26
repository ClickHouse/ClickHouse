#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergTableStatisticsNdv.h>

#if USE_AVRO

#include <Columns/ColumnConst.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <Databases/DataLake/ICatalog.h>
#include <IO/SharedThreadPools.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/Impl/Puffin/PuffinThetaSketch.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Processors/Formats/Impl/Puffin/PuffinReader.h>
#include <Processors/Formats/Impl/Puffin/PuffinWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/FileNamesGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/ObjectStorage/Utils.h>

#include <functional>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

namespace DB
{

namespace ErrorCodes
{
    extern const int NETWORK_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace Setting
{
    extern const SettingsBool iceberg_write_table_statistics_ndv;
}

namespace FailPoints
{
    extern const char iceberg_writes_lose_statistics_write_response[];
}

struct IcebergColumnSketches::ColumnSketch
{
    size_t position;
    Int32 field_id;
    PuffinColumnThetaSketch sketch;
};

IcebergColumnSketches::IcebergColumnSketches(const Block & header, const Poco::JSON::Array::Ptr & schema_fields)
    : runner((getFormatEncodingThreadPool().initializeWithDefaultSettingsIfNotInitialized(), getFormatEncodingThreadPool().get()), ThreadName::FORMAT_ENCODER)
{
    std::unordered_map<String, Int32> field_name_to_id;
    for (unsigned i = 0; i < schema_fields->size(); ++i)
    {
        const auto field = schema_fields->getObject(i);
        field_name_to_id.emplace(field->getValue<String>(Iceberg::f_name), field->getValue<Int32>(Iceberg::f_id));
    }
    for (size_t position = 0; position < header.columns(); ++position)
    {
        const auto & column = header.getByPosition(position);
        if (!PuffinColumnThetaSketch::isSupportedType(column.type))
            continue;
        if (const auto it = field_name_to_id.find(column.name); it != field_name_to_id.end())
            sketches.push_back({position, it->second, PuffinColumnThetaSketch(column.type)});
    }
}

std::optional<Int32>
IcebergColumnSketches::sketchedFieldId(const String & name, const DataTypePtr & type, const Poco::JSON::Array::Ptr & schema_fields)
{
    if (!PuffinColumnThetaSketch::isSupportedType(type))
        return {};
    for (unsigned i = 0; i < schema_fields->size(); ++i)
    {
        const auto field = schema_fields->getObject(i);
        if (field->getValue<String>(Iceberg::f_name) == name)
            return field->getValue<Int32>(Iceberg::f_id);
    }
    return {};
}

IcebergColumnSketches::~IcebergColumnSketches() = default;

void IcebergColumnSketches::update(const Columns & columns)
{
    /// One task per column, running while the writer goes on with the next chunk, which waits for them here.
    /// A failure must not fail the write, so it only stops the sketches from being published.
    try
    {
        runner.waitForAllToFinishAndRethrowFirstError();
        if (failed)
            return;
        /// Makes the append in `enqueueAndKeepTrack` non-allocating, so a scheduled task is always tracked.
        runner.reserve(sketches.size());
        for (auto & column_sketch : sketches)
        {
            runner.enqueueAndKeepTrack([&column_sketch, column = columns[column_sketch.position]]
            {
                column_sketch.sketch.update(*column);
            });
        }
    }
    catch (...)
    {
        tryLogCurrentException(
            getLogger("IcebergTableStatisticsNdv"), "Cannot update the column sketches, no statistics will be written");
        failed = true;
    }
}

IcebergColumnSketches::Finished IcebergColumnSketches::finish()
{
    runner.waitForAllToFinishAndRethrowFirstError();
    if (failed)
        return {};
    std::map<Int32, String> result;
    for (const auto & column : sketches)
        result.emplace(column.field_id, column.sketch.serialize().bytes);
    return result;
}

namespace
{

/// A blob property: the id of the schema whose types the values were hashed with, set only on a sketch that counts exactly
/// the live rows of its snapshot.
/// Only `MATERIALIZE STATISTICS` writes it, reading through the query pipeline: a commit cannot vouch for its writer's sketch input.
constexpr auto EXACT_SCHEMA_ID_PROPERTY = "clickhouse-exact-schema-id";

/// A theta sketch of one field of `snapshot_id` that the statistics entry also lists.
bool isSnapshotSketch(const PuffinBlob & blob, Int64 snapshot_id, const std::unordered_set<Int32> & entry_fields)
{
    return blob.type == PUFFIN_DATASKETCHES_THETA_BLOB_TYPE && blob.fields.size() == 1 && blob.snapshot_id == snapshot_id
        && entry_fields.contains(blob.fields[0]);
}

/// Nothing for a malformed schema id.
std::optional<Int64> parseSchemaId(const String & value)
{
    Int64 schema_id = 0;
    if (!tryParse(schema_id, value))
        return {};
    return schema_id;
}

std::optional<Int64> tryGetExactSchemaId(const MapWithMemoryTracking<String, String> & properties)
{
    const auto it = properties.find(EXACT_SCHEMA_ID_PROPERTY);
    return it == properties.end() ? std::nullopt : parseSchemaId(it->second);
}

/// Whether a blob that the statistics entry `entry` lists is marked exact.
bool hasExactBlob(const Poco::JSON::Object::Ptr & entry)
{
    const auto blobs = entry ? entry->getArray(Iceberg::f_blob_metadata) : nullptr;
    for (unsigned i = 0; blobs && i < blobs->size(); ++i)
    {
        const auto properties = blobs->getObject(i)->getObject(Iceberg::f_properties);
        if (properties && properties->has(EXACT_SCHEMA_ID_PROPERTY))
            return true;
    }
    return false;
}

void tryRemoveStatisticsFile(const ObjectStoragePtr & object_storage, const String & path)
{
    try
    {
        object_storage->removeObjectIfExists(StoredObject(path));
    }
    catch (...)
    {
        tryLogCurrentException(getLogger("IcebergTableStatisticsNdv"), fmt::format("Best-effort cleanup failed for {}", path));
    }
}

/// How the current top-level fields differ from the schema a snapshot was written with.
struct SchemaChanges
{
    /// Absent from it and without an `initial-default`: NULL in all its rows.
    std::unordered_set<Int32> null_fields;
    /// Absent from it and primitive: the serialized sketch of its `initial-default`, the value of all its rows, empty for NULL.
    std::map<Int32, String> default_sketches;
    /// With another type in it (a promotion such as `int` to `long`): its sketches hash other bytes.
    std::unordered_set<Int32> retyped_fields;
};

}

static bool mayHaveRows(const Poco::JSON::Object::Ptr & metadata, Int64 snapshot_id);
static Poco::JSON::Object::Ptr findStatisticsEntry(const Poco::JSON::Object::Ptr & metadata, Int64 snapshot_id);
static std::optional<SchemaChanges> schemaChanges(const Poco::JSON::Object::Ptr & metadata, const Poco::JSON::Object::Ptr & other);
static std::optional<String> initialDefaultSketch(const Poco::JSON::Object::Ptr & field);

struct SnapshotStatisticsNdv::ParentSketches
{
    bool has_rows = false;
    /// Serialized, by field id.
    std::map<Int32, String> sketches;
    /// Fields added after the parent without an `initial-default`: a sketch of the new rows is complete for them. A primitive
    /// field added after the parent has the sketch of its default in `sketches`, empty without one.
    std::unordered_set<Int32> fields_null_in_parent;
};

SnapshotStatisticsNdv::SnapshotStatisticsNdv(
    const Poco::JSON::Object::Ptr & metadata_,
    const Poco::JSON::Object::Ptr & snapshot_,
    const Iceberg::IcebergPathResolver & resolver_,
    ObjectStoragePtr object_storage_,
    ContextPtr context_)
    : metadata(metadata_)
    , snapshot(snapshot_)
    , resolver(resolver_)
    , object_storage(std::move(object_storage_))
    , context(std::move(context_))
{
}

/// Whether `readParentSketches` of a commit on the snapshot `parent_snapshot_id` of `metadata` can return sketches:
/// the snapshot has no rows or has a statistics entry. `readParentSketches` also needs the schemas to be known.
bool SnapshotStatisticsNdv::canReadParentSketches(const Poco::JSON::Object::Ptr & metadata, Int64 parent_snapshot_id)
{
    return !mayHaveRows(metadata, parent_snapshot_id) || findStatisticsEntry(metadata, parent_snapshot_id);
}

/// Nothing if the parent snapshot has rows but no usable sketches: none, or of an unknown schema.
std::optional<SnapshotStatisticsNdv::ParentSketches> SnapshotStatisticsNdv::readParentSketches() const
{
    const Int64 parent_snapshot_id
        = snapshot->has(Iceberg::f_parent_snapshot_id) ? snapshot->getValue<Int64>(Iceberg::f_parent_snapshot_id) : -1;
    if (!mayHaveRows(metadata, parent_snapshot_id))
        return ParentSketches{};
    const auto parent_snapshot = Iceberg::findSnapshot(metadata, parent_snapshot_id);
    auto changes = schemaChanges(metadata, parent_snapshot);
    if (!changes)
        return {};

    const auto parent_entry = findStatisticsEntry(metadata, parent_snapshot_id);
    if (!parent_entry)
        return std::nullopt;
    auto buf = openStatisticsFile(parent_entry);
    PuffinReader reader(*buf);
    const auto entry_fields = entrySketchFields(parent_entry, parent_snapshot_id);
    ParentSketches parent{
        .has_rows = true, .sketches = std::move(changes->default_sketches), .fields_null_in_parent = std::move(changes->null_fields)};
    for (const auto & blob : reader.getBlobs())
    {
        /// A file can keep the blobs of an earlier snapshot (Trino's `ANALYZE` of some columns): they miss later rows.
        if (!isSnapshotSketch(blob, parent_snapshot_id, entry_fields))
            continue;
        /// An exact sketch hashed the values as the schema of its `clickhouse-exact-schema-id` types them, which can be newer
        /// than the snapshot's.
        const auto exact_schema_id = tryGetExactSchemaId(blob.properties);
        if (exact_schema_id ? !Iceberg::hasCurrentType(metadata, blob.fields[0], *exact_schema_id) : changes->retyped_fields.contains(blob.fields[0]))
            continue;
        auto bytes = reader.readBlob(blob);
        if (!bytes)
            continue;
        /// Only an exact blob is typed as the current schema, so only it replaces the default sketch of a field added later.
        if (!exact_schema_id)
        {
            parent.sketches.emplace(blob.fields[0], std::move(*bytes));
            continue;
        }
        parent.sketches.insert_or_assign(blob.fields[0], std::move(*bytes));
        parent.fields_null_in_parent.erase(blob.fields[0]);
    }
    return parent;
}

/// Writes `sketches` (those of `exact_field_ids` marked exact for the current schema) and the other blobs of the snapshot's
/// current statistics file as the Puffin file `path`, and registers it in the `statistics` of the metadata.
/// The entry of `replaced_snapshot_id` goes, -1 for none. With `pending_write`, the file is written on the IO pool.
void SnapshotStatisticsNdv::write(
    const SketchByFieldId & sketches,
    const Iceberg::IcebergPathFromMetadata & path,
    Int64 replaced_snapshot_id,
    const std::vector<Int32> & exact_field_ids,
    IcebergStatisticsNdvPendingWrite * pending_write)
{
    const Int64 snapshot_id = snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
    /// Format version 1 has no sequence numbers.
    const Int64 sequence_number
        = snapshot->has(Iceberg::f_metadata_sequence_number) ? snapshot->getValue<Int64>(Iceberg::f_metadata_sequence_number) : 0;

    WriteBufferFromOwnString out;
    PuffinWriter writer(out);
    Poco::JSON::Array::Ptr blob_metadata = new Poco::JSON::Array;
    for (const auto & [field_id, sketch] : sketches)
    {
        auto blob = makeThetaSketchBlobMetadata(field_id, snapshot_id, sequence_number, sketch.ndv);
        if (std::ranges::find(exact_field_ids, field_id) != exact_field_ids.end())
            blob.properties.emplace(EXACT_SCHEMA_ID_PROPERTY, toString(metadata->getValue<Int64>(Iceberg::f_current_schema_id)));
        writer.addBlob(blob, sketch.bytes);
        blob_metadata->add(blob.toJSON(/*in_footer=*/ false));
    }
    const auto current_entry = findStatisticsEntry(metadata, snapshot_id);
    if (current_entry)
    {
        /// Copied as stored: a decompressed blob would keep its `compression-codec`.
        auto buf = openStatisticsFile(current_entry);
        PuffinReader reader(*buf);
        for (const auto & blob : reader.getBlobs())
        {
            if (blob.type == PUFFIN_DATASKETCHES_THETA_BLOB_TYPE && blob.fields.size() == 1 && blob.snapshot_id == snapshot_id
                && sketches.contains(blob.fields[0]))
                continue;
            blob_metadata->add(writer.addBlob(blob, reader.readRawBlob(blob)).toJSON(/*in_footer=*/ false));
        }
    }
    const size_t footer_size = writer.finalize();
    out.finalize();
    String & file = out.str();

    Poco::JSON::Object::Ptr statistics_entry = new Poco::JSON::Object;
    statistics_entry->set(Iceberg::f_metadata_snapshot_id, snapshot_id);
    statistics_entry->set(Iceberg::f_statistics_path, path.serialize());
    statistics_entry->set(Iceberg::f_metadata_file_size_in_bytes, file.size());
    statistics_entry->set(Iceberg::f_file_footer_size_in_bytes, footer_size);
    statistics_entry->set(Iceberg::f_blob_metadata, blob_metadata);

    const String path_in_storage = resolver.resolve(path);
    auto put = [content = std::move(file), path_in_storage, object_storage_ = object_storage, context_ = context]
    {
        Iceberg::writeMessageToFile(content, path_in_storage, object_storage_, context_, /*write_if_none_match=*/ "");
        fiu_do_on(FailPoints::iceberg_writes_lose_statistics_write_response,
        {
            throw Exception(ErrorCodes::NETWORK_ERROR, "Failpoint lost the response to the statistics file write");
        });
    };
    if (pending_write)
    {
        pending_write->path_in_storage = path_in_storage;
        pending_write->object_storage = object_storage;
        pending_write->metadata = metadata;
        pending_write->statistics_before = metadata->getArray(Iceberg::f_statistics);
        pending_write->future
            = scheduleFromThreadPoolUnsafe<void>(std::move(put), getIOThreadPool().get(), ThreadName::ICEBERG_ITERATOR);
    }
    else
        put();

    const auto entries = metadata->getArray(Iceberg::f_statistics);
    Poco::JSON::Array::Ptr statistics_entries = new Poco::JSON::Array;
    for (unsigned i = 0; entries && i < entries->size(); ++i)
    {
        const auto entry = entries->getObject(i);
        /// Replaced in place, as readers take the first entry of a snapshot. The old file is left to `remove_orphan_files`.
        if (entry == current_entry)
            statistics_entries->add(statistics_entry);
        else if (entry->getValue<Int64>(Iceberg::f_metadata_snapshot_id) != replaced_snapshot_id)
            statistics_entries->add(entry);
    }
    if (!current_entry)
        statistics_entries->add(statistics_entry);
    metadata->set(Iceberg::f_statistics, statistics_entries);
}

/// Whether the statistics entry lists a theta sketch of each of `field_ids` exact for the current types. Reads only the metadata.
bool SnapshotStatisticsNdv::hasExactSketches(const std::vector<Int32> & field_ids) const
{
    const Int64 snapshot_id = snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
    const auto exact_fields = entrySketchFields(findStatisticsEntry(metadata, snapshot_id), snapshot_id, /*exact_only=*/ true);
    return std::ranges::all_of(field_ids, [&](Int32 field_id) { return exact_fields.contains(field_id); });
}

/// The theta sketches of `field_ids` that are exact for the current types, serialized.
std::map<Int32, String> SnapshotStatisticsNdv::readExactSketches(const std::vector<Int32> & field_ids) const
{
    const Int64 snapshot_id = snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
    const auto entry = findStatisticsEntry(metadata, snapshot_id);
    const auto entry_fields = entrySketchFields(entry, snapshot_id);
    auto buf = openStatisticsFile(entry);
    PuffinReader reader(*buf);
    std::map<Int32, String> sketches;
    for (const auto & blob : reader.getBlobs())
    {
        if (!isSnapshotSketch(blob, snapshot_id, entry_fields) || std::ranges::find(field_ids, blob.fields[0]) == field_ids.end())
            continue;
        const auto exact_schema_id = tryGetExactSchemaId(blob.properties);
        if (!exact_schema_id || !Iceberg::hasCurrentType(metadata, blob.fields[0], *exact_schema_id))
            continue;
        if (auto bytes = reader.readBlob(blob))
            sketches.emplace(blob.fields[0], std::move(*bytes));
    }
    return sketches;
}

std::unique_ptr<ReadBufferFromFileBase> SnapshotStatisticsNdv::openStatisticsFile(const Poco::JSON::Object::Ptr & entry) const
{
    RelativePathWithMetadata object_info(
        resolver.resolve(Iceberg::IcebergPathFromMetadata::deserialize(entry->getValue<String>(Iceberg::f_statistics_path))));
    return createReadBuffer(object_info, object_storage, context, getLogger("IcebergTableStatisticsNdv"));
}

/// False for no snapshot and for a snapshot whose summary says it has no rows.
static bool mayHaveRows(const Poco::JSON::Object::Ptr & metadata, Int64 snapshot_id)
{
    if (snapshot_id == -1)
        return false;
    const auto snapshot = Iceberg::findSnapshot(metadata, snapshot_id);
    const auto summary = snapshot ? snapshot->getObject(Iceberg::f_summary) : nullptr;
    return !summary || !summary->has(Iceberg::f_total_records) || summary->getValue<String>(Iceberg::f_total_records) != "0";
}

static Poco::JSON::Object::Ptr findStatisticsEntry(const Poco::JSON::Object::Ptr & metadata, Int64 snapshot_id)
{
    const auto statistics_entries = metadata->getArray(Iceberg::f_statistics);
    for (unsigned i = 0; statistics_entries && i < statistics_entries->size(); ++i)
    {
        const auto entry = statistics_entries->getObject(i);
        if (entry->getValue<Int64>(Iceberg::f_metadata_snapshot_id) == snapshot_id)
            return entry;
    }
    return nullptr;
}

/// Nothing if the schema of `other` or the current one is unknown: `schema-id` is optional in a snapshot.
static std::optional<SchemaChanges> schemaChanges(const Poco::JSON::Object::Ptr & metadata, const Poco::JSON::Object::Ptr & other)
{
    if (!other || !other->has(Iceberg::f_schema_id) || other->isNull(Iceberg::f_schema_id)
        || !metadata->has(Iceberg::f_current_schema_id))
        return {};
    const auto snapshot_fields = Iceberg::findSchemaFields(metadata, other->getValue<Int64>(Iceberg::f_schema_id));
    const auto current_fields = Iceberg::findSchemaFields(metadata, metadata->getValue<Int64>(Iceberg::f_current_schema_id));
    if (!snapshot_fields || !current_fields)
        return {};
    std::unordered_map<Int32, String> snapshot_types;
    for (unsigned i = 0; i < snapshot_fields->size(); ++i)
    {
        const auto field = snapshot_fields->getObject(i);
        snapshot_types.emplace(field->getValue<Int32>(Iceberg::f_id), field->get(Iceberg::f_type).toString());
    }
    SchemaChanges changes;
    for (unsigned i = 0; i < current_fields->size(); ++i)
    {
        const auto field = current_fields->getObject(i);
        const auto id = field->getValue<Int32>(Iceberg::f_id);
        if (const auto type = snapshot_types.find(id); type == snapshot_types.end())
        {
            if (!field->has(Iceberg::f_initial_default) || field->get(Iceberg::f_initial_default).isEmpty())
                changes.null_fields.insert(id);
            if (auto sketch = initialDefaultSketch(field))
                changes.default_sketches.emplace(id, std::move(*sketch));
        }
        else if (type->second != field->get(Iceberg::f_type).toString())
            changes.retyped_fields.insert(id);
    }
    return changes;
}

/// The sketch of the `initial-default` of the primitive field `field`, empty without one, or nothing for another type.
static std::optional<String> initialDefaultSketch(const Poco::JSON::Object::Ptr & field)
{
    const auto iceberg_type = field->get(Iceberg::f_type);
    if (!iceberg_type.isString())
        return {};
    const auto type = Iceberg::IcebergSchemaProcessor::getSimpleType(iceberg_type.extract<String>());
    if (!PuffinColumnThetaSketch::isSupportedType(type))
        return {};
    PuffinColumnThetaSketch sketch(type);
    if (const auto value = Iceberg::getIcebergInitialDefault(field, type))
        sketch.update(*type->createColumnConst(1, *value));
    return sketch.serialize().bytes;
}

/// The fields of the theta sketches of `snapshot_id` that the statistics entry `entry` lists, as readers take them; with
/// `exact_only`, only those exact for the current types.
std::unordered_set<Int32>
SnapshotStatisticsNdv::entrySketchFields(const Poco::JSON::Object::Ptr & entry, Int64 snapshot_id, bool exact_only) const
{
    std::unordered_set<Int32> fields;
    const auto blobs = entry ? entry->getArray(Iceberg::f_blob_metadata) : nullptr;
    for (unsigned i = 0; blobs && i < blobs->size(); ++i)
    {
        const auto blob = blobs->getObject(i);
        const auto blob_fields = blob->getArray(Iceberg::f_fields);
        const auto properties = blob->getObject(Iceberg::f_properties);
        const auto exact_schema_id = properties ? parseSchemaId(properties->optValue<String>(EXACT_SCHEMA_ID_PROPERTY, "")) : std::nullopt;
        if (blob->getValue<String>(Iceberg::f_type) == PUFFIN_DATASKETCHES_THETA_BLOB_TYPE && blob_fields && blob_fields->size() == 1
            && blob->getValue<Int64>(Iceberg::f_metadata_snapshot_id) == snapshot_id
            && (!exact_only
                || (exact_schema_id && Iceberg::hasCurrentType(metadata, blob_fields->getElement<Int32>(0), *exact_schema_id))))
            fields.insert(blob_fields->getElement<Int32>(0));
    }
    return fields;
}

IcebergColumnSketches::Finished unionSketchesByField(const VectorWithMemoryTracking<IcebergColumnSketches::Finished> & column_sketches)
{
    std::map<Int32, VectorWithMemoryTracking<std::string_view>> sketches_by_field;
    for (const auto & writer_sketches : column_sketches)
    {
        if (!writer_sketches)
            return {};
        for (const auto & [field_id, bytes] : *writer_sketches)
            sketches_by_field[field_id].push_back(bytes);
    }

    std::map<Int32, String> result;
    for (const auto & [field_id, sketches] : sketches_by_field)
        result.emplace(field_id, unionThetaSketches(sketches).bytes);
    return result;
}

namespace
{

/// `finish_new_sketches` returns the sketches of the rows the commit writes; unset if it writes no rows.
std::optional<String> writeStatisticsNdv(
    const std::function<IcebergColumnSketches::Finished()> & finish_new_sketches,
    bool union_with_parent,
    Poco::JSON::Object::Ptr metadata,
    const Poco::JSON::Object::Ptr & snapshot,
    FileNamesGenerator & generator,
    const Iceberg::IcebergPathResolver & resolver,
    const ObjectStoragePtr & object_storage,
    const ContextPtr & context,
    IcebergStatisticsNdvPendingWrite * pending_write)
{
    chassert(finish_new_sketches || union_with_parent);
    const auto log = getLogger("IcebergTableStatisticsNdv");
    const Int64 snapshot_id = snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
    SnapshotStatisticsNdv snapshot_statistics(metadata, snapshot, resolver, object_storage, context);
    String statistics_file_path;
    try
    {
        SnapshotStatisticsNdv::ParentSketches parent;
        if (union_with_parent)
        {
            auto parent_sketches = snapshot_statistics.readParentSketches();
            if (!parent_sketches)
            {
                LOG_DEBUG(log, "Snapshot {}: no statistics written, its parent snapshot has rows but no usable sketches", snapshot_id);
                return {};
            }
            parent = std::move(*parent_sketches);
        }

        SketchByFieldId sketches;
        /// Sketches cannot subtract, so once a commit removes rows the number of distinct values is an upper bound.
        if (!finish_new_sketches)
        {
            for (const auto & [field_id, bytes] : parent.sketches)
                sketches.emplace(field_id, unionThetaSketches({bytes}));
        }
        else
        {
            const auto new_sketches = finish_new_sketches();
            if (!new_sketches)
                return {};
            for (const auto & [field_id, bytes] : *new_sketches)
            {
                auto parent_sketch = parent.sketches.find(field_id);
                if (!parent.has_rows || parent.fields_null_in_parent.contains(field_id))
                    sketches.emplace(field_id, unionThetaSketches({bytes}));
                else if (parent_sketch != parent.sketches.end())
                    sketches.emplace(field_id, unionThetaSketches({parent_sketch->second, bytes}));
            }
        }
        if (sketches.empty())
        {
            LOG_DEBUG(log, "Snapshot {}: no statistics written, no column has a sketch", snapshot_id);
            return {};
        }

        const auto path = generator.generateStatisticsFileName(snapshot_id);
        statistics_file_path = resolver.resolve(path);
        /// An exact parent entry stays: `MATERIALIZE STATISTICS` continues from it.
        const Int64 parent_snapshot_id = snapshot->optValue<Int64>(Iceberg::f_parent_snapshot_id, -1);
        const bool replace_parent = union_with_parent && !hasExactBlob(findStatisticsEntry(metadata, parent_snapshot_id));
        snapshot_statistics.write(sketches, path, replace_parent ? parent_snapshot_id : -1, /*exact_field_ids=*/ {}, pending_write);
        LOG_DEBUG(log, "Snapshot {}: wrote statistics file {} with {} columns", snapshot_id, statistics_file_path, sketches.size());
        return statistics_file_path;
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("Snapshot {}: cannot write the statistics file", snapshot_id));
        if (!statistics_file_path.empty())
        {
            if (pending_write)
                pending_write->wait();
            tryRemoveStatisticsFile(object_storage, statistics_file_path);
        }
        return {};
    }
}

}

std::optional<String> writeIcebergTableStatisticsNdv(
    IcebergColumnSketches * column_sketches,
    bool union_with_parent,
    Poco::JSON::Object::Ptr metadata,
    const Poco::JSON::Object::Ptr & snapshot,
    FileNamesGenerator & generator,
    const Iceberg::IcebergPathResolver & resolver,
    const ObjectStoragePtr & object_storage,
    const ContextPtr & context)
{
    std::function<IcebergColumnSketches::Finished()> finish_new_sketches;
    if (column_sketches)
        finish_new_sketches = [&] { return column_sketches->finish(); };
    return writeStatisticsNdv(
        finish_new_sketches, union_with_parent, metadata, snapshot, generator, resolver, object_storage, context, nullptr);
}

std::optional<String> writeIcebergTableStatisticsNdv(
    const VectorWithMemoryTracking<IcebergColumnSketches::Finished> & column_sketches,
    bool union_with_parent,
    Poco::JSON::Object::Ptr metadata,
    const Poco::JSON::Object::Ptr & snapshot,
    FileNamesGenerator & generator,
    const Iceberg::IcebergPathResolver & resolver,
    const ObjectStoragePtr & object_storage,
    const ContextPtr & context,
    IcebergStatisticsNdvPendingWrite * pending_write)
{
    const auto union_sketches = [&] { return unionSketchesByField(column_sketches); };
    return writeStatisticsNdv(
        union_sketches, union_with_parent, metadata, snapshot, generator, resolver, object_storage, context, pending_write);
}

void IcebergStatisticsNdvPendingWrite::wait()
{
    if (!future.valid())
        return;
    try
    {
        future.get();
    }
    catch (...)
    {
        tryLogCurrentException(getLogger("IcebergTableStatisticsNdv"), fmt::format("Cannot write the statistics file {}", path_in_storage));
        if (statistics_before)
            metadata->set(Iceberg::f_statistics, statistics_before);
        else
            metadata->remove(Iceberg::f_statistics);
        tryRemoveStatisticsFile(object_storage, path_in_storage);
    }
}

bool canWriteIcebergTableStatisticsNdvOnCurrentSnapshot(const Poco::JSON::Object::Ptr & metadata)
{
    if (!metadata->has(Iceberg::f_current_snapshot_id) || metadata->isNull(Iceberg::f_current_snapshot_id))
        return true;
    /// Malformed metadata fails the statistics write, not the commit, as in `writeStatisticsNdv`.
    try
    {
        return SnapshotStatisticsNdv::canReadParentSketches(metadata, metadata->getValue<Int64>(Iceberg::f_current_snapshot_id));
    }
    catch (...)
    {
        tryLogCurrentException(
            getLogger("IcebergTableStatisticsNdv"), "Cannot read the statistics of the current snapshot, no statistics will be written");
        return false;
    }
}

bool shouldWriteIcebergTableStatisticsNdv(const ContextPtr & context, const std::shared_ptr<DataLake::ICatalog> & catalog)
{
    if (!USE_DATASKETCHES || !context->getSettingsRef()[Setting::iceberg_write_table_statistics_ndv])
        return false;
    /// TODO: send the statistics file to a transactional catalog as a `set-statistics` update.
    if (catalog && catalog->isTransactional())
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Setting `iceberg_write_table_statistics_ndv` is not supported for tables in a catalog of type {}",
            catalog->getCatalogType());
    return true;
}

}

#endif
