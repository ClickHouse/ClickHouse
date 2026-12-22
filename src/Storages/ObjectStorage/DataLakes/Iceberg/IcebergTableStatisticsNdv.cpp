#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergTableStatisticsNdv.h>

#if USE_AVRO

#include <Columns/ColumnConst.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <Databases/DataLake/ICatalog.h>
#include <Formats/FormatEncodingRunner.h>
#include <IO/SharedThreadPools.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/Impl/Puffin/PuffinThetaSketch.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>
#include <base/scope_guard.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/WriteBufferFromString.h>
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
    /// The column of the current chunk, until a thread claims it.
    ColumnPtr column;
};

IcebergColumnSketches::IcebergColumnSketches(
    const Block & header, const Poco::JSON::Array::Ptr & schema_fields, const ContextPtr & context)
    : encoding_runner(
          context->hasQueryContext() ? context->getFormatEncodingRunner()
                                     : std::make_shared<FormatEncodingRunner>(context->getSettingsRef()))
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
            sketches.push_back({position, it->second, PuffinColumnThetaSketch(column.type), nullptr});
    }
}

IcebergColumnSketches::~IcebergColumnSketches() = default;

void IcebergColumnSketches::update(const Columns & columns)
{
    if (failed)
        return;
    /// The workers sketch the chunk while the writer goes on with it. The next `update` or `finish` does what is left.
    /// A failure must not fail the write, so it only stops the sketches from being published.
    try
    {
        finishChunk();
        for (auto & column_sketch : sketches)
            column_sketch.column = columns[column_sketch.position];
        next_sketch = 0;
        workers.emplace(*encoding_runner, encoding_runner->maxThreads(), [this] { sketchUnclaimedColumns(); });
        workers->wake(sketches.size());
    }
    catch (...)
    {
        tryLogCurrentException(
            getLogger("IcebergTableStatisticsNdv"), "Cannot update the column sketches, no statistics will be written");
        failed = true;
        sketches.clear();
    }
}

void IcebergColumnSketches::sketchUnclaimedColumns()
{
    for (size_t i = next_sketch++; i < sketches.size(); i = next_sketch++)
    {
        const auto column = std::move(sketches[i].column);
        sketches[i].sketch.update(*column);
    }
}

void IcebergColumnSketches::finishChunk()
{
    if (!workers)
        return;
    SCOPE_EXIT({ workers.reset(); });
    sketchUnclaimedColumns();
    workers->stop();
    workers->rethrowException();
}

IcebergColumnSketches::Finished IcebergColumnSketches::finish()
{
    if (failed)
        return {};
    finishChunk();
    std::map<Int32, String> result;
    for (const auto & column : sketches)
        result.emplace(column.field_id, column.sketch.serialize().bytes);
    return result;
}

namespace
{

using SketchByFieldId = std::map<Int32, PuffinColumnThetaSketch::Serialized>;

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

struct ParentSketches
{
    bool has_rows = false;
    /// Serialized, by field id.
    std::map<Int32, String> sketches;
    /// Fields added after the parent without an `initial-default`: a sketch of the new rows is complete for them. A primitive
    /// field added after the parent has the sketch of its default in `sketches`, empty without one.
    std::unordered_set<Int32> fields_null_in_parent;
};

/// The NDV statistics file of a snapshot that a commit adds to the table metadata.
class SnapshotStatisticsNdv
{
public:
    SnapshotStatisticsNdv(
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
    [[nodiscard]] static bool canReadParentSketches(const Poco::JSON::Object::Ptr & metadata, Int64 parent_snapshot_id)
    {
        return !mayHaveRows(metadata, parent_snapshot_id) || findStatisticsEntry(metadata, parent_snapshot_id);
    }

    /// Nothing if the parent snapshot has rows but no usable sketches: none, or of an unknown schema.
    [[nodiscard]] std::optional<ParentSketches> readParentSketches() const
    {
        const Int64 parent_snapshot_id
            = snapshot->has(Iceberg::f_parent_snapshot_id) ? snapshot->getValue<Int64>(Iceberg::f_parent_snapshot_id) : -1;
        if (!mayHaveRows(metadata, parent_snapshot_id))
            return ParentSketches{};
        const auto parent_snapshot = findSnapshot(metadata, parent_snapshot_id);
        auto changes = schemaChanges(parent_snapshot);
        if (!changes)
            return {};

        const auto parent_entry = findStatisticsEntry(metadata, parent_snapshot_id);
        if (!parent_entry)
            return {};
        const auto parent_path
            = resolver.resolve(Iceberg::IcebergPathFromMetadata::deserialize(parent_entry->getValue<String>(Iceberg::f_statistics_path)));
        RelativePathWithMetadata object_info(parent_path);
        auto buf = createReadBuffer(object_info, object_storage, context, getLogger("IcebergTableStatisticsNdv"));
        PuffinReader reader(*buf);
        const auto listed_fields = listedSketchFields(parent_entry, parent_snapshot_id);
        ParentSketches parent{
            .has_rows = true, .sketches = std::move(changes->default_sketches), .fields_null_in_parent = std::move(changes->null_fields)};
        for (const auto & blob : reader.getBlobs())
        {
            /// A file can keep the blobs of an earlier snapshot (Trino's `ANALYZE` of some columns): they miss later rows.
            if (blob.type != PUFFIN_DATASKETCHES_THETA_BLOB_TYPE || blob.fields.size() != 1 || blob.snapshot_id != parent_snapshot_id
                || !listed_fields.contains(blob.fields[0]) || changes->retyped_fields.contains(blob.fields[0]))
                continue;
            if (auto bytes = reader.readBlob(blob))
                parent.sketches.emplace(blob.fields[0], std::move(*bytes));
        }
        return parent;
    }

    /// Writes `sketches` as the Puffin file `path` and registers it in the `statistics` of the metadata, in place of the
    /// parent snapshot's entry if `union_with_parent`. With `pending_write`, the file is written on the IO pool.
    void write(
        const SketchByFieldId & sketches,
        const Iceberg::IcebergPathFromMetadata & path,
        bool union_with_parent,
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
            const auto blob = makeThetaSketchBlobMetadata(field_id, snapshot_id, sequence_number, sketch.ndv);
            writer.addBlob(blob, sketch.bytes);
            blob_metadata->add(blob.toJSON(/*in_footer=*/ false));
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

        const Int64 replaced_snapshot_id = union_with_parent ? snapshot->optValue<Int64>(Iceberg::f_parent_snapshot_id, -1) : -1;
        const auto entries = metadata->getArray(Iceberg::f_statistics);
        Poco::JSON::Array::Ptr statistics_entries = new Poco::JSON::Array;
        for (unsigned i = 0; entries && i < entries->size(); ++i)
        {
            const auto entry = entries->getObject(i);
            if (entry->getValue<Int64>(Iceberg::f_metadata_snapshot_id) != replaced_snapshot_id)
                statistics_entries->add(entry);
        }
        statistics_entries->add(statistics_entry);
        metadata->set(Iceberg::f_statistics, statistics_entries);
    }

private:
    /// False for no snapshot and for a snapshot whose summary says it has no rows.
    [[nodiscard]] static bool mayHaveRows(const Poco::JSON::Object::Ptr & metadata, Int64 snapshot_id)
    {
        if (snapshot_id == -1)
            return false;
        const auto snapshot = findSnapshot(metadata, snapshot_id);
        const auto summary = snapshot ? snapshot->getObject(Iceberg::f_summary) : nullptr;
        return !summary || !summary->has(Iceberg::f_total_records) || summary->getValue<String>(Iceberg::f_total_records) != "0";
    }

    [[nodiscard]] static Poco::JSON::Object::Ptr findStatisticsEntry(const Poco::JSON::Object::Ptr & metadata, Int64 snapshot_id)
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

    [[nodiscard]] static Poco::JSON::Object::Ptr findSnapshot(const Poco::JSON::Object::Ptr & metadata, Int64 snapshot_id)
    {
        const auto snapshots = metadata->getArray(Iceberg::f_snapshots);
        for (unsigned i = 0; snapshots && i < snapshots->size(); ++i)
            if (const auto other = snapshots->getObject(i); other->getValue<Int64>(Iceberg::f_metadata_snapshot_id) == snapshot_id)
                return other;
        return nullptr;
    }

    [[nodiscard]] Poco::JSON::Array::Ptr findSchemaFields(Int64 schema_id) const
    {
        const auto schemas = metadata->getArray(Iceberg::f_schemas);
        for (unsigned i = 0; schemas && i < schemas->size(); ++i)
            if (const auto schema = schemas->getObject(i); schema->getValue<Int64>(Iceberg::f_schema_id) == schema_id)
                return schema->getArray(Iceberg::f_fields);
        return nullptr;
    }

    /// Nothing if the schema of `other` or the current one is unknown: `schema-id` is optional in a snapshot.
    [[nodiscard]] std::optional<SchemaChanges> schemaChanges(const Poco::JSON::Object::Ptr & other) const
    {
        if (!other || !other->has(Iceberg::f_schema_id) || other->isNull(Iceberg::f_schema_id)
            || !metadata->has(Iceberg::f_current_schema_id))
            return {};
        const auto snapshot_fields = findSchemaFields(other->getValue<Int64>(Iceberg::f_schema_id));
        const auto current_fields = findSchemaFields(metadata->getValue<Int64>(Iceberg::f_current_schema_id));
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
    [[nodiscard]] static std::optional<String> initialDefaultSketch(const Poco::JSON::Object::Ptr & field)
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

    /// The fields of the theta sketches of `snapshot_id` that the statistics entry lists, as readers take them.
    [[nodiscard]] static std::unordered_set<Int32> listedSketchFields(const Poco::JSON::Object::Ptr & entry, Int64 snapshot_id)
    {
        std::unordered_set<Int32> fields;
        const auto blobs = entry->getArray(Iceberg::f_blob_metadata);
        for (unsigned i = 0; blobs && i < blobs->size(); ++i)
        {
            const auto blob = blobs->getObject(i);
            const auto blob_fields = blob->getArray(Iceberg::f_fields);
            if (blob->getValue<String>(Iceberg::f_type) == PUFFIN_DATASKETCHES_THETA_BLOB_TYPE && blob_fields && blob_fields->size() == 1
                && blob->getValue<Int64>(Iceberg::f_metadata_snapshot_id) == snapshot_id)
                fields.insert(blob_fields->getElement<Int32>(0));
        }
        return fields;
    }

    Poco::JSON::Object::Ptr metadata;
    Poco::JSON::Object::Ptr snapshot;
    const Iceberg::IcebergPathResolver & resolver;
    ObjectStoragePtr object_storage;
    ContextPtr context;
};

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
        ParentSketches parent;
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
        snapshot_statistics.write(sketches, path, union_with_parent, pending_write);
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
    const auto union_sketches = [&]() -> IcebergColumnSketches::Finished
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
    };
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
    const auto & write_statistics = context->getSettingsRef()[Setting::iceberg_write_table_statistics_ndv];
    if (!USE_DATASKETCHES || !write_statistics)
        return false;
    /// TODO: send the statistics file to a transactional catalog as a `set-statistics` update.
    if (catalog && catalog->isTransactional())
    {
        if (!write_statistics.changed)
            return false;
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Setting `iceberg_write_table_statistics_ndv` is not supported for tables in a catalog of type {}",
            catalog->getCatalogType());
    }
    return true;
}

}

#endif
