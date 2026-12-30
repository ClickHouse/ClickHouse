#include <Storages/ObjectStorage/DataLakes/DeltaLake/TableStatisticsNdv.h>

#if USE_DELTA_KERNEL_RS

#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/Impl/Puffin/PuffinColumnSketches.h>
#include <Processors/Formats/Impl/Puffin/PuffinCommon.h>
#include <Processors/Formats/Impl/Puffin/PuffinReader.h>
#include <Processors/Formats/Impl/Puffin/PuffinHllSketch.h>
#include <Processors/Formats/Impl/Puffin/PuffinWriter.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelPointerWrapper.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelUtils.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/JSON/Stringifier.h>

#include <base/scope_guard.h>

namespace DB::Setting
{
    extern const SettingsBool delta_lake_write_table_statistics_ndv;
}

namespace DeltaLake
{

namespace
{

constexpr Int64 TABLE_STATISTICS_FORMAT_VERSION = 1;
constexpr std::string_view STATISTICS_DIRECTORY = "_clickhouse_statistics/";

bool isStatisticsFilePath(std::string_view path)
{
    if (!path.starts_with(STATISTICS_DIRECTORY))
        return false;
    const auto name = path.substr(STATISTICS_DIRECTORY.size());
    return name.ends_with(".puffin") && !name.starts_with('.') && !name.contains('/') && !name.contains('\\');
}

struct TableStatisticsNdv
{
    struct Column
    {
        Int32 field_id = 0;
        UInt64 ndv = 0;
    };

    size_t snapshot_version = 0;
    String statistics_file;
    std::map<String, Column> columns;
};

std::optional<TableStatisticsNdv> parseTableStatistics(const String & configuration, const LoggerPtr & log)
{
    try
    {
        Poco::JSON::Parser parser;
        const auto object = parser.parse(configuration).extract<Poco::JSON::Object::Ptr>();
        if (!object || object->getValue<Int64>("version") != TABLE_STATISTICS_FORMAT_VERSION)
        {
            LOG_DEBUG(log, "Table statistics of an unknown format: {}", configuration);
            return std::nullopt;
        }

        TableStatisticsNdv result;
        result.snapshot_version = object->getValue<UInt64>("snapshotVersion");
        result.statistics_file = object->getValue<String>("statisticsFile");
        if (!isStatisticsFilePath(result.statistics_file))
        {
            LOG_DEBUG(log, "Table statistics with a statistics file outside of `{}`: {}", STATISTICS_DIRECTORY, configuration);
            return std::nullopt;
        }
        const auto columns = object->getObject("columns");
        if (!columns)
            return std::nullopt;
        for (const auto & name : columns->getNames())
        {
            const auto column = columns->getObject(name);
            if (!column)
                return std::nullopt;
            result.columns.emplace(name, TableStatisticsNdv::Column{column->getValue<Int32>("fieldId"), column->getValue<UInt64>("ndv")});
        }
        return result;
    }
    catch (const Poco::Exception & e)
    {
        LOG_DEBUG(log, "Malformed table statistics {}: {}", configuration, e.displayText());
        return std::nullopt;
    }
}

String serializeTableStatistics(const TableStatisticsNdv & statistics)
{
    Poco::JSON::Object::Ptr columns = new Poco::JSON::Object;
    for (const auto & [name, column] : statistics.columns)
    {
        Poco::JSON::Object::Ptr column_object = new Poco::JSON::Object;
        column_object->set("fieldId", column.field_id);
        column_object->set("ndv", column.ndv);
        columns->set(name, column_object);
    }

    Poco::JSON::Object::Ptr object = new Poco::JSON::Object;
    object->set("version", TABLE_STATISTICS_FORMAT_VERSION);
    object->set("snapshotVersion", static_cast<UInt64>(statistics.snapshot_version));
    object->set("statisticsFile", statistics.statistics_file);
    object->set("columns", columns);

    return Poco::JSON::Stringifier::stringify(object);
}

std::optional<TableStatisticsNdv> readTableStatistics(::SharedSnapshot * snapshot, ::SharedExternEngine * engine, const LoggerPtr & log)
{
    const std::unique_ptr<std::string> configuration(static_cast<std::string *>(KernelUtils::unwrapResult(
        ::get_domain_metadata(snapshot, KernelUtils::toDeltaString(TABLE_STATISTICS_DOMAIN), engine, KernelUtils::allocateString),
        "get_domain_metadata")));
    if (!configuration)
        return std::nullopt;
    return parseTableStatistics(*configuration, log);
}

bool supportsDomainMetadata(::SharedSnapshot * snapshot)
{
    struct ProtocolVisitor
    {
        int32_t min_writer_version = 0;
        bool has_domain_metadata_feature = false;

        static void visitVersions(void * context, int32_t /* min_reader */, int32_t min_writer)
        {
            static_cast<ProtocolVisitor *>(context)->min_writer_version = min_writer;
        }

        static void visitFeature(void * context, bool is_reader, ::KernelStringSlice feature)
        {
            if (!is_reader && std::string_view(feature.ptr, feature.len) == "domainMetadata")
                static_cast<ProtocolVisitor *>(context)->has_domain_metadata_feature = true;
        }
    };

    using KernelProtocol = KernelPointerWrapper<::SharedProtocol, ::free_protocol>;
    KernelProtocol protocol(::snapshot_get_protocol(snapshot));
    ProtocolVisitor visitor;
    ::visit_protocol(protocol.get(), &visitor, ProtocolVisitor::visitVersions, ProtocolVisitor::visitFeature);
    return visitor.min_writer_version >= 7 && visitor.has_domain_metadata_feature;
}

bool hasDataFiles(::SharedSnapshot * snapshot, ::SharedExternEngine * engine)
{
    using KernelScan = KernelPointerWrapper<::SharedScan, ::free_scan>;
    using KernelScanMetadataIterator = KernelPointerWrapper<::SharedScanMetadataIterator, ::free_scan_metadata_iter>;

    struct FileVisitor
    {
        ::SharedExternEngine * engine;
        bool found;
        std::exception_ptr exception;

        static bool visitFile(
            ::NullableCvoid context,
            ::KernelStringSlice /* path */,
            int64_t /* size */,
            int64_t /* mod_time */,
            const ::Stats * /* stats */,
            ::SharedDvInfo * dv_info,
            ::SharedExpression * transform,
            const ::CStringMap * /* deprecated */)
        {
            ::free_kernel_dv_info(dv_info);
            if (transform)
                ::free_kernel_expression(transform);
            static_cast<FileVisitor *>(context)->found = true;
            return false;
        }

        /// Called from the kernel, so it must not throw.
        static void visitBatch(void * context, ::SharedScanMetadata * scan_metadata)
        {
            SCOPE_EXIT({ ::free_scan_metadata(scan_metadata); });
            auto * visitor = static_cast<FileVisitor *>(context);
            try
            {
                KernelUtils::unwrapResult(
                    ::visit_scan_metadata(scan_metadata, visitor->engine, context, visitFile), "visit_scan_metadata");
            }
            catch (...)
            {
                visitor->exception = std::current_exception();
            }
        }
    };

    KernelScan scan(KernelUtils::unwrapResult(::scan(snapshot, engine, /* predicate */ nullptr, /* schema */ nullptr), "scan"));
    KernelScanMetadataIterator iterator(
        KernelUtils::unwrapResult(::scan_metadata_iter_init(engine, scan.get()), "scan_metadata_iter_init"));

    FileVisitor visitor{.engine = engine, .found = false, .exception = nullptr};
    while (!visitor.found
           && KernelUtils::unwrapResult(::scan_metadata_next(iterator.get(), &visitor, FileVisitor::visitBatch), "scan_metadata_next"))
    {
        if (visitor.exception)
            std::rethrow_exception(visitor.exception);
    }
    return visitor.found;
}

}

bool shouldWriteDeltaLakeTableStatisticsNdv(const DB::ContextPtr & context)
{
    return USE_DATASKETCHES && USE_AVRO && context->getSettingsRef()[DB::Setting::delta_lake_write_table_statistics_ndv];
}

#if USE_AVRO

class ColumnSketches : public DB::PuffinColumnSketches<DB::PuffinColumnHllSketch, String>
{
public:
    explicit ColumnSketches(const DB::Block & header)
        : PuffinColumnSketches(getLogger("DeltaLakeTableStatisticsNdv"))
    {
        for (size_t position = 0; position < header.columns(); ++position)
        {
            const auto & column = header.getByPosition(position);
            addColumn(position, column.name, column.type);
        }
    }
};

std::unique_ptr<TableStatisticsNdvWriter> TableStatisticsNdvWriter::create(
    ::SharedSnapshot * snapshot,
    ::SharedExternEngine * engine,
    const DB::Block & header,
    String data_path,
    DB::ObjectStoragePtr object_storage,
    DB::ContextPtr context)
{
    try
    {
        return createImpl(snapshot, engine, header, std::move(data_path), std::move(object_storage), std::move(context));
    }
    catch (...)
    {
        LOG_ERROR(
            getLogger("DeltaLakeTableStatisticsNdv"),
            "Cannot read the previous table statistics, no statistics will be written: {}",
            DB::getCurrentExceptionMessage(/* with_stacktrace */ true));
        return nullptr;
    }
}

std::unique_ptr<TableStatisticsNdvWriter> TableStatisticsNdvWriter::createImpl(
    ::SharedSnapshot * snapshot,
    ::SharedExternEngine * engine,
    const DB::Block & header,
    String data_path,
    DB::ObjectStoragePtr object_storage,
    DB::ContextPtr context)
{
    const auto log = getLogger("DeltaLakeTableStatisticsNdv");
    const size_t version = ::version(snapshot);
    if (!supportsDomainMetadata(snapshot))
    {
        LOG_DEBUG(log, "Version {}: no table statistics written, the protocol has no `domainMetadata` writer feature", version);
        return nullptr;
    }

    Parent parent;
    String previous_statistics_file;
    const auto statistics = readTableStatistics(snapshot, engine, log);
    if (statistics)
        previous_statistics_file = statistics->statistics_file;

    if (statistics && statistics->snapshot_version == version)
    {
        parent.has_rows = true;
        parent.statistics_file = statistics->statistics_file;
        for (const auto & [name, column] : statistics->columns)
            parent.field_ids.emplace(name, column.field_id);
    }
    else if (hasDataFiles(snapshot, engine))
    {
        LOG_DEBUG(
            log, "Version {}: no table statistics written, the table has data files but no statistics of this version", version);
        return nullptr;
    }

    return std::unique_ptr<TableStatisticsNdvWriter>(new TableStatisticsNdvWriter(
        version, std::move(parent), std::move(previous_statistics_file), header, std::move(data_path), std::move(object_storage),
        std::move(context)));
}

TableStatisticsNdvWriter::TableStatisticsNdvWriter(
    size_t snapshot_version_,
    Parent parent_,
    String previous_statistics_file_,
    const DB::Block & header_,
    String data_path_,
    DB::ObjectStoragePtr object_storage_,
    DB::ContextPtr context_)
    : snapshot_version(snapshot_version_)
    , parent(std::move(parent_))
    , previous_statistics_file(std::move(previous_statistics_file_))
    , header(header_.cloneEmpty())
    , data_path(std::move(data_path_))
    , object_storage(std::move(object_storage_))
    , context(std::move(context_))
    , log(getLogger("DeltaLakeTableStatisticsNdv"))
    , sketches(std::make_unique<ColumnSketches>(header))
{
}

TableStatisticsNdvWriter::~TableStatisticsNdvWriter() = default;

void TableStatisticsNdvWriter::update(const DB::Columns & columns)
{
    sketches->update(columns);
}

std::map<String, String> TableStatisticsNdvWriter::readParentSketches() const
{
    std::map<Int32, String> name_by_field_id;
    for (const auto & [name, field_id] : parent.field_ids)
        name_by_field_id.emplace(field_id, name);

    DB::RelativePathWithMetadata object_info(data_path + parent.statistics_file);
    auto buf = DB::createReadBuffer(object_info, object_storage, context, log);
    DB::PuffinReader reader(*buf);
    std::map<String, String> result;
    for (const auto & blob : reader.getBlobs())
    {
        if (blob.type != DB::PUFFIN_DATASKETCHES_HLL_BLOB_TYPE || blob.fields.size() != 1
            || blob.snapshot_id != static_cast<Int64>(snapshot_version))
            continue;
        const auto name = name_by_field_id.find(blob.fields[0]);
        if (name == name_by_field_id.end())
            continue;
        if (auto bytes = reader.readBlob(blob))
            result.emplace(name->second, std::move(*bytes));
    }
    return result;
}

std::optional<String> TableStatisticsNdvWriter::write()
{
    const size_t commit_version = snapshot_version + 1;
    try
    {
        const auto new_sketches = sketches->finish();
        if (!new_sketches)
            return std::nullopt;

        std::map<String, String> parent_sketches;
        if (parent.has_rows)
            parent_sketches = readParentSketches();

        std::map<String, DB::PuffinSerializedSketch> column_sketches;
        for (const auto & [name, bytes] : *new_sketches)
        {
            if (!parent.has_rows)
                column_sketches.emplace(name, DB::unionHllSketches({bytes}));
            else if (const auto parent_sketch = parent_sketches.find(name); parent_sketch != parent_sketches.end())
                column_sketches.emplace(name, DB::unionHllSketches({parent_sketch->second, bytes}));
        }
        if (column_sketches.empty())
        {
            LOG_DEBUG(log, "Version {}: no table statistics written, no column has a sketch", commit_version);
            return std::nullopt;
        }

        TableStatisticsNdv statistics;
        statistics.snapshot_version = commit_version;
        statistics.statistics_file = fmt::format("{}{:020}-{}.puffin", STATISTICS_DIRECTORY, commit_version, DB::toString(DB::UUIDHelpers::generateV4()));

        DB::WriteBufferFromOwnString out;
        DB::PuffinWriter writer(out);
        Int32 field_id = 0;
        for (const auto & [name, sketch] : column_sketches)
        {
            writer.addBlob(
                DB::makeHllSketchBlobMetadata(field_id, static_cast<Int64>(commit_version), static_cast<Int64>(commit_version), sketch.ndv),
                sketch.bytes);
            statistics.columns.emplace(name, TableStatisticsNdv::Column{field_id, sketch.ndv});
            ++field_id;
        }
        writer.finalize();
        out.finalize();

        written_file = statistics.statistics_file;
        auto file = object_storage->writeObject(
            DB::StoredObject(data_path + written_file), DB::WriteMode::Rewrite, std::nullopt, DB::DBMS_DEFAULT_BUFFER_SIZE, context->getWriteSettings());
        file->write(out.str().data(), out.str().size());
        file->finalize();

        LOG_DEBUG(log, "Version {}: wrote statistics file {} with {} columns", commit_version, written_file, column_sketches.size());
        return serializeTableStatistics(statistics);
    }
    catch (...)
    {
        LOG_ERROR(
            log,
            "Version {}: cannot write the table statistics: {}",
            commit_version,
            DB::getCurrentExceptionMessage(/* with_stacktrace */ true));
        onCommitFailed();
        return std::nullopt;
    }
}

void TableStatisticsNdvWriter::removeFile(std::string_view statistics_file) const noexcept
{
    try
    {
        object_storage->removeObjectIfExists(DB::StoredObject(fmt::format("{}{}", data_path, statistics_file)));
    }
    catch (...)
    {
        /// `LOG_ERROR` does not throw, even when an allocation fails.
        LOG_ERROR(
            log,
            "Cannot remove the table statistics file {}: {}",
            statistics_file,
            DB::getCurrentExceptionMessage(/* with_stacktrace */ true));
    }
}

void TableStatisticsNdvWriter::onCommitFailed() noexcept
{
    if (written_file.empty())
        return;
    removeFile(written_file);
    written_file.clear();
}

void TableStatisticsNdvWriter::onCommitted() noexcept
{
    if (!written_file.empty() && !previous_statistics_file.empty())
        removeFile(previous_statistics_file);
}

#else

class ColumnSketches
{
};

std::unique_ptr<TableStatisticsNdvWriter>
TableStatisticsNdvWriter::create(::SharedSnapshot *, ::SharedExternEngine *, const DB::Block &, String, DB::ObjectStoragePtr, DB::ContextPtr)
{
    return nullptr;
}

TableStatisticsNdvWriter::~TableStatisticsNdvWriter() = default;
void TableStatisticsNdvWriter::update(const DB::Columns &) {}
std::optional<String> TableStatisticsNdvWriter::write() { return std::nullopt; }
void TableStatisticsNdvWriter::onCommitFailed() noexcept {}
void TableStatisticsNdvWriter::onCommitted() noexcept {}

#endif

}

#endif
