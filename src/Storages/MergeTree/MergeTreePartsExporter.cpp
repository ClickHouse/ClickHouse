#include <Storages/MergeTree/MergeTreePartsExporter.h>

#include <Formats/FormatFactory.h>
#include <IO/Progress.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Parsers/ParserSelectWithUnionQuery.h>
#include <Parsers/parseQuery.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Transforms/CountingTransform.h>
#include <QueryPipeline/Chain.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ObjectStorage/StorageObjectStorageConfiguration.h>
#include <Storages/ObjectStorage/StorageObjectStorageSink.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>

#include <atomic>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_TTL_EXPRESSION;
extern const int INCORRECT_DATA;
extern const int LOGICAL_ERROR;
extern const int NOT_IMPLEMENTED;
}

namespace
{

/// The path of the destination must have one `*`, in the file name part, and no other glob syntax.
void checkExportPath(const String & path, const String & destination_name)
{
    const auto star = path.find('*');
    if (star == String::npos || path.find('*', star + 1) != String::npos)
        throw Exception(
            ErrorCodes::BAD_TTL_EXPRESSION,
            "The path of the destination table {} of TTL EXPORT must contain exactly one '*', in the file name, "
            "which is replaced by the name of the exported part, for example '.../cold/*.parquet'",
            backQuoteIfNeed(destination_name));

    if (path.find_first_of("?{}") != String::npos)
        throw Exception(
            ErrorCodes::BAD_TTL_EXPRESSION,
            "The path of the destination table {} of TTL EXPORT must not contain '?', '{{' or '}}'",
            backQuoteIfNeed(destination_name));

    const auto last_slash = path.rfind('/');
    if (last_slash != String::npos && last_slash > star)
        throw Exception(
            ErrorCodes::BAD_TTL_EXPRESSION,
            "The '*' in the path of the destination table {} of TTL EXPORT must be in the file name, not in a directory",
            backQuoteIfNeed(destination_name));
}

/// The object key of a part: the path of the destination with `*` replaced by the name of the part and the hash of its files.
/// Parts with the same name but different data (after the table was emptied and the server restarted, or in another table
/// with the same destination) get different keys. The same part always gets the same key, so a retry overwrites its object.
String getExportObjectKey(const StorageObjectStorageConfiguration & configuration, const String & part_name, const String & part_hash)
{
    String key = configuration.getRawPath().path;
    const auto star = key.find('*');
    if (star == String::npos)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The path of the destination of TTL EXPORT has no '*': {}", key);

    key.replace(star, 1, part_name + "_" + part_hash);
    return key;
}

String getExportFormat(const StorageObjectStorageConfiguration & configuration, const String & key)
{
    if (configuration.format != "auto")
        return configuration.format;

    if (auto format = FormatFactory::instance().tryGetFormatFromFileName(key))
        return *format;

    throw Exception(
        ErrorCodes::BAD_TTL_EXPRESSION,
        "Cannot determine the format of the destination of TTL EXPORT from the file name '{}', specify the format of the destination table",
        key);
}

ASTPtr parseSelect(const String & query)
{
    ParserSelectWithUnionQuery parser;
    return parseQuery(
        parser,
        query.data(),
        query.data() + query.size(),
        "TTL EXPORT query",
        0,
        DBMS_DEFAULT_MAX_PARSER_DEPTH,
        DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
}

}

StoragePtr checkExportDestination(
    const ContextPtr & context,
    const String & destination_name,
    const String & source_database,
    const StorageInMemoryMetadata & source_metadata)
{
    String database = source_database;
    String table = destination_name;
    if (const auto dot = destination_name.find('.'); dot != String::npos)
    {
        database = destination_name.substr(0, dot);
        table = destination_name.substr(dot + 1);
    }

    const String full_name = backQuoteIfNeed(database) + "." + backQuoteIfNeed(table);

    auto destination = DatabaseCatalog::instance().tryGetTable(StorageID(database, table), context);
    if (!destination)
        throw Exception(ErrorCodes::BAD_TTL_EXPRESSION, "The destination table {} of TTL EXPORT does not exist", full_name);

    auto * object_storage_table = dynamic_cast<StorageObjectStorage *>(destination.get());
    if (!object_storage_table)
        throw Exception(
            ErrorCodes::BAD_TTL_EXPRESSION,
            "The destination table {} of TTL EXPORT must be an object storage table (S3, Azure, ...), but its engine is {}",
            full_name,
            destination->getName());

    const auto configuration = object_storage_table->getObjectStorageConfiguration();

    if (configuration->isArchive())
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "The destination table {} of TTL EXPORT reads from an archive, writing is not supported",
            full_name);

    if (configuration->isDataLakeConfiguration())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Data lake table {} is not supported as the destination of TTL EXPORT", full_name);

    if (!configuration->supportsWrites())
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED, "Writes are not supported by the engine of the destination table {} of TTL EXPORT", full_name);

    if (configuration->partition_strategy)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The destination table {} of TTL EXPORT must not use a partition strategy", full_name);

    if (!object_storage_table->getObjectStorage()->supportsAtomicWrite())
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "The storage of the destination table {} of TTL EXPORT does not support atomic writes, "
            "so a failed export could leave a partial file",
            full_name);

    checkExportPath(configuration->getRawPath().path, full_name);

    /// The rows are written as they are, so the destination must have the same physical columns.
    const auto source_columns = source_metadata.getColumns().getAllPhysical();
    const auto destination_metadata = destination->getInMemoryMetadataPtr(context, false);
    const auto destination_columns = destination_metadata->getColumns().getAllPhysical();

    bool same_structure = source_columns.size() == destination_columns.size();
    if (same_structure)
    {
        auto source_it = source_columns.begin();
        auto destination_it = destination_columns.begin();
        for (; source_it != source_columns.end(); ++source_it, ++destination_it)
        {
            if (source_it->name != destination_it->name || !source_it->type->equals(*destination_it->type))
            {
                same_structure = false;
                break;
            }
        }
    }

    if (!same_structure)
        throw Exception(
            ErrorCodes::BAD_TTL_EXPRESSION,
            "The columns of the destination table {} of TTL EXPORT must be the same as the columns of the source table "
            "(same names, types and order): source has ({}), destination has ({})",
            full_name,
            source_columns.toString(),
            destination_columns.toString());

    return destination;
}

void removeExportedObject(const StoragePtr & destination, const String & key)
{
    try
    {
        auto * object_storage_table = dynamic_cast<StorageObjectStorage *>(destination.get());
        if (!object_storage_table)
            return;

        object_storage_table->getObjectStorage()->removeObjectIfExists(StoredObject(key));
    }
    catch (...)
    {
        tryLogCurrentException(getLogger("MergeTreePartsExporter"), "Cannot remove the object of an export that was not completed: " + key);
    }
}

ExportedObject exportPartToObjectStorage(
    const ContextPtr & context,
    const StorageID & source_id,
    const StorageInMemoryMetadata & source_metadata,
    const String & part_name,
    const String & part_hash,
    std::optional<UInt64> rows_in_part,
    const StoragePtr & destination)
{
    auto * object_storage_table = dynamic_cast<StorageObjectStorage *>(destination.get());
    if (!object_storage_table)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The destination of TTL EXPORT is not an object storage table");

    const auto object_storage = object_storage_table->getObjectStorage();
    const auto configuration = object_storage_table->getObjectStorageConfiguration();

    const String key = getExportObjectKey(*configuration, part_name, part_hash);
    const String format = getExportFormat(*configuration, key);

    auto query_context = Context::createCopy(context);
    query_context->makeQueryContext();
    query_context->setCurrentQueryId({});

    /// A `DELETE` or `UPDATE` that is not applied to the part yet must not be lost: the part is dropped after the export,
    /// so the mutation would never reach these rows. If a mutation cannot be applied on the fly, the export fails and the part stays.
    query_context->setSetting("apply_mutations_on_fly", Field(true));

    const String from = backQuoteIfNeed(source_id.database_name) + "." + backQuoteIfNeed(source_id.table_name);
    const String where = " WHERE _part = " + quoteString(part_name);

    String columns;
    for (const auto & column : source_metadata.getColumns().getAllPhysical())
    {
        if (!columns.empty())
            columns += ", ";
        columns += backQuoteIfNeed(column.name);
    }

    /// The part is claimed by the caller, so merges and mutations leave it alone and the count does not change.
    UInt64 expected_rows = 0;
    {
        InterpreterSelectQueryAnalyzer interpreter(
            parseSelect("SELECT count() FROM " + from + where), query_context, SelectQueryOptions(QueryProcessingStage::Complete));
        auto pipeline = QueryPipelineBuilder::getPipeline(interpreter.buildQueryPipeline());
        PullingPipelineExecutor executor(pipeline);
        Block block;
        while (executor.pull(block))
            if (block.rows())
                expected_rows += block.getByPosition(0).column->getUInt(0);
    }

    /// Both counts come from reads through the same query context, so a filter that hides rows (a row policy, a profile
    /// constraint) would hide them from both and the comparison below would pass. The part knows its own number of rows.
    if (rows_in_part && *rows_in_part != expected_rows)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "TTL EXPORT of part {} cannot read all of its rows: the part has {} rows, but a query reads {}. "
            "Check for row policies or other filters that apply to the table",
            part_name,
            *rows_in_part,
            expected_rows);

    try
    {
        std::atomic<UInt64> written_rows = 0;

        InterpreterSelectQueryAnalyzer interpreter(
            parseSelect("SELECT " + columns + " FROM " + from + where), query_context, SelectQueryOptions(QueryProcessingStage::Complete));
        auto builder = interpreter.buildQueryPipeline();

        /// One file per part.
        builder.resize(1);

        /// An independent count of what the sink receives, compared with the count of the part below.
        builder.addSimpleTransform(
            [&written_rows](const SharedHeader & header)
            {
                auto counting = std::make_shared<CountingTransform>(header);
                counting->setProgressCallback([&written_rows](const Progress & progress) { written_rows += progress.written_rows; });
                return counting;
            });

        auto sink = std::make_shared<StorageObjectStorageSink>(
            key,
            object_storage,
            /* format_settings */ std::nullopt,
            builder.getSharedHeader(),
            query_context,
            format,
            configuration->compression_method,
            /* format_filter_info */ nullptr,
            /* fail_if_exists */ false);

        builder.addContext(query_context);

        auto pipeline = QueryPipelineBuilder::getPipeline(std::move(builder));
        pipeline.complete(Chain(std::move(sink)));
        CompletedPipelineExecutor executor(pipeline);
        executor.execute();

        if (written_rows != expected_rows)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "TTL EXPORT of part {} wrote {} rows, but the part has {} rows",
                part_name,
                written_rows.load(),
                expected_rows);

        LOG_DEBUG(getLogger("MergeTreePartsExporter"), "Exported {} rows of part {} to {}", expected_rows, part_name, key);
        return ExportedObject{expected_rows, key};
    }
    catch (...)
    {
        /// A file that is left would be read through the destination table in addition to the part that stays.
        try
        {
            object_storage->removeObjectIfExists(StoredObject(key));
        }
        catch (...)
        {
            tryLogCurrentException(getLogger("MergeTreePartsExporter"), "Cannot remove the object of a failed export: " + key);
        }
        throw;
    }
}

}
