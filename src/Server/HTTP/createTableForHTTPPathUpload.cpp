#include <Server/HTTP/createTableForHTTPPathUpload.h>
#include <Formats/FormatSettings.h>

#include <Access/Common/AccessFlags.h>
#include <Core/Block.h>
#include <Formats/ReadSchemaUtils.h>
#include <IO/PeekableReadBuffer.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/StorageID.h>
#include <Parsers/ASTCreateQuery.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <QueryPipeline/BlockIO.h>
#include <Common/logger_useful.h>


namespace DB
{

namespace
{

struct ReadBufferHolder
{
    std::unique_ptr<ReadBuffer> held_buffer;
};

/// `PeekableReadBuffer` does not own the buffer it reads from, and its destructor still uses that buffer.
/// So the holder of that buffer is the first base class: it is constructed before `PeekableReadBuffer`
/// and destroyed after it.
class OwningPeekableReadBuffer : private ReadBufferHolder, public PeekableReadBuffer
{
public:
    explicit OwningPeekableReadBuffer(std::unique_ptr<ReadBuffer> buffer)
        : ReadBufferHolder{std::move(buffer)}
        , PeekableReadBuffer(*held_buffer)
    {
    }
};

/// Gives the request body to the schema inference. The body belongs to the buffer of the query,
/// so the schema inference gets a buffer that refers to it.
struct UploadBodyIterator : public IReadBufferIterator
{
    explicit UploadBodyIterator(ReadBuffer & body_) : body(body_) {}

    Data next() override
    {
        if (done)
            return {nullptr, {}, std::nullopt};
        done = true;
        return {wrapReadBufferReference(body), {}, std::nullopt};
    }

    ReadBuffer & body;
    bool done = false;
};

}

std::unique_ptr<PeekableReadBuffer> makePeekableHTTPPathUploadBody(std::unique_ptr<ReadBuffer> body)
{
    return std::make_unique<OwningPeekableReadBuffer>(std::move(body));
}

void createTableForHTTPPathUploadIfNotExists(
    const StorageID & table_id, const String & format_name, PeekableReadBuffer & body, const ContextPtr & context)
{
    if (DatabaseCatalog::instance().isTableExist(table_id, context))
        return;

    /// Check the right before reading the data. The `CREATE TABLE` query checks it once more, with its other rights.
    context->checkAccess(AccessType::CREATE_TABLE, table_id);

    /// Set a checkpoint, infer the structure, and roll back to the checkpoint, so that the `INSERT` reads the same
    /// data once more. The same is done for the standard input of `clickhouse-local`, see
    /// `StorageFile::getTableStructureAndFormatFromFileDescriptor`. If the schema inference fails, the upload fails,
    /// and nobody reads the body through this buffer anymore.
    ///
    /// How much is read, and kept in memory, is limited by `input_format_max_rows_to_read_for_schema_inference`
    /// and `input_format_max_bytes_to_read_for_schema_inference`. The exception is the formats that keep their
    /// metadata at the end of the data, such as `Parquet`: these read the whole body, as they also do for the
    /// `INSERT` itself.
    body.setCheckpoint();
    ColumnsDescription columns;
    {
        UploadBodyIterator read_buffer_iterator(body);
        columns = readSchemaFromFormat(format_name, std::nullopt, read_buffer_iterator, context);
    }
    body.rollbackToCheckpoint(/* drop= */ true);

    /// The same check as the `INSERT` does. Without this right the upload fails anyway,
    /// and it must not leave an empty table behind.
    context->checkAccess(AccessType::INSERT, table_id, columns.getNamesOfPhysical());

    auto create = make_intrusive<ASTCreateQuery>();
    create->setDatabase(table_id.getDatabaseName());
    create->setTable(table_id.getTableName());
    /// A concurrent upload to the same table could have created it already.
    create->if_not_exists = true;

    auto columns_list = make_intrusive<ASTColumns>();
    columns_list->set(columns_list->columns, InterpreterCreateQuery::formatColumns(columns));
    create->set(create->columns_list, columns_list);

    /// There is no storage definition, so the engine is taken from the `default_table_engine` setting.
    /// A table of the `MergeTree` family gets an empty primary key: nothing tells which columns to sort the data by,
    /// and most of the inferred columns are `Nullable`, which a key does not allow by default.
    auto create_context = Context::createCopy(context);
    create_context->setSetting("create_table_empty_primary_key_by_default", true);

    LOG_DEBUG(getLogger("HTTPHandler"), "Creating the destination table of an HTTP PUT upload: {}", create->formatForLogging());

    /// The query is not marked as internal: the access rights of the user and the other checks of a `CREATE TABLE`
    /// query apply to it.
    InterpreterCreateQuery interpreter(create, create_context);
    auto io = interpreter.execute();
    try
    {
        if (io.pipeline.initialized())
        {
            /// In a `Replicated` database the result is the status of the query on the replicas: wait for it.
            if (io.pipeline.pulling())
            {
                PullingPipelineExecutor executor(io.pipeline);
                Block block;
                while (executor.pull(block))
                    ;
            }
            else if (io.pipeline.completed())
            {
                CompletedPipelineExecutor executor(io.pipeline);
                executor.execute();
            }
        }
    }
    catch (...)
    {
        io.onException();
        throw;
    }
    io.onFinish();
}

}
