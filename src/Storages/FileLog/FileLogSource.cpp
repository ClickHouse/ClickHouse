#include <Columns/IColumn.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatParserSharedResources.h>
#include <Formats/ParseError.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/createSubcolumnsExtractionActions.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Processors/Executors/StreamingFormatExecutor.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/FileLog/FileLogConsumer.h>
#include <Storages/FileLog/FileLogSource.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>
#include <base/scope_guard.h>

#include <map>

namespace DB
{
static constexpr auto MAX_FAILED_POLL_ATTEMPTS = 10;

FileLogSource::FileLogSource(
    StorageFileLog & storage_,
    const StorageSnapshotPtr & storage_snapshot_,
    const ContextPtr & context_,
    const Names & columns,
    size_t max_block_size_,
    size_t poll_time_out_,
    size_t stream_number_,
    size_t max_streams_number_,
    StreamingHandleErrorMode handle_error_mode_,
    bool skip_broken_records_)
    : ISource(std::make_shared<const Block>(storage_snapshot_->getSampleBlockForColumns(columns)))
    , storage(storage_)
    , storage_snapshot(storage_snapshot_)
    , context(context_)
    , column_names(columns)
    , max_block_size(max_block_size_)
    , poll_time_out(poll_time_out_)
    , stream_number(stream_number_)
    , max_streams_number(max_streams_number_)
    , handle_error_mode(handle_error_mode_)
    , skip_broken_records(skip_broken_records_)
    , non_virtual_header(storage_snapshot->metadata->getSampleBlockNonMaterialized())
    , virtual_header(storage_snapshot->metadata->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::Reader))
{
    consumer = std::make_unique<FileLogConsumer>(storage, max_block_size, poll_time_out, context, stream_number_, max_streams_number_);

    const auto & file_infos = storage.getFileInfos();

    size_t files_per_stream = file_infos.file_names.size() / max_streams_number;
    start = stream_number * files_per_stream;
    end = stream_number == max_streams_number - 1 ? file_infos.file_names.size() : (stream_number + 1) * files_per_stream;

    storage.increaseStreams();
}

FileLogSource::~FileLogSource()
{
    try
    {
        if (!closed)
            close();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

void FileLogSource::close()
{
    closed = true;
    SCOPE_EXIT(storage.reduceStreams());
    storage.closeFilesAndStoreMeta(start, end);
}

void FileLogSource::closeAndRestoreReadPositions(const std::vector<ReadPosition> & positions)
{
    closed = true;
    SCOPE_EXIT(storage.reduceStreams());

    auto & file_infos = storage.getFileInfos();
    for (size_t i = start; i < end; ++i)
    {
        auto & file_ctx = StorageFileLog::findInMap(file_infos.context_by_name, file_infos.file_names[i]);
        if (file_ctx.reader && file_ctx.reader->is_open())
            file_ctx.reader->close();

        const auto & position = positions[i - start];
        StorageFileLog::findInMap(file_infos.meta_by_inode, file_ctx.inode).last_writen_position = position.offset;
        file_ctx.status = position.status;
    }
}

Chunk FileLogSource::generate()
{
    /// Store metas of last written chunk into disk
    storage.storeMetas(start, end);

    auto & file_infos = storage.getFileInfos();
    std::vector<ReadPosition> stored_read_positions;
    stored_read_positions.reserve(end - start);
    for (size_t i = start; i < end; ++i)
    {
        const auto & file_ctx = StorageFileLog::findInMap(file_infos.context_by_name, file_infos.file_names[i]);
        const auto & meta = StorageFileLog::findInMap(file_infos.meta_by_inode, file_ctx.inode);
        stored_read_positions.push_back({meta.last_writen_position, file_ctx.status});
    }

    try
    {
        return generateImpl();
    }
    catch (...)
    {
        /// `FileLogConsumer` moves the read positions of the files as soon as it reads their records, before they are parsed.
        /// Move them back to the ones just stored, so that the next read starts with the records of the failed chunk.
        if (!closed)
            closeAndRestoreReadPositions(stored_read_positions);
        throw;
    }
}

ExpressionActionsPtr FileLogSource::createMaterializedColumnsActions() const
{
    const auto & columns = storage_snapshot->metadata->getColumns();
    const auto materialized_columns = columns.getMaterialized().filter(column_names);
    auto defaults_dag = evaluateMissingDefaults(non_virtual_header, materialized_columns, columns, context);
    if (!defaults_dag)
        return nullptr;

    defaults_dag->addMaterializingOutputActions(/*materialize_sparse=*/ false);
    auto subcolumns_dag = createSubcolumnsExtractionActions(non_virtual_header, defaults_dag->getRequiredColumnsNames(), context, &columns);
    return std::make_shared<ExpressionActions>(
        ActionsDAG::merge(std::move(subcolumns_dag), std::move(*defaults_dag)), ExpressionActionsSettings(context));
}

Chunk FileLogSource::generateImpl()
{
    if (!consumer || consumer->noRecords())
    {
        /// There is no close for ISource, we call it
        /// when no records return to close files
        close();
        return {};
    }

    MutableColumns virtual_columns = virtual_header.cloneEmptyColumns();

    EmptyReadBuffer empty_buf;
    auto parser_shared_resources = FormatParserSharedResources::singleThreaded(context->getSettingsRef());
    auto create_format = [&]
    {
        return FormatFactory::instance().getInput(
            storage.getFormatName(),
            empty_buf,
            non_virtual_header,
            context,
            max_block_size,
            parsing_format_settings,
            parser_shared_resources);
    };

    std::optional<String> exception_message;
    size_t total_rows = 0;

    struct SkippedRecords
    {
        size_t count = 0;
        UInt64 first_offset = 0;
        String first_error;
    };
    std::map<String, SkippedRecords> skipped_records;

    auto on_error = [&](const MutableColumns & result_columns, const ColumnCheckpoints & checkpoints, Exception & e)
    {
        if (handle_error_mode == StreamingHandleErrorMode::STREAM)
        {
            exception_message = e.message();
            for (size_t i = 0; i < result_columns.size(); ++i)
            {
                // We could already push some rows to result_columns before exception, we need to fix it.
                result_columns[i]->rollback(*checkpoints[i]);

                // All data columns will get default value in case of error.
                non_virtual_header.getByPosition(i).type->insertDefaultInto(*result_columns[i]);
            }

            return 1;
        }

        if (skip_broken_records && isParseError(e.code()))
        {
            exception_message = e.message();
            for (size_t i = 0; i < result_columns.size(); ++i)
                result_columns[i]->rollback(*checkpoints[i]);
            return 0;
        }

        throw std::move(e);
    };

    StreamingFormatExecutor executor(non_virtual_header, std::move(create_format), on_error);

    const Field table_name = storage.getStorageID().getTableName();

    size_t failed_poll_attempts = 0;

    Stopwatch watch;
    while (true)
    {
        exception_message.reset();
        size_t new_rows = 0;
        if (auto buf = consumer->consume())
            new_rows = executor.execute(*buf);

        if (new_rows)
        {
            auto file_name = consumer->getFileName();
            auto offset = consumer->getOffset();
            for (size_t i = 0; i < new_rows; ++i)
            {
                virtual_columns[0]->insert(file_name);
                virtual_columns[1]->insert(offset);
                virtual_columns[2]->insert(table_name);
                if (handle_error_mode == StreamingHandleErrorMode::STREAM)
                {
                    if (exception_message)
                    {
                        const auto & current_record = consumer->getCurrentRecord();
                        virtual_columns[3]->insertData(current_record.data(), current_record.size());
                        virtual_columns[4]->insertData(exception_message->data(), exception_message->size());
                    }
                    else
                    {
                        virtual_columns[3]->insertDefault();
                        virtual_columns[4]->insertDefault();
                    }
                }
            }

            total_rows = total_rows + new_rows;
        }
        else /// poll succeed, but parse failed
        {
            ++failed_poll_attempts;
            if (exception_message)
            {
                auto & skipped = skipped_records[consumer->getFileName()];
                if (skipped.count == 0)
                {
                    skipped.first_offset = consumer->getOffset();
                    skipped.first_error = std::move(*exception_message);
                }
                ++skipped.count;
            }
        }

        if (!consumer->hasMorePolledRecords()
            && ((total_rows >= max_block_size) || watch.elapsedMilliseconds() > poll_time_out
                || failed_poll_attempts >= MAX_FAILED_POLL_ATTEMPTS))
        {
            break;
        }
    }

    for (const auto & [file_name, skipped] : skipped_records)
        LOG_ERROR(storage.getLog(), "Skipped {} records of file {} that could not be parsed, the first one at offset {}: {}",
            skipped.count, file_name, skipped.first_offset, skipped.first_error);

    if (total_rows == 0)
    {
        if (!skipped_records.empty() && !consumer->noRecords())
            storage.setReadMoreAfterSkippedRecords();
        close();
        return {};
    }

    auto result_block = non_virtual_header.cloneWithColumns(executor.getResultColumns());

    if (!materialized_columns_actions)
        materialized_columns_actions = createMaterializedColumnsActions();

    /// Before the virtual columns are added: a declared column overrides the virtual one, also inside the expressions.
    if (*materialized_columns_actions)
        (*materialized_columns_actions)->execute(result_block);

    auto virtual_block = virtual_header.cloneWithColumns(std::move(virtual_columns));

    for (const auto & column : virtual_block.getColumnsWithTypeAndName())
        result_block.insertUnique(column);

    auto converting_dag = ActionsDAG::makeConvertingActions(
        result_block.cloneEmpty().getColumnsWithTypeAndName(),
        getPort().getHeader().getColumnsWithTypeAndName(),
        ActionsDAG::MatchColumnsMode::Name,
        context);

    auto converting_actions = std::make_shared<ExpressionActions>(std::move(converting_dag));
    converting_actions->execute(result_block);

    return Chunk(result_block.getColumns(), result_block.rows());
}

}
