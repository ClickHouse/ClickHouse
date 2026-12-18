#include <Columns/IColumn.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <IO/WithFileName.h>
#include <IO/WithFileSize.h>
#include <IO/WriteHelpers.h> // toString
#include <Processors/Formats/IRowInputFormat.h>
#include <Formats/ParseError.h>
#include <Common/CurrentThread.h>
#include <Common/logger_useful.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int INCORRECT_NUMBER_OF_COLUMNS;
    extern const int SOCKET_TIMEOUT;
    extern const int NETWORK_ERROR;
    extern const int CANNOT_READ_FROM_SOCKET;
    extern const int CANNOT_WRITE_TO_SOCKET;
    extern const int UNEXPECTED_END_OF_FILE;
}


static bool isConnectionError(int code)
{
    return code == ErrorCodes::SOCKET_TIMEOUT || code == ErrorCodes::NETWORK_ERROR || code == ErrorCodes::CANNOT_READ_FROM_SOCKET
        || code == ErrorCodes::CANNOT_WRITE_TO_SOCKET || code == ErrorCodes::UNEXPECTED_END_OF_FILE;
}

IRowInputFormat::IRowInputFormat(SharedHeader header, ReadBuffer & in_, Params params_)
    : IInputFormat(std::move(header), &in_)
    , serializations(getPort().getHeader().getSerializations())
    , params(params_)
    , block_missing_values(getPort().getHeader().columns())
{}

void IRowInputFormat::logError()
{
    String diagnostic;
    String raw_data;
    try
    {
        std::tie(diagnostic, raw_data) = getDiagnosticAndRawData();
    }
    catch (const Exception & exception)
    {
        diagnostic = "Cannot get diagnostic: " + exception.message();
        raw_data = "Cannot get raw data: " + exception.message();
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
        /// Error while trying to obtain verbose diagnostic. Ok to ignore.
    }
    trimLeft(diagnostic, '\n');
    trimRight(diagnostic, '\n');

    auto now_time = time(nullptr);

    errors_logger->logError(InputFormatErrorsLogger::ErrorEntry{now_time, total_rows, diagnostic, raw_data});
}

void IRowInputFormat::readPrefixIfNeeded()
{
    if (everySegmentHasPrefix() ? !prefix_read : total_rows == 0)
    {
        try
        {
            readPrefix();
            prefix_read = true;
        }
        catch (Exception & e)
        {
            e.addMessage("(while reading header)");
            throw;
        }
    }
}

Chunk IRowInputFormat::read()
{
    if (got_connection_exception)
        return {};

    /// Before `chunk_start_offset`, so the prefix bytes are not counted in the first chunk.
    readPrefixIfNeeded();

    const Block & header = getPort().getHeader();
    MutableColumns columns = header.cloneEmptyColumns(serializations);

    size_t total_rows_before_read = total_rows;
    size_t chunk_start_offset = getDataOffsetMaybeCompressed(getReadBuffer());
    bool only_count = false;
    size_t num_rows = readRows(columns, only_count);
    approx_bytes_read_for_chunk = getDataOffsetMaybeCompressed(getReadBuffer()) - chunk_start_offset;

    if (only_count)
    {
        if (num_rows == 0)
            return {};
        auto chunk = getChunkForCount(num_rows);
        chunk.getChunkInfos().add(std::make_shared<ChunkInfoRowNumbers>(total_rows_before_read));
        return chunk;
    }

    if (columns.empty() || num_rows == 0)
        return {};

    for (const auto & column : columns)
        column->finalize();

    Chunk chunk(std::move(columns), num_rows);
    chunk.getChunkInfos().add(std::make_shared<ChunkInfoRowNumbers>(total_rows_before_read));
    return chunk;
}

size_t IRowInputFormat::readInto(MutableColumns & columns)
{
    if (got_connection_exception)
        return 0;

    readPrefixIfNeeded();

    bool only_count = false;
    size_t num_rows = readRows(columns, only_count);
    if (only_count)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Method readInto cannot be used to only count rows in input format {}", getName());
    return num_rows;
}

bool IRowInputFormat::canReadInto() const
{
    if (!supportsReadInto())
        return false;
    const ISerialization::KindStack default_kind{ISerialization::Kind::DEFAULT};
    return std::ranges::all_of(serializations, [&](const auto & serialization) { return serialization->getKindStack() == default_kind; });
}

size_t IRowInputFormat::readRows(MutableColumns & columns, bool & only_count)
{

    size_t num_columns = columns.size();
    /// Rows are appended after the ones `columns` already hold; `num_rows` and
    /// `block_missing_values` count only the appended rows.
    const size_t base_rows = columns.empty() ? 0 : columns.front()->size();

    block_missing_values.clear();

    size_t num_rows = 0;
    try
    {
        /// `countRows` skips rows without parsing them, so it cannot skip bad rows as allowed by `input_format_allow_errors_*`.
        if (need_only_count && supportsCountRows() && params.allow_errors_num == 0 && params.allow_errors_ratio == 0)
        {
            only_count = true;
            num_rows = countRows(params.max_block_size_rows);
            if (num_rows == 0)
                readSuffix();
            total_rows += num_rows;
            return num_rows;
        }

        RowReadExtension info;
        bool continue_reading = true;
        Stopwatch watch(CLOCK_MONOTONIC_COARSE);
        size_t total_bytes = 0;

        size_t max_block_size_rows = params.max_block_size_rows;
        size_t max_block_size_bytes = params.max_block_size_bytes;
        size_t min_block_size_rows = params.min_block_size_rows;
        size_t min_block_size_bytes = params.min_block_size_bytes;
        size_t max_block_wait_ms = params.max_block_wait_ms;

        auto below_some_min_threshold = [&](size_t rows, size_t bytes)-> bool
        {
            return (!min_block_size_rows && !min_block_size_bytes) || rows < min_block_size_rows || bytes < min_block_size_bytes;
        };

        auto below_all_max_thresholds = [&](size_t rows, size_t bytes)-> bool
        {
            return (!max_block_size_rows || rows < max_block_size_rows) && (!max_block_size_bytes || bytes < max_block_size_bytes);
        };

        for (size_t rows = 0; ((below_some_min_threshold(rows, total_bytes) && below_all_max_thresholds(rows, total_bytes)) || num_rows == 0)
             && continue_reading;
             ++rows)
        {
            /// The `QueryStatus`, not `IProcessor::isCancelled`: the latter is also raised by a
            /// `CancelReason::PartialResult` stop, which must still return its partial result.
            if (rows != 0 && rows % CANCELLATION_CHECK_PERIOD_ROWS == 0)
                CurrentThread::checkIfNotCancelled();

            if (max_block_wait_ms != 0 && num_rows > 0)
            {
                UInt64 elapsed_ms = watch.elapsedMilliseconds();
                if (elapsed_ms >= max_block_wait_ms)
                    break;

                UInt64 remaining_us = (max_block_wait_ms - elapsed_ms) * 1000;
                if (!getReadBuffer().poll(remaining_us))
                    break;
            }

            try
            {
                info.read_columns.clear();
                continue_reading = readRow(columns, info);
                size_t column_size = 0;
                for (size_t column_idx = 0; column_idx < info.read_columns.size(); ++column_idx)
                {
                    if (!info.read_columns[column_idx])
                    {
                        if (column_size == 0)
                        {
                            column_size = columns[column_idx]->size();
                            if (column_size <= base_rows)
                                throw Exception(ErrorCodes::INCORRECT_NUMBER_OF_COLUMNS, "Unexpected empty column");
                        }
                        chassert(columns[column_idx]->size() == column_size);
                        block_missing_values.setBit(column_idx, column_size - base_rows - 1);
                    }
                }

                ++total_rows;

                /// Some formats may read row AND say the read is finished.
                /// For such a case, get the number or rows from first column.
                if (!columns.empty())
                    num_rows = columns.front()->size() - base_rows;

                if (!continue_reading)
                    break;

                /// The case when there is no columns. Just count rows.
                if (columns.empty())
                    ++num_rows;

                if (min_block_size_bytes || max_block_size_bytes)
                {
                    for (const auto & column : columns)
                        total_bytes += column->byteSizeAt(column->size() - 1);
                }

                if (max_block_wait_ms != 0 && num_rows > 0 && watch.elapsedMilliseconds() >= max_block_wait_ms)
                    break;
            }
            catch (Exception & e)
            {
                ++total_rows;

                /// Logic for possible skipping of errors.

                /// Skip a bad row only for a genuine parse error that was not thrown from the
                /// buffer itself. A throwing read self-cancels the buffer (ReadBuffer::next()'s
                /// catch handler), and syncAfterError() reads from it again
                /// (skipToNextLineOrEOF/ignore/eof -> next()), tripping chassert(!isCanceled()).
                if (!isParseError(e.code()) || getReadBuffer().isCanceled())
                    throw;

                if (params.allow_errors_num == 0 && params.allow_errors_ratio == 0)
                    throw;

                if (errors_logger)
                    logError();

                ++num_errors;
                Float64 current_error_ratio = static_cast<Float64>(num_errors) / static_cast<double>(total_rows);

                if (num_errors > params.allow_errors_num
                    && current_error_ratio > params.allow_errors_ratio)
                {
                    e.addMessage("(Already have " + toString(num_errors) + " errors"
                        " out of " + toString(total_rows) + " rows"
                        ", which is " + toString(current_error_ratio) + " of all rows)");
                    throw;
                }

                if (!allowSyncAfterError())
                {
                    e.addMessage("(Input format doesn't allow to skip errors)");
                    throw;
                }

                syncAfterError();

                /// Rollback all columns in block to initial size (remove values, that was appended to only part of columns).
                for (size_t column_idx = 0; column_idx < num_columns; ++column_idx)
                {
                    auto & column = columns[column_idx];
                    if (column->size() > base_rows + num_rows)
                        column->popBack(column->size() - base_rows - num_rows);
                }
            }
        }
    }
    catch (Exception & e)
    {
        if (params.connection_handling && isConnectionError(e.code()))
        {
            got_connection_exception  = true;

            /// The interrupted row may be partially appended (an array offset without its elements); `popBack` cannot undo that.
            for (auto & column : columns)
            {
                if (column->size() > base_rows + num_rows)
                    column = IColumn::mutate(column->cut(0, base_rows + num_rows));
            }
        }
        else
        {
            /// Collect verbose diagnostics only for a genuine parse error that was not thrown
            /// from the buffer itself. A throwing read self-cancels the buffer, and
            /// getDiagnosticInfo() reads from it (eof() -> next()), tripping chassert(!isCanceled()).
            if (!isParseError(e.code()) || getReadBuffer().isCanceled())
                throw;

            String verbose_diagnostic;
            try
            {
                verbose_diagnostic = getDiagnosticInfo();
            }
            catch (const Exception & exception)
            {
                verbose_diagnostic = "Cannot get verbose diagnostic: " + exception.message();
            }
            catch (...) // NOLINT(bugprone-empty-catch)
            {
                /// Error while trying to obtain verbose diagnostic. Ok to ignore.
            }

            e.addMessage(fmt::format("(at row {})\n", total_rows));
            e.addMessage(verbose_diagnostic);
            throw;
        }

    }

    if (columns.empty() || num_rows == 0)
    {
        if (num_errors && (params.allow_errors_num > 0 || params.allow_errors_ratio > 0))
        {
            LoggerPtr log = getLogger("IRowInputFormat");
            LOG_DEBUG(log, "Skipped {} rows with errors while reading the input stream", num_errors);
        }

        readSuffix();
        return 0;
    }

    return num_rows;
}

void IRowInputFormat::syncAfterError()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method syncAfterError is not implemented for input format {}", getName());
}

void IRowInputFormat::resetParser()
{
    IInputFormat::resetParser();
    total_rows = 0;
    num_errors = 0;
    prefix_read = false;
    got_connection_exception = false;
    block_missing_values.clear();
}

size_t IRowInputFormat::countRows(size_t)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method countRows is not implemented for input format {}", getName());
}

void IRowInputFormat::setSerializationHints(const SerializationInfoByName & hints)
{
    if (supportsCustomSerializations())
        serializations = getPort().getHeader().getSerializations(hints);
}


}
