#include <Processors/Formats/Impl/ParallelParsingInputFormat.h>
#include <IO/ReadHelpers.h>
#include <IO/ConcatReadBuffer.h>
#include <IO/WithFileName.h>
#include <Common/CurrentThread.h>
#include <Common/setThreadName.h>
#include <Common/scope_guard_safe.h>

namespace DB
{

/// Set to the running format's `parsing_finished` only while this thread is inside
/// `segmentUnit`. A `FileSegmentationEngine` that may read far past `min_bytes` in one
/// call -- Avro reads a whole OCF block, which cannot be split across segments -- polls it to stop
/// mid-read when the pipeline finishes (LIMIT, `timeout_overflow_mode='break'`, a background exception);
/// the between-calls `while (!parsing_finished)` check is too coarse for it. Null on other threads and
/// for every other format (they return near `min_bytes`, so the coarse check already stops them).
static thread_local const std::atomic<bool> * segmentator_parsing_finished = nullptr;

bool isSegmentatorParsingFinished()
{
    return segmentator_parsing_finished && segmentator_parsing_finished->load();
}

void ParallelParsingInputFormat::segmentatorThreadFunction()
{
    try
    {
        while (!parsing_finished)
        {
            const auto segmentator_unit_number = segmentator_ticket_number % processing_units.size();
            auto & unit = processing_units[segmentator_unit_number];

            {
                std::unique_lock<std::mutex> lock(mutex);
                segmentator_condvar.wait(lock, [&] { return unit.status == READY_TO_INSERT || parsing_finished; });
            }

            if (parsing_finished)
                break;

            chassert(unit.status == READY_TO_INSERT);

            bool have_more_data = segmentUnit(unit);
            if (unit.status == READ_SEQUENTIALLY)
                break;

            scheduleParserThreadForUnitWithNumber(segmentator_ticket_number);
            ++segmentator_ticket_number;

            if (!have_more_data)
                break;

            // Segmentator thread can be long-living, so we have to manually update performance counters for CPU progress to be correct
            CurrentThread::updatePerformanceCountersIfNeeded();
        }
    }
    catch (...)
    {
        onBackgroundException();
    }
}

bool ParallelParsingInputFormat::segmentUnit(ProcessingUnit & unit)
{
    segmentator_parsing_finished = &parsing_finished;
    SCOPE_EXIT({ segmentator_parsing_finished = nullptr; });

    unit.segment.resize(0);

    size_t segment_start = getDataOffsetMaybeCompressed(*in);
    unit.offset = successfully_read_rows_count;
    auto result = file_segmentation_engine(*in, unit.segment, min_chunk_bytes, max_block_size);
    if (!result)
    {
        /// Leave this unit in the queue. No worker may parse or reuse its unfinished segment.
        std::lock_guard lock(mutex);
        unit.status = READ_SEQUENTIALLY;
        reader_condvar.notify_all();
        return false;
    }

    auto [have_more_data, currently_read_rows] = *result;
    unit.original_segment_size = getDataOffsetMaybeCompressed(*in) - segment_start;
    successfully_read_rows_count += currently_read_rows;

    unit.is_last = !have_more_data;
    unit.status = READY_TO_PARSE;
    return have_more_data;
}

InputFormatPtr ParallelParsingInputFormat::createParser(ReadBuffer & buffer, size_t offset)
{
    auto input_format = internal_parser_creator(buffer);
    input_format->setRowsReadBefore(offset);
    input_format->setErrorsLogger(errors_logger);
    input_format->setSerializationHints(serialization_hints);
    input_format->setColumnMapper(column_mapper);
    return input_format;
}

void ParallelParsingInputFormat::parserThreadFunction(size_t current_ticket_number)
{
    const auto parser_unit_number = current_ticket_number % processing_units.size();
    auto & unit = processing_units[parser_unit_number];

    try
    {
        /*
         * This is kind of suspicious -- the input_process_creator contract with
         * respect to multithreaded use is not clear, but we hope that it is
         * just a 'normal' factory class that doesn't have any state, and so we
         * can use it from multiple threads simultaneously.
         */

        ReadBuffer read_buffer(unit.segment.data(), unit.segment.size(), 0);

        auto input_format = createParser(read_buffer, unit.offset);

        InternalParser parser(input_format);

        unit.chunk_ext.chunk.clear();
        unit.chunk_ext.block_missing_values.clear();

        /// Propagate column_mapping to other parsers.
        /// Note: column_mapping is used only for *WithNames types
        if (current_ticket_number != 0)
            input_format->setColumnMapping(column_mapping);

        // We don't know how many blocks will be. So we have to read them all
        // until an empty block occurred.
        Chunk chunk;
        while (!parsing_finished && (chunk = parser.getChunk()))
        {
            /// Variable chunk is moved, but it is not really used in the next iteration.
            /// NOLINTNEXTLINE(bugprone-use-after-move, hicpp-invalid-access-moved)
            unit.chunk_ext.chunk.emplace_back(std::move(chunk));

            if (const auto * block_missing_values = parser.getMissingValues())
                unit.chunk_ext.block_missing_values.emplace_back(*block_missing_values);
            else
                unit.chunk_ext.block_missing_values.emplace_back(chunk.getNumColumns());

            size_t approx_chunk_size = input_format->getApproxBytesReadForChunk();
            /// We could decompress data during file segmentation.
            /// Correct chunk size using original segment size.
            approx_chunk_size = static_cast<size_t>(std::ceil(static_cast<double>(approx_chunk_size) / static_cast<double>(unit.segment.size()) * static_cast<double>(unit.original_segment_size)));
            unit.chunk_ext.approx_chunk_sizes.push_back(approx_chunk_size);
        }

        /// Extract column_mapping from first parser to propagate it to others
        if (current_ticket_number == 0)
        {
            column_mapping = input_format->getColumnMapping();
            column_mapping->is_set = true;
        }

        std::lock_guard<std::mutex> lock(mutex);
        unit.status = READY_TO_READ;
        reader_condvar.notify_all();
    }
    catch (...)
    {
        onBackgroundException();
    }
}


void ParallelParsingInputFormat::onBackgroundException()
{
    std::lock_guard lock(mutex);
    if (!background_exception)
        background_exception = std::current_exception();

    if (is_server)
        tryLogCurrentException(__PRETTY_FUNCTION__);

    parsing_finished = true;
    reader_condvar.notify_all();
    segmentator_condvar.notify_all();
}

Chunk ParallelParsingInputFormat::readSequential()
{
    auto chunk = sequential_parser->getChunk();
    if (!chunk)
    {
        parsing_finished = true;
        return {};
    }

    if (const auto * missing = sequential_parser->getMissingValues())
        last_block_missing_values = *missing;
    else
        last_block_missing_values.clear();
    last_approx_bytes_read_for_chunk = sequential_parser->getApproxBytesReadForChunk();
    return chunk;
}

Chunk ParallelParsingInputFormat::read()
{
    /// Delayed launching of segmentator thread
    if (unlikely(!parsing_started.exchange(true)))
    {
        {
            std::lock_guard finish_and_wait_lock(finish_and_wait_mutex);
            if (finish_and_wait_called)
                return {};
        }

        /// Unit 0 must be parsed before any other parser starts: they need its column mapping.
        bool have_more_data = segmentUnit(processing_units[0]);
        ++segmentator_ticket_number;
        if (processing_units[0].status != READ_SEQUENTIALLY)
            parserThreadFunction(0);

        if (have_more_data && !parsing_finished)
        {
            /// Lock 'finish_and_wait_mutex' to avoid recreation of
            /// 'segmentator_thread' after it was joined.
            std::lock_guard finish_and_wait_lock(finish_and_wait_mutex);
            if (!finish_and_wait_called)
                segmentator_thread = ThreadFromGlobalPool(attachedJob(ThreadName::PARALLEL_PARSING_SEGMENTATOR, [this] { segmentatorThreadFunction(); }));
        }
    }

    if (isCancelled() || parsing_finished)
    {
        /**
          * Check for background exception and rethrow it before we return.
          */
        std::unique_lock<std::mutex> lock(mutex);
        if (background_exception)
            std::rethrow_exception(background_exception);

        return {};
    }

    if (sequential_parser)
        return readSequential();

    const auto inserter_unit_number = reader_ticket_number % processing_units.size();
    auto * unit = &processing_units[inserter_unit_number];

    if (!next_block_in_current_unit.has_value())
    {
        while (true)
        {
            // We have read out all the Blocks from the previous Processing Unit,
            // wait for the current one to become ready.
            std::unique_lock<std::mutex> lock(mutex);
            reader_condvar.wait(
                lock, [&]() { return unit->status == READY_TO_READ || unit->status == READ_SEQUENTIALLY || parsing_finished; });

            if (parsing_finished)
            {
                /// Check for background exception and rethrow it before we return.
                if (background_exception)
                {
                    lock.unlock();
                    cancel();
                    std::rethrow_exception(background_exception);
                }

                return {};
            }

            if (unit->status == READ_SEQUENTIALLY)
            {
                lock.unlock();
                /// Replay the entire unsubmitted segment, including any complete rows before the oversized one.
                auto prefix = std::make_unique<ReadBuffer>(unit->segment.data(), unit->segment.size(), 0);
                auto tail = std::make_unique<ConcatReadBuffer>(std::move(prefix), wrapReadBufferReference(*in));
                auto format = createParser(*tail, unit->offset);
                if (reader_ticket_number)
                    format->setColumnMapping(column_mapping);
                format->addBuffer(std::move(tail));
                sequential_parser.emplace(std::move(format));
                return readSequential();
            }

            chassert(unit->status == READY_TO_READ);

            if (!unit->chunk_ext.chunk.empty())
                break;

            /// If this uint is last, parsing is finished.
            if (unit->is_last)
            {
                parsing_finished = true;
                return {};
            }

            /// We can get zero blocks for an entire segment if format parser
            /// skipped all rows. For example, it can happen while using settings
            /// input_format_allow_errors_num/input_format_allow_errors_ratio
            /// and this segment contained only rows with errors.
            /// Return this empty unit back to segmentator and process the next unit.
            unit->status = READY_TO_INSERT;
            segmentator_condvar.notify_all();
            ++reader_ticket_number;
            unit = &processing_units[reader_ticket_number % processing_units.size()];
        }

        next_block_in_current_unit = 0;
    }

    chassert(next_block_in_current_unit.value() < unit->chunk_ext.chunk.size());

    Chunk res = std::move(unit->chunk_ext.chunk.at(*next_block_in_current_unit));
    last_block_missing_values = std::move(unit->chunk_ext.block_missing_values[*next_block_in_current_unit]);
    last_approx_bytes_read_for_chunk = unit->chunk_ext.approx_chunk_sizes.at(*next_block_in_current_unit);

    next_block_in_current_unit.value() += 1;

    if (*next_block_in_current_unit == unit->chunk_ext.chunk.size())
    {
        // parsing_finished reading this Processing Unit, move to the next one.
        next_block_in_current_unit.reset();
        ++reader_ticket_number;

        if (unit->is_last)
        {
            // It it was the last unit, we're parsing_finished.
            parsing_finished = true;
        }
        else
        {
            // Pass the unit back to the segmentator.
            std::lock_guard lock(mutex);
            unit->status = READY_TO_INSERT;
            segmentator_condvar.notify_all();
        }
    }

    return res;
}


}
