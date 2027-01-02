#include <Processors/Formats/Impl/ParallelFormattingOutputFormat.h>

#include <Processors/Port.h>
#include <Common/FailPoint.h>
#include <Common/scope_guard_safe.h>
#include <Common/setThreadName.h>


namespace DB
{
    namespace FailPoints
    {
        extern const char output_format_pause_before_epilogue[];
    }

    void ParallelFormattingOutputFormat::finalizeImpl()
    {
        FailPointInjection::pauseFailPoint(FailPoints::output_format_pause_before_epilogue);

        /// Don't throw any background_exception here, because we want to finalize the execution.
        /// Exception will be checked after main thread is finished.
        addChunk(Chunk{}, ProcessingUnitType::FINALIZE, /*can_throw_exception*/ false);

        if (workers)
        {
            waitFor([this]() TSA_REQUIRES(mutex) { return !is_writing && collector_unit_number == writer_unit_number; });
            /// After an error the other threads may still use `out`.
            workers->stop();
        }
        else
        {
            collector_finished.wait();

            std::lock_guard lock(collector_thread_mutex);
            if (collector_thread.joinable())
                collector_thread.join();
        }

        {
            std::lock_guard lock(mutex);

            if (background_exception)
            {
                collector_finished.set();
                rethrowBackgroundException();
            }
        }

        /// The code below is required to write valid output in case of exception during parallel parsing,
        /// because we finish formatting and collecting threads in case of exception.
        /// So, in case of exception after finalize we could still not output prefix/suffix or finalize underlying format.

        if (collected_prefix && collected_suffix && collected_finalize)
            return;

        if (out.isCanceled())
            return;

        auto formatter = internal_formatter_creator(out);
        formatter->setRowsReadBefore(rows_collected);
        formatter->setException(exception_message);

        if (!collected_prefix && (need_write_prefix || started_prefix))
            formatter->writePrefix();

        if (!collected_suffix && (need_write_suffix || started_suffix))
            formatter->writeSuffix();

        if (!collected_finalize)
            formatter->finalizeImpl();

        formatter->finalizeBuffers();
    }

    void ParallelFormattingOutputFormat::addChunk(Chunk chunk, ProcessingUnitType type, bool can_throw_exception)
    {
        {
            std::lock_guard lock(mutex);
            if (background_exception && can_throw_exception)
                rethrowBackgroundException();
        }

        const auto current_unit_number = writer_unit_number % processing_units.size();
        auto & unit = processing_units[current_unit_number];

        waitFor([&unit] { return unit.status == READY_TO_INSERT; });

        if (emergency_stop)
            return;

        chassert(unit.status == READY_TO_INSERT);
        unit.chunk = std::move(chunk);
        /// Resize memory without deallocation.
        unit.segment.resize(0);
        unit.status = READY_TO_FORMAT;
        unit.type = type;
        if (type == ProcessingUnitType::FINALIZE)
        {
            std::lock_guard lock(statistics_mutex);
            unit.statistics = std::move(statistics);
        }

        unit.first_row_num = rows_consumed;
        if (unit.type == ProcessingUnitType::PLAIN)
        {
            rows_consumed += unit.chunk.getNumRows();
            unit.rows_num = unit.chunk.getNumRows();
        }

        if (workers)
        {
            {
                std::lock_guard lock(mutex);
                ++writer_unit_number;
            }

            /// The other units are small and always come together with a chunk or before the end.
            if (type == ProcessingUnitType::PLAIN
                && (!workers->wake() || encoding_runner->hasBacklog()))
                runTasks();
            return;
        }

        try
        {
            scheduleFormatterThreadForUnitWithNumber(current_unit_number);
        }
        catch (...)
        {
            /// Properly terminate in case of exception during scheduling, i.e. CANNOT_SCHEDULE_TASK
            onBackgroundException();
            if (can_throw_exception)
                throw;
            return;
        }
        ++writer_unit_number;
    }


    void ParallelFormattingOutputFormat::finishAndWait() noexcept
    {
        emergency_stop = true;

        {
            std::unique_lock<std::mutex> lock(mutex);
            collector_condvar.notify_all();
            writer_condvar.notify_all();
        }

        if (workers)
        {
            workers->stop();
            return;
        }

        {
            std::lock_guard lock(collector_thread_mutex);
            if (collector_thread.joinable())
                collector_thread.join();
        }

        try
        {
            pool->wait();
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }


    void ParallelFormattingOutputFormat::writeNextUnit()
    {
        auto & unit = processing_units[collector_unit_number % processing_units.size()];
        chassert(unit.status == READY_TO_READ);

        /// Use this copy to after notification to stop the execution.
        auto copy_of_unit_type = unit.type;

        /// Do main work here.
        out.write(unit.segment.data(), unit.actual_memory_size);

        if (auto_flush || need_flush.exchange(false) || unit.type == ProcessingUnitType::FINALIZE)
            out.next();

        if (workers)
            encoding_runner->returnBuffer(std::move(unit.segment));

        ++collector_unit_number;
        rows_collected += unit.rows_num;

        {
            /// Notify other threads.
            std::lock_guard lock(mutex);
            unit.status = READY_TO_INSERT;
            writer_condvar.notify_all();
        }

        if (copy_of_unit_type == ProcessingUnitType::START)
            collected_prefix = true;
        else if (copy_of_unit_type == ProcessingUnitType::PLAIN_FINISH)
            collected_suffix = true;
        else if (copy_of_unit_type == ProcessingUnitType::FINALIZE)
            collected_finalize = true;
    }


    void ParallelFormattingOutputFormat::collectorThreadFunction()
    {
        try
        {
            /// We can exit only after writing last piece of data to out buffer.
            while (!emergency_stop && !collected_finalize)
            {
                const auto & unit = processing_units[collector_unit_number % processing_units.size()];

                {
                    std::unique_lock<std::mutex> lock(mutex);
                    collector_condvar.wait(lock,
                        [&]{ return unit.status == READY_TO_READ || emergency_stop; });
                }

                if (emergency_stop)
                    break;

                writeNextUnit();
            }
            collector_finished.set();
        }
        catch (...)
        {
            collector_finished.set();
            onBackgroundException();
        }
    }


    bool ParallelFormattingOutputFormat::canWriteNextUnit() const
    {
        return !is_writing && processing_units[collector_unit_number % processing_units.size()].status == READY_TO_READ;
    }

    bool ParallelFormattingOutputFormat::hasTask() const
    {
        return canWriteNextUnit() || formatter_unit_number < writer_unit_number;
    }

    bool ParallelFormattingOutputFormat::runTask()
    {
        size_t unit_to_format = 0;
        bool write = false;

        {
            std::lock_guard lock(mutex);
            if (emergency_stop || !hasTask())
                return false;

            /// Write first, it frees the memory.
            write = canWriteNextUnit();
            if (write)
                is_writing = true;
            else
                unit_to_format = formatter_unit_number++;
        }

        if (!write)
        {
            formatterThreadFunction(unit_to_format % processing_units.size());
            return true;
        }

        try
        {
            writeNextUnit();
        }
        catch (...)
        {
            onBackgroundException();
        }

        std::lock_guard lock(mutex);
        is_writing = false;
        writer_condvar.notify_all();
        return true;
    }

    void ParallelFormattingOutputFormat::runTasks()
    {
        while (runTask())
            ;
    }

    template <typename Predicate>
    void ParallelFormattingOutputFormat::waitFor(Predicate ready)
    {
        while (true)
        {
            bool done = false;
            {
                std::unique_lock<std::mutex> lock(mutex);
                writer_condvar.wait(lock, [&]() TSA_REQUIRES(mutex)
                {
                    done = ready() || emergency_stop;
                    return done || (workers && hasTask());
                });
            }

            if (done)
                return;
            runTask();
        }
    }


    void ParallelFormattingOutputFormat::formatterThreadFunction(size_t current_unit_number)
    {
        try
        {
            auto & unit = processing_units[current_unit_number];
            chassert(unit.status == READY_TO_FORMAT);

            if (workers)
                unit.segment = encoding_runner->takeBuffer();

            /// We want to preallocate memory buffer (increase capacity)
            /// and put the pointer at the beginning of the buffer
            unit.segment.resize(DBMS_DEFAULT_BUFFER_SIZE);

            unit.actual_memory_size = 0;
            BufferWithOutsideMemory<WriteBuffer> out_buffer(unit.segment);

            /// The second invocation won't release memory, only set size equals to 0.
            unit.segment.resize(0);

            auto formatter = internal_formatter_creator(out_buffer);
            formatter->setRowsReadBefore(unit.first_row_num);
            formatter->setException(exception_message);

            switch (unit.type)
            {
                case ProcessingUnitType::START:
                {
                    formatter->writePrefix();
                    break;
                }
                case ProcessingUnitType::PLAIN:
                {
                    formatter->consume(std::move(unit.chunk));
                    break;
                }
                case ProcessingUnitType::PLAIN_FINISH:
                {
                    formatter->writeSuffix();
                    break;
                }
                case ProcessingUnitType::TOTALS:
                {
                    formatter->consumeTotals(std::move(unit.chunk));
                    break;
                }
                case ProcessingUnitType::EXTREMES:
                {
                    if (are_totals_written)
                        formatter->setTotalsAreWritten();
                    formatter->consumeExtremes(std::move(unit.chunk));
                    break;
                }
                case ProcessingUnitType::FINALIZE:
                {
                    formatter->statistics = std::move(unit.statistics);
                    formatter->finalizeImpl();
                    break;
                }
            }

            /// Flush all the data to the handmade buffer.
            formatter->flush();
            formatter->finalizeBuffers();
            out_buffer.finalize();
            unit.actual_memory_size = out_buffer.getActualSize();

            {
                std::lock_guard lock(mutex);
                unit.status = READY_TO_READ;
                collector_condvar.notify_all();
            }
        }
        catch (...)
        {
            onBackgroundException();
        }
    }
}
