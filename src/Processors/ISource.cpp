#include <Processors/ISource.h>
#include <QueryPipeline/StreamLocalLimits.h>
#include <base/arithmeticOverflow.h>

#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

ISource::~ISource() = default;

/// A port header describes the shape of a stream, not its contents, so it carries no rows. A caller may pass
/// a block that doubles as a value carrier: a dictionary sample block seeds row 0 with the declared defaults.
ISource::ISource(SharedHeader header, bool enable_auto_progress)
    : IProcessor({}, {header->rows() ? std::make_shared<const Block>(header->cloneEmpty()) : std::move(header)})
    , auto_progress(enable_auto_progress)
    , output(outputs.front())
{
}

void ISource::cancel(CancelReason) noexcept
{
    bool already_cancelled = is_cancelled.exchange(true, std::memory_order_acq_rel);
    if (already_cancelled)
        return;

    onCancel();
}

ISource::Status ISource::prepare()
{
    if (finished)
    {
        output.finish();
        return Status::Finished;
    }

    /// Check can output.
    if (output.isFinished())
        return Status::Finished;

    if (!output.canPush())
        return Status::PortFull;

    if (!has_input)
        return Status::Ready;

    output.pushData(std::move(current_chunk));
    has_input = false;

    if (isCancelled())
    {
        output.finish();
        return Status::Finished;
    }

    if (got_exception)
    {
        output.finish();
        return Status::Finished;
    }

    /// Now, we pushed to output, and it must be full.
    return Status::PortFull;
}

void ISource::setStorageLimits(const std::shared_ptr<const StorageLimitsList> & storage_limits_)
{
    storage_limits = storage_limits_;
}

void ISource::progress(size_t read_rows, size_t read_bytes)
{
    //std::cerr << "========= Progress " << read_rows << " from " << getName() << std::endl << StackTrace().toString() << std::endl;
    read_progress_was_set = true;
    std::lock_guard lock(read_progress_mutex);
    /// Saturates: the progress reported by a remote source can be arbitrarily large.
    if (common::addOverflow(read_progress.read_rows, static_cast<uint64_t>(read_rows), read_progress.read_rows))
        read_progress.read_rows = std::numeric_limits<uint64_t>::max();
    if (common::addOverflow(read_progress.read_bytes, static_cast<uint64_t>(read_bytes), read_progress.read_bytes))
        read_progress.read_bytes = std::numeric_limits<uint64_t>::max();
}

std::optional<ISource::ReadProgress> ISource::getReadProgress()
{
    std::lock_guard lock(read_progress_mutex);
    /// A finished source may still have rows to report without bytes, e.g. the rows that `PREWHERE` filtered out of the last
    /// row groups of a Parquet file, if the file has none of the columns that the query reads.
    if (finished && read_progress.read_rows == 0 && read_progress.read_bytes == 0 && read_progress.total_rows_approx == 0
        && read_progress.total_bytes == 0)
        return {};

    ReadProgressCounters res_progress;
    std::swap(read_progress, res_progress);

    if (storage_limits)
        return ReadProgress{res_progress, *storage_limits};

    static StorageLimitsList empty_limits;
    return ReadProgress{res_progress, empty_limits};
}

void ISource::addTotalRowsApprox(size_t value)
{
    std::lock_guard lock(read_progress_mutex);
    read_progress.total_rows_approx += value;
}

void ISource::addTotalBytes(size_t value)
{
    std::lock_guard lock(read_progress_mutex);
    read_progress.total_bytes += value;
}

void ISource::work()
{
    try
    {
        if (finished)
            return;

        read_progress_was_set = false;

        if (auto chunk = tryGenerate())
        {
            current_chunk.chunk = std::move(*chunk);
            if (current_chunk.chunk)
            {
                has_input = true;
                if (auto_progress && !read_progress_was_set)
                    progress(current_chunk.chunk.getNumRows(), current_chunk.chunk.bytes());
            }
        }
        else
            finished = true;

        if (finished)
            onFinish();
    }
    catch (...)
    {
        got_exception = true;

        if (!std::exchange(finished, true))
            onFinish();

        throw;
    }
}

Chunk ISource::generate()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "generate is not implemented for {}", getName());
}

std::optional<Chunk> ISource::tryGenerate()
{
    auto chunk = generate();
    if (!chunk)
        return std::nullopt;

    return chunk;
}

}
