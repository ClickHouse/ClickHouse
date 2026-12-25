#include <Processors/Formats/Impl/MCAPPartsReader.h>

#include <Common/Exception.h>
#include <Formats/FormatParserSharedResources.h>
#include <IO/SeekableReadBuffer.h>
#include <Processors/Formats/Impl/MCAPChunkReader.h>

#include <algorithm>
#include <shared_mutex>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int INCORRECT_DATA;
}

namespace
{

/// A thread has the next part when it finishes one.
constexpr size_t tasks_per_thread = 2;
constexpr UInt64 max_bytes_in_tasks = 256 * 1024 * 1024;
/// The blocks wait in memory for the ones before them, and a block can be much larger than its messages.
constexpr UInt64 max_bytes_in_blocks_per_thread = 32 * 1024 * 1024;
/// The memory of a larger part, which has a huge message, is not kept for the next parts.
constexpr UInt64 max_kept_part_size = 32 * 1024 * 1024;

[[noreturn]] void throwWrongIndex()
{
    throw Exception(ErrorCodes::INCORRECT_DATA,
        "Damaged MCAP file: its index of chunks does not match its records. "
        "The file is read without the index if the setting `input_format_allow_seeks` is disabled");
}

}

struct MCAPPartsReader::Task
{
    MCAPPart part;
    /// From the end of the previous part to the end of this one, until a block takes them.
    UInt64 num_bytes = 0;
    /// Null before the first block. It is for the job or, without a job, for the thread that calls `read`.
    PartReaderPtr reader;

    /// Under `mutex`.
    DequeWithMemoryTracking<MCAPBlock> blocks;
    bool has_job = false;
    /// It needs no more jobs.
    bool is_finished = false;
    std::exception_ptr exception;
};

/// Makes the blocks of one part after another, for one thread at a time. It keeps its memory between the parts.
class MCAPPartsReader::PartReader
{
public:
    explicit PartReader(const MCAPPartsReader & parent_)
        : parent(parent_)
        , chunk_reader(parent.verify_checksums)
    {
    }

    void open(const MCAPPart & part)
    {
        messages.clear();
        rest = {};

        bytes.resize_exact(part.size);
        char * to = bytes.data();
        for (const auto & range : part.ranges)
        {
            if (!readRange(range, to))
                return;
            to += range.size;
        }

        readMessages(part);
        rest = {messages.data(), messages.size()};
    }

    bool read(MCAPBlock & block)
    {
        if (rest.empty())
            return false;
        block = parent.builder.build(rest, decoders);
        return true;
    }

private:
    const MCAPPartsReader & parent;
    MCAPChunkReader chunk_reader;
    MCAPBlockBuilder::Decoders decoders;

    PaddedPODArray<char> bytes;
    PaddedPODArray<char> chunk_records;
    MCAPMessages messages;
    std::span<const MCAPMessage> rest;

    /// Returns false if the read was stopped.
    bool readRange(const MCAPPart::Range & range, char * to) const
    {
        if (const char * from = parent.tail.find(range.offset, range.size))
        {
            memcpy(to, from, range.size);
            return true;
        }

        if (!parent.can_read_at)
        {
            seekToMCAPRange(parent.in, range.offset, range.offset + range.size);
            parent.in.readStrict(to, range.size);
            return true;
        }

        const size_t size = parent.in.readBigAt(to, range.size, range.offset, [&](size_t) { return parent.isStopped(); });
        if (size == range.size)
            return true;
        if (parent.isStopped())
            return false;
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
            "Unexpected end of the MCAP file: {} bytes are needed at {}, and it has {}", range.size, range.offset, size);
    }

    void readMessages(const MCAPPart & part)
    {
        const std::string_view records(bytes.data(), bytes.size());
        switch (part.kind)
        {
            case MCAPPart::Kind::Records:
            {
                VectorWithMemoryTracking<std::string_view> chunks;
                size_t size_before_chunks = records.size();
                forEachMCAPRecord(records, "file", [&](MCAPOpcode opcode, std::string_view record)
                {
                    if (opcode == MCAPOpcode::Chunk)
                    {
                        if (chunks.empty())
                            size_before_chunks = record.data() - mcap_record_header_size - records.data();
                        chunks.push_back(record);
                    }
                    else if (opcode == MCAPOpcode::Message && !chunks.empty())
                    {
                        throwWrongIndex();
                    }
                });
                if (chunks.size() != part.num_chunks)
                    throwWrongIndex();

                readMCAPMessages(records.substr(0, size_before_chunks), parent.channels, parent.filter, messages);
                readMCAPMessages(chunk_reader.read(chunks, chunk_records), parent.channels, parent.filter, messages);
                break;
            }
            case MCAPPart::Kind::MessageIndexes:
            {
                size_t offset = 0;
                for (const auto & range : part.ranges)
                {
                    readMCAPMessageIndexes(records.substr(offset, range.size), parent.channels, parent.filter, messages);
                    offset += range.size;
                }
                break;
            }
        }
    }
};

MCAPPartsReader::MCAPPartsReader(
    SeekableReadBuffer & in_,
    MCAPTail tail_,
    VectorWithMemoryTracking<MCAPPart> parts_,
    const MCAPChannels & channels_,
    const MCAPFilter & filter_,
    const MCAPBlockBuilder & builder_,
    bool verify_checksums_,
    FormatParserSharedResources & shared_resources_,
    std::function<bool()> is_cancelled_)
    : in(in_)
    , tail(std::move(tail_))
    , channels(channels_)
    , filter(filter_)
    , builder(builder_)
    , verify_checksums(verify_checksums_)
    , can_read_at(in.supportsReadAt())
    , shared_resources(shared_resources_)
    , is_cancelled(std::move(is_cancelled_))
    , parts(std::move(parts_))
{
}

MCAPPartsReader::~MCAPPartsReader()
{
    shutdown->shutdown();
}

MCAPPartsReader::PartReaderPtr MCAPPartsReader::takeReader()
{
    {
        std::lock_guard lock(mutex);
        if (!free_readers.empty())
        {
            PartReaderPtr reader = std::move(free_readers.back());
            free_readers.pop_back();
            return reader;
        }
    }
    return std::make_unique<PartReader>(*this);
}

void MCAPPartsReader::returnReader(PartReaderPtr reader, const MCAPPart & part)
{
    if (part.uncompressed_size > max_kept_part_size)
        return;

    std::lock_guard lock(mutex);
    free_readers.push_back(std::move(reader));
}

bool MCAPPartsReader::areBlocksFull() const
{
    return num_bytes_in_blocks >= shared_resources.getParsingThreadsPerReader() * max_bytes_in_blocks_per_thread;
}

void MCAPPartsReader::addTasks()
{
    const bool use_threads = can_read_at && shared_resources.parsing_runner.getMode() == ThreadPoolCallbackRunnerFast::Mode::ThreadPool;
    const size_t max_tasks = use_threads ? shared_resources.getParsingThreadsPerReader() * tasks_per_thread : 1;

    while (next_part < parts.size() && tasks.size() < max_tasks && (tasks.empty() || num_bytes_in_tasks < max_bytes_in_tasks))
    {
        auto task = std::make_shared<Task>();
        task->part = std::move(parts[next_part]);
        ++next_part;

        task->num_bytes = task->part.ranges.back().end() - position;
        position += task->num_bytes;

        num_bytes_in_tasks += task->part.uncompressed_size;
        tasks.push_back(std::move(task));
    }

    /// The calling thread reads the only part itself, which leaves the other threads to the other files.
    if (use_threads && tasks.size() > 1)
        startJobs();
}

void MCAPPartsReader::startJobs()
{
    std::lock_guard lock(mutex);
    for (const auto & task : tasks)
    {
        if (areBlocksFull())
            break;
        if (task->has_job || task->is_finished)
            continue;

        task->has_job = shared_resources.parsing_runner.trySchedule([this, task, shutdown_ = shutdown]
        {
            std::shared_lock shutdown_lock(*shutdown_, std::try_to_lock);
            if (shutdown_lock.owns_lock())
                runJob(*task);
        });
    }
}

void MCAPPartsReader::runJob(Task & task)
{
    bool is_finished = true;
    std::exception_ptr exception;
    try
    {
        is_finished = makeBlocks(task);
    }
    catch (...)
    {
        exception = std::current_exception();
    }

    std::lock_guard lock(mutex);
    task.has_job = false;
    task.is_finished = is_finished;
    task.exception = exception;
    condvar.notify_one();
}

bool MCAPPartsReader::makeBlocks(Task & task)
{
    MCAPBlock block;
    while (!isStopped() && makeBlock(task, block))
    {
        std::lock_guard lock(mutex);
        num_bytes_in_blocks += block.chunk.allocatedBytes();
        task.blocks.push_back(std::move(block));
        condvar.notify_one();
        if (areBlocksFull())
            return false;
    }
    return true;
}

bool MCAPPartsReader::takeBlock(Task & task, MCAPBlock & block)
{
    {
        std::unique_lock lock(mutex);
        condvar.wait(lock, [&] { return !task.blocks.empty() || !task.has_job; });
        if (!task.blocks.empty())
        {
            block = std::move(task.blocks.front());
            task.blocks.pop_front();
            num_bytes_in_blocks -= block.chunk.allocatedBytes();
            return true;
        }

        if (task.exception)
            std::rethrow_exception(task.exception);
        if (task.is_finished)
            return false;
    }

    /// The format has no other threads, or the blocks of the next parts take all the memory.
    return makeBlock(task, block);
}

bool MCAPPartsReader::makeBlock(Task & task, MCAPBlock & block)
{
    if (!task.reader)
    {
        task.reader = takeReader();
        task.reader->open(task.part);
    }
    if (task.reader->read(block))
        return true;

    returnReader(std::move(task.reader), task.part);
    return false;
}

bool MCAPPartsReader::read(MCAPBlock & block)
{
    addTasks();
    if (tasks.empty())
        return false;

    Task & task = *tasks.front();
    const bool has_block = takeBlock(task, block);
    if (!has_block)
        block = {};
    block.num_bytes = std::exchange(task.num_bytes, 0);

    if (!has_block)
    {
        num_bytes_in_tasks -= task.part.uncompressed_size;
        tasks.pop_front();
    }
    return true;
}

}
