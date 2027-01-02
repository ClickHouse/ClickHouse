#pragma once

#include <Common/DequeWithMemoryTracking.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Processors/Formats/Impl/MCAPBlockBuilder.h>
#include <Processors/Formats/Impl/MCAPFile.h>
#include <Processors/Formats/Impl/MCAPReadPlan.h>

#include <condition_variable>
#include <functional>
#include <mutex>

namespace DB
{

struct FormatParserSharedResources;

/// Reads the parts in parallel and returns the blocks in the order of the file.
class MCAPPartsReader
{
public:
    MCAPPartsReader(
        MCAPFile file_,
        VectorWithMemoryTracking<MCAPPart> parts_,
        const MCAPChannels & channels_,
        const MCAPFilter & filter_,
        const MCAPBlockBuilder & builder_,
        const FormatSettings & format_settings_,
        FormatParserSharedResources & shared_resources_,
        std::function<bool()> is_cancelled_);

    ~MCAPPartsReader();

    /// Returns false after the last block. A block can be empty. `num_bytes` grows by the file bytes that it took.
    bool read(Chunk & block, size_t & num_bytes);

private:
    class PartReader;
    using PartReaderPtr = std::unique_ptr<PartReader>;

    struct Task;
    using TaskPtr = std::shared_ptr<Task>;

    const MCAPFile file;
    const MCAPChannels & channels;
    const MCAPFilter & filter;
    const MCAPBlockBuilder & builder;
    const FormatSettings & format_settings;
    FormatParserSharedResources & shared_resources;
    const std::function<bool()> is_cancelled;

    VectorWithMemoryTracking<MCAPPart> parts;
    size_t next_part = 0;
    UInt64 position = 0;

    DequeWithMemoryTracking<TaskPtr> tasks;
    UInt64 num_bytes_in_tasks = 0;

    std::mutex mutex;
    std::condition_variable condvar;
    /// Under `mutex`.
    UInt64 num_bytes_in_blocks = 0;
    VectorWithMemoryTracking<PartReaderPtr> free_readers;

    const std::shared_ptr<ShutdownHelper> shutdown = std::make_shared<ShutdownHelper>();

    [[nodiscard]] bool isStopped() const { return shutdown->shutdown_requested() || is_cancelled(); }

    [[nodiscard]] bool areBlocksFull() const;

    void addTasks();
    /// Also continues the tasks that stopped because of the memory.
    void startJobs();

    /// Run in another thread. `makeBlocks` returns false if the task needs one more job.
    void runJob(Task & task);
    bool makeBlocks(Task & task);

    /// Return false at the end of the part.
    bool takeBlock(Task & task, Chunk & block);
    bool makeBlock(Task & task, Chunk & block);

    PartReaderPtr takeReader();
    void returnReader(PartReaderPtr reader, const MCAPPart & part);
};

}
