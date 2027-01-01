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

/// Reads the parts of a file in the threads of the format and gives their blocks in the order of the file.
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

    /// Waits for the jobs that run.
    ~MCAPPartsReader();

    /// Returns false after the last block. A block can have no rows. Adds the bytes of the file that were read for it to `num_bytes`.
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

    /// In the order of the parts.
    DequeWithMemoryTracking<TaskPtr> tasks;
    UInt64 num_bytes_in_tasks = 0;

    std::mutex mutex;
    std::condition_variable condvar;
    /// Of all the tasks, under `mutex`.
    UInt64 num_bytes_in_blocks = 0;
    VectorWithMemoryTracking<PartReaderPtr> free_readers;

    const std::shared_ptr<ShutdownHelper> shutdown = std::make_shared<ShutdownHelper>();

    [[nodiscard]] bool isStopped() const { return shutdown->shutdown_requested() || is_cancelled(); }

    /// Whether the blocks that wait take all the memory for them.
    [[nodiscard]] bool areBlocksFull() const;

    void addTasks();
    /// A task gets a new job if the last one stopped because of the memory.
    void startJobs();

    /// Both run in another thread. `makeBlocks` returns false if the task needs one more job.
    void runJob(Task & task);
    bool makeBlocks(Task & task);

    /// Return false if the part has no more blocks.
    bool takeBlock(Task & task, Chunk & block);
    bool makeBlock(Task & task, Chunk & block);

    PartReaderPtr takeReader();
    void returnReader(PartReaderPtr reader, const MCAPPart & part);
};

}
