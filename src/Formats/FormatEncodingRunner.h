#pragma once

#include <IO/BufferWithOwnMemory.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/threadPoolCallbackRunner.h>
#include <base/defines.h>

#include <functional>
#include <memory>
#include <mutex>

namespace DB
{

struct Settings;

/// Runs the encoding tasks of all the output formats of one query.
/// The number of threads then does not grow with the number of files.
class FormatEncodingRunner
{
public:
    explicit FormatEncodingRunner(const Settings & settings);

    /// With one thread the thread that writes does all the work.
    size_t maxThreads() const { return max_threads; }

    /// Run `task` in another thread. Returns false if there is no thread for it.
    /// `task` can start after the format that scheduled it is destroyed, so it must check that first.
    bool trySchedule(std::function<void()> task);

    /// All the threads are busy, and as many tasks wait for them.
    bool hasBacklog() const { return runner.getActiveTasks() >= 2 * max_threads; }

    /// The formats take the buffers for the encoded data in turns,
    /// so the memory does not grow with the number of files, and a buffer is not allocated for every chunk.
    Memory<> takeBuffer();
    void returnBuffer(Memory<> buffer);

private:
    const size_t max_threads;
    ThreadPoolCallbackRunnerFast runner;

    std::mutex buffers_mutex;
    VectorWithMemoryTracking<Memory<>> free_buffers TSA_GUARDED_BY(buffers_mutex);
};

using FormatEncodingRunnerPtr = std::shared_ptr<FormatEncodingRunner>;

}
