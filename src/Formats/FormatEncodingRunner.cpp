#include <Formats/FormatEncodingRunner.h>

#include <Common/CurrentThread.h>
#include <Common/setThreadName.h>
#include <Core/Settings.h>
#include <IO/SharedThreadPools.h>

namespace DB
{

namespace Setting
{
    extern const SettingsMaxThreads max_threads;
}

FormatEncodingRunner::FormatEncodingRunner(const Settings & settings)
    : max_threads(std::max<size_t>(settings[Setting::max_threads], 1))
{
    if (max_threads == 1)
        return;

    getFormatEncodingThreadPool().initializeWithDefaultSettingsIfNotInitialized();
    runner.initThreadPool(getFormatEncodingThreadPool().get(), max_threads, ThreadName::FORMAT_ENCODER, CurrentThread::getGroup());
}

bool FormatEncodingRunner::trySchedule(std::function<void()> task)
{
    return max_threads > 1 && runner.trySchedule(std::move(task));
}

Memory<> FormatEncodingRunner::takeBuffer()
{
    std::lock_guard lock(buffers_mutex);
    if (free_buffers.empty())
        return {};

    Memory<> buffer = std::move(free_buffers.back());
    free_buffers.pop_back();
    return buffer;
}

void FormatEncodingRunner::returnBuffer(Memory<> buffer)
{
    std::lock_guard lock(buffers_mutex);
    if (free_buffers.size() < max_threads)
        free_buffers.push_back(std::move(buffer));
}

}
