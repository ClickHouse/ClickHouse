#pragma once

#include <Common/threadPoolCallbackRunner.h>

#include <functional>
#include <memory>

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

private:
    const size_t max_threads;
    ThreadPoolCallbackRunnerFast runner;
};

using FormatEncodingRunnerPtr = std::shared_ptr<FormatEncodingRunner>;

}
