#include <Fuzzers/LogicalErrorReporter.h>

#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/IO.h>
#include <base/clickhouseGetEnv.h>
#include <base/types.h>

#include <algorithm>
#include <atomic>
#include <map>
#include <mutex>
#include <set>

#include <unistd.h>

#include <fmt/format.h>


#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wreserved-identifier"
/// Weak, because a build without a sanitizer does not have it.
extern "C" [[gnu::weak]] int __sanitizer_get_module_and_offset_for_pc(void * pc, char * module_path, size_t module_path_len, void ** pc_offset);
#pragma clang diagnostic pop

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

extern std::atomic_bool continue_after_logical_error;

namespace LogicalErrorReporter
{

namespace
{

/// The exception constructors and a shared check take up to 10 frames, the caller comes next.
constexpr size_t max_compared_frames = 12;
/// A recursive function can throw the same error from any number of different stacks.
constexpr size_t max_reports_per_format_string = 10;

std::mutex mutex;
String input; /// A copy: a background thread can throw after the fuzzer has freed the input.
std::map<String, std::set<Exception::Trace>, std::less<>> reported; // STYLE_CHECK_ALLOW_STD_CONTAINERS

/// Not symbolized: the first symbolization of a process loads the debug info, which can take longer than the timeout
/// of an input and needs gigabytes of memory in each of the fuzzers that run in parallel.
void report(std::string_view format_string, int code, bool remote, const Exception::Trace & trace)
{
    if (code != ErrorCodes::LOGICAL_ERROR || remote)
        return;

    std::lock_guard lock(mutex);
    auto & traces = reported.try_emplace(String(format_string)).first->second;
    if (traces.size() > max_reports_per_format_string
        || !traces.emplace(trace.begin(), trace.begin() + std::min(trace.size(), max_compared_frames)).second)
        return;

    /// The first line break ends a line that something else has started.
    String text = fmt::format("\nLOGICAL_ERROR, the fuzzer continues: {:?}", format_string);
    if (traces.size() > max_reports_per_format_string)
    {
        text += fmt::format(" from more than {} different stacks, the others are not printed\n", max_reports_per_format_string);
    }
    else
    {
        text += fmt::format("\nBase64: {}\n", base64Encode(input));
        for (size_t i = 0; i < trace.size(); ++i)
        {
            /// The address of the call, not the one it returns to.
            const uintptr_t address = reinterpret_cast<uintptr_t>(trace[i]) - 1;
            char module[4096] = "";
            void * offset = nullptr;
            if (__sanitizer_get_module_and_offset_for_pc)
                __sanitizer_get_module_and_offset_for_pc(reinterpret_cast<void *>(address), module, sizeof(module), &offset);
            text += fmt::format("    #{} {:#x} ({}+{:#x})\n", i, address, module, reinterpret_cast<uintptr_t>(offset));
        }
    }
    text += '\n';
    writeRetry(STDERR_FILENO, text.data(), text.size());
}

}

void install()
{
    if (!clickhouseGetEnv("FUZZER_CONTINUE_AFTER_LOGICAL_ERROR"))
    {
        /// Also in a build without a sanitizer: most of the fuzzers ignore the exceptions.
        abort_on_logical_error = true;
        return;
    }
    Exception::callback = report;
    continue_after_logical_error = true;
}

void setInput(const uint8_t * data, size_t size)
{
    std::lock_guard lock(mutex);
    input.assign(reinterpret_cast<const char *>(data), size);
}

}

}
