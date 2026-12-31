#pragma once

#include <cstddef>
#include <cstdint>


/// A fuzzer continues after a LOGICAL_ERROR: an input that no user can send, e.g. a forged packet, often ends in one.
/// Each different error is printed once, with its input, for `tests/fuzz/runner.py`.
/// Everything else (`chassert`, a sanitizer report, a timeout) still stops the fuzzer.
namespace DB::LogicalErrorReporter
{

/// Call it before other threads throw exceptions.
void install();

/// The input that is printed with the errors from now on. An error of a background thread can come from an earlier
/// input, as with the input that libFuzzer saves for a crash.
void setInput(const uint8_t * data, size_t size);

}
