#pragma once

#include <cstddef>
#include <cstdint>


/// A LOGICAL_ERROR is a finding in every fuzzer, also on a malformed input. By default it stops the fuzzer.
/// With `FUZZER_CONTINUE_AFTER_LOGICAL_ERROR` in the environment, each different one is printed once, with its input,
/// and the fuzzer continues, so that one error does not hide the others: `tests/fuzz/runner.py` sets the variable
/// and collects the errors, and the job fails.
/// Everything else (`chassert`, a sanitizer report, a timeout) always stops the fuzzer.
namespace DB::LogicalErrorReporter
{

/// Call it before other threads throw exceptions.
void install();

/// The input that is printed with the errors from now on. An error of a background thread can come from an earlier
/// input, as with the input that libFuzzer saves for a crash.
void setInput(const uint8_t * data, size_t size);

}
