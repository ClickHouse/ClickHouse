#include "config.h"

#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/isValidUTF8.h>
#include <Common/re2.h>
#include <base/unit.h>

#if USE_EMBEDDED_COMPILER
#    include <Common/RegexpJIT/RegexpProgram.h>
#    include <Interpreters/JIT/CompileRegexp.h>
#    include <Interpreters/JIT/CompiledExpressionCache.h>
#endif

#include <sys/mman.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <optional>
#include <string>
#include <string_view>

/** Differential fuzzer of the regular expression JIT (`Interpreters/JIT/CompileRegexp.h`) against RE2.
  *
  * The JIT promises the results of RE2 (in UTF-8 mode, with `.` matching a newline, as `match`, `extract`,
  * `extractAll` and `replaceRegexp*` build it) for every pattern that `RegexpJIT::tryCompileToProgram` accepts.
  * For valid UTF-8 patterns and haystacks, the fuzzer checks that both engines agree on whether there is a match,
  * on the spans of all capture groups, and on the sequence of matches that `extractAll` iterates over.
  *
  * The compiled code is not instrumented by ASan, so every haystack is copied right before and right after a page
  * that is not accessible: a read out of the bounds of the string is a segmentation fault.
  *
  * Input: a flags byte (bit 0: case-insensitive), the pattern, `\0`, then haystacks separated by `\0`.
  */

extern "C" int LLVMFuzzerInitialize(int *, char ***);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

#if USE_EMBEDDED_COMPILER

using namespace DB;

namespace
{

/// Longer haystacks are skipped. The `max_len` of the fuzzer is smaller.
constexpr size_t MAX_HAYSTACK_SIZE = 64 * 1024;

/// An accessible area between two pages that are not accessible.
struct GuardedBuffer
{
    char * area = nullptr;
    size_t area_size = 0;

    void init()
    {
        const size_t page_size = static_cast<size_t>(::sysconf(_SC_PAGESIZE));
        area_size = (MAX_HAYSTACK_SIZE + page_size - 1) / page_size * page_size;
        void * mapping = ::mmap(nullptr, area_size + 2 * page_size, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (mapping == MAP_FAILED)
            abort();
        area = static_cast<char *>(mapping) + page_size;
        if (0 != ::mprotect(area, area_size, PROT_READ | PROT_WRITE))
            abort();
    }

    /// The string ends right before the inaccessible page after the area.
    const uint8_t * placeAtEnd(std::string_view s) const
    {
        char * begin = area + area_size - s.size();
        memcpy(begin, s.data(), s.size());
        return reinterpret_cast<const uint8_t *>(begin);
    }

    /// The string starts right after the inaccessible page before the area.
    const uint8_t * placeAtBegin(std::string_view s) const
    {
        memcpy(area, s.data(), s.size());
        return reinterpret_cast<const uint8_t *>(area);
    }
};

GuardedBuffer guarded_buffer;

bool isValidUTF8(std::string_view s)
{
    return UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(s.data()), s.size()) != 0;
}

/// A difference between the engines. Prints the inputs first, so that the report of the crash shows them.
[[noreturn]] void divergence(const char * what, std::string_view pattern, std::string_view haystack)
{
    fprintf(stderr, "Divergence between the regexp JIT and RE2: %s\n", what); // NOLINT(modernize-use-std-print)
    fprintf(stderr, "Pattern (%zu bytes): ", pattern.size()); // NOLINT(modernize-use-std-print)
    for (unsigned char c : pattern)
        fprintf(stderr, "\\x%02x", c); // NOLINT(modernize-use-std-print)
    fprintf(stderr, "\nHaystack (%zu bytes): ", haystack.size()); // NOLINT(modernize-use-std-print)
    for (unsigned char c : haystack)
        fprintf(stderr, "\\x%02x", c); // NOLINT(modernize-use-std-print)
    fprintf(stderr, "\n"); // NOLINT(modernize-use-std-print)
    abort();
}

struct Engines
{
    std::string_view pattern;
    const re2::RE2 * reference = nullptr; /// Null if the results are not compared.
    const RegexpJITMatcher * matcher = nullptr;
};

/// Compares one search from `search_from`. Returns whether there was a match and where it ends.
bool compareSearch(
    const Engines & engines,
    RegexpJITSearcher & searcher,
    const uint8_t * begin,
    const uint8_t * end,
    const uint8_t * search_from,
    VectorWithMemoryTracking<const uint8_t *> & starts,
    VectorWithMemoryTracking<const uint8_t *> & ends,
    VectorWithMemoryTracking<std::string_view> & groups,
    const uint8_t *& match_end)
{
    const bool jit_matched = searcher.search(begin, end, search_from, starts.data(), ends.data());
    if (!engines.reference)
    {
        match_end = jit_matched ? ends[0] : nullptr;
        return jit_matched;
    }

    const std::string_view haystack(reinterpret_cast<const char *>(begin), static_cast<size_t>(end - begin));
    const bool re2_matched = engines.reference->Match(
        haystack, static_cast<size_t>(search_from - begin), haystack.size(), re2::RE2::UNANCHORED, groups.data(), static_cast<int>(groups.size()));

    if (jit_matched != re2_matched)
        divergence(jit_matched ? "the JIT matches, RE2 does not" : "RE2 matches, the JIT does not", engines.pattern, haystack);

    if (!jit_matched)
        return false;

    for (size_t group = 0; group < groups.size(); ++group)
    {
        const bool jit_participated = starts[group] != nullptr;
        const bool re2_participated = groups[group].data() != nullptr;
        if (jit_participated != re2_participated)
            divergence("a capture group participates in the match of one engine only", engines.pattern, haystack);
        if (!jit_participated)
            continue;
        if (ends[group] == nullptr || starts[group] < begin || ends[group] < starts[group] || ends[group] > end)
            divergence("the JIT reports a capture group outside of the haystack", engines.pattern, haystack);
        const auto * re2_start = reinterpret_cast<const uint8_t *>(groups[group].data());
        if (starts[group] != re2_start || static_cast<size_t>(ends[group] - starts[group]) != groups[group].size())
            divergence("the spans of a capture group differ", engines.pattern, haystack);
    }

    match_end = ends[0];
    return true;
}

/// One haystack: a whole-string search, as in `match` and `extract`, then the iteration of `extractAll`.
void checkHaystack(const Engines & engines, const uint8_t * begin, size_t size)
{
    const uint8_t * end = begin + size;
    const size_t num_captures = static_cast<size_t>(engines.matcher->num_captures);
    VectorWithMemoryTracking<const uint8_t *> starts(num_captures);
    VectorWithMemoryTracking<const uint8_t *> ends(num_captures);
    VectorWithMemoryTracking<std::string_view> groups(num_captures);

    /// The buffer of a `ColumnString` holds the strings; here, the buffer is the haystack itself.
    RegexpJITSearcher searcher(*engines.matcher, reinterpret_cast<const UInt8 *>(begin), size);

    const uint8_t * pos = begin;
    /// A non-empty match advances `pos`, so there are at most `size + 1` iterations.
    for (size_t iteration = 0; iteration <= size; ++iteration)
    {
        const uint8_t * match_end = nullptr;
        if (!compareSearch(engines, searcher, begin, end, pos, starts, ends, groups, match_end))
            break;
        /// `extractAll` stops at an empty match.
        if (match_end == nullptr || match_end <= pos || starts[0] == ends[0])
            break;
        pos = match_end;
    }
}

}

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    MainThreadStatus::getInstance();
    /// Without a cache `getRegexpJITMatcher` always returns an empty matcher.
    CompiledExpressionCacheFactory::instance().init(128 * 1024 * 1024, 10000);
    guarded_buffer.init();
    return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    CurrentThread::get().memory_tracker.resetCounters();
    CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    if (size < 2)
        return 0;

    const bool case_insensitive = data[0] & 1;
    const std::string_view input(reinterpret_cast<const char *>(data + 1), size - 1);
    const size_t pattern_end = input.find('\0');
    if (pattern_end == std::string_view::npos)
        return 0;
    const std::string pattern(input.substr(0, pattern_end));

    RegexpJIT::ParseFlags flags;
    flags.case_insensitive = case_insensitive;
    flags.dot_all = true;
    if (!RegexpJIT::tryCompileToProgram(pattern, flags))
        return 0; /// Outside of the subset: RE2 is used, nothing to compare.

    /// A pattern of the subset must compile when there is a cache. `min_count_to_compile = 0` compiles on the first call.
    const RegexpJITMatcher matcher = getRegexpJITMatcher(pattern, case_insensitive, /* dot_all */ true, /* min_count_to_compile */ 0);
    if (!matcher)
        divergence("a pattern accepted by `tryCompileToProgram` did not compile", pattern, {});

    /// As `OptimizedRegularExpression` builds it for `match` and `extract` (`RE_DOT_NL`).
    std::optional<re2::RE2> reference;
    const bool compare = isValidUTF8(pattern);
    if (compare)
    {
        re2::RE2::Options options;
        options.set_log_errors(false);
        options.set_case_sensitive(!case_insensitive);
        options.set_dot_nl(true);
        reference.emplace(pattern, options);
        if (!reference->ok())
            divergence("a pattern accepted by `tryCompileToProgram` is rejected by RE2", pattern, {});
        if (reference->NumberOfCapturingGroups() + 1 != matcher.num_captures)
            divergence("the number of capture groups differs", pattern, {});
    }

    size_t pos = pattern_end + 1;
    while (pos <= input.size())
    {
        const size_t next = std::min(input.find('\0', pos), input.size());
        const std::string_view haystack = input.substr(pos, next - pos);
        pos = next + 1;

        if (haystack.size() > MAX_HAYSTACK_SIZE)
            continue;

        /// The results are the same as those of RE2 on valid UTF-8 only. On invalid UTF-8, only check that the matcher
        /// stays in the bounds of the string.
        const Engines engines{
            .pattern = pattern,
            .reference = compare && isValidUTF8(haystack) ? &*reference : nullptr,
            .matcher = &matcher,
        };
        checkHaystack(engines, guarded_buffer.placeAtEnd(haystack), haystack.size());
        checkHaystack(engines, guarded_buffer.placeAtBegin(haystack), haystack.size());
    }

    return 0;
}

#else

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    return 0;
}

/// Built without the embedded compiler: there is no JIT to test.
extern "C" int LLVMFuzzerTestOneInput(const uint8_t *, size_t)
{
    return 0;
}

#endif
