#pragma once

#include <Common/RegexpJIT/RegexpProgram.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/isValidUTF8.h>
#include <Interpreters/JIT/callJITFunction.h>
#include <base/defines.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>


namespace DB
{

/** JIT compilation of a subset of simple regular expressions into a native, SIMD-friendly matcher.
  *
  * The pattern is first parsed into a `RegexpJIT::RegexpProgram` (see `Common/RegexpJIT/RegexpProgram.h`);
  * if it falls into the supported subset it is compiled with LLVM (`CHJIT`) into a per-string matcher.
  * Callers that get a null matcher (unsupported pattern, JIT disabled, no compiled-expression cache,
  * or below the compile count threshold) must fall back to the general RE2 engine. The compiled matcher
  * produces results that are bit-for-bit identical to RE2 for the supported subset.
  *
  * The header intentionally exposes no LLVM types, so it can be included from `src/Functions`.
  */

/// Signature of a compiled matcher. The string is `[begin, end)`; the (leftmost, unanchored) match
/// is searched at or after `search_from` (in `[begin, end]`), while `^`/`$`/group 0 stay relative to
/// `begin`/`end`. Passing `search_from == begin` matches the whole string; advancing `search_from`
/// past a previous match drives iteration for `extractAll`/`replaceRegexp`.
/// Returns `RegexpJITMatcher::MATCHED` on a match, with `RegexpJITMatcher::READ_NON_ASCII` or-ed in.
/// On a match, fills `capture_starts[g]` / `capture_ends[g]` for
/// every group `g` in `[0, num_captures)` (group 0 is the whole match); a group that did not
/// participate is reported as `nullptr`. The caller must provide arrays of at least `num_captures`
/// elements. The matcher never reads the capture arrays.
using JITRegexpMatcherFunc = uint8_t (*)(
    const uint8_t * begin, const uint8_t * end, const uint8_t * search_from,
    const uint8_t ** capture_starts, const uint8_t ** capture_ends);

struct RegexpJITMatcher
{
    static constexpr uint8_t MATCHED = 1;
    /// A run of a set with bytes >= 0x80 (`.`, `[^a]`) loaded such a byte, also past its end, or `.*` skipped bytes.
    static constexpr uint8_t READ_NON_ASCII = 2;

    /// Matches bytes: RE2's result, unless `READ_NON_ASCII` on invalid UTF-8. Call it with `callJITFunction`.
    JITRegexpMatcherFunc func = nullptr;
    /// Matches code points as RE2 does, see `RegexpJIT::Op::set`. Only for a pattern with such a set.
    JITRegexpMatcherFunc code_points_func = nullptr;
    int num_captures = 1;
    /// Keeps the compiled module (and its `CHJIT` instance) alive while the caller holds this handle.
    std::shared_ptr<void> keep_alive;

    explicit operator bool() const { return func != nullptr; }
};

/// Searches with a `RegexpJITMatcher`; runs `code_points_func` only on flagged strings that are not UTF-8.
class RegexpJITSearcher
{
public:
    /// `[data, data + size)` holds the strings, as in a `ColumnString`; a string outside it is checked alone.
    RegexpJITSearcher(const RegexpJITMatcher & matcher, const UInt8 * data, size_t size)
        : func(matcher.func)
        , code_points_func(matcher.code_points_func)
        , buffer_begin(reinterpret_cast<const uint8_t *>(data))
        , buffer_end(buffer_begin + size)
    {
    }

    /// See `JITRegexpMatcherFunc`. Inlined, as a call per match is a cost of its own in `extractAll`.
    ALWAYS_INLINE bool search(
        const uint8_t * begin, const uint8_t * end, const uint8_t * search_from,
        const uint8_t ** capture_starts, const uint8_t ** capture_ends)
    {
        /// A later search of an invalid string, which the byte matcher could read to its end each time (none in `match`).
        if (end == string_end && search_from != begin && begin == string_begin && !string_valid) [[unlikely]]
            return searchCodePoints(begin, end, search_from, capture_starts, capture_ends);
        const uint8_t result = callJITFunction(func, begin, end, search_from, capture_starts, capture_ends);
        if ((result & RegexpJITMatcher::READ_NON_ASCII) && !isValid(begin, end)) [[unlikely]]
            return searchCodePoints(begin, end, search_from, capture_starts, capture_ends);
        return result & RegexpJITMatcher::MATCHED;
    }

private:
    /// Fits in the cache, which the search reads the strings from right after the check.
    static constexpr size_t MAX_CHUNK_SIZE = 64 * 1024;
    /// Checking a string on its own costs about as much as checking this many more bytes of a chunk.
    static constexpr size_t STRING_CHECK_COST = 512;

    static bool isContinuation(uint8_t byte) { return (byte & 0xC0) == 0x80; }

    /// Remembers the string as invalid, so that its next searches skip the byte matcher.
    NO_INLINE bool searchCodePoints(
        const uint8_t * begin, const uint8_t * end, const uint8_t * search_from,
        const uint8_t ** capture_starts, const uint8_t ** capture_ends)
    {
        string_begin = begin;
        string_end = end;
        string_valid = false;
        return callJITFunction(code_points_func, begin, end, search_from, capture_starts, capture_ends) & RegexpJITMatcher::MATCHED;
    }

    ALWAYS_INLINE bool isValid(const uint8_t * begin, const uint8_t * end)
    {
        if (begin < chunk_begin || end > chunk_end) [[unlikely]]
            checkChunk(begin, end);
        checked_cost += STRING_CHECK_COST + (end - begin);
        if (!chunk_valid) [[unlikely]]
            return isStringValid(begin, end);
        /// In a valid chunk, a string is cut only by a continuation byte at its start or right after it.
        return (begin == end || !isContinuation(*begin)) && (end == chunk_end || !isContinuation(*end));
    }

    /// `extractAll` and `replaceRegexpAll` search a string once per match: check it only once.
    NO_INLINE bool isStringValid(const uint8_t * begin, const uint8_t * end)
    {
        if (begin != string_begin || end != string_end)
        {
            string_begin = begin;
            string_end = end;
            string_valid = UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(begin), end - begin);
        }
        return string_valid;
    }

    /// Doubles the chunk if checking its strings alone would cost more, else halves it; a far string is alone.
    NO_INLINE void checkChunk(const uint8_t * begin, const uint8_t * end)
    {
        const size_t last_size = chunk_end - chunk_begin;
        /// A string that crosses the end of the chunk is close to it.
        const bool close = chunk_end && chunk_begin <= begin && static_cast<size_t>(begin - chunk_begin) <= 2 * last_size;
        size_t size = 0;
        if (close)
            size = checked_cost >= last_size ? std::min(MAX_CHUNK_SIZE, 2 * last_size) : last_size / 2;
        checked_cost = 0;
        chunk_begin = begin;
        chunk_end = end;
        if (buffer_begin <= begin && end <= buffer_end && static_cast<size_t>(end - begin) < size)
        {
            chunk_end = static_cast<size_t>(buffer_end - begin) > size ? begin + size : buffer_end;
            /// A chunk that cuts a code point would not be valid.
            for (int i = 0; i < 3 && chunk_end > end && chunk_end < buffer_end && isContinuation(*chunk_end); ++i)
                --chunk_end;
        }
        chunk_valid = UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(chunk_begin), chunk_end - chunk_begin);
    }

    JITRegexpMatcherFunc func;
    JITRegexpMatcherFunc code_points_func;
    const uint8_t * buffer_begin;
    const uint8_t * buffer_end;
    /// The bytes of the buffer checked last, and whether they are valid UTF-8.
    const uint8_t * chunk_begin = nullptr;
    const uint8_t * chunk_end = nullptr;
    bool chunk_valid = false;
    /// What checking the flagged strings of the chunk on their own would have cost, in bytes.
    size_t checked_cost = 0;
    /// The string checked last in an invalid chunk or found invalid, and whether it is valid UTF-8 (at first, the empty string).
    const uint8_t * string_begin = nullptr;
    const uint8_t * string_end = nullptr;
    bool string_valid = true;
};

/// Get a JIT matcher for `pattern` with the given flags, compiling and caching it on demand.
/// Returns an empty handle (`func == nullptr`) if the pattern is not in the supported subset, if the
/// embedded compiler is disabled, if the process has no compiled-expression cache to retain the
/// compiled matcher, or if the pattern has been seen fewer than `min_count_to_compile` times (so that
/// rarely-used patterns are not compiled).
RegexpJITMatcher getRegexpJITMatcher(
    const std::string & pattern, bool case_insensitive, bool dot_all, size_t min_count_to_compile);

/// Signature of a compiled token matcher, see `getRegexpJITTokenMatcher`. The string is `[begin, end)`.
using JITRegexpTokenMatcherFunc = size_t (*)(const uint8_t * begin, const uint8_t * end);

struct RegexpJITTokenMatcher
{
    /// Call it through `callJITFunction`.
    JITRegexpTokenMatcherFunc func = nullptr;
    /// Keeps the compiled module (and its `CHJIT` instance) alive while the caller holds this handle.
    std::shared_ptr<void> keep_alive;

    explicit operator bool() const { return func != nullptr; }
};

/// Get a JIT matcher that returns the length of the longest match of `pattern` at the start of the string that ends at
/// a token end, or 0 if there is none: the match is not empty, its last byte is not in `separators`, and a byte of
/// `separators` or the end of the string follows it. The matches are those of RE2 with `longest_match`, in Latin-1 mode
/// if `latin1`, otherwise in UTF-8 mode, and the result equals RE2 on any input (see `tryCompileToTokenProgram`).
/// Returns an empty handle if the pattern is not in the supported subset or the embedded compiler is disabled. The
/// matcher is cached in the compiled-expression cache, or in a small cache of the process if there is none.
RegexpJITTokenMatcher getRegexpJITTokenMatcher(
    const std::string & pattern, bool case_insensitive, bool latin1, const RegexpJIT::CharSet & separators);

/// Matches `num_blocks` blocks of 64 bytes at `data`, row ends in `last_bytes`, and writes match ends to `out`.
/// `carries` pass between blocks and calls, starting as `RegexpBitstreamMatcher::initial_carries`.
using JITRegexpBitstreamFunc = void (*)(
    const uint8_t * data, size_t num_blocks, const uint64_t * last_bytes, uint64_t * out, uint64_t * carries);

struct RegexpBitstreamMatcher
{
    /// Call it through `callJITFunction`.
    JITRegexpBitstreamFunc func = nullptr;
    /// Owned by `keep_alive`.
    const VectorWithMemoryTracking<uint64_t> * initial_carries = nullptr;
    /// The result for an empty row.
    bool matches_empty = false;
    /// Every match starts at `^`, see `BitstreamProgram::anchored_start`.
    bool anchored_start = false;
    /// The ops run on a block of ASCII bytes, which the time per byte grows with.
    size_t block_ops = 0;
    /// A substring of every match from `OptimizedRegularExpression::analyze`, or empty. Owned by `keep_alive`.
    std::string_view required_substring;
    std::shared_ptr<void> keep_alive;

    explicit operator bool() const { return func != nullptr; }
};

/// Like `getRegexpJITMatcher`, for a bit stream matcher: one pass per column, alternation, groups, no captures.
RegexpBitstreamMatcher getRegexpBitstreamMatcher(
    const std::string & pattern, bool case_insensitive, bool dot_all, size_t min_count_to_compile);

/// Sets `res[i] = negate ^ (row i matches)` for the rows of a string column given by `chars` and `offsets`.
void matchRegexpBitstream(
    const RegexpBitstreamMatcher & matcher, const UInt8 * chars, const UInt64 * offsets, size_t num_rows, UInt8 * res, bool negate);

/// Sets `ends[i]` to the length of the shortest prefix of row i that matches, or 0 if none does.
void findFirstRegexpBitstreamMatchEnds(
    const RegexpBitstreamMatcher & matcher, const UInt8 * chars, const UInt64 * offsets, size_t num_rows, UInt64 * ends);

/// Drop the static `CHJIT` instance used for compiled regular expressions (see `resetExpressionJITInstance`).
void resetRegexpJITInstance();

}
