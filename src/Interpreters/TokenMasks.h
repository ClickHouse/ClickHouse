#pragma once

#include <Common/ByteSetLookup.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>
#include <base/types.h>

#include <memory>
#include <string_view>
#include <vector>

namespace re2
{
class RE2;
}

namespace DB
{

/// The masks of the `regexpMasked` tokenizer: regular expressions for values such as an IP address, a UUID or a
/// timestamp, whose matches become single tokens. `matchAt` returns the length of the longest match of any mask
/// anchored at a position that ends where a token of the base tokenizer ends: the match does not end with a separator,
/// and a separator or the end of the input follows it.
///
/// There are two groups of masks:
///   - built-in masks, selected by name (`getBuiltinMaskNames`). A name may stand for several patterns.
///     They are ASCII-only (compiled in Latin-1 mode), so they fold the case of ASCII letters only.
///   - custom masks, an array of RE2 patterns, matched case-insensitively in UTF-8 mode.
///
/// A scan first rules out most positions with `mayMatchAt`: necessary conditions on classes of bytes (such as digits or
/// path-segment characters), computed for a chunk of the input at once. At the other positions, `matchAt` matches a
/// pattern after more cheap necessary conditions: one precheck written for all built-in patterns at once, and for a
/// custom pattern that begins with a run of a character class, a minimum length of the run and the byte after it, derived
/// from the parse tree. A failed match of such a pattern also rules out the starts within its run, which keeps a scan
/// linear (see `Pattern::LeadingRun`). The match itself is found by a JIT-compiled matcher if the pattern is in its subset
/// (see `getRegexpJITTokenMatcher`), otherwise by RE2.
///
/// The object is immutable and can be shared between threads, but RE2 guards the DFA cache of an `RE2` object with a
/// lock, which makes the threads that share it wait for each other. So each thread passes its own `Regexps`.
class TokenMasks
{
public:
    /// `separators_` are the separators of the base tokenizer, which must be ASCII.
    TokenMasks(const std::vector<String> & builtin_names_, const std::vector<String> & custom_patterns_, const ByteSetLookup & separators_);
    ~TokenMasks();

    /// The names of all built-in masks, in canonical order.
    static const std::vector<String> & getBuiltinMaskNames();

    /// The selected built-in masks, deduplicated, in canonical order.
    [[nodiscard]] const std::vector<String> & getBuiltinNames() const { return builtin_names; }
    /// The custom patterns, sorted and deduplicated.
    [[nodiscard]] const std::vector<String> & getCustomPatterns() const { return custom_patterns; }

    [[nodiscard]] bool empty() const { return builtin_names.empty() && custom_patterns.empty(); }

    static constexpr size_t MAX_BUILTIN_PATTERNS = 16;
    static constexpr size_t MAX_CUSTOM_MASKS = 64;
    static constexpr size_t MAX_CUSTOM_MASK_SIZE = 1024;
    static constexpr size_t MAX_PATTERNS = MAX_BUILTIN_PATTERNS + MAX_CUSTOM_MASKS;

    struct Pattern;
    struct CompiledRegexp;

    /// The RE2 objects of one thread, compiled on first use.
    class Regexps
    {
    public:
        explicit Regexps(const TokenMasks & masks);
        ~Regexps();

    private:
        friend class TokenMasks;
        /// Indexed as `TokenMasks::patterns`.
        VectorWithMemoryTracking<CompiledRegexp> compiled;
    };

    /// `mayMatchAt` is computed for a chunk of this many bytes at once.
    static constexpr size_t CHUNK_SIZE = 64;
    static constexpr size_t NUM_BYTE_CLASSES = 6;
    /// The length from which `mayMatchAt` does not compute a chunk for the start of a base token.
    static constexpr size_t LONG_BASE_TOKEN = 16;

    /// The state of a left-to-right scan of one input.
    struct ScanState
    {
        ScanState(Regexps & regexps_, const char * data_, size_t length_) : regexps(regexps_), data(data_), length(length_) {}

        Regexps & regexps;
        const char * const data;
        const size_t length;

        /// For each pattern, the position before which it is known not to match: a failed match can show that every
        /// later start up to some position fails the same way, as for the starts within the segments of a would-be path.
        /// Skipping them keeps a scan linear.
        const char * no_match_until[MAX_PATTERNS] = {};

        /// The chunk `[chunk_begin, chunk_end)` of the input for which `may_match` is computed.
        size_t chunk_begin = 0;
        size_t chunk_end = 0;
        /// Bit `i` is clear if no mask can match at `chunk_begin + i`.
        UInt64 may_match = 0;
        /// For the chunk and the one after it, bit `i` of `classes[k][c]` is set if byte `chunk_begin + k * CHUNK_SIZE + i`
        /// is in class `c` (see `TokenMasks.cpp`). The bits past the end of the input are clear.
        UInt64 classes[2][NUM_BYTE_CLASSES] = {};
    };

    /// False if no mask can match at `offset`, the start of a base token that ends at `base_token_end`. Cheap: it is
    /// computed for a chunk of the input at once from classes of its bytes, so most base-token starts that do not begin
    /// a match cost a bit test. A long base token means that the next starts are far, and a chunk would serve few of
    /// them, so its start is not filtered. The calls of one scan pass the same `state` and increasing offsets.
    ALWAYS_INLINE bool mayMatchAt(size_t offset, size_t base_token_end, ScanState & state) const
    {
        if (offset >= state.chunk_end) [[unlikely]]
        {
            if (base_token_end - offset >= LONG_BASE_TOKEN)
                return true;
            prepareChunk(offset, state);
        }
        return (state.may_match >> (offset - state.chunk_begin)) & 1;
    }

    /// Returns the length of the longest match of any mask at `offset` that ends at a base-token end, or 0 if there is
    /// none. The calls of one scan pass the same `state` and increasing offsets.
    size_t matchAt(size_t offset, ScanState & state) const;

    /// The definition of a built-in pattern, for tests. Some patterns are accepted only after a further check of the match.
    struct BuiltinPatternSpec
    {
        std::string_view mask;
        std::string_view pattern;
    };

    static std::vector<BuiltinPatternSpec> getBuiltinPatternSpecs();

    /// The bytes a match of `pattern` can start with: a superset computed from the parse tree.
    /// Throws `BAD_ARGUMENTS` if `pattern` contains an anchor or a word-boundary assertion.
    /// Exposed for tests.
    static ByteSetLookup getFirstBytes(const re2::RE2 & pattern);

private:
    /// Computes the byte classes and `may_match` of the chunk that contains `offset`.
    void prepareChunk(size_t offset, ScanState & state) const;

    std::vector<String> builtin_names;
    std::vector<String> custom_patterns;

    ByteSetLookup separators;

    /// The built-in patterns, in the order of their definitions (empty if the mask is not selected), then the custom ones.
    VectorWithMemoryTracking<Pattern> patterns;

    static constexpr size_t CANDIDATE_WORDS = (MAX_PATTERNS + 63) / 64;
    /// For each byte, bit `i` is set if `patterns[i]` can match at a position holding it.
    UInt64 candidates[256][CANDIDATE_WORDS] = {};
    /// The bytes that a custom pattern can begin with.
    ByteSetLookup custom_first_bytes;
    /// Bit `i` is set if the built-in pattern `patterns[i]` is selected.
    UInt64 selected_builtin_patterns = 0;
};

}
