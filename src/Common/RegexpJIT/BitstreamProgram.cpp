#include <Common/RegexpJIT/BitstreamProgram.h>

#include <Common/MapWithMemoryTracking.h>
#include <Common/re2.h>
#include <base/defines.h>

#include <algorithm>
#include <array>
#include <compare>
#include <memory>
#include <tuple>


namespace DB::RegexpJIT
{

namespace
{

/// Bounds the size of the code that LLVM compiles.
constexpr size_t MAX_OPS = 2048;
/// Bounds the loops, which LLVM optimizes in time quadratic in their number, nested or in a row.
constexpr size_t MAX_LOOPS = 32;
/// Bounds the alternation of UTF-8 sequences that matches one non-ASCII class.
constexpr size_t MAX_UTF8_SEQUENCES = 64;
constexpr size_t MAX_DEPTH = 1000;
/// The most bytes matched at once: the bytes of a run are read up to 63 bytes before its last byte.
constexpr size_t MAX_RUN_WIDTH = 64;
constexpr size_t MAX_STEP_ALTERNATIVES = 4;
/// Bounds the pieces of the alternatives of an alternation, which repeat the common starts that RE2 groups.
constexpr size_t MAX_PIECES = 4 * MAX_OPS;

#if defined(__aarch64__)
/// NEON has no `movemask`, so moving a class at a shift from shift 0 can cost less than comparing the bytes again: see `estimateNeonCost`.
constexpr bool CHOOSE_MOVED_CLASSES = true;
#else
/// x86 compares the bytes at a shift right from memory.
constexpr bool CHOOSE_MOVED_CLASSES = false;
#endif

constexpr uint32_t MAX_CODE_POINT = 0x10FFFF;

/// The UTF-8 encodings of a range of code points, as a sequence of byte ranges.
struct Utf8Sequence
{
    size_t length = 0;
    std::array<std::pair<uint8_t, uint8_t>, 4> ranges{};
};

size_t encodeUtf8(uint32_t c, uint8_t * out)
{
    if (c < 0x80)
    {
        out[0] = static_cast<uint8_t>(c);
        return 1;
    }
    if (c < 0x800)
    {
        out[0] = static_cast<uint8_t>(0xC0 | (c >> 6));
        out[1] = static_cast<uint8_t>(0x80 | (c & 0x3F));
        return 2;
    }
    if (c < 0x10000)
    {
        out[0] = static_cast<uint8_t>(0xE0 | (c >> 12));
        out[1] = static_cast<uint8_t>(0x80 | ((c >> 6) & 0x3F));
        out[2] = static_cast<uint8_t>(0x80 | (c & 0x3F));
        return 3;
    }
    out[0] = static_cast<uint8_t>(0xF0 | (c >> 18));
    out[1] = static_cast<uint8_t>(0x80 | ((c >> 12) & 0x3F));
    out[2] = static_cast<uint8_t>(0x80 | ((c >> 6) & 0x3F));
    out[3] = static_cast<uint8_t>(0x80 | (c & 0x3F));
    return 4;
}

/// Splits `[lo, hi]` into products of byte ranges as `Compiler::AddRuneRangeUTF8` does, surrogates included.
void appendUtf8Sequences(uint32_t lo, uint32_t hi, VectorWithMemoryTracking<Utf8Sequence> & out)
{
    if (lo > hi)
        return;

    static constexpr std::array<uint32_t, 3> max_of_length = {0x7F, 0x7FF, 0xFFFF};
    for (uint32_t max : max_of_length)
    {
        if (lo <= max && hi > max)
        {
            appendUtf8Sequences(lo, max, out);
            appendUtf8Sequences(max + 1, hi, out);
            return;
        }
    }

    for (uint32_t i = 1; i < 4; ++i)
    {
        const uint32_t m = (1u << (6 * i)) - 1;
        if ((lo & ~m) != (hi & ~m))
        {
            if ((lo & m) != 0)
            {
                appendUtf8Sequences(lo, lo | m, out);
                appendUtf8Sequences((lo | m) + 1, hi, out);
                return;
            }
            if ((hi & m) != m)
            {
                appendUtf8Sequences(lo, (hi & ~m) - 1, out);
                appendUtf8Sequences(hi & ~m, hi, out);
                return;
            }
        }
    }

    std::array<uint8_t, 4> lo_bytes{};
    std::array<uint8_t, 4> hi_bytes{};
    Utf8Sequence sequence;
    sequence.length = encodeUtf8(lo, lo_bytes.data());
    encodeUtf8(hi, hi_bytes.data());
    for (size_t i = 0; i < sequence.length; ++i)
        sequence.ranges[i] = {lo_bytes[i], hi_bytes[i]};
    out.push_back(sequence);
}

/// The code points that one step of the pattern matches.
struct CodePointSet
{
    CharSet ascii;
    /// All of 80-10FFFF, which RE2 matches with loose sequences, see `Utf8Structure`.
    bool all_non_ascii = false;
    /// The other non-ASCII code points.
    VectorWithMemoryTracking<Utf8Sequence> sequences;
};

/// Sequences of `width` bytes from byte classes, as of a literal code point; see `Compiler::consumeRun`.
struct FixedWidthStep
{
    size_t width = 0;
    VectorWithMemoryTracking<VectorWithMemoryTracking<CharSet>> alternatives;
};

bool isAsciiLetter(uint32_t c)
{
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
}

CodePointSet literalSet(uint32_t rune, bool fold_case)
{
    CodePointSet set;
    if (rune < 0x80)
    {
        set.ascii.add(static_cast<uint8_t>(rune));
        /// RE2 makes a literal with `FoldCase` only of an ASCII letter whose fold orbit is its two cases.
        if (fold_case && isAsciiLetter(rune))
            set.ascii.foldAsciiCase();
        return set;
    }
    std::array<uint8_t, 4> bytes{};
    Utf8Sequence sequence;
    sequence.length = encodeUtf8(rune, bytes.data());
    for (size_t i = 0; i < sequence.length; ++i)
        sequence.ranges[i] = {bytes[i], bytes[i]};
    set.sequences.push_back(sequence);
    return set;
}

std::optional<CodePointSet> classSet(re2::CharClass * cc)
{
    CodePointSet set;
    uint64_t non_ascii_count = 0;
    VectorWithMemoryTracking<std::pair<uint32_t, uint32_t>> non_ascii;
    for (const auto & range : *cc)
    {
        const auto lo = static_cast<uint32_t>(range.lo);
        const auto hi = static_cast<uint32_t>(range.hi);
        if (lo < 0x80)
            set.ascii.addRange(static_cast<uint8_t>(lo), static_cast<uint8_t>(std::min<uint32_t>(hi, 0x7F)));
        if (hi >= 0x80)
        {
            const uint32_t from = std::max<uint32_t>(lo, 0x80);
            non_ascii.emplace_back(from, hi);
            non_ascii_count += hi - from + 1;
        }
    }

    if (non_ascii_count == MAX_CODE_POINT - 0x80 + 1)
    {
        set.all_non_ascii = true;
        return set;
    }

    for (const auto & [lo, hi] : non_ascii)
    {
        appendUtf8Sequences(lo, hi, set.sequences);
        if (set.sequences.size() > MAX_UTF8_SEQUENCES)
            return std::nullopt;
    }
    return set;
}

std::optional<FixedWidthStep> fixedWidthStep(const CodePointSet & set)
{
    if (set.all_non_ascii)
        return std::nullopt;
    FixedWidthStep step;
    if (set.sequences.empty())
    {
        if (set.ascii.count() == 0)
            return std::nullopt;
        step.width = 1;
        step.alternatives.push_back({set.ascii});
        return step;
    }
    if (set.ascii.count() != 0)
        return std::nullopt;

    /// Sequences that differ only in the last byte share an alternative, e.g. `(?i)п` is `D0 [9F BF]`.
    step.width = set.sequences.front().length;
    MapWithMemoryTracking<std::array<std::pair<uint8_t, uint8_t>, 3>, CharSet> last_bytes;
    for (const auto & sequence : set.sequences)
    {
        if (sequence.length != step.width)
            return std::nullopt;
        std::array<std::pair<uint8_t, uint8_t>, 3> prefix{};
        for (size_t i = 0; i + 1 < sequence.length; ++i)
            prefix[i] = sequence.ranges[i];
        last_bytes[prefix].addRange(sequence.ranges[sequence.length - 1].first, sequence.ranges[sequence.length - 1].second);
    }
    if (last_bytes.size() > MAX_STEP_ALTERNATIVES)
        return std::nullopt;
    for (const auto & [prefix, last] : last_bytes)
    {
        VectorWithMemoryTracking<CharSet> alternative(step.width);
        for (size_t i = 0; i + 1 < step.width; ++i)
            alternative[i].addRange(prefix[i].first, prefix[i].second);
        alternative[step.width - 1] = last;
        step.alternatives.push_back(std::move(alternative));
    }
    return step;
}

bool matchesEmpty(re2::Regexp * re)
{
    switch (re->op())
    {
        case re2::kRegexpNoMatch:
            return false;
        case re2::kRegexpLiteral:
        case re2::kRegexpCharClass:
        case re2::kRegexpAnyChar:
        case re2::kRegexpAnyByte:
        case re2::kRegexpWordBoundary:
            return false;
        case re2::kRegexpLiteralString:
            return re->nrunes() == 0;
        case re2::kRegexpConcat:
            for (int i = 0; i < re->nsub(); ++i)
                if (!matchesEmpty(re->sub()[i]))
                    return false;
            return true;
        case re2::kRegexpAlternate:
            for (int i = 0; i < re->nsub(); ++i)
                if (matchesEmpty(re->sub()[i]))
                    return true;
            return false;
        case re2::kRegexpPlus:
        case re2::kRegexpCapture:
            return matchesEmpty(re->sub()[0]);
        case re2::kRegexpRepeat:
            return re->min() == 0 || matchesEmpty(re->sub()[0]);
        default:
            /// Empty match, `*`, `?`, and zero-width assertions, which all hold in an empty string.
            return true;
    }
}

/// Appends ops to a `BitstreamProgram`, folding constants and sharing equal ops.
class Builder
{
public:
    Builder(BitstreamProgram & program_, bool move_shifted_classes_)
        : program(program_)
        , move_shifted_classes(move_shifted_classes_)
    {
        cse_scopes.emplace_back();
        zero = cls(CharSet{});
        CharSet all;
        all.invert();
        ones = cls(all);
        StreamOp op;
        op.kind = StreamOpKind::LastByte;
        last = append(op, /* in_prologue */ true);
    }

    StreamId zero = 0;
    StreamId ones = 0;
    StreamId last = 0;

    [[nodiscard]] bool overflow() const { return program.ops.size() > MAX_OPS || program.loops.size() > MAX_LOOPS; }

    StreamId cls(const CharSet & set, uint8_t shift = 0)
    {
        if (shift && (set.count() == 0 || set.count() == 256))
            return cls(set);
        if (shift && move_shifted_classes)
            return advance(cls(set), /* carry_init */ false, shift);
        auto [it, inserted] = class_ids.try_emplace({set.bitmap, shift}, 0);
        if (inserted)
        {
            StreamOp op;
            op.kind = StreamOpKind::Class;
            op.set = set;
            op.shift = shift;
            it->second = append(op, /* in_prologue */ true);
        }
        return it->second;
    }

    StreamId band(StreamId a, StreamId b)
    {
        if (a == zero || b == zero)
            return zero;
        if (a == ones || a == b)
            return b;
        if (b == ones)
            return a;
        return binary(StreamOpKind::And, std::min(a, b), std::max(a, b));
    }

    StreamId bor(StreamId a, StreamId b)
    {
        if (a == ones || b == ones)
            return ones;
        if (a == zero || a == b)
            return b;
        if (b == zero)
            return a;
        return binary(StreamOpKind::Or, std::min(a, b), std::max(a, b));
    }

    StreamId bandNot(StreamId a, StreamId b)
    {
        if (a == zero || b == ones || a == b)
            return zero;
        if (b == zero)
            return a;
        return binary(StreamOpKind::AndNot, a, b);
    }

    StreamId advance(StreamId a, bool carry_init = false, uint8_t amount = 1)
    {
        if ((a == zero && !carry_init) || amount == 0)
            return a;
        return binary(StreamOpKind::Advance, a, 0, carry_init, amount);
    }

    StreamId inRow(StreamId a, uint8_t amount)
    {
        if (a == zero || amount == 0)
            return a;
        if (!program.previous_last_byte_slot)
        {
            program.previous_last_byte_slot = static_cast<uint32_t>(program.initial_carries.size());
            program.initial_carries.push_back(1ULL << 63);
        }
        return binary(StreamOpKind::InRow, a, 0, false, amount);
    }

    StreamId matchStar(StreamId m, StreamId c)
    {
        if (m == zero || c == zero)
            return m;
        return binary(StreamOpKind::MatchStar, m, c);
    }

    VectorWithMemoryTracking<StreamId> beginLoop(const VectorWithMemoryTracking<StreamId> & inits)
    {
        const auto loop_index = static_cast<uint32_t>(program.loops.size());
        program.loops.emplace_back();
        StreamOp loop_op;
        loop_op.kind = StreamOpKind::Loop;
        loop_op.loop = loop_index;
        append(loop_op, /* in_prologue */ false);

        VectorWithMemoryTracking<StreamId> vars;
        for (size_t i = 0; i < inits.size(); ++i)
        {
            StreamOp var;
            var.kind = StreamOpKind::LoopVar;
            var.loop = loop_index;
            program.ops.push_back(var);
            vars.push_back(static_cast<StreamId>(program.ops.size() - 1));
        }
        program.loops[loop_index].inits = inits;
        program.loops[loop_index].vars = vars;

        open_loops.push_back(loop_index);
        cse_scopes.emplace_back();
        return vars;
    }

    void endLoop(const VectorWithMemoryTracking<StreamId> & nexts)
    {
        program.loops[open_loops.back()].nexts = nexts;
        open_loops.pop_back();
        cse_scopes.pop_back();
    }

    /// The ops that `build` appends go to `BitstreamProgram::non_ascii`, so they are available everywhere.
    template <typename Build>
    void nonAscii(Build && build)
    {
        in_non_ascii = true;
        build();
        in_non_ascii = false;
    }

private:
    using Key = std::tuple<StreamOpKind, StreamId, StreamId, bool, uint8_t>;

    BitstreamProgram & program;
    const bool move_shifted_classes;
    MapWithMemoryTracking<std::pair<std::array<uint64_t, 4>, uint8_t>, StreamId> class_ids;
    VectorWithMemoryTracking<MapWithMemoryTracking<Key, StreamId>> cse_scopes;
    MapWithMemoryTracking<Key, StreamId> non_ascii_cse;
    VectorWithMemoryTracking<uint32_t> open_loops;
    bool in_non_ascii = false;

    /// Zero in a block of ASCII bytes if the carries of `BitstreamProgram::non_ascii` are zero.
    [[nodiscard]] [[maybe_unused]] bool zeroOnAscii(StreamId id) const
    {
        const StreamOp & op = program.ops[id];
        /// A shifted class has bytes of the block before.
        if (op.kind == StreamOpKind::Class)
            return op.shift == 0 && op.set.bitmap[0] == 0 && op.set.bitmap[1] == 0;
        return std::find(program.non_ascii.begin(), program.non_ascii.end(), id) != program.non_ascii.end();
    }

    [[nodiscard]] [[maybe_unused]] bool availableToNonAscii(StreamId id) const
    {
        const auto kind = program.ops[id].kind;
        return kind == StreamOpKind::Class || kind == StreamOpKind::LastByte || zeroOnAscii(id);
    }

    StreamId append(const StreamOp & op, bool in_prologue)
    {
        program.ops.push_back(op);
        const auto id = static_cast<StreamId>(program.ops.size() - 1);
        if (in_prologue)
            program.prologue.push_back(id);
        else if (in_non_ascii)
            program.non_ascii.push_back(id);
        else if (open_loops.empty())
            program.top.push_back(id);
        else
            program.loops[open_loops.back()].body.push_back(id);
        return id;
    }

    StreamId binary(StreamOpKind kind, StreamId a, StreamId b, bool carry_init = false, uint8_t amount = 1)
    {
        const Key key{kind, a, b, carry_init, amount};
        if (auto it = non_ascii_cse.find(key); it != non_ascii_cse.end())
            return it->second;
        if (in_non_ascii)
        {
            chassert(availableToNonAscii(a) && (kind == StreamOpKind::Advance || kind == StreamOpKind::InRow || availableToNonAscii(b)));
            chassert(kind == StreamOpKind::Or ? zeroOnAscii(a) && zeroOnAscii(b)
                     : kind == StreamOpKind::And ? zeroOnAscii(a) || zeroOnAscii(b) : zeroOnAscii(a));
        }
        else
        {
            for (auto scope = cse_scopes.rbegin(); scope != cse_scopes.rend(); ++scope)
                if (auto it = scope->find(key); it != scope->end())
                    return it->second;
        }

        StreamOp op;
        op.kind = kind;
        op.a = a;
        op.b = b;
        op.carry_init = carry_init;
        op.amount = amount;
        if (kind == StreamOpKind::Advance || kind == StreamOpKind::MatchStar)
        {
            op.carry_slot = static_cast<uint32_t>(program.initial_carries.size());
            program.initial_carries.push_back(carry_init);
        }
        const auto id = append(op, /* in_prologue */ false);
        (in_non_ascii ? non_ascii_cse : cse_scopes.back()).emplace(key, id);
        return id;
    }
};

/// The markers inside rows and after the last bytes of rows, see `BitstreamProgram.h`.
struct Markers
{
    StreamId in = 0;
    StreamId end = 0;
    /// Whether `in` may have markers anywhere, as match starts; others never are where a continuation is due.
    bool starts_anywhere = false;
};

class Compiler
{
public:
    explicit Compiler(Builder & b_)
        : b(b_)
    {
    }

    bool failed = false;

    Markers compile(re2::Regexp * re, Markers m, size_t depth)
    {
        if (failed || b.overflow() || depth > MAX_DEPTH)
        {
            failed = true;
            return m;
        }

        switch (re->op())
        {
            case re2::kRegexpNoMatch:
                return {b.zero, b.zero};
            case re2::kRegexpEmptyMatch:
                return m;
            case re2::kRegexpLiteral:
            case re2::kRegexpLiteralString:
            case re2::kRegexpAnyChar:
            case re2::kRegexpCharClass:
            case re2::kRegexpConcat:
            {
                Run run;
                m = consumeSequence(re, m, run, depth);
                return consumeRun(m, run);
            }
            case re2::kRegexpAlternate:
            {
                bool expand = true;
                auto count = countAlternatives(re, 0, expand, depth + 1);
                if (count.pieces > MAX_PIECES)
                {
                    expand = false;
                    count = countAlternatives(re, 0, expand, depth + 1);
                }
                /// `appendAlternatives` recurses as `countAlternatives`, which checks the depth.
                if (failed)
                    return m;
                VectorWithMemoryTracking<Piece> pieces;
                pieces.reserve(count.pieces);
                VectorWithMemoryTracking<Alternative> alternatives;
                alternatives.reserve(count.alternatives);
                appendAlternatives(re, 0, 0, expand, pieces, alternatives, depth + 1);
                return alternate(pieces.data(), alternatives, m, depth + 1);
            }
            case re2::kRegexpCapture:
                return compile(re->sub()[0], m, depth + 1);
            case re2::kRegexpQuest:
                return unite(m, compile(re->sub()[0], m, depth + 1));
            case re2::kRegexpStar:
                return star(re->sub()[0], m, depth + 1);
            case re2::kRegexpPlus:
                return star(re->sub()[0], compile(re->sub()[0], m, depth + 1), depth + 1);
            case re2::kRegexpBeginText:
                return {b.band(m.in, rowStart()), b.zero};
            case re2::kRegexpEndText:
                return {b.zero, m.end};
            default:
                /// `\b`, `\B`, multi-line `^` and `$`, `\C`, and repetitions that `Simplify` did not expand.
                failed = true;
                return m;
        }
    }

private:
    Builder & b;
    std::optional<StreamId> row_start;

    struct Run
    {
        VectorWithMemoryTracking<FixedWidthStep> steps;
        size_t width = 0;
    };

    /// A step of an alternative: a code point of a literal, or a subexpression.
    struct Piece
    {
        re2::Regexp * re = nullptr;
        /// The code point, if `re` is a literal or a literal string, else -1.
        int rune = -1;
    };

    /// The pieces `[first, second)` of the pieces of an alternation.
    using Alternative = std::pair<size_t, size_t>;

    static bool foldCase(re2::Regexp * re) { return (re->parse_flags() & re2::Regexp::FoldCase) != 0; }

    /// Equal for pieces that match the same: code points, classes, `.`, `^` and `$`; another subexpression only to itself.
    static std::strong_ordering comparePieces(const Piece & x, const Piece & y)
    {
        auto kind = [](const Piece & piece)
        {
            if (piece.rune >= 0)
                return 0;
            switch (piece.re->op())
            {
                case re2::kRegexpCharClass:
                    return 1;
                case re2::kRegexpAnyChar:
                    return 2;
                case re2::kRegexpBeginText:
                    return 3;
                case re2::kRegexpEndText:
                    return 4;
                default:
                    return 5;
            }
        };
        if (auto order = kind(x) <=> kind(y); order != 0)
            return order;
        switch (kind(x))
        {
            case 0:
                return std::tuple(x.rune, foldCase(x.re)) <=> std::tuple(y.rune, foldCase(y.re));
            case 1:
                return std::lexicographical_compare_three_way(
                    x.re->cc()->begin(), x.re->cc()->end(), y.re->cc()->begin(), y.re->cc()->end(),
                    [](const re2::RuneRange & u, const re2::RuneRange & v) { return std::tie(u.lo, u.hi) <=> std::tie(v.lo, v.hi); });
            case 5:
                return std::compare_three_way()(x.re, y.re);
            default:
                return std::strong_ordering::equal;
        }
    }

    /// Appends the pieces of `re` in order, through concatenations and groups, and returns their number; only counts them without `pieces`.
    size_t appendPieces(re2::Regexp * re, VectorWithMemoryTracking<Piece> * pieces, size_t depth)
    {
        if (depth > MAX_DEPTH)
        {
            failed = true;
            return 0;
        }
        switch (re->op())
        {
            case re2::kRegexpConcat:
            {
                size_t count = 0;
                for (int i = 0; i < re->nsub(); ++i)
                    count += appendPieces(re->sub()[i], pieces, depth + 1);
                return count;
            }
            case re2::kRegexpCapture:
                return appendPieces(re->sub()[0], pieces, depth + 1);
            case re2::kRegexpEmptyMatch:
                return 0;
            case re2::kRegexpLiteralString:
                if (pieces)
                    for (int i = 0; i < re->nrunes(); ++i)
                        pieces->push_back({re, re->runes()[i]});
                return re->nrunes();
            default:
                if (pieces)
                    pieces->push_back({re, re->op() == re2::kRegexpLiteral ? re->rune() : -1});
                return 1;
        }
    }

    /// The alternation at the end of `re`, through concatenations and groups, or nullptr.
    static re2::Regexp * trailingAlternation(re2::Regexp * re)
    {
        while (true)
        {
            if (re->op() == re2::kRegexpConcat && re->nsub() > 0)
                re = re->sub()[re->nsub() - 1];
            else if (re->op() == re2::kRegexpCapture)
                re = re->sub()[0];
            else
                return re->op() == re2::kRegexpAlternate ? re : nullptr;
        }
    }

    struct AlternativesCount
    {
        size_t pieces = 0;
        size_t alternatives = 0;
    };

    /// At least the pieces and the alternatives that `appendAlternatives` appends.
    AlternativesCount countAlternatives(re2::Regexp * re, size_t prefix_size, bool expand, size_t depth)
    {
        AlternativesCount count;
        if (depth > MAX_DEPTH)
        {
            failed = true;
            return count;
        }
        for (int i = 0; i < re->nsub(); ++i)
        {
            const size_t size = prefix_size + appendPieces(re->sub()[i], nullptr, depth + 1);
            /// Past the depth limit `appendPieces` counts nothing, not even the trailing alternation that `size - 1` takes off.
            if (failed)
                return count;
            count.pieces += size;
            re2::Regexp * alternation = expand ? trailingAlternation(re->sub()[i]) : nullptr;
            if (!alternation)
            {
                ++count.alternatives;
                continue;
            }
            const auto branches = countAlternatives(alternation, size - 1, expand, depth + 1);
            count.pieces += branches.pieces;
            count.alternatives += branches.alternatives;
        }
        return count;
    }

    /// Appends an alternative per branch of `re`, after the `prefix_size` pieces from `prefix` on.
    /// With `expand`, also one per branch of an alternation at the end of a branch: RE2 groups alternatives with a common start, which hides their common end.
    void appendAlternatives(
        re2::Regexp * re, size_t prefix, size_t prefix_size, bool expand,
        VectorWithMemoryTracking<Piece> & pieces, VectorWithMemoryTracking<Alternative> & alternatives, size_t depth)
    {
        for (int i = 0; i < re->nsub(); ++i)
        {
            const size_t begin = pieces.size();
            for (size_t j = 0; j < prefix_size; ++j)
                pieces.push_back(pieces[prefix + j]);
            appendPieces(re->sub()[i], &pieces, depth + 1);
            re2::Regexp * alternation = expand ? trailingAlternation(re->sub()[i]) : nullptr;
            if (!alternation)
            {
                alternatives.emplace_back(begin, pieces.size());
                continue;
            }
            pieces.pop_back();
            appendAlternatives(alternation, begin, pieces.size() - begin, expand, pieces, alternatives, depth + 1);
        }
    }

    /// Matches the pieces in `[begin, end)` one after another, as `consumeSequence` matches a concatenation.
    Markers sequence(const Piece * begin, const Piece * end, Markers m, size_t depth)
    {
        Run run;
        run.steps.reserve(static_cast<size_t>(end - begin));
        for (const Piece * piece = begin; piece != end; ++piece)
        {
            if (piece->rune >= 0)
                m = appendStep(m, run, literalSet(static_cast<uint32_t>(piece->rune), foldCase(piece->re)));
            else
                m = consumeSequence(piece->re, m, run, depth + 1);
        }
        return consumeRun(m, run);
    }

    /// Alternatives that end with the same pieces match them once, after the rest: `a.ru|bc.ru` as `(?:a|bc).ru`; see `alternateStarts` for the others.
    Markers alternate(const Piece * pieces, const VectorWithMemoryTracking<Alternative> & alternatives, Markers m, size_t depth)
    {
        if (failed || b.overflow() || depth > MAX_DEPTH)
        {
            failed = true;
            return m;
        }

        Markers result{b.zero, b.zero};
        /// The alternatives that are not empty, by their last piece and then in order.
        VectorWithMemoryTracking<size_t> order;
        order.reserve(alternatives.size());
        for (size_t i = 0; i < alternatives.size(); ++i)
        {
            if (alternatives[i].first == alternatives[i].second)
                result = unite(result, m);
            else
                order.push_back(i);
        }
        auto last = [&](size_t i) -> const Piece & { return pieces[alternatives[i].second - 1]; };
        std::sort(order.begin(), order.end(), [&](size_t i, size_t j)
        {
            const auto by_last = comparePieces(last(i), last(j));
            return by_last != 0 ? by_last < 0 : i < j;
        });

        /// The runs of `order` with the same last piece, in the order of their first alternative.
        VectorWithMemoryTracking<std::pair<size_t, size_t>> groups;
        groups.reserve(order.size());
        for (size_t begin = 0, end = 0; begin < order.size(); begin = end)
        {
            end = begin + 1;
            while (end < order.size() && comparePieces(last(order[begin]), last(order[end])) == 0)
                ++end;
            groups.emplace_back(begin, end);
        }
        std::sort(groups.begin(), groups.end(), [&](const auto & x, const auto & y) { return order[x.first] < order[y.first]; });

        VectorWithMemoryTracking<size_t> singles;
        for (const auto & [begin, end] : groups)
        {
            const Alternative & first = alternatives[order[begin]];
            /// The number of pieces at the end of every alternative of the group.
            size_t common = 0;
            auto shared = [&](size_t from_end)
            {
                if (end - begin < 2 || first.second - first.first <= from_end)
                    return false;
                const Piece & piece = pieces[first.second - 1 - from_end];
                for (size_t k = begin + 1; k < end; ++k)
                {
                    const Alternative & alternative = alternatives[order[k]];
                    if (alternative.second - alternative.first <= from_end
                        || comparePieces(pieces[alternative.second - 1 - from_end], piece) != 0)
                        return false;
                }
                return true;
            };
            while (shared(common))
                ++common;

            if (common == 0)
            {
                singles.push_back(order[begin]);
                continue;
            }
            VectorWithMemoryTracking<Alternative> prefixes;
            prefixes.reserve(end - begin);
            for (size_t k = begin; k < end; ++k)
                prefixes.emplace_back(alternatives[order[k]].first, alternatives[order[k]].second - common);
            const Markers before = alternate(pieces, prefixes, m, depth + 1);
            result = unite(result, sequence(pieces + first.second - common, pieces + first.second, before, depth));
        }
        if (!singles.empty())
            result = unite(result, alternateStarts(pieces, alternatives, std::move(singles), 0, m, depth + 1));
        return result;
    }

    /// The ops of a piece in bytes of a run: `.` matches a code point of any length, with about 10 times as many.
    static size_t weight(const Piece & piece) { return piece.rune < 0 && piece.re->op() == re2::kRegexpAnyChar ? 10 : 1; }

    /// Matches the alternatives of `group`, which begin with the same `known` pieces: a longer common start once, where that saves ops.
    Markers alternateStarts(
        const Piece * pieces, const VectorWithMemoryTracking<Alternative> & alternatives, VectorWithMemoryTracking<size_t> group,
        size_t known, Markers m, size_t depth)
    {
        if (failed || b.overflow() || depth > MAX_DEPTH)
        {
            failed = true;
            return m;
        }

        Markers result{b.zero, b.zero};
        auto size = [&](size_t i) { return alternatives[i].second - alternatives[i].first; };
        auto piece = [&](size_t i, size_t k) -> const Piece & { return pieces[alternatives[i].first + k]; };
        auto alone = [&](size_t i) { result = unite(result, sequence(pieces + alternatives[i].first, pieces + alternatives[i].second, m, depth)); };

        /// The alternatives that go on after the known start, by their next piece and then in order.
        VectorWithMemoryTracking<size_t> order;
        order.reserve(group.size());
        for (size_t i : group)
        {
            if (size(i) == known)
                alone(i);
            else
                order.push_back(i);
        }
        std::sort(order.begin(), order.end(), [&](size_t i, size_t j)
        {
            const auto by_next = comparePieces(piece(i, known), piece(j, known));
            return by_next != 0 ? by_next < 0 : i < j;
        });

        /// The runs of `order` with the same next piece, in the order of their first alternative.
        VectorWithMemoryTracking<std::pair<size_t, size_t>> runs;
        runs.reserve(order.size());
        for (size_t begin = 0, end = 0; begin < order.size(); begin = end)
        {
            end = begin + 1;
            while (end < order.size() && comparePieces(piece(order[begin], known), piece(order[end], known)) == 0)
                ++end;
            runs.emplace_back(begin, end);
        }
        std::sort(runs.begin(), runs.end(), [&](const auto & x, const auto & y) { return order[x.first] < order[y.first]; });

        for (const auto & [begin, end] : runs)
        {
            if (end - begin == 1)
            {
                alone(order[begin]);
                continue;
            }
            /// The number of pieces at the start of every alternative of the run.
            size_t common = known + 1;
            auto shared = [&](size_t k)
            {
                for (size_t q = begin; q < end; ++q)
                    if (size(order[q]) <= k || comparePieces(piece(order[q], k), piece(order[begin], k)) != 0)
                        return false;
                return true;
            };
            while (shared(common))
                ++common;

            /// Once, the start costs a run: about `2 w + 3` ops for `w` bytes. It saves `2 w - 2` per alternative that goes on, `2 w + 3` per one that ends there, 2 more each where markers are not at every position.
            size_t w = 0;
            for (size_t k = 0; k < common; ++k)
                w += weight(piece(order[begin], k));
            const size_t moved = m.in == b.ones ? 0 : 2;
            size_t saved = 0;
            for (size_t q = begin; q < end; ++q)
                saved += size(order[q]) == common ? 2 * w + 3 + moved : 2 * w - 2 + moved;
            if (saved <= 2 * w + 3 + moved)
            {
                VectorWithMemoryTracking<size_t> run(order.begin() + begin, order.begin() + end);
                result = unite(result, alternateStarts(pieces, alternatives, std::move(run), common, m, depth + 1));
                continue;
            }

            const Alternative & first = alternatives[order[begin]];
            const Markers start = sequence(pieces + first.first, pieces + first.first + common, m, depth);
            VectorWithMemoryTracking<Alternative> rests;
            rests.reserve(end - begin);
            for (size_t q = begin; q < end; ++q)
                rests.emplace_back(alternatives[order[q]].first + common, alternatives[order[q]].second);
            result = unite(result, alternate(pieces, rests, start, depth + 1));
        }
        return result;
    }

    /// Matches `re` after the steps of `run`, which it extends with its steps of fixed width.
    Markers consumeSequence(re2::Regexp * re, Markers m, Run & run, size_t depth)
    {
        if (failed || depth > MAX_DEPTH)
        {
            failed = true;
            return m;
        }
        switch (re->op())
        {
            case re2::kRegexpLiteral:
                return appendStep(m, run, literalSet(static_cast<uint32_t>(re->rune()), (re->parse_flags() & re2::Regexp::FoldCase) != 0));
            case re2::kRegexpLiteralString:
            {
                const bool fold_case = (re->parse_flags() & re2::Regexp::FoldCase) != 0;
                for (int i = 0; i < re->nrunes(); ++i)
                    m = appendStep(m, run, literalSet(static_cast<uint32_t>(re->runes()[i]), fold_case));
                return m;
            }
            case re2::kRegexpAnyChar:
            case re2::kRegexpCharClass:
            {
                auto set = singleCodePointSet(re);
                if (!set)
                {
                    failed = true;
                    return m;
                }
                return appendStep(m, run, *set);
            }
            case re2::kRegexpConcat:
                for (int i = 0; i < re->nsub(); ++i)
                    m = consumeSequence(re->sub()[i], m, run, depth + 1);
                return m;
            case re2::kRegexpCapture:
                return consumeSequence(re->sub()[0], m, run, depth + 1);
            default:
                return compile(re, consumeRun(m, run), depth + 1);
        }
    }

    /// Appends the step of `set` to `run`, or matches the run and then `set` if it has no fixed width.
    Markers appendStep(Markers m, Run & run, const CodePointSet & set)
    {
        auto step = fixedWidthStep(set);
        if (step && run.width + step->width > MAX_RUN_WIDTH)
            m = consumeRun(m, run);
        if (!step)
            return consumeCodePoint(consumeRun(m, run), set);
        run.width += step->width;
        run.steps.push_back(std::move(*step));
        return m;
    }

    /// Each byte of the run is tested at its last byte, by a class of the byte that many positions before.
    Markers consumeRun(Markers m, Run & run)
    {
        if (run.steps.empty())
            return m;
        const auto last_shift = static_cast<uint8_t>(run.width - 1);
        StreamId bytes = b.ones;
        size_t offset = 0;
        for (const auto & step : run.steps)
        {
            StreamId any = b.zero;
            for (const auto & alternative : step.alternatives)
            {
                StreamId all = b.ones;
                for (size_t i = 0; i < step.width; ++i)
                    all = b.band(all, b.cls(alternative[i], static_cast<uint8_t>(last_shift - offset - i)));
                any = b.bor(any, all);
            }
            bytes = b.band(bytes, any);
            offset += step.width;
        }
        run.steps.clear();
        run.width = 0;

        /// Markers at every position need no move: `InRow` drops the runs that start before the column.
        const StreamId starts = m.in == b.ones ? b.ones : b.advance(m.in, /* carry_init */ false, last_shift);
        const StreamId x = b.inRow(b.band(starts, bytes), last_shift);
        return {b.advance(b.bandNot(x, b.last)), b.band(x, b.last)};
    }

    StreamId rowStart()
    {
        /// The first byte of every non-empty row: the byte after a last byte, or the first byte of the column.
        if (!row_start)
            row_start = b.advance(b.last, /* carry_init */ true);
        return *row_start;
    }

    /// RE2 matches 80-10FFFF by the lengths of lead bytes (`Compiler::Add_80_10ffff`): where code points end.
    struct Utf8Structure
    {
        StreamId cont = 0;
        /// `[C2-F4]`.
        StreamId lead = 0;
        /// The positions at which the sequence of a lead byte before needs a continuation byte.
        StreamId expected = 0;
        /// The continuation bytes that end a sequence.
        StreamId last_cont = 0;
    };

    std::optional<Utf8Structure> utf8_structure;

    const Utf8Structure & utf8()
    {
        if (utf8_structure)
            return *utf8_structure;

        auto range = [&](uint8_t lo, uint8_t hi)
        {
            CharSet set;
            set.addRange(lo, hi);
            return b.cls(set);
        };
        /// The positions right after `x`, in the same row.
        auto next = [&](StreamId x) { return b.advance(b.bandNot(x, b.last)); };

        Utf8Structure s;
        s.cont = range(0x80, 0xBF);
        s.lead = range(0xC2, 0xF4);
        /// Most blocks of most columns are ASCII, and there the structure is zero.
        b.nonAscii([&]
        {
            const auto first = next(s.lead);
            const auto first_of_longer = next(range(0xE0, 0xF4));
            const auto second = next(b.band(first_of_longer, s.cont));
            const auto second_of_four = next(b.band(next(range(0xF0, 0xF4)), s.cont));
            const auto third = next(b.band(second_of_four, s.cont));
            s.expected = b.bor(first, b.bor(second, third));
            s.last_cont = b.bandNot(b.band(s.expected, s.cont), b.bor(first_of_longer, second_of_four));
        });
        utf8_structure = s;
        return *utf8_structure;
    }

    /// A lead byte and the continuation bytes that it needs; a cut sequence ends where one is due.
    Markers consumeNonAscii(Markers m)
    {
        const auto & s = utf8();
        const auto after_lead = b.advance(b.bandNot(b.band(m.in, s.lead), b.last));
        const auto run = b.matchStar(after_lead, b.bandNot(b.band(s.cont, s.expected), b.last));
        return {b.bandNot(run, s.expected), b.band(b.band(run, b.last), s.last_cont)};
    }

    /// Code points of `ascii` and 80-10FFFF with one `MatchStar`, which stops where RE2 does on invalid UTF-8.
    Markers starCodePoints(Markers m, StreamId ascii)
    {
        const auto & s = utf8();
        const auto first = b.bor(ascii, s.lead);
        auto bytes = b.bor(b.bandNot(first, s.expected), b.band(s.cont, s.expected));
        auto ends_code_point = b.bandNot(ascii, s.expected);
        /// A match can also start right after a sequence that is cut short.
        if (m.starts_anywhere)
        {
            bytes = b.bor(bytes, b.band(m.in, first));
            ends_code_point = b.bor(ends_code_point, b.band(ascii, m.in));
        }
        ends_code_point = b.bor(ends_code_point, s.last_cont);
        const auto run = b.matchStar(m.in, b.bandNot(bytes, b.last));
        return {b.bor(m.in, b.bandNot(run, s.expected)), b.bor(m.end, b.band(b.band(run, b.last), ends_code_point)), m.starts_anywhere};
    }

    Markers unite(Markers x, Markers y)
    {
        return {b.bor(x.in, y.in), b.bor(x.end, y.end), x.starts_anywhere || y.starts_anywhere};
    }

    /// One byte of `c`: the last byte of a row makes an end marker; end markers consume nothing.
    Markers consumeByte(Markers m, StreamId c)
    {
        auto x = b.band(m.in, c);
        return {b.advance(b.bandNot(x, b.last)), b.band(x, b.last)};
    }

    /// Any number of bytes of `c`: a run stops before the last byte of its row, which it may consume.
    Markers starBytes(Markers m, StreamId c)
    {
        auto run = b.matchStar(m.in, b.bandNot(c, b.last));
        return {run, b.bor(m.end, b.band(b.band(run, c), b.last)), m.starts_anywhere};
    }

    static std::optional<CodePointSet> singleCodePointSet(re2::Regexp * re)
    {
        if (re->op() == re2::kRegexpAnyChar)
        {
            CodePointSet set;
            set.ascii.addRange(0, 0x7F);
            set.all_non_ascii = true;
            return set;
        }
        if (re->op() == re2::kRegexpCharClass)
            return classSet(re->cc());
        if (re->op() == re2::kRegexpLiteral)
            return literalSet(static_cast<uint32_t>(re->rune()), (re->parse_flags() & re2::Regexp::FoldCase) != 0);
        return std::nullopt;
    }

    Markers consumeCodePoint(Markers m, const CodePointSet & set)
    {
        Markers result = consumeByte(m, b.cls(set.ascii));
        if (set.all_non_ascii)
            result = unite(result, consumeNonAscii(m));
        /// Sequences that differ only in the last byte share one step for it, e.g. `(?i)п` is `D0 [9F BF]`.
        using Prefix = std::array<std::pair<uint8_t, uint8_t>, 3>;
        MapWithMemoryTracking<std::pair<size_t, Prefix>, CharSet> last_bytes;
        for (const auto & sequence : set.sequences)
        {
            Prefix prefix{};
            for (size_t i = 0; i + 1 < sequence.length; ++i)
                prefix[i] = sequence.ranges[i];
            last_bytes[{sequence.length, prefix}].addRange(sequence.ranges[sequence.length - 1].first, sequence.ranges[sequence.length - 1].second);
        }
        for (const auto & [key, last] : last_bytes)
        {
            Markers x = m;
            for (size_t i = 0; i + 1 < key.first; ++i)
            {
                CharSet byte_range;
                byte_range.addRange(key.second[i].first, key.second[i].second);
                x = consumeByte(x, b.cls(byte_range));
            }
            result = unite(result, consumeByte(x, b.cls(last)));
        }
        return result;
    }

    Markers star(re2::Regexp * sub, Markers m, size_t depth)
    {
        if (auto set = singleCodePointSet(sub); set && set->sequences.empty())
            return set->all_non_ascii ? starCodePoints(m, b.cls(set->ascii)) : starBytes(m, b.cls(set->ascii));

        /// The least fixpoint of `X = M | sub(X)`; end markers consume nothing, so they pass through.
        auto vars = b.beginLoop({m.in});
        Markers body = compile(sub, {vars[0], b.zero, m.starts_anywhere}, depth + 1);
        b.endLoop({b.bor(vars[0], b.bor(m.in, body.in))});
        return {vars[0], b.bor(m.end, body.end), m.starts_anywhere};
    }
};

bool isAnchoredStart(re2::Regexp * re)
{
    switch (re->op())
    {
        case re2::kRegexpBeginText:
            return true;
        case re2::kRegexpConcat:
            return re->nsub() > 0 && isAnchoredStart(re->sub()[0]);
        case re2::kRegexpCapture:
            return isAnchoredStart(re->sub()[0]);
        case re2::kRegexpAlternate:
            for (int i = 0; i < re->nsub(); ++i)
                if (!isAnchoredStart(re->sub()[i]))
                    return false;
            return true;
        default:
            return false;
    }
}

struct RegexpDeleter
{
    void operator()(re2::Regexp * re) const { re->Decref(); }
};

/// Roughly the NEON instructions of a block: 4 for a comparison of its bytes or a bitwise op of such vectors, about 20 for the mask
/// of a vector that another op takes, 3 for an `Advance` and 1 for a bitwise op of masks.
size_t estimateNeonCost(const BitstreamProgram & program)
{
    const auto & ops = program.ops;
    auto is_constant = [&](size_t id)
    {
        const size_t count = ops[id].set.count();
        return ops[id].kind == StreamOpKind::Class && (count == 0 || count == 256);
    };
    VectorWithMemoryTracking<uint8_t> is_vector(ops.size());
    VectorWithMemoryTracking<uint8_t> needs_mask(ops.size());
    auto vector_or_constant = [&](size_t id) { return is_vector[id] || is_constant(id); };
    size_t cost = 0;
    for (size_t id = 0; id < ops.size(); ++id)
    {
        const StreamOp & op = ops[id];
        switch (op.kind)
        {
            case StreamOpKind::Class:
                if (!is_constant(id))
                {
                    is_vector[id] = true;
                    cost += 4;
                }
                break;
            case StreamOpKind::And:
            case StreamOpKind::Or:
            case StreamOpKind::AndNot:
                if ((is_vector[op.a] || is_vector[op.b]) && vector_or_constant(op.a) && vector_or_constant(op.b))
                {
                    is_vector[id] = true;
                    cost += 4;
                }
                else
                {
                    needs_mask[op.a] = true;
                    needs_mask[op.b] = true;
                    cost += 1;
                }
                break;
            case StreamOpKind::MatchStar:
                needs_mask[op.a] = true;
                needs_mask[op.b] = true;
                break;
            case StreamOpKind::Advance:
                needs_mask[op.a] = true;
                cost += 3;
                break;
            case StreamOpKind::InRow:
                needs_mask[op.a] = true;
                break;
            default:
                break;
        }
    }
    for (const auto & loop : program.loops)
    {
        for (StreamId id : loop.inits)
            needs_mask[id] = true;
        for (StreamId id : loop.nexts)
            needs_mask[id] = true;
    }
    needs_mask[program.result] = true;
    for (size_t id = 0; id < ops.size(); ++id)
        if (is_vector[id] && needs_mask[id])
            cost += 20;
    return cost;
}

std::optional<BitstreamProgram> compileProgram(re2::Regexp * re, bool move_shifted_classes)
{
    BitstreamProgram program;
    Builder builder(program, move_shifted_classes);
    Compiler compiler(builder);

    /// Matches start anywhere in a row, as after the byte loop of RE2, and empty ones also after its last byte.
    Markers result = compiler.compile(re, {builder.ones, builder.last, /* starts_anywhere */ true}, 0);
    if (compiler.failed || builder.overflow())
        return std::nullopt;

    program.result = builder.bor(result.in, result.end);
    program.matches_empty = matchesEmpty(re);
    program.anchored_start = isAnchoredStart(re);
    return program;
}

}

std::optional<BitstreamProgram> tryCompileToBitstreamProgram(std::string_view pattern, bool case_insensitive, bool dot_all)
{
    /// The options of `OptimizedRegularExpression`, which runs RE2 in UTF-8 mode.
    re2::RE2::Options options;
    options.set_log_errors(false);
    if (case_insensitive)
        options.set_case_sensitive(false);
    if (dot_all)
        options.set_dot_nl(true);

    re2::RegexpStatus status;
    std::unique_ptr<re2::Regexp, RegexpDeleter> parsed(re2::Regexp::Parse(
        absl::string_view(pattern.data(), pattern.size()), static_cast<re2::Regexp::ParseFlags>(options.ParseFlags()), &status));
    if (!parsed)
        return std::nullopt;
    std::unique_ptr<re2::Regexp, RegexpDeleter> simplified(parsed->Simplify());
    if (!simplified)
        return std::nullopt;

    /// The substring search of `OptimizedRegularExpression` finds an unanchored literal much faster.
    if (simplified->op() == re2::kRegexpLiteral || simplified->op() == re2::kRegexpLiteralString)
        return std::nullopt;

    auto program = compileProgram(simplified.get(), /* move_shifted_classes */ false);
    if (CHOOSE_MOVED_CLASSES && program
        && std::ranges::any_of(program->ops, [](const StreamOp & op) { return op.kind == StreamOpKind::Class && op.shift; }))
    {
        auto moved = compileProgram(simplified.get(), /* move_shifted_classes */ true);
        if (moved && estimateNeonCost(*moved) < estimateNeonCost(*program))
            return moved;
    }
    return program;
}

}
