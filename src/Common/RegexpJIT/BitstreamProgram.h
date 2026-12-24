#pragma once

#include <Common/RegexpJIT/RegexpProgram.h>
#include <Common/VectorWithMemoryTracking.h>

#include <cstdint>
#include <optional>
#include <string_view>


/** A regular expression compiled to bitwise operations on bit streams, as in Parabix
  * (Cameron et al., "Bitwise Data Parallelism in Regular Expression Matching", PACT 2014).
  *
  * A stream has a bit per byte of a column, matched 64 bytes per step. A marker at `p` means that a prefix
  * of the pattern ends right before byte `p`: a class `C` is `Advance(M & C)`, `C*` is `MatchStar(M, C)`,
  * `|` is OR, and a repeated group is a fixpoint, see `StreamLoop`. Rows are not separated by a byte, so
  * markers are pairs `(in, end)`, inside a row and after its last byte (`LastByte`): none crosses rows.
  * The pattern is parsed by RE2, and code points match the byte sequences of RE2, so results are those of RE2.
  */
namespace DB::RegexpJIT
{

using StreamId = uint32_t;

enum class StreamOpKind : uint8_t
{
    Class,      /// The positions `shift` bytes after a byte of `set`.
    LastByte,   /// The last byte of each non-empty row, an input of the matcher.
    And,        /// `a & b`.
    Or,         /// `a | b`.
    AndNot,     /// `a & ~b`.
    Advance,    /// `a` moved by `amount` positions, with the top bits of the block before or `carry_init`.
    InRow,      /// `a` without the positions that have a row end among the `amount` bytes before them.
    MatchStar,  /// `(((a & b) + b) ^ b) | a`. The carry of the addition enters the next block.
    LoopVar,    /// The value of a variable of the loop `loop` at the start of an iteration, and after the loop.
    Loop,       /// Runs the loop `loop`, see `StreamLoop`.
};

struct StreamOp
{
    StreamOpKind kind = StreamOpKind::Class;
    StreamId a = 0;
    StreamId b = 0;
    CharSet set;
    uint8_t shift = 0;
    uint8_t amount = 1;
    bool carry_init = false;
    /// The index of the carry of an `Advance` or a `MatchStar` in `BitstreamProgram::initial_carries`.
    uint32_t carry_slot = 0;
    /// The index in `BitstreamProgram::loops` of a `Loop` or a `LoopVar`.
    uint32_t loop = 0;
};

/// The least fixpoint of `vars = nexts(vars)` in a block; the last iteration leaves carries for the next block.
struct StreamLoop
{
    VectorWithMemoryTracking<StreamId> vars;
    VectorWithMemoryTracking<StreamId> inits;
    VectorWithMemoryTracking<StreamId> nexts;
    VectorWithMemoryTracking<StreamId> body;
};

struct BitstreamProgram
{
    VectorWithMemoryTracking<StreamOp> ops;
    VectorWithMemoryTracking<StreamLoop> loops;
    /// `Class` and `LastByte` ops, computed at the start of every block.
    VectorWithMemoryTracking<StreamId> prologue;
    /// Ops that are zero in a block of ASCII bytes if their carries are, as UTF-8 structure is: skipped there.
    VectorWithMemoryTracking<StreamId> non_ascii;
    /// The other ops of a block, in order.
    VectorWithMemoryTracking<StreamId> top;
    /// The positions at which matches end: a row matches if one of its bytes is in this stream.
    StreamId result = 0;
    VectorWithMemoryTracking<uint64_t> initial_carries;
    /// The carry of `InRow`: `LastByte` of the block before, initially a row end right before the column.
    std::optional<uint32_t> previous_last_byte_slot;
    /// The result for an empty row.
    bool matches_empty = false;
    /// Every match starts at `^`, where a matcher that stops at the first failing byte reads much less.
    bool anchored_start = false;
};

/// Compiles `pattern` as RE2 parses it, or nullopt if unsupported: `\b`, multi-line `^`/`$`, `\C`, too large.
std::optional<BitstreamProgram> tryCompileToBitstreamProgram(std::string_view pattern, bool case_insensitive, bool dot_all);

}
