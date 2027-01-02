#pragma once

#include <algorithm>
#include <memory>
#include <set>

#include <Core/Defines.h>
#include <Parsers/IAST_fwd.h>
#include <Common/InlinedVectorWithMemoryTracking.h>
#include <Parsers/TokenIterator.h>
#include <base/types.h>
#include <Common/Exception.h>
#include <Common/checkStackSize.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

struct LiteralTokenMap;
struct FailedKeywordReadings;
struct FailedSubqueryReadings;
struct FailedLiteralReadings;
struct FailedDataTypeReadings;
struct FailedEvalQueryReadings;

namespace ErrorCodes
{
    extern const int TOO_DEEP_RECURSION;
    extern const int LOGICAL_ERROR;
}

/// Highlight types for syntax highlighting of parsed queries.
/// APPLY_FOR_HIGHLIGHTS lists the publicly visible types (used in the output of `highlightQuery`).
/// string_like, string_similar_to, and string_regexp are internal types used by the parser before expansion.
#define APPLY_FOR_HIGHLIGHTS(M) \
    M(none) \
    M(keyword) \
    M(identifier) \
    M(function) \
    M(alias) \
    M(substitution) \
    M(number) \
    M(string) \
    M(string_escape) \
    M(string_metacharacter)

enum class Highlight : uint8_t
{
#define M(NAME) NAME,
    APPLY_FOR_HIGHLIGHTS(M)
#undef M
    /// These are used internally by the parser to mark LIKE/SIMILAR_TO/REGEXP string ranges.
    /// They are expanded into string/string_escape/string_metacharacter by `expandHighlights`.
    string_like,
    string_similar_to,
    string_regexp,
};

struct HighlightedRange
{
    const char * begin;
    const char * end;
    Highlight highlight;

    auto operator<=>(const HighlightedRange & other) const
    {
        return begin <=> other.begin;
    }
};

/// Expand string_like, string_similar_to, and string_regexp ranges into character-level sub-ranges
/// with string, string_escape, and string_metacharacter highlight types.
/// Other ranges are passed through unchanged.
VectorWithMemoryTracking<HighlightedRange> expandHighlights(const SetWithMemoryTracking<HighlightedRange> & highlights);


/** Collects variants, how parser could proceed further at rightmost position.
  * Also collects a mapping of parsed ranges for highlighting,
  * which is accumulated through the parsing.
  */
struct Expected
{
    /// Descriptions of what the parser could accept at `max_parsed_pos`, the rightmost position it reached;
    /// a syntax error lists them as "Expected one of: ...".
    InlinedVectorWithMemoryTracking<const char *, 7> variants;
    const char * max_parsed_pos = nullptr;

    bool enable_highlighting = false;
    SetWithMemoryTracking<HighlightedRange> highlights;

    /// Optional map for capturing literal token positions during parsing.
    /// Used by ValuesBlockInputFormat for ConstantExpressionTemplate construction
    /// and for LIKE/SIMILAR_TO/REGEXP syntax highlighting.
    /// The caller must allocate and manage the map's lifetime.
    LiteralTokenMap * literal_token_map = nullptr;

    /// Positions of CASE and INTERVAL tokens whose keyword reading failed in this parse, and of brackets after SOME and ALL
    /// whose array reading failed; copies share it.
    std::shared_ptr<FailedKeywordReadings> failed_keyword_readings;

    /// Positions of opening brackets where `ParserSubquery` failed in this parse; copies share it.
    std::shared_ptr<FailedSubqueryReadings> failed_subquery_readings;

    /// Opening brackets where reading a literal failed in this parse; copies share it.
    std::shared_ptr<FailedLiteralReadings> failed_literal_readings;

    /// Positions where reading a data type for a cast failed in this parse; copies share it.
    std::shared_ptr<FailedDataTypeReadings> failed_data_type_readings;

    /// Positions where the table function `eval` failed to read its argument as a query in this parse; copies share it, also during that reading.
    std::shared_ptr<FailedEvalQueryReadings> failed_eval_query_readings;

    /// What `parenthesesHoldExpressionOverColumnNamedFrom` parses with, kept for its next calls in this parse; copies share it.
    std::shared_ptr<Expected> column_named_from_lookahead;

    /// The state a parser restores when it takes a reading back. Not `highlights`: the re-read tokens are highlighted again.
    struct SavedState
    {
        InlinedVectorWithMemoryTracking<const char *, 7> variants;
        const char * max_parsed_pos = nullptr;
        LiteralTokenMap * literal_token_map = nullptr;
    };

    [[nodiscard]] SavedState save() const { return {variants, max_parsed_pos, literal_token_map}; }

    void restore(const SavedState & state)
    {
        variants = state.variants;
        max_parsed_pos = state.max_parsed_pos;
        literal_token_map = state.literal_token_map;
    }

    /// 'description' should be statically allocated string.
    ALWAYS_INLINE void add(const char * current_pos, const char * description)
    {
        if (!max_parsed_pos || current_pos > max_parsed_pos)
        {
            variants.clear();
            max_parsed_pos = current_pos;
            variants.push_back(description);
            return;
        }

        if ((current_pos == max_parsed_pos) && (std::find(variants.begin(), variants.end(), description) == variants.end()))
            variants.push_back(description);
    }

    ALWAYS_INLINE void add(TokenIterator it, const char * description)
    {
        add(it->begin, description);
    }

    void highlight(HighlightedRange range);
};


/** Interface for parser classes
  */
class IParser
{
public:
    /// Token iterator augmented with depth information. This allows to control recursion depth.
    struct Pos : TokenIterator
    {
        uint32_t depth = 0;
        uint32_t max_depth = 0;

        uint32_t backtracks = 0;
        uint32_t max_backtracks = 0;

        /// Set while `parenthesesHoldExpressionOverColumnNamedFrom` parses the contents of parentheses.
        bool in_column_named_from_lookahead = false;

        Pos(Tokens & tokens_, uint32_t max_depth_, uint32_t max_backtracks_)
            : TokenIterator(tokens_), max_depth(max_depth_), max_backtracks(max_backtracks_)
        {
        }

        Pos(TokenIterator token_iterator_, uint32_t max_depth_, uint32_t max_backtracks_)
            : TokenIterator(token_iterator_), max_depth(max_depth_), max_backtracks(max_backtracks_)
        {
        }

        /// Construct a new Pos over different Tokens, inheriting depth/backtrack
        /// counters and limits from an existing Pos. Use this when re-tokenizing
        /// a sub-expression so that the overall recursion depth is preserved.
        Pos(Tokens & tokens_, const Pos & inherit_from)
            : TokenIterator(tokens_)
            , depth(inherit_from.depth)
            , max_depth(inherit_from.max_depth)
            , backtracks(inherit_from.backtracks)
            , max_backtracks(inherit_from.max_backtracks)
            , in_column_named_from_lookahead(inherit_from.in_column_named_from_lookahead)
        {
        }

        ALWAYS_INLINE void increaseDepth()
        {
            ++depth;
            if (unlikely(max_depth > 0 && depth > max_depth))
                throw Exception(ErrorCodes::TOO_DEEP_RECURSION, "Maximum parse depth ({}) exceeded. "
                    "Consider rising max_parser_depth parameter.", max_depth);

            /** Sometimes the maximum parser depth can be set to a high value by the user,
              * but we still want to avoid stack overflow.
              * For this purpose, we can use the checkStackSize function, but it is too heavy.
              * The solution is to check not too frequently.
              * The frequency is arbitrary, but not too large, not too small,
              * and a power of two to simplify the division.
              */
#if defined(USE_MUSL) || defined(SANITIZER) || !defined(NDEBUG)
            static constexpr uint32_t check_frequency = 128;
#else
            static constexpr uint32_t check_frequency = 8192;
#endif
            if (depth % check_frequency == 0)
                checkStackSize();
        }

        ALWAYS_INLINE void decreaseDepth()
        {
            if (unlikely(depth == 0))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Logical error in parser: incorrect calculation of parse depth");
            --depth;
        }

        /// Count work that is not proportional to the query text. Throws if there is too much of it in the whole parse.
        void addBacktracks(size_t count);

        Pos(const Pos & rhs) = default;

        Pos & operator=(const Pos & rhs);
    };

    /** Get the text of this parser parses. */
    [[nodiscard]] virtual const char * getName() const = 0;

    /** Parse piece of text from position `pos`, but not beyond end of line (`end` - position after end of line),
      * move pointer `pos` to the maximum position to which it was possible to parse,
      * in case of success return `true` and the result in `node` if it is needed, otherwise false,
      * in `expected` write what was expected in the maximum position,
      *  to which it was possible to parse if parsing was unsuccessful,
      *  or what this parser parse if parsing was successful.
      * The string to which the [begin, end) range is included may be not 0-terminated.
      */
    virtual bool parse(Pos & pos, ASTPtr & node, Expected & expected) = 0;

    bool ignore(Pos & pos, Expected & expected)
    {
        ASTPtr ignore_node;
        return parse(pos, ignore_node, expected);
    }

    bool ignore(Pos & pos)
    {
        Expected expected;
        return ignore(pos, expected);
    }

    /** The same, but do not move the position and do not write the result to node.
      */
    bool check(Pos & pos, Expected & expected)
    {
        Pos begin = pos;
        ASTPtr node;
        if (!parse(pos, node, expected))
        {
            pos = begin;
            return false;
        }
        return true;
    }

    /** The same, but doesn't move the position even if parsing was successful.
     */
    bool checkWithoutMoving(Pos pos, Expected & expected)
    {
        ASTPtr node;
        return parse(pos, node, expected);
    }

    /** If the parsed fragment should be highlighted in the query editor,
      * which type of highlighting to use?
      */
    [[nodiscard]] virtual Highlight highlight() const
    {
        return Highlight::none;
    }

    /// True for dialect parsers that read the raw query text themselves and use the SQL tokens
    /// only to find the end of the statement, so a token the SQL lexer rejects is not an error.
    [[nodiscard]] virtual bool consumesRawText() const
    {
        return false;
    }

    virtual ~IParser() = default;
};

using ParserPtr = std::unique_ptr<IParser>;

}
