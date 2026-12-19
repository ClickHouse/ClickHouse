#pragma once

#if !defined(LEXER_STANDALONE_BUILD)

#include <stddef.h>
#include <stdint.h>

#endif


namespace DB
{

#define APPLY_FOR_TOKENS(M) \
    M(Whitespace) \
    M(Comment) \
    \
    M(BareWord)               /** Either keyword (SELECT) or identifier (column) */ \
    \
    M(Number)                 /** Always non-negative. No leading plus. 123 or something like 123.456e12, 0x123p12 */ \
    M(StringLiteral)          /** 'hello word', 'hello''word', 'hello\'word\\' */ \
    \
    M(QuotedIdentifier)       /** "x", `x` */ \
    \
    M(OpeningRoundBracket) \
    M(ClosingRoundBracket) \
    \
    M(OpeningSquareBracket) \
    M(ClosingSquareBracket) \
    \
    M(OpeningCurlyBrace) \
    M(ClosingCurlyBrace) \
    \
    M(Comma) \
    M(Semicolon) \
    M(VerticalDelimiter)      /** Vertical delimiter \G */ \
    M(Dot)                    /** Compound identifiers, like a.b or tuple access operator a.1, (x, y).2. */ \
                              /** Need to be distinguished from floating point number with omitted integer part: .1 */ \
    \
    M(Asterisk)               /** Could be used as multiplication operator or on it's own: "SELECT *" */ \
    \
    M(HereDoc) \
    \
    M(DollarSign) \
    M(Plus) \
    M(Minus) \
    M(Slash) \
    M(Percent) \
    M(Arrow)                  /** ->. Should be distinguished from minus operator. */ \
    M(QuestionMark) \
    M(Colon) \
    M(Caret) \
    M(DoubleColon) \
    M(Equals) \
    M(NotEquals) \
    M(Less) \
    M(Greater) \
    M(LessOrEquals) \
    M(GreaterOrEquals) \
    M(Spaceship)              /** <=>. Used in MySQL for NULL-safe equality comparison. */ \
    M(PipeMark) \
    M(PipeOperator)           /** |>. Pipe operator: FROM t |> WHERE x |> SELECT y */ \
    M(Concatenation)          /** String concatenation operator: || */ \
    M(Tilde)                  /** ~. Used in PostgreSQL as the regular expression match operator. */ \
    M(TildeAsterisk)          /** ~*. Used in PostgreSQL as the case-insensitive regular expression match operator. */ \
    M(NotTilde)               /** !~. Used in PostgreSQL as the regular expression not-match operator. */ \
    M(NotTildeAsterisk)       /** !~*. Used in PostgreSQL as the case-insensitive regular expression not-match operator. */ \
    \
    M(At)                     /** @. Used for specifying user names and also for MySQL-style variables. */ \
    M(DoubleAt)               /** @@. Used for MySQL-style global variables. */ \
    \
    /** Order is important. EndOfStream goes after all usual tokens, and special error tokens goes after EndOfStream. */ \
    \
    M(EndOfStream) \
    \
    /** Something unrecognized. */ \
    M(Error) \
    /** Something is wrong and we have more information. */ \
    M(ErrorMultilineCommentIsNotClosed) \
    M(ErrorSingleQuoteIsNotClosed) \
    M(ErrorDoubleQuoteIsNotClosed) \
    M(ErrorBackQuoteIsNotClosed) \
    M(ErrorSingleExclamationMark) \
    M(ErrorSinglePipeMark) \
    M(ErrorWrongNumber) \
    M(ErrorMaxQuerySizeExceeded) \


enum class TokenType : uint8_t
{
#define M(TOKEN) TOKEN,
APPLY_FOR_TOKENS(M)
#undef M
};

#if !defined(LEXER_STANDALONE_BUILD)
const char * getTokenName(TokenType type);
const char * getErrorTokenDescription(TokenType type);
#endif


struct Token
{
    TokenType type;
    const char * begin;
    const char * end;

    [[nodiscard]] size_t size() const { return end - begin; }

    Token() = default;
    Token(TokenType type_, const char * begin_, const char * end_) : type(type_), begin(begin_), end(end_) {}

    [[nodiscard]] bool isSignificant() const { return type != TokenType::Whitespace && type != TokenType::Comment; }
    [[nodiscard]] bool isError() const { return type > TokenType::EndOfStream; }
    [[nodiscard]] bool isEnd() const { return type == TokenType::EndOfStream; }
};


class Lexer
{
public:
    Lexer(const char * begin_, const char * end_, size_t max_query_size_ = 0)
        : begin(begin_), pos(begin_), end(end_),
        max_query_size(max_query_size_ <= max_query_size_limit ? max_query_size_ : max_query_size_limit)
    {
    }

    Token nextToken();

    /// An experiment with an incremental parser: more text is written after the end, in the same buffer.
    void extendEnd(const char * new_end) { end = new_end; }

    /// An experiment with an incremental parser: the text is lexed again from a place after a token of this type.
    void rewind(const char * pos_, TokenType prev_significant_token_type_)
    {
        pos = pos_;
        prev_significant_token_type = prev_significant_token_type_;
    }

private:
    const char * const begin;
    const char * pos;
    const char * end;

    const size_t max_query_size;

    /// Some reasonable size to at least avoid pointer overflows.
    static constexpr size_t max_query_size_limit = 1'000'000'000;

    Token nextTokenImpl();

    /// This is needed to disambiguate tuple access operator from floating point number (.1).
    TokenType prev_significant_token_type = TokenType::Whitespace;   /// No previous token.
};

}
