#include <gtest/gtest.h>

#include <Parsers/IAST.h>
#include <Parsers/IParserBase.h>
#include <Parsers/Lexer.h>
#include <Parsers/ParseMemo.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/TokenIterator.h>
#include <Common/Exception.h>

#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int SYNTAX_ERROR;
}

namespace
{

/// Looks at the next two tokens and throws. Its results could be remembered, if there were any.
class ParserThatThrows : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "parser that throws"; }
    [[nodiscard]] std::optional<UInt64> getMemoParameters() const override { return 0; }

    bool parseImpl(Pos & pos, ASTPtr &, Expected &) override
    {
        ++pos;
        ++pos;
        throw Exception(ErrorCodes::SYNTAX_ERROR, "The token {} is not expected", std::string_view(pos->begin, pos->end));
    }
};

/// What the parser has done with a text.
struct Parsed
{
    bool exception = false;
    bool parsed = false;
    /// The token that the parser has stopped at, and the rightmost one that it has looked at.
    size_t pos = 0;
    size_t max_pos = 0;
    /// What the text is parsed to: the query as it is formatted, and the hash of the tree. A node that is taken from
    /// the memo is a copy, and a copy can have the children of a node in another order than the parser puts them in
    /// (the table and the join of an element of `FROM`), which changes the hash, so it is the hash of a copy.
    std::string text;
    std::optional<IASTHash> hash;

    bool operator==(const Parsed & other) const = default;
};

[[maybe_unused]] void PrintTo(const Parsed & parsed, std::ostream * os)
{
    *os << "exception: " << parsed.exception << ", parsed: " << parsed.parsed << ", stopped at the token " << parsed.pos
        << ", looked at the token " << parsed.max_pos << ", query: " << parsed.text;
}

Parsed parse(Tokens & tokens, const char * end, bool implicit_select = false)
{
    Parsed res;
    IParser::Pos pos(tokens, 1000, 1000000);
    ParserQuery parser(end, false, implicit_select);
    Expected expected;
    ASTPtr query;
    try
    {
        res.parsed = parser.parse(pos, query, expected);
    }
    catch (const Exception &)
    {
        res.exception = true;
        return res;
    }
    res.pos = pos.getIndex();
    res.max_pos = tokens.getMaxPos();
    if (res.parsed)
    {
        res.text = query->formatWithSecretsOneLine();
        res.hash = query->clone()->getTreeHash(/*ignore_aliases=*/ false);
    }
    return res;
}

std::vector<Token> tokenize(const std::string & text)
{
    std::vector<Token> tokens;
    Lexer lexer(text.data(), text.data() + text.size());
    for (Token token = lexer.nextToken(); !token.isEnd(); token = lexer.nextToken())
        if (token.isSignificant())
            tokens.push_back(token);
    return tokens;
}

/// The queries are cut at the end of every token, and every beginning is continued with these after a space.
const std::vector<std::string> continuations = {
    "SELECT", "FROM", "WHERE", "GROUP BY", "ORDER", "LIMIT", "AS", "AND", "NOT IN", "JOIN", "ON", "UNION ALL", "FORMAT", "SETTINGS",
    "COMMENT", "x", "t.x", "sum(", "'text'", "1", "*", ",", ";", "(", ")", "]", "=", "::", "->", "x y", ") AS y", "/*",
};

/// And with these right after it: the last token of the beginning can be another token then.
const std::vector<std::string> continuations_without_space = {
    "x", "5", ".5", "e3", "'text'", ",", ";", "(", ")", "=", ">", "|", ":", "-", "*", "'",
};

const std::vector<std::string> queries = {
    "SELECT 1",
    "SELECT a, b AS c, d + 1 FROM t WHERE x = 1 AND y IN (1, 2, 3) GROUP BY a, b WITH TOTALS HAVING count() > 1 ORDER BY a DESC NULLS LAST, b LIMIT 10 OFFSET 5",
    "SELECT DISTINCT ON (a) a, count(*), sum(b) OVER (PARTITION BY c ORDER BY d ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
    "SELECT t1.a, t2.b FROM db.t1 AS t1 INNER JOIN t2 ON t1.id = t2.id LEFT ARRAY JOIN arr AS e ANY LEFT JOIN t3 USING (id) WHERE e > 0",
    "SELECT x FROM (SELECT number AS x FROM numbers(10) WHERE number % 2 = 0) WHERE x IN (SELECT y FROM u) UNION ALL SELECT 1 UNION DISTINCT SELECT 2",
    "WITH 1 AS one, cte AS (SELECT 2 AS two) SELECT one, two, arrayMap(x -> x + one, [1, 2, 3]), (1, 'a').2, m['key'], a.b.c FROM cte",
    "SELECT CASE WHEN a > 1 THEN 'x' WHEN a < 0 THEN 'y' ELSE 'z' END, CAST(a AS Nullable(UInt64)), a::String, INTERVAL 1 DAY, a BETWEEN 1 AND 2, NOT a, -a, a IS NOT NULL, a LIKE '%x%'",
    "SELECT 1.5, 1e3, 0x1F, 'it''s', `quoted name`, \"double\", NULL, true, [1, 2], (1, 2), {'k': 1}, toDate('2020-01-01') + 1, 2 * (3 + 4) % 5",
    "SELECT * EXCEPT (a) REPLACE (b + 1 AS b), COLUMNS('^x') APPLY (sum), t.* FROM t FINAL SAMPLE 1 / 10 PREWHERE a WHERE b QUALIFY c WINDOW w AS (ORDER BY a)",
    "SELECT a FROM t ORDER BY a WITH FILL FROM 1 TO 10 STEP 1, b COLLATE 'en' LIMIT 1 BY a LIMIT 5 WITH TIES SETTINGS max_threads = 1 FORMAT JSON",
    "SELECT a, FROM t",
    "SELECT 1 COMMENT, 2 comment",
    "CREATE TABLE db.t (a UInt64, b Nullable(String) DEFAULT 'x' COMMENT 'c', c Array(Tuple(x Int8, y LowCardinality(String)))) ENGINE = MergeTree ORDER BY (a, b) SETTINGS index_granularity = 8192",
    "CREATE VIEW v AS SELECT a FROM t COMMENT 'view'",
    "INSERT INTO t (a, b) SELECT 1, 'x' FROM u WHERE c",
    "ALTER TABLE t ADD COLUMN c UInt8 AFTER b, DROP COLUMN d, MODIFY ORDER BY (a, c)",
    "EXPLAIN SYNTAX SELECT a FROM t WHERE b",
    "SET max_threads = 1, max_memory_usage = '10G'",
    "SHOW TABLES FROM db LIKE '%x%'",
    "DELETE FROM t WHERE a = 1",
    "SELECT 1; SELECT 2",
    /// A reading that has failed is remembered by the parser (see `Expected`), and it is not tried again: it is
    /// a look at the end of the text all the same, if the reading has failed there.
    "WITH (SELECT sumState(1) FROM t) AS s SELECT finalizeAggregation(s), (SELECT 1, (SELECT 2)), [(1, 2), (3, 4)]::Array(Tuple(UInt8, UInt8))",
    "SELECT * FROM t UNION DISTINCT SELECT * FROM t EXCEPT SELECT * FROM t WHERE toUInt8(name) > 3 AND x IN (SELECT 1) AND (a, b) IN ((1, 2), (3, 4))",
    "SELECT CASE x WHEN 1 THEN (SELECT 1) ELSE INTERVAL (SELECT 2) DAY END, ((1 + 2) * (3 + (4 * (5 + 6))))",
    /// A failed reading of a type is not tried again either: `FROM` first is parsed once more as `SELECT ... FROM`.
    "FROM view(SELECT []::Array(UInt8), 1::Tuple(a Map(String, Array(UInt8))))",
    /// The parser stops inside these, so it is not run on what continues them.
    "SELECT 1 FROM ) t WHERE x = 1 ORDER BY y",
    "SELECT a FROM t WHERE x = 1 2 GROUP BY a LIMIT 10",
    "CREATE TABLE t (a UInt64,, b String) ENGINE = Memory",
};

/// Parses a text with the memo, and then the text with every continuation after it, and checks that it is parsed
/// the same way as without the memo.
void checkContinuations(
    const std::string & beginning, const std::vector<std::string> & continuations_of_text, bool with_space, size_t & checked, size_t & not_parsed_again)
{
    std::string text;
    text.reserve(beginning.size() + 100);
    text = beginning;

    TokensWithMemo tokens(text.data(), text.data() + text.size());
    const Parsed first = parse(tokens.get(), text.data() + text.size());

    {
        Tokens tokens_without_memo(text.data(), text.data() + text.size());
        ASSERT_EQ(first, parse(tokens_without_memo, text.data() + text.size())) << "First text: " << text;
    }

    for (const auto & continuation : continuations_of_text)
    {
        text.resize(beginning.size());
        if (with_space)
            text += ' ';
        text += continuation;
        const char * end = text.data() + text.size();

        Tokens tokens_without_memo(text.data(), end);
        const Parsed expected = parse(tokens_without_memo, end);

        /// Without it, the parser does the same as in the first text.
        const bool parse_again = tokens.replaceEnd(end);
        const Parsed with_memo = parse_again ? parse(tokens.get(), end) : first;
        not_parsed_again += !parse_again;

        ASSERT_EQ(expected, with_memo) << "Text: " << text << "\nIt continues: " << beginning;
        ++checked;
    }
}

}

/// A text that is parsed with the memo of a text with the same beginning is parsed the same way as without it:
/// the same result, the same place where the parser has stopped, the same token that it has looked the furthest at,
/// and the same query.
TEST(ParseMemo, SameAsWithoutMemo)
{
    size_t checked = 0;
    size_t not_parsed_again = 0;

    for (const auto & query : queries)
    {
        for (const auto & last_token : tokenize(query))
        {
            const std::string beginning(query.data(), last_token.end);
            ASSERT_NO_FATAL_FAILURE(checkContinuations(beginning, continuations, true, checked, not_parsed_again));
            ASSERT_NO_FATAL_FAILURE(checkContinuations(beginning, continuations_without_space, false, checked, not_parsed_again));
        }
    }

    /// The test does test something: the texts are many, and for some of them the parser is not run at all.
    EXPECT_GT(checked, 10000);
    EXPECT_GT(not_parsed_again, 100);
}

/// The lexer looks ahead of what it reads, so with other text after it, a token can be another token, and not only
/// the last one of the text: `1e`, `+` and `3` are one number, `x`, `'` and `1'` are one string, and `$tag$` is the
/// beginning of a heredoc if there is `$tag$` anywhere after it. The texts are cut at every byte here.
TEST(ParseMemo, TokensDependOnWhatIsAfterThem)
{
    const std::vector<std::string> texts = {
        "SELECT 1e+3, 1.5e-3 + 0x1F, 0b11, .5, 1.e5, 1_000, 2e",
        R"(SELECT x'1F', b'01', 'a''b', "c", `d`, 'e\'f')",
        "SELECT $tag$ text, 1 $tag$, $a$ AS x, b$c$ FROM t WHERE $tag$ = 1",
        "SELECT a <=> b, c::d, e -> f, g || h, i != j, k >= l, m == n, o <> p",
        "SELECT 1 /* comment */ + 2 -- comment\n, 3 - -4, [5, 6].1, t.*, (7).1",
    };

    const std::vector<std::string> continuations_of_text = {
        "3", "+3", "-3", "e+3", "e", ".", ".5", "1", "1'", "'", "''", "\"", "`", "x", "x'", "F'", "$", "$tag$", " $tag$", "tag$", "$a$", "a$",
        ">", "=", "=>", "-", "--", "*", "/", "*/", "/*", "|", ":", "!", "<", "\n", " ", "_1", " AS y", ", 2", ")", "]",
    };

    size_t checked = 0;
    size_t not_parsed_again = 0;

    for (const auto & text : texts)
    {
        for (size_t size = 1; size <= text.size(); ++size)
        {
            const std::string beginning = text.substr(0, size);
            ASSERT_NO_FATAL_FAILURE(checkContinuations(beginning, continuations_of_text, false, checked, not_parsed_again));
        }
    }

    EXPECT_GT(checked, 10000);
}

/// The text is lexed again with what is after it.
TEST(ParseMemo, TextIsLexedAgain)
{
    auto token_text = [](const Token & token) { return std::string_view(token.begin, token.end); };

    std::string text;
    text.reserve(100);
    text = "SELECT 1e+";

    TokensWithMemo tokens(text.data(), text.data() + text.size());
    EXPECT_FALSE(parse(tokens.get(), text.data() + text.size()).parsed);
    EXPECT_EQ(token_text(tokens.get()[1]), "1e");
    EXPECT_EQ(token_text(tokens.get()[2]), "+");

    /// The token before the last one of the first text is another token here.
    text += "3 AS x";
    ASSERT_TRUE(tokens.replaceEnd(text.data() + text.size()));
    const Parsed parsed = parse(tokens.get(), text.data() + text.size());
    EXPECT_TRUE(parsed.parsed);
    EXPECT_EQ(parsed.text, "SELECT 1000. AS x");
    EXPECT_EQ(token_text(tokens.get()[1]), "1e+3");
    EXPECT_EQ(token_text(tokens.get()[2]), "AS");
    EXPECT_TRUE(tokens.get()[4].isEnd());
}

/// The parser stops at a token that is the same in the next text, so the next text is not parsed.
TEST(ParseMemo, NoNeedToParse)
{
    std::string text;
    text.reserve(100);
    text = "SELECT 1 FROM ) t";

    TokensWithMemo tokens(text.data(), text.data() + text.size());
    const Parsed first = parse(tokens.get(), text.data() + text.size());
    EXPECT_LT(first.max_pos, 4);

    text += " WHERE x";
    EXPECT_FALSE(tokens.replaceEnd(text.data() + text.size()));
}

/// A parser that throws has looked at the text as well, and how far is known after it: the parser throws again
/// in a text where these tokens are the same, so that text is not parsed.
TEST(ParseMemo, Exception)
{
    std::string text;
    text.reserve(100);
    text = "a b c d e f";

    TokensWithMemo tokens(text.data(), text.data() + text.size());

    /// Something before the parser has looked at the fifth token, and the parser looks at the third one.
    IParser::Pos pos(tokens.get(), 1000, 1000000);
    EXPECT_EQ(std::string_view(tokens.get()[4].begin, tokens.get()[4].end), "e");

    ParserThatThrows parser;
    Expected expected;
    ASTPtr node;
    EXPECT_THROW(parser.parse(pos, node, expected), Exception);
    EXPECT_EQ(tokens.get().getMaxPos(), 4);

    /// The tokens that were looked at are the same in the next text.
    text += " g";
    EXPECT_FALSE(tokens.replaceEnd(text.data() + text.size()));
}

/// Unlike here: the last token of the text was looked at before the parser has thrown.
TEST(ParseMemo, ExceptionAtEnd)
{
    std::string text;
    text.reserve(100);
    text = "a b c";

    TokensWithMemo tokens(text.data(), text.data() + text.size());

    IParser::Pos pos(tokens.get(), 1000, 1000000);
    ParserThatThrows parser;
    Expected expected;
    ASTPtr node;
    EXPECT_THROW(parser.parse(pos, node, expected), Exception);
    EXPECT_EQ(tokens.get().getMaxPos(), 2);

    /// Right after the last token, so it is another token in the next text.
    text += "d";
    EXPECT_TRUE(tokens.replaceEnd(text.data() + text.size()));
    EXPECT_EQ(tokens.get().getMaxPos(), 0);
}

/// With `implicit_select`, an incomplete `SELECT` is parsed once more as an expression, with the same `Expected`, and
/// a reading of a type that has failed in the first attempt is not tried again. It has looked at the end of the text
/// all the same, so what is parsed after it is not taken from the memo in a text that continues the type.
TEST(ParseMemo, FailedTypeReadingWithImplicitSelect)
{
    for (const std::string beginning : {"SELECT []::Array(", "SELECT 1::Tuple(a Map(String, ", "FROM view(SELECT []::Array("})
    {
        std::string text;
        text.reserve(100);
        text = beginning;

        TokensWithMemo tokens(text.data(), text.data() + text.size());
        const Parsed first = parse(tokens.get(), text.data() + text.size(), /*implicit_select=*/ true);
        {
            Tokens tokens_without_memo(text.data(), text.data() + text.size());
            ASSERT_EQ(first, parse(tokens_without_memo, text.data() + text.size(), /*implicit_select=*/ true)) << "Text: " << text;
        }

        text += "UInt8";
        const char * end = text.data() + text.size();
        Tokens tokens_without_memo(text.data(), end);
        const Parsed expected = parse(tokens_without_memo, end, /*implicit_select=*/ true);

        ASSERT_TRUE(tokens.replaceEnd(end)) << "Text: " << text;
        ASSERT_EQ(expected, parse(tokens.get(), end, /*implicit_select=*/ true)) << "Text: " << text;
    }
}
