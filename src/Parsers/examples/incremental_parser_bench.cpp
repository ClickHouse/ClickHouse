/// An experiment: ways to make the parser incremental, compared on the check that the predictive
/// autocomplete of the client does at every keystroke.
///
/// The check: there is a text that is being typed (the context), and a list of tokens that may come
/// next (the candidates). For every candidate, is the context with the candidate a query or the
/// beginning of one - does the parser get to the end of the text? Without an incremental parser the
/// whole text is parsed again for every candidate.
///
/// There are two workloads.
/// - Candidates: the check itself, as above.
/// - Typing: a query is typed token by token, and after every token the question is whether the text is still
///   a query or the beginning of one. Nothing is tried and taken back here.
///
/// The methods:
/// - baseline: the parser is run on the whole text every time;
/// - memo: the results of the parsers are remembered with how far they have looked (see `ParseMemo`), and the
///   ones that have not looked at the end of the text are used again;
/// - fiber: the parser runs on a fiber and is suspended when it needs a token after the end of the text. It goes
///   on when the text is continued. A suspended parser cannot be copied (its state is its stack and everything it
///   has allocated), so for several candidates the process is forked: a child for every candidate.
///
/// Usage: incremental_parser_bench <candidates per context> <methods> <files with queries...>
/// The methods are `all` or a list of names with commas between them; the baseline is always run, the others are
/// compared with it. The queries of the files that the parser reads are the corpus, together with a few long
/// generated ones.

#include <Parsers/ASTExplainQuery.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/IAST.h>
#include <Parsers/Lexer.h>
#include <Parsers/ParseMemo.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/TokenIterator.h>
#include <Common/CoroutineStack.h>
#include <Common/Exception.h>
#include <Common/StackfulCoroutine.h>
#include <Common/Stopwatch.h>

#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <fstream>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <sstream>
#include <string>
#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

constexpr uint32_t max_parser_depth = 1000;
constexpr uint32_t max_parser_backtracks = 1000000;

/// One context with its candidates.
struct Case
{
    String context;
    std::vector<String> candidates;
    /// The kind of the query: where it is from.
    const char * kind = "";
};

/// A way to do the check.
class IMethod
{
public:
    virtual ~IMethod() = default;
    [[nodiscard]] virtual const char * name() const = 0;
    /// The text that is typed. The candidates that follow are checked against it.
    virtual void setContext(const String & context) = 0;
    /// Whether the context, a space and the candidate are a query or the beginning of one.
    [[nodiscard]] virtual bool check(const String & candidate) = 0;

    /// What the method tells about itself after a workload.
    virtual void printSummary() {}

    /// Whether the work is done in this thread, so that its time of the processor is the time of the method.
    [[nodiscard]] virtual bool worksInThisThread() const { return true; }

    /// A method that is slow for the candidates does every n-th context of the queries of the tests.
    [[nodiscard]] virtual size_t candidatesSampling() const { return 1; }

    /// A text is typed from its beginning; it is not longer than `capacity`.
    virtual void startTyping(size_t capacity) = 0;
    /// The next token is typed, with the whitespace before it. Whether the text is still a query or its beginning.
    [[nodiscard]] virtual bool type(std::string_view piece) = 0;
};

/// The parser is run on the tokens; whether it gets to the end of the text.
bool parseAndCheckEnd(Tokens & tokens, const char * end)
{
    IParser::Pos pos(tokens, max_parser_depth, max_parser_backtracks);
    ParserQuery parser(end, false, false);
    Expected expected;
    ASTPtr query;
    try
    {
        if (parser.parse(pos, query, expected))
            while (pos->type == TokenType::Semicolon)
                ++pos;
    }
    catch (const Exception &)
    {
        return false;
    }
    return tokens.max().isEnd();
}

/// The parser is run on the whole text for every candidate.
class Baseline : public IMethod
{
public:
    [[nodiscard]] const char * name() const override { return "baseline"; }

    void setContext(const String & context) override
    {
        text = context;
        text += ' ';
        context_size = text.size();
    }

    [[nodiscard]] bool check(const String & candidate) override
    {
        text.resize(context_size);
        text += candidate;
        return isQueryOrItsBeginning(text.data(), text.data() + text.size());
    }

    [[nodiscard]] static bool isQueryOrItsBeginning(const char * begin, const char * end)
    {
        Tokens tokens(begin, end);
        return parseAndCheckEnd(tokens, end);
    }

    void startTyping(size_t capacity) override
    {
        text.clear();
        text.reserve(capacity);
    }

    [[nodiscard]] bool type(std::string_view piece) override
    {
        text += piece;
        return isQueryOrItsBeginning(text.data(), text.data() + text.size());
    }

private:
    String text;
    size_t context_size = 0;
};

/// The results of the parsers are remembered and used again.
class Memoized : public IMethod
{
public:
    explicit Memoized(bool save_checkpoints_, bool clone_nodes_ = false) : save_checkpoints(save_checkpoints_)
    {
        memo.clone_nodes = clone_nodes_;
    }

    [[nodiscard]] const char * name() const override
    {
        if (memo.clone_nodes)
            return "memo+clone";
        return save_checkpoints ? "memo+state" : "memo";
    }

    void setContext(const String & context) override
    {
        reset(context.size() + 1 + max_candidate_size);
        text = context;
        text += ' ';
        context_size = text.size();

        tokens.emplace(text.data(), text.data() + text.size());
        tokens->memo = &memo;
        context_tokens = 0;
        lexToEnd();
        memo.save_checkpoints = save_checkpoints;
        (void)parseAndCheckEnd(*tokens, text.data() + text.size());

        /// What has looked at the end of the context is not valid when a candidate is there.
        memo.invalidateFrom(static_cast<uint32_t>(context_tokens));
        memo.is_trial = true;
        memo.save_checkpoints = false;
    }

    [[nodiscard]] bool check(const String & candidate) override
    {
        if (candidate.size() > max_candidate_size)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Too long candidate");
        text.resize(context_size);
        text += candidate;
        tokens->truncate(context_tokens, text.data() + text.size());
        memo.trial.clear();
        return parseAndCheckEnd(*tokens, text.data() + text.size());
    }

    void startTyping(size_t capacity) override
    {
        reset(capacity);
        tokens.emplace(text.data(), text.data());
        tokens->memo = &memo;
        context_tokens = 0;
    }

    [[nodiscard]] bool type(std::string_view piece) override
    {
        text += piece;
        /// The tokens that were typed before stay as they are, and what has looked at the end of the text is not valid.
        memo.invalidateFrom(static_cast<uint32_t>(context_tokens));
        tokens->truncate(context_tokens, text.data() + text.size());
        lexToEnd();
        memo.save_checkpoints = save_checkpoints;
        return parseAndCheckEnd(*tokens, text.data() + text.size());
    }

    void printSummary() override
    {
        printf("memo: %zu results taken from the memo, %zu not found there\n", memo.hits, memo.misses);
        memo.hits = 0;
        memo.misses = 0;
    }

private:
    static constexpr size_t max_candidate_size = 65536;

    void reset(size_t capacity)
    {
        tokens.reset();
        memo.base.clear();
        memo.trial.clear();
        memo.is_trial = false;
        text.clear();
        text.reserve(capacity);
    }

    /// Lexes the rest of the text, so that the parsers know where its end is, and counts its tokens.
    void lexToEnd()
    {
        while (!(*tokens)[context_tokens].isEnd())
            ++context_tokens;
        tokens->setMaxPos(0);
        memo.end_index = static_cast<uint32_t>(context_tokens);
    }

    /// Whether the state of the expression parser is saved in the memo as well.
    const bool save_checkpoints;
    String text;
    size_t context_size = 0;
    size_t context_tokens = 0;
    ParseMemo memo;
    std::optional<Tokens> tokens;
};

/// The parser runs on a fiber and is suspended when it needs a token after the end of the text.
class OnFiber : public IMethod
{
public:
    [[nodiscard]] const char * name() const override { return "fiber"; }

    /// A process is forked for every candidate.
    [[nodiscard]] size_t candidatesSampling() const override { return 100; }
    [[nodiscard]] bool worksInThisThread() const override { return !forked; }

    void setContext(const String & context) override
    {
        startTyping(context.size() + 1 + max_candidate_size);
        text = context;
        text += ' ';
        resume();
    }

    /// A suspended parser cannot be copied, so a child process goes on with the candidate.
    [[nodiscard]] bool check(const String & candidate) override
    {
        if (!needs_more_text)
            return false;
        if (candidate.size() > max_candidate_size)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Too long candidate");

        forked = true;
        int fds[2];
        if (0 != pipe(fds))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create a pipe");
        const pid_t pid = fork();
        if (pid < 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot fork");
        if (pid == 0)
        {
            text += candidate;
            resume();
            const char verdict = needs_more_text;
            (void)!write(fds[1], &verdict, 1);
            _exit(0);
        }
        close(fds[1]);
        char verdict = 0;
        (void)!read(fds[0], &verdict, 1);
        close(fds[0]);
        int status = 0;
        waitpid(pid, &status, 0);
        return verdict;
    }

    void startTyping(size_t capacity) override
    {
        forked = false;
        coroutine.reset();
        tokens.reset();
        text.clear();
        text.reserve(capacity);
        needs_more_text = false;

        tokens.emplace(text.data(), text.data());
        given_end = text.data();
        coroutine.emplace(stack, [this](auto suspend)
        {
            tokens->on_end_of_text = [this, &suspend]
            {
                if (given_end == text.data() + text.size())
                {
                    /// The parser has looked at the end of the text: the text is a query or its beginning.
                    /// It goes on from here when there is more text.
                    needs_more_text = true;
                    suspend();
                    needs_more_text = false;
                }
                given_end = text.data() + text.size();
                tokens->extendEnd(given_end);
                return true;
            };
            (void)parseAndCheckEnd(*tokens, text.data() + text.capacity());
            tokens->on_end_of_text = nullptr;
        });
    }

    [[nodiscard]] bool type(std::string_view piece) override
    {
        text += piece;
        resume();
        return needs_more_text;
    }

private:
    static constexpr size_t max_candidate_size = 65536;

    void resume()
    {
        if (*coroutine)
            coroutine->resume();
    }

    bool forked = false;
    String text;
    /// The end of the text that the lexer knows.
    const char * given_end = nullptr;
    bool needs_more_text = false;
    std::optional<Tokens> tokens;
    /// The parser is recursive: a deeply nested query needs a stack like the one of a thread.
    CoroutineStack stack{8 << 20};
    std::optional<StackfulCoroutine> coroutine;
};

/// The significant tokens of a text.
std::vector<Token> tokenize(const char * begin, const char * end)
{
    std::vector<Token> tokens;
    Lexer lexer(begin, end);
    for (Token token = lexer.nextToken(); !token.isEnd(); token = lexer.nextToken())
        if (token.isSignificant())
            tokens.push_back(token);
    return tokens;
}

/// Whether the parser reads the whole text as one query without inline data.
bool isCompleteQuery(const char * begin, const char * end)
{
    Tokens tokens(begin, end);
    IParser::Pos pos(tokens, max_parser_depth, max_parser_backtracks);
    ParserQuery parser(end, false, false);
    Expected expected;
    ASTPtr query;
    try
    {
        if (!parser.parse(pos, query, expected) || !pos->isEnd())
            return false;
    }
    catch (const Exception &)
    {
        return false;
    }
    const auto * insert = query->as<ASTInsertQuery>();
    if (const auto * explain = query->as<ASTExplainQuery>(); !insert && explain && explain->getExplainedQuery())
        insert = explain->getExplainedQuery()->as<ASTInsertQuery>();
    return !(insert && insert->data);
}

/// The queries of a file: the statements between semicolons that are complete queries.
void readQueries(const String & path, std::vector<String> & queries)
{
    std::ifstream in(path);
    std::stringstream buffer;
    buffer << in.rdbuf();
    const String content = buffer.str();
    const char * pos = content.data();
    const char * end = content.data() + content.size();

    while (pos < end)
    {
        Lexer lexer(pos, end);
        Token token = lexer.nextToken();
        while (!token.isEnd() && (!token.isSignificant() || token.type == TokenType::Semicolon))
            token = lexer.nextToken();
        if (token.isEnd() || token.isError())
            return;
        const char * statement_begin = token.begin;
        while (!token.isEnd() && token.type != TokenType::Semicolon)
        {
            if (token.isError())
                return;
            token = lexer.nextToken();
        }
        const char * statement_end = token.begin;
        if (statement_end - statement_begin <= 20000 && isCompleteQuery(statement_begin, statement_end))
            queries.emplace_back(statement_begin, statement_end);
        pos = statement_end;
    }
}

/// Long queries of the shapes that the corpus of tests has few of.
std::vector<std::pair<const char *, String>> generateLongQueries()
{
    std::vector<std::pair<const char *, String>> res;

    {
        String query = "SELECT ";
        for (size_t i = 0; i < 450; ++i)
            query += "sum(a + " + std::to_string(i) + ") AS s" + std::to_string(i) + ", ";
        query += "count() FROM t WHERE a IN (1, 2) AND b LIKE 'x%' GROUP BY a ORDER BY a";
        res.emplace_back("long SELECT list", std::move(query));
    }
    {
        String query = "SELECT a FROM t WHERE c0 = 0";
        for (size_t i = 1; i < 450; ++i)
            query += " AND c" + std::to_string(i) + " = " + std::to_string(i);
        res.emplace_back("long AND chain", std::move(query));
    }
    {
        String query = "SELECT a FROM t WHERE x IN (0";
        for (size_t i = 1; i < 1500; ++i)
            query += ", " + std::to_string(i);
        query += ") ORDER BY a";
        res.emplace_back("long IN list", std::move(query));
    }
    {
        String query;
        for (size_t i = 0; i < 40; ++i)
            query += "SELECT a + " + std::to_string(i) + " AS a, concat(b, 'x') AS b FROM (";
        query += "SELECT number AS a, toString(number) AS b FROM numbers(10)";
        for (size_t i = 0; i < 40; ++i)
            query += ") WHERE a > " + std::to_string(i);
        res.emplace_back("nested subqueries", std::move(query));
    }
    {
        String query = "SELECT t0.a FROM t0";
        for (size_t i = 1; i < 120; ++i)
            query += " INNER JOIN t" + std::to_string(i) + " ON t" + std::to_string(i) + ".a = t" + std::to_string(i - 1) + ".a AND t" + std::to_string(i) + ".b > 0";
        res.emplace_back("many JOINs", std::move(query));
    }
    {
        String query = "SELECT 0 AS x";
        for (size_t i = 1; i < 250; ++i)
            query += " UNION ALL SELECT " + std::to_string(i) + " AS x";
        res.emplace_back("many UNION ALL", std::move(query));
    }
    {
        String query = "CREATE TABLE t (c0 UInt64";
        for (size_t i = 1; i < 300; ++i)
            query += ", c" + std::to_string(i) + " Nullable(String) DEFAULT 'x'";
        query += ") ENGINE = MergeTree ORDER BY c0";
        res.emplace_back("wide CREATE TABLE", std::move(query));
    }
    return res;
}

struct Stats
{
    size_t checks = 0;
    size_t accepted = 0;
    size_t disagreements = 0;
    UInt64 nanoseconds = 0;
};

/// The time of the processor that this thread has used: the machine is shared, and the time by the clock has
/// the waiting for the processor in it. A method that does its work in other processes is measured by the clock.
UInt64 threadCPUNanoseconds()
{
    timespec ts{};
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
    return static_cast<UInt64>(ts.tv_sec) * 1000000000ULL + static_cast<UInt64>(ts.tv_nsec);
}

const char * sizeBucket(size_t size)
{
    if (size < 100)
        return "<100 B";
    if (size < 1000)
        return "<1 KB";
    if (size < 10000)
        return "<10 KB";
    return ">=10 KB";
}

}

int main(int argc, char ** argv)
{
    if (argc < 4)
    {
        fprintf(stderr, "Usage: %s <candidates per context> <all|method,method...> <files with queries...>\n", argv[0]);
        return 1;
    }
    const size_t candidates_per_context = std::stoul(argv[1]);
    const String wanted = String(argv[2]) == "all" ? String() : String(",") + argv[2] + ",";

    std::vector<std::pair<const char *, String>> queries;
    {
        std::vector<String> from_files;
        for (int arg = 3; arg < argc; ++arg)
            readQueries(argv[arg], from_files);
        for (auto & query : from_files)
            queries.emplace_back("tests", std::move(query));
        for (auto & query : generateLongQueries())
        {
            if (!isCompleteQuery(query.second.data(), query.second.data() + query.second.size()))
            {
                fprintf(stderr, "The generated query '%s' is not parsed\n", query.first);
                return 1;
            }
            queries.push_back(std::move(query));
        }
    }

    /// The vocabulary of the candidates: the tokens of the corpus.
    std::vector<String> vocabulary;
    for (const auto & [kind, query] : queries)
        for (const auto & token : tokenize(query.data(), query.data() + query.size()))
            if (vocabulary.size() < 100000 && token.size() <= 40)
                vocabulary.emplace_back(token.begin, token.end);

    /// The cases: the beginnings of the queries at the ends of their tokens, at most 20 for a query, with the
    /// token that does follow and random ones as the candidates.
    std::mt19937 rng(42);
    std::vector<Case> cases;
    for (const auto & [kind, query] : queries)
    {
        const auto tokens = tokenize(query.data(), query.data() + query.size());
        if (tokens.size() < 2)
            continue;
        const size_t positions = std::min<size_t>(20, tokens.size() - 1);
        for (size_t i = 0; i < positions; ++i)
        {
            /// The last positions are always there: the cost is the largest at the end of a query.
            const size_t k = tokens.size() - 1 - i * (tokens.size() - 1) / positions;
            Case one;
            one.kind = kind;
            one.context.assign(query.data(), tokens[k - 1].end);
            one.candidates.emplace_back(tokens[k].begin, tokens[k].end);
            while (one.candidates.size() < candidates_per_context)
                one.candidates.push_back(vocabulary[rng() % vocabulary.size()]);
            cases.push_back(std::move(one));
        }
    }

    std::vector<std::unique_ptr<IMethod>> methods;
    auto add = [&](std::unique_ptr<IMethod> method)
    {
        if (wanted.empty() || String(method->name()) == "baseline" || wanted.contains(String(",") + method->name() + ","))
            methods.push_back(std::move(method));
    };
    add(std::make_unique<Baseline>());
    add(std::make_unique<Memoized>(false));
    add(std::make_unique<Memoized>(true));
    /// The same with a copy of every node that is taken from the memo.
    add(std::make_unique<Memoized>(true, true));
    add(std::make_unique<OnFiber>());

    /// The verdicts of the baseline are what the other methods are compared with.
    std::vector<std::vector<char>> expected_verdicts(cases.size());

    printf("queries: %zu, contexts: %zu, candidates per context: %zu\n\n", queries.size(), cases.size(), candidates_per_context);
    printf("%-10s %-20s %-8s %10s %10s %14s %12s\n", "method", "queries", "context", "checks", "accepted", "ns per check", "differ");

    for (const auto & method : methods)
    {
        std::map<std::pair<String, String>, Stats> stats;
        for (size_t i = 0; i < cases.size(); ++i)
        {
            const Case & one = cases[i];
            if (method->candidatesSampling() > 1 && String(one.kind) == "tests" && i % method->candidatesSampling() != 0)
                continue;
            Stats & stat = stats[{one.kind, sizeBucket(one.context.size())}];

            Stopwatch watch;
            const UInt64 cpu_before = threadCPUNanoseconds();
            method->setContext(one.context);
            std::vector<char> verdicts;
            verdicts.reserve(one.candidates.size());
            for (const auto & candidate : one.candidates)
                verdicts.push_back(method->check(candidate));
            stat.nanoseconds += method->worksInThisThread() ? threadCPUNanoseconds() - cpu_before : watch.elapsedNanoseconds();

            stat.checks += verdicts.size();
            for (size_t j = 0; j < verdicts.size(); ++j)
            {
                stat.accepted += verdicts[j];
                if (!expected_verdicts[i].empty() && expected_verdicts[i][j] != verdicts[j])
                {
                    if (stat.disagreements < 3)
                        fprintf(stderr, "%s differs from the baseline (%d instead of %d): ...%s | %s\n", method->name(), int(verdicts[j]), int(expected_verdicts[i][j]),
                            one.context.substr(one.context.size() > 80 ? one.context.size() - 80 : 0).c_str(), one.candidates[j].c_str());
                    ++stat.disagreements;
                }
            }
            if (expected_verdicts[i].empty())
                expected_verdicts[i] = std::move(verdicts);
        }

        for (const auto & [key, stat] : stats)
            printf("%-10s %-20s %-8s %10zu %10zu %14.0f %12zu\n", method->name(), key.first.c_str(), key.second.c_str(),
                stat.checks, stat.accepted, static_cast<double>(stat.nanoseconds) / static_cast<double>(stat.checks), stat.disagreements);
        method->printSummary();
        printf("\n");
    }

    /// Typing: every query is typed token by token. The queries of the tests are sampled, the long ones are all typed.
    printf("%-10s %-20s %-8s %10s %10s %14s %12s\n", "method", "queries", "query", "tokens", "accepted", "ns per token", "differ");
    for (const auto & method : methods)
    {
        std::map<std::pair<String, String>, Stats> stats;
        size_t number = 0;
        for (const auto & [kind, query] : queries)
        {
            ++number;
            if (String(kind) == "tests" && number % 10 != 0)
                continue;
            const auto tokens = tokenize(query.data(), query.data() + query.size());
            Stats & stat = stats[{kind, sizeBucket(query.size())}];

            const UInt64 cpu_before = threadCPUNanoseconds();
            method->startTyping(query.size() + 1);
            const char * typed = query.data();
            for (const auto & token : tokens)
            {
                stat.accepted += method->type(std::string_view(typed, token.end));
                typed = token.end;
            }
            stat.nanoseconds += threadCPUNanoseconds() - cpu_before;
            stat.checks += tokens.size();
            /// Every beginning of a query is the beginning of a query.
            stat.disagreements = stat.checks - stat.accepted;
        }
        for (const auto & [key, stat] : stats)
            printf("%-10s %-20s %-8s %10zu %10zu %14.0f %12zu\n", method->name(), key.first.c_str(), key.second.c_str(),
                stat.checks, stat.accepted, static_cast<double>(stat.nanoseconds) / static_cast<double>(stat.checks), stat.disagreements);
        method->printSummary();
        printf("\n");
    }
    return 0;
}
