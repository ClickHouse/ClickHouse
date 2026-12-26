#include <Frontend.h>

#if USE_SILK

#include <Common/Exception.h>
#include <Common/ThreadPool.h>
#include <Common/logger_useful.h>

#include <Core/Defines.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/Lexer.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>

#include <Poco/Net/SocketAddress.h>

#include <silk/fibers/fiber.h>

#include <algorithm>
#include <cctype>
#include <chrono>

#if USE_SSL
#include <Poco/Net/Context.h>
#endif


namespace DB
{
namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
    extern const int TOO_DEEP_AST;
    extern const int TOO_DEEP_RECURSION;
    extern const int TOO_SLOW_PARSING;
}
}

namespace DB::Proxy
{

namespace
{

/// A `WITH` clause may introduce a `SELECT` or an `INSERT`, and `select` and `insert` may also be names within it
/// (`WITH 1 AS select, 1 + select AS x INSERT ...`), so the type of such a query is determined with the server's grammar.
String parseAndClassifyWithQuery(std::string_view query, bool is_prefix)
{
    const char * begin = query.data();
    const char * end = query.data() + query.size();
    ParserQuery parser(end);
    String error;
    ASTPtr ast = tryParseQuery(parser, begin, end, error, /*hilite=*/ false, "query", /*allow_multi_statements=*/ false,
        /*max_query_size=*/ 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS, /*skip_insignificant=*/ true);

    /// A query that the server would not parse, or a prefix that does not parse yet, has no known type.
    if (!ast)
        return "";

    if (const auto * insert = ast->as<ASTInsertQuery>())
    {
        /// Once the parser reached the inline data of an `INSERT`, the rest of a prefix cannot change the statement.
        if (is_prefix && !insert->data)
            return "";
        return "insert";
    }

    /// The rest of a prefix may still turn the query into a write.
    if (is_prefix)
        return "";

    if (ast->as<ASTSelectWithUnionQuery>() || ast->as<ASTSelectQuery>() || ast->as<ASTSelectIntersectExceptQuery>())
        return "select";
    return "other";
}

/// The parser is recursive, and the query comes from a client that is not authenticated yet. The parser bounds
/// its recursion with `checkStackSize`, which does nothing on the small stack of a fiber, where a deeply nested
/// expression would overflow the stack and terminate the proxy. So the query is parsed on a thread of the global pool,
/// with the stack and the stack check that the server parses queries with, while the fiber waits outside of
/// the cooperative scheduler.
String classifyWithQuery(std::string_view query, bool is_prefix)
{
    String result;
    std::exception_ptr exception;
    {
        silk::FiberScheduler::ThreadModeScope thread_mode;
        /// Joined before `result` and `exception` go out of scope.
        ThreadFromGlobalPool thread([&]
        {
            try
            {
                result = parseAndClassifyWithQuery(query, is_prefix);
            }
            catch (...)
            {
                exception = std::current_exception();
            }
        });
        thread.join();
    }

    try
    {
        if (exception)
            std::rethrow_exception(exception);
    }
    catch (const Exception & e)
    {
        /// A query that exceeds the limits of the parser is not parsed by the server either: its type is not known.
        if (e.code() != ErrorCodes::TOO_DEEP_RECURSION && e.code() != ErrorCodes::TOO_DEEP_AST && e.code() != ErrorCodes::TOO_SLOW_PARSING)
            throw;
        return "";
    }
    return result;
}

}

String classifyQuery(std::string_view query, bool is_prefix)
{
    /// Tokenized with the server's lexer, so that comments (nested, `--`, `//`, `#`) and literals
    /// are recognized exactly as the server does.
    Lexer lexer(query.data(), query.data() + query.size());
    auto next_significant = [&]
    {
        while (true)
        {
            Token token = lexer.nextToken();
            if (token.isSignificant())
                return token;
        }
    };

    /// A token reaching the end of a prefix may continue past it: `/` may start a comment, `INS` may be `INSERT`.
    auto is_cut = [&](const Token & token)
    {
        return is_prefix && (token.isEnd() || token.end == query.data() + query.size());
    };

    auto is_keyword = [](const Token & token, std::string_view keyword)
    {
        return token.type == TokenType::BareWord && token.size() == keyword.size()
            && std::equal(token.begin, token.end, keyword.begin(),
                [](char a, char b) { return std::tolower(static_cast<unsigned char>(a)) == b; });
    };

    const Token first = next_significant();
    if (is_cut(first))
        return "";
    if (is_keyword(first, "insert"))
        return "insert";

    if (is_keyword(first, "with"))
        return classifyWithQuery(query, is_prefix);

    if (!is_keyword(first, "select") && !is_keyword(first, "show") && !is_keyword(first, "describe")
        && !is_keyword(first, "desc") && !is_keyword(first, "explain") && !is_keyword(first, "exists"))
        return "other";

    /// A read query is not established by its first keyword alone: a read statement may be combined with a write
    /// into `statement1 PARALLEL WITH statement2`. Look at the rest of the query outside of brackets.
    size_t depth = 0;
    bool after_parallel = false;
    while (true)
    {
        const Token token = next_significant();
        if (token.isEnd() || token.isError() || is_cut(token))
            break;

        const bool parallel = depth == 0 && is_keyword(token, "parallel");
        if (token.type == TokenType::OpeningRoundBracket || token.type == TokenType::OpeningSquareBracket)
        {
            ++depth;
        }
        else if (token.type == TokenType::ClosingRoundBracket || token.type == TokenType::ClosingSquareBracket)
        {
            if (depth > 0)
                --depth;
        }
        else if (depth == 0 && after_parallel && is_keyword(token, "with"))
        {
            /// `parallel` may also be an ordinary identifier followed by a modifier that begins with `WITH`, such as
            /// `ORDER BY parallel WITH FILL` or `GROUP BY parallel WITH ROLLUP`. No statement begins with these words.
            const Token modifier = next_significant();
            if (is_cut(modifier))
                return "";
            if (!is_keyword(modifier, "fill") && !is_keyword(modifier, "ties") && !is_keyword(modifier, "rollup")
                && !is_keyword(modifier, "cube") && !is_keyword(modifier, "totals"))
                return "other";
        }
        after_parallel = parallel;
    }

    /// The rest of a prefix may still turn the query into a write.
    if (is_prefix)
        return "";
    return "select";
}

FiberSocket connectToBackend(const FrontendContext & ctx, Backend & backend, bool encrypt)
{
    if (encrypt && (ctx.listener.protocol == ListenerProtocol::MySQL || ctx.listener.protocol == ListenerProtocol::PostgreSQL))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Backend {} is secure, but the {} protocol negotiates TLS in-band and the proxy does not support "
            "a TLS backend leg for it", backend.name(), toString(ctx.listener.protocol));

    const UInt16 port = backendPortFor(ctx.listener.protocol, backend.config(), ctx.listener.port);

    const auto started = std::chrono::steady_clock::now();
    try
    {
        /// Inside the guarded section: a backend whose name stops resolving is failing like an unreachable one.
        const Poco::Net::SocketAddress address = resolveAddress(backend.config().host, port);

        FiberSocket socket;
        if (encrypt)
        {
#if USE_SSL
            /// The backend leg is a connection to the backend, so it announces - and, when
            /// `openSSL.client.extendedVerification` is not disabled, is verified against - the backend's own name.
            /// Reusing the name the client asked for (an HTTP `Host` header, a client SNI) would verify
            /// the backend against the proxy's public identity instead.
            /// A client certificate configured in `openSSL.client` is presented on every relayed connection, so the
            /// backend authenticates it as the certificate of each client; the guide requires that it is not mapped
            /// to any user (`ssl_certificates`) on the backends.
            socket = FiberSocket::connectTLS(
                address, ctx.config.connect_timeout_ms, ctx.client_tls_context, backend.config().host);
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Cannot connect to a secure backend: built without SSL support");
#endif
        }
        else
        {
            socket = FiberSocket::connect(address, ctx.config.connect_timeout_ms);
        }

        socket.setTimeouts(ctx.config.send_timeout_ms, ctx.config.send_timeout_ms);

        const double latency_ms = std::chrono::duration<double, std::milli>(
            std::chrono::steady_clock::now() - started).count();
        backend.reportConnectSuccess(port, latency_ms);
        return socket;
    }
    catch (...)
    {
        if (ctx.router.passiveMarkingDown())
            backend.reportConnectFailure(port, ctx.router.failuresToMarkDown());
        else
            backend.reportError();
        throw;
    }
}

RouteResult routeConnection(const FrontendContext & ctx, const RouteAttributes & attributes)
{
    RouteResult result;

    Router::Decision decision = ctx.router.route(attributes, ctx.listener);
    result.pool = decision.pool;
    result.backend = decision.backend;

    if (!decision.pool)
    {
        if (decision.dynamic_backends_exhausted)
            result.failure_reason = "a routing rule matched, but the limit of dynamic backends (`max_dynamic_backends`) is reached";
        else if (decision.user_unknown)
            result.failure_reason = "the user name is empty, but the routing rule to apply matches on it";
        else
            result.failure_reason = "no routing rule matched and the listener has no default pool";
        LOG_WARNING(ctx.log, "Cannot route {} connection (host='{}', user='{}', database='{}'): {}",
            toString(attributes.protocol), attributes.host, attributes.user, attributes.database, result.failure_reason);
        return result;
    }

    if (!decision.backend)
    {
        result.failure_reason = "all backends of pool '" + decision.pool->name() + "' are unavailable";
        LOG_WARNING(ctx.log, "Cannot route {} connection: {}", toString(attributes.protocol), result.failure_reason);
    }

    return result;
}

}

#endif
