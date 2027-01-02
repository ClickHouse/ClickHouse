#include <Parsers/ParserCreateHandlerQuery.h>

#include <Parsers/ASTCreateHandlerQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTQueryWithOnCluster.h>
#include <Common/StringUtils.h>
#include <Poco/String.h>

#include <unordered_set>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>


namespace DB
{

namespace
{

bool parseMethods(IParser::Pos & pos, Expected & expected, Strings & methods)
{
    if (!ParserToken(TokenType::OpeningRoundBracket).ignore(pos, expected))
        return false;

    static const UnorderedSetWithMemoryTracking<String> allowed_methods = {"GET", "POST", "PUT", "DELETE", "QUERY"};

    while (true)
    {
        ASTPtr method_ast;
        ParserIdentifier method_p;
        if (!method_p.parse(pos, method_ast, expected))
            return false;

        String method = Poco::toUpper(getIdentifierName(method_ast));
        if (!allowed_methods.contains(method))
            return false;

        methods.push_back(method);

        if (ParserToken(TokenType::Comma).ignore(pos, expected))
            continue;
        break;
    }

    return ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected);
}

}

bool ParserCreateHandlerQuery::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserKeyword s_create(Keyword::CREATE);
    ParserKeyword s_alter(Keyword::ALTER);
    ParserKeyword s_handler(Keyword::HANDLER);
    ParserKeyword s_if_not_exists(Keyword::IF_NOT_EXISTS);
    ParserKeyword s_on(Keyword::ON);
    ParserKeyword s_protocol(Keyword::PROTOCOL);
    ParserKeyword s_any(Keyword::ANY);
    ParserKeyword s_url(Keyword::URL);
    ParserKeyword s_prefix(Keyword::PREFIX);
    ParserKeyword s_regexp(Keyword::REGEXP);
    ParserKeyword s_methods(Keyword::METHODS);
    ParserKeyword s_type(Keyword::TYPE);
    ParserKeyword s_as(Keyword::AS);

    ParserIdentifier name_p;
    ParserStringLiteral string_literal_p;

    bool is_alter = false;
    if (s_create.ignore(pos, expected))
        is_alter = false;
    else if (s_alter.ignore(pos, expected))
        is_alter = true;
    else
        return false;

    if (!s_handler.ignore(pos, expected))
        return false;

    auto query = make_intrusive<ASTCreateHandlerQuery>();
    query->is_alter = is_alter;

    if (!is_alter && s_if_not_exists.ignore(pos, expected))
        query->if_not_exists = true;

    ASTPtr name_ast;
    if (!name_p.parse(pos, name_ast, expected))
        return false;
    query->handler_name = getIdentifierName(name_ast);

    if (s_on.ignore(pos, expected))
    {
        String cluster_str;
        if (!ASTQueryWithOnCluster::parse(pos, cluster_str, expected))
            return false;
        query->cluster = std::move(cluster_str);
    }

    if (s_protocol.ignore(pos, expected))
    {
        /// PROTOCOL ANY resets the handler to the default "active on all HTTP endpoints" behavior.
        /// A composable protocol literally named "any" can still be referenced with back quotes.
        if (s_any.ignore(pos, expected))
        {
            query->reset_protocol = true;
        }
        else
        {
            ASTPtr protocol_ast;
            if (!name_p.parse(pos, protocol_ast, expected))
                return false;
            query->protocol = getIdentifierName(protocol_ast);
        }
    }

    if (s_url.ignore(pos, expected))
    {
        if (s_prefix.ignore(pos, expected))
            query->url_match_type = ASTCreateHandlerQuery::URLMatchType::Prefix;
        else if (s_regexp.ignore(pos, expected))
            query->url_match_type = ASTCreateHandlerQuery::URLMatchType::Regexp;
        else
            query->url_match_type = ASTCreateHandlerQuery::URLMatchType::Exact;

        ASTPtr url_ast;
        if (!string_literal_p.parse(pos, url_ast, expected))
            return false;
        query->url = url_ast->as<ASTLiteral &>().value.safeGet<String>();
        query->has_url = true;
    }

    if (s_methods.ignore(pos, expected))
    {
        Strings methods;
        if (!parseMethods(pos, expected, methods))
            return false;
        query->methods = std::move(methods);
    }

    if (s_type.ignore(pos, expected))
    {
        ASTPtr type_ast;
        if (!name_p.parse(pos, type_ast, expected))
            return false;
        query->handler_type = Poco::toLower(getIdentifierName(type_ast));
    }

    ASTPtr sql_security;
    if (ParserSQLSecurity().parse(pos, sql_security, expected))
        query->set(query->sql_security, sql_security);

    if (s_as.ignore(pos, expected))
    {
        ParserQuery query_p(end);
        ASTPtr inner_query;

        /// Parse the inner query directly. `ParserQuery` already accepts `SELECT` queries that begin with a
        /// parenthesis - in particular `UNION`/`INTERSECT`/`EXCEPT`, which are formatted with parenthesized
        /// operands like `(SELECT ...) EXCEPT (SELECT ...)`. So a leading parenthesis must not be stripped up
        /// front as a disambiguation wrapper, otherwise only the first operand would be consumed and the rest
        /// of the query left dangling - which also broke the format/parse round-trip for such handlers.
        if (!query_p.parse(pos, inner_query, expected))
        {
            /// Fall back to a single pair of wrapping parentheses for query kinds that `ParserQuery` does not
            /// accept inside parentheses on their own (for example `AS (SHOW DATABASES)`).
            if (!ParserToken(TokenType::OpeningRoundBracket).ignore(pos, expected))
                return false;
            if (!query_p.parse(pos, inner_query, expected))
                return false;
            if (!ParserToken(TokenType::ClosingRoundBracket).ignore(pos, expected))
                return false;
        }

        query->set(query->query, inner_query);
    }

    /// URL is mandatory for CREATE.
    if (!is_alter && !query->has_url)
        return false;

    node = query;
    return true;
}

MapWithMemoryTracking<String, Documentation> ParserCreateHandlerQuery::getDocumentation() const
{
    MapWithMemoryTracking<String, Documentation> documentation;

    documentation["CREATE HANDLER"] =
    {
        .description = R"DOCS_MD(
Creates a custom HTTP handler defined from SQL, without editing the server configuration file. SQL-defined handlers are an alternative to the configuration-based [HTTP interface handlers](/concepts/features/interfaces/http).

## Syntax {#syntax}

```sql
CREATE HANDLER [IF NOT EXISTS] name [ON CLUSTER cluster]
[PROTOCOL protocol_name|ANY]
URL [PREFIX|REGEXP] '/path'
[METHODS (GET, POST)]
[TYPE query]
[DEFINER = { user | CURRENT_USER }] [SQL SECURITY { DEFINER | INVOKER | NONE }]
AS [SELECT|INSERT|...] ...
```

Creates a handler with a specified `name`. The name is used for managing handlers with SQL queries, for diagnostic messages, and for ordering handlers.

## Clauses {#clauses}

- `PROTOCOL` — optional. If a protocol name is specified, the handler is active only for the specified [composable protocol](/concepts/features/configuration/server-config/composable-protocols). Otherwise, the handler is active on all HTTP endpoints: the built-in `http`/`https` ports and every HTTP-type [composable protocol](/concepts/features/configuration/server-config/composable-protocols) listener. `PROTOCOL ANY` explicitly selects the latter default behavior; in `ALTER HANDLER` it removes a previously set protocol restriction. A protocol literally named `any` can be referenced with back quotes: ``PROTOCOL `any` ``.
- `URL` — mandatory. Can be in the form of an exact URL, a `URL PREFIX`, or a `URL REGEXP`. For exact URLs and prefixes, ambiguity is checked at creation/alter time and an exception is thrown if there is ambiguity. For regexp, ambiguity cannot be checked. The URL is matched without the `?` query string and the `#` fragment identifier. A `URL PREFIX` is matched as a base path, on a path-segment boundary — the same semantics as the `url_prefix` rule of [configuration-defined handlers](/concepts/features/interfaces/http): `URL PREFIX '/api/v1'` matches `/api/v1`, `/api/v1/` and `/api/v1/write`, but not `/api/v1beta`. A trailing `/` in the prefix is ignored, so `'/api/v1/'` and `'/api/v1'` behave the same. A `URL REGEXP` is anchored: it has to match the whole path, so `URL REGEXP '/users/(?P<id>\d+)'` matches `/users/42` but not `/users/42/roles` (write `'/users/(?P<id>\d+).*'` to match the whole subtree).
- `METHODS` — optional. The list of allowed HTTP methods. By default, it is only `GET`. The supported methods are `GET`, `POST`, `PUT`, `DELETE` and `QUERY`. The mutating methods `POST`, `PUT` and `DELETE` are allowed to run modifying queries; the safe methods such as `GET`, `HEAD` and `QUERY` are always executed in `readonly` mode. Consequently, a handler whose query modifies data (for example `INSERT` or DDL) must allow at least one mutating method - creating such a handler with only read-only methods (for example the default `GET`) throws an exception. Queries whose side effects survive the `readonly` mode are a special case: `BACKUP` and `RESTORE` have durable side effects, the session-mutating statements `SET`, `SET ROLE`, `USE`, `BEGIN TRANSACTION`, `COMMIT`, `ROLLBACK` and `SET TRANSACTION SNAPSHOT` change session or transaction state that persists across requests when `session_id` is in use, and `CREATE TEMPORARY TABLE` / `CREATE TEMPORARY VIEW` create an object living in the session - yet the `readonly` mode of safe methods blocks none of them, except `SET ROLE` and `SET DEFAULT ROLE`, which it blocks while `access_control_improvements.readonly_restricts_set_role` is enabled (the default); the handler restriction does not depend on that setting and applies either way. Mutations of an *existing* temporary table are equally unblocked by the `readonly` mode, so queries that may target one are treated the same way: an `INSERT` whose target table is not qualified with a database (an unqualified name may resolve to a session temporary table), a `DROP TEMPORARY TABLE`, a `DROP TABLE` / `TRUNCATE TABLE` of a table not qualified with a database, and an `ALTER` of a table not qualified with a database (`ALTER TEMPORARY TABLE` is the same statement). A database-qualified target can never be a temporary table, so such queries are not subject to this rule. HTTP requires safe methods to be side-effect-free (a handler declared for `GET` is also served for `HEAD`, where the response body is suppressed and the effect would be invisible). So a handler running such a query must list *only* mutating methods - creating or altering it to include a safe method throws an exception. Composite statements are looked through: for `statement1 PARALLEL WITH statement2 ...` and `EXECUTE AS <user> <statement>` the rules above apply to the wrapped statements, because they are the ones that run (each under a copy of the handler's context, which keeps the `readonly` mode). A bare `EXECUTE AS <user>` makes the whole session run as another user, so it counts as session-mutating itself. In addition, any `EXECUTE AS` handler - bare or wrapping a statement - must allow at least one mutating method: impersonation needs the `IMPERSONATE` privilege, which the `readonly` mode of safe methods denies.
- `TYPE` — optional. The only supported type for now is `query`.
- `DEFINER` and `SQL SECURITY` — optional. Which user the query runs as, see [SQL security](#sql-security).
- `AS` — the SQL query that will be invoked by this handler. The query can be parameterized. The query is checked against the privileges of the user who creates or alters the handler, see [SQL security](#sql-security). If that user has full access, the query is only parsed, and the tables it references can be missing at the time of the handler creation. The `FORMAT` and similar clauses belong to the query, not to the whole `CREATE`/`ALTER` statement. The query can be put in parentheses for disambiguation. An `INSERT` query must not contain inline data after the `VALUES` or `FORMAT` clause - creating or altering such a handler throws an exception, because the inline payload cannot be preserved in the handler definition; the data is expected to be provided in the HTTP body (or computed by an `INSERT ... SELECT`). A request to a handler whose query reads the body - an `INSERT` taking its data from the body, or a query using the `_request_body` parameter - must declare its length: a non-chunked request without a `Content-Length` header is answered with `411 Length Required`, because the body would otherwise be read until end of stream and a dropped connection would be accepted as a complete request. Every method of such a handler must also carry a request body - creating it with a method without a body in the `METHODS` clause (for example the default `GET`) throws an exception, because such a method never supplies a request body and the query would silently read an empty one. For a query using `_request_body` the body-carrying methods are `POST`, `PUT`, `DELETE` and `QUERY`; an `INSERT` taking its data from the body also writes, so it requires only mutating methods (`POST`, `PUT` or `DELETE`) - `QUERY` always runs in `readonly` mode; a declared `GET` is served for `HEAD` too, so mixing safe and body-carrying methods would keep those invocations reachable. An `INSERT ... SELECT` does not read the body (its data comes from the `SELECT`), so it is not subject to these requirements - unless its `SELECT` reads from the `input` table function, which is fed from the request body. A body-reading `INSERT` must be the handler's own query: `EXECUTE AS` and `PARALLEL WITH` run the statements they wrap without the request body, so wrapping one in them is rejected at creation instead of silently discarding every upload. A body-reading query also must not use the `_request_body` parameter: there is a single request body, and binding `_request_body` consumes it before the query reads its input data, so such a handler is rejected at creation instead of silently losing every upload - use either the query's own body input or `_request_body`, not both. Handlers that do not read the body have no such requirement; the body of a request to such a handler is ignored. The body is appended to the handler's query only as the data of an `INSERT` (or of the `input` table function); it is never appended to any other query, including one that reads it through the `_request_body` parameter, so the request body can never extend the handler's SQL. The stored query text is re-parsed by the server whenever the handler is reloaded or invoked, with unlimited parser depth and backtracks and with a size limit that always fits the text. So a handler created in a session with a raised `max_parser_depth`, `max_parser_backtracks` or `max_query_size` stays loadable and invokable under ordinary limits, and a request cannot lower those limits for the handler's query. The stored text is also always parsed as ClickHouse SQL, whatever `dialect` the request asks for, so a request cannot make the handler's query unparsable by switching the dialect; only the request-controlled construction snippets (`select`/`filter`/`order`/`page`) follow the request's settings. Both guarantees hold one hop away as well: when the handler's query reads from `remote()` or a `Distributed` table, or issues an `ON CLUSTER` statement, the SQL that the other hosts re-parse is formatted by the server, so it is parsed there as ClickHouse SQL and without the invoking request's `max_query_size` too.

## Priority {#priority}

Handlers defined in the server configuration have priority over SQL-defined handlers. SQL-defined handlers are matched in the lexicographical order of their names.

## Parameters {#parameters}

Query parameters for parameterized queries are supplied, just as with configuration-defined handlers, from:

- HTTP URL parameters in the query string, using the `param_<name>` convention (for example `?param_id=42` binds `{id:Type}`);
- named capture groups in a `URL REGEXP` (for example `URL REGEXP '/users/(?P<id>\d+)'` binds `{id:Type}`);
- form fields of the request body, for a handler whose query declares parameters: an `application/x-www-form-urlencoded` body (for example `curl -d 'param_id=42'`) and the fields of a `multipart/form-data` body bind `{name:Type}` parameters the same way as URL parameters, on the body-carrying methods `POST`, `PUT` and `DELETE`. A parameter present both in the URL and in the body takes its value from the URL. A body parsed as a form is consumed by the handler layer: it is not fed to the query as `INSERT` data. A handler whose only body use is `_request_body` gets the raw body instead of form parsing; a handler that declares `_request_body` alongside other parameters gets both - a copy of the raw, unparsed body is preserved in `_request_body` (subject to `http_max_request_param_data_size`) before the body is parsed as a form. `_request_body` cannot be passed in the URL (as `_request_body` or `param__request_body`): this is rejected with an exception. A `_request_body` set in a named session (`SET param__request_body = ...`) is ignored as well. It is bound from the request body, unless the `URL REGEXP` has a named capture group `_request_body` - then it is bound from that capture, and the handler does not read the request body for it (so such a handler may use the safe methods and does not require `Content-Length`).

Standard ClickHouse HTTP headers (such as `X-ClickHouse-Database`, `X-ClickHouse-User`, `X-ClickHouse-Key`) are honored as usual when invoking a handler, except for a handler with `SQL SECURITY DEFINER` or `NONE` (see [SQL security](#sql-security)).

The functions [`currentHandler`](/reference/functions/regular-functions/other-functions#currentHandler) and [`currentRequestURL`](/reference/functions/regular-functions/other-functions#currentRequestURL) can be used to customize query behavior depending on the invoked handler and request URL.

## Access control {#access-control}

`CREATE HANDLER`, `DROP HANDLER` and `ALTER HANDLER` require the `CREATE HANDLER`, `DROP HANDLER` and `ALTER HANDLER` grants respectively. These privileges and `SHOW HANDLERS` form the `HANDLER ADMIN` privilege group; they are not part of the `CREATE`, `ALTER` and `DROP` privilege groups.

Reading the [`system.handlers`](/reference/system-tables/handlers) table requires the `SHOW HANDLERS` grant. Secrets that may be embedded in a handler's query are masked there unless the user is additionally allowed to see secrets (see [`system.handlers`](/reference/system-tables/handlers)).

Invoking a handler does not require any separate grant, and authentication works in the usual way. By default, grants are checked as usual during the query invocation, see [SQL security](#sql-security).

## SQL security {#sql-security}

Like a [view](/reference/statements/create/view#sql_security), a handler runs its query as the user who requests it (`SQL SECURITY INVOKER`, the default), as a definer (`SQL SECURITY DEFINER` with `DEFINER = user`, or `DEFINER = CURRENT_USER`, which is the default definer), or without a user (`SQL SECURITY NONE`). A definer other than the current user requires the `SET DEFINER` grant on that user, and `SQL SECURITY NONE` requires the `ALLOW SQL SECURITY NONE` grant. There is no grant to invoke a handler, so a handler with `SQL SECURITY DEFINER` runs its query with the privileges of the definer for every authenticated user who requests its URL.

The query is checked against the privileges of the user who creates or alters the handler, unless that user has full access (all privileges with the grant option; the named collection privileges are not required, except the use of all named collections for `SQL SECURITY NONE`):
- if the handler runs as this user (`DEFINER = CURRENT_USER`), a `SELECT` without query parameters is analyzed as the `SELECT` of a view is, and other queries are checked when they run;
- otherwise, the query must be a `SELECT` without query parameters and without a `SETTINGS` clause, stored from a session without temporary tables, and the user must be allowed to run it.

In such a query, and in every query of a handler with `SQL SECURITY DEFINER` or `NONE`, the table names are qualified with the current database at the time of the creation, as for a view. SQL user-defined functions are replaced with their definitions. `ALTER HANDLER` checks the resulting handler the same way, and also requires the grants for a stored `DEFINER` or `SQL SECURITY NONE`. The definer of an ephemeral user, for example an LDAP user, is stored as a copy named `<user>:definer`, so to alter its own handler such a user repeats `DEFINER = CURRENT_USER`. A user cannot be dropped while it is the definer of a handler.

A handler with `SQL SECURITY DEFINER` or `NONE` can run only `SELECT` queries and `INSERT` queries into a table, possibly combined with `PARALLEL WITH`. A request to it can only bind query parameters and choose the output format (`default_format`, `output_format` or the `X-ClickHouse-Format` header): a request with other settings, `filter`, `role`, `session_id`, `query_id`, `quota_key`, external tables, or the `X-ClickHouse-Database`, `X-ClickHouse-Query-Id` or `X-ClickHouse-Quota` header is rejected. The settings of the definer's profile apply, together with the `readonly` restriction of the requesting user, and names that are not qualified resolve in the default database of the definer; for `NONE`, the server's `system_profile` and `default_database` take the place of the definer's. Its query cannot change `readonly` or the settings profile, and such a handler cannot be created or altered in a session with temporary tables. In a handler with `SQL SECURITY DEFINER`, `currentUser` returns the definer and `authenticatedUser` returns the user who requested the handler.

With `ON CLUSTER`, unless it is ignored (see [Storage](#storage)), `DEFINER` and `SQL SECURITY` cannot be used, and `CREATE HANDLER` or `ALTER HANDLER` requires a user with full access.

## Storage {#storage}

Handlers are saved in a storage, which can be a local or Keeper storage, similarly to [named collections](/concepts/features/configuration/server-config/named-collections), configured in the `query_rules_storage` section of the configuration file:

```xml
<query_rules_storage>
    <type>local</type> <!-- or zookeeper -->
    <path>/var/lib/clickhouse/handlers/</path>
</query_rules_storage>
```

With Keeper storage, handlers are kept in sync across all replicas automatically, so an explicit `ON CLUSTER` clause is redundant and would make every replica try to create the same handler. Enable the `ignore_on_cluster_for_replicated_handler_queries` setting to make `CREATE`, `ALTER` and `DROP HANDLER` ignore `ON CLUSTER` when the storage is replicated, mirroring `ignore_on_cluster_for_replicated_named_collections_queries`.

## ALTER HANDLER {#alter-handler}

```sql
ALTER HANDLER name [ON CLUSTER cluster]
[PROTOCOL protocol_name|ANY]
[URL [PREFIX|REGEXP] '/path']
[METHODS (GET, POST)]
[TYPE query]
[DEFINER = { user | CURRENT_USER }] [SQL SECURITY { DEFINER | INVOKER | NONE }]
[AS SELECT ...]
```

Replaces the handler with a new one. The `ALTER` query can include only a subset of clauses, e.g., it can be used to only change the URL or the query. The unspecified clauses keep their previous values. `PROTOCOL ANY` removes an existing protocol restriction, making the handler active on all HTTP endpoints again.

## DROP HANDLER {#drop-handler}

```sql
DROP HANDLER [IF EXISTS] name [ON CLUSTER cluster]
```

Drops the handler with the specified name.

## Introspection {#introspection}

The [`system.handlers`](/reference/system-tables/handlers) table lists all SQL-defined handlers. The [`system.query_log`](/reference/system-tables/query_log) table records the handler name and the HTTP request path (without the query string) of each query in the `http_handler_name` and `http_request_url` columns.

## Backup and restore {#backup-and-restore}

Handlers are included in a backup through the `system.handlers` table, as part of `BACKUP ALL`, `BACKUP DATABASE system` or explicitly:

```sql
BACKUP TABLE system.handlers TO Disk('backups', 'handlers.zip');
RESTORE TABLE system.handlers FROM Disk('backups', 'handlers.zip');
```

The backup keeps the `CREATE HANDLER` statement of every handler as it is stored, including the secrets in its query, like the definition of a table. With Keeper storage, `BACKUP ... ON CLUSTER` writes the same handlers for every replica sharing the storage, and during `RESTORE ... ON CLUSTER` one replica restores the handlers that the backup holds for all the replicas sharing the storage, while the other replicas pick them up from Keeper. If the backup was taken from hosts with local storages and holds different definitions of the same handler for different hosts, restoring it into a shared storage is refused.

Restoring handlers requires the `CREATE HANDLER` grant, and every handler in the backup is checked against the user who restores it in the same way as if that user created it, including the grants for its `DEFINER` and `SQL SECURITY`, and the `readonly` and `allow_ddl` settings; the definer is not required to exist, because users are restored on their own. `RESTORE ... ON CLUSTER` of handlers requires a user with full access, like `CREATE HANDLER ... ON CLUSTER`, and if the backup holds a handler with `SQL SECURITY NONE`, also the `NAMED COLLECTION` grant, because the query of such a handler can use any named collection.

The `create_handler` setting of `RESTORE` selects what happens to a handler that already exists:
- `'if-not-exists'` (the default) keeps the existing handler;
- `'create'` fails the restore;
- `'replace'` gives the existing handler the definition from the backup, as `ALTER HANDLER` would, and additionally requires the `ALTER HANDLER` grant.

A restored handler must not be ambiguous with a different existing handler, as for `CREATE HANDLER`. Handlers are restored together with the data of tables, so they are skipped with `structure_only` or `restore_table_data = 0`.

## Example {#example}

```sql
CREATE HANDLER my_handler URL '/my_handler' AS SELECT version();
```

```bash
$ curl 'http://localhost:8123/my_handler'
```

A parameterized handler with a regexp URL:

```sql
CREATE HANDLER get_user URL REGEXP '/users/(?P<id>\d+)' AS SELECT * FROM users WHERE id = {id:UInt64};
```

```bash
$ curl 'http://localhost:8123/users/42'
```

## Related statements {#related-statements}

`CREATE HANDLER` is part of the `CREATE` statement family and is related to `ALTER` and `DROP`.
)DOCS_MD",
        .syntax = R"(
CREATE HANDLER [IF NOT EXISTS] name [ON CLUSTER cluster]
[PROTOCOL protocol_name|ANY]
URL [PREFIX|REGEXP] '/path'
[METHODS (GET, POST)]
[TYPE query]
[DEFINER = { user | CURRENT_USER }] [SQL SECURITY { DEFINER | INVOKER | NONE }]
AS [SELECT|INSERT|...] ...
)",
        .parent = "CREATE",
        .related = {"ALTER", "DROP"},
    };

    return documentation;
}

}
