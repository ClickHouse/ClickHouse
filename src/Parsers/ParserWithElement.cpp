#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier_fwd.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/IAST_fwd.h>
#include <Parsers/ParserWithElement.h>
#include <Common/MapWithMemoryTracking.h>


namespace DB
{
bool ParserWithElement::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserIdentifier s_ident;
    ParserKeyword s_as(Keyword::AS);
    ParserKeyword s_materialized(Keyword::MATERIALIZED);
    ParserKeyword s_not(Keyword::NOT);
    ParserKeyword s_using(Keyword::USING);
    ParserKeyword s_key(Keyword::KEY);
    ParserSubquery s_subquery;
    ParserAliasesExpressionList exp_list_for_aliases;
    ParserToken open_bracket(TokenType::OpeningRoundBracket);
    ParserToken close_bracket(TokenType::ClosingRoundBracket);

    auto old_pos = pos;

    // `select` (case-insensitive) as a bareword is disallowed as a CTE name
    // because it creates ambiguity with the SELECT keyword that follows the WITH clause.
    // This check must happen before the CTE/expression parsing below, because if CTE parsing
    // rejects `select` and falls through to the expression path, `WITH select AS foo` would be
    // silently reinterpreted as an expression alias instead of producing an error.
    if (ASTPtr ident; s_ident.parse(pos, ident, expected))
    {
        String name;
        if (tryGetIdentifierNameInto(ident, name)
            && old_pos->type == TokenType::BareWord
            && strcasecmp(name.c_str(), "select") == 0)
            return false;
    }
    pos = old_pos;

    // Trying to parse structure: identifier [(alias1, alias2, ...)] [USING KEY (key1, key2, ...)] AS (subquery)
    if (ASTPtr cte_name, aliases, key_columns;
        s_ident.parse(pos, cte_name, expected) &&
        (
            [&]() -> bool {
                if (open_bracket.ignore(pos, expected))
                {
                    if (ASTPtr expression_list_for_aliases; exp_list_for_aliases.parse(pos, expression_list_for_aliases, expected))
                    {
                        aliases = expression_list_for_aliases;
                        return close_bracket.ignore(pos, expected);
                    }
                    else
                    {
                        return false;
                    }
                }
                return true;
            }()
        ) &&
        (
            [&]() -> bool {
                if (s_using.ignore(pos, expected))
                {
                    if (!s_key.ignore(pos, expected))
                        return false;
                    if (!open_bracket.ignore(pos, expected))
                        return false;
                    ParserList key_columns_list_parser(std::make_unique<ParserIdentifier>(), std::make_unique<ParserToken>(TokenType::Comma), false);
                    if (ASTPtr key_columns_list; key_columns_list_parser.parse(pos, key_columns_list, expected))
                    {
                        key_columns = key_columns_list;
                        return close_bracket.ignore(pos, expected);
                    }
                    return false;
                }
                return true;
            }()
        ) &&
        s_as.ignore(pos, expected))
    {
        /// `AS NOT MATERIALIZED` forbids the automatic materialization of the CTE.
        bool has_not_materialized_keywords = false;
        bool has_materialized_keyword = false;
        if (auto before_not = pos; s_not.ignore(pos, expected))
        {
            if (s_materialized.ignore(pos, expected))
                has_not_materialized_keywords = true;
            else
                pos = before_not;
        }
        else
        {
            has_materialized_keyword = s_materialized.ignore(pos, expected);
        }

        if (ASTPtr subquery; s_subquery.parse(pos, subquery, expected))
        {
            auto with_element = make_intrusive<ASTWithElement>();

            tryGetIdentifierNameInto(cte_name, with_element->name);
            with_element->aliases = std::move(aliases);
            with_element->is_materialized = has_materialized_keyword;
            with_element->is_not_materialized = has_not_materialized_keywords;
            with_element->key_columns = std::move(key_columns);
            with_element->subquery = std::move(subquery);
            with_element->children.push_back(with_element->subquery);

            node = with_element;
            return true;
        }
    }

    /// CTE parsing failed, rollback and try to parse ordinary expression
    pos = old_pos;
    ParserExpressionWithOptionalAlias s_expr(false);
    if (!s_expr.parse(pos, node, expected))
        return false;

    return true;
}

MapWithMemoryTracking<String, Documentation> ParserWithElement::getDocumentation() const
{
    MapWithMemoryTracking<String, Documentation> documentation;

    documentation["WITH"] =
    {
        .description = R"DOCS_MD(
ClickHouse supports Common Table Expressions ([CTE](https://en.wikipedia.org/wiki/Hierarchical_and_recursive_queries_in_SQL)), Common Scalar Expressions and Recursive Queries.

## Common Table Expressions {#common-table-expressions}

Common Table Expressions represent named subqueries.
They can be referenced by name anywhere in a `SELECT` query where a table expression is allowed.
Named subqueries can be referenced by name in the scope of the current query or in the scopes of child subqueries.

Every reference to a Common Table Expression in `SELECT` queries is replaced by the subquery from its definition, unless the CTE is materialized: explicitly (see [Materialized Common Table Expressions](#materialized-common-table-expressions)) or automatically (see [Automatic materialization](#automatic-cte-materialization)).
Recursion is prevented by hiding the current CTE from the identifier resolution process.

Please note that CTEs that are not materialized do not guarantee the same results in all places they are called because the query will be re-executed for each use case.

### Syntax {#common-table-expressions-syntax}

```sql
WITH <identifier> AS [MATERIALIZED | NOT MATERIALIZED] <subquery expression>
```

### Example {#common-table-expressions-example}

An example of when a subquery is re-executed:
```sql
WITH cte_numbers AS
(
    SELECT
        num
    FROM generateRandom('num UInt64', NULL)
    LIMIT 1000000
)
SELECT
    count()
FROM cte_numbers
WHERE num IN (SELECT num FROM cte_numbers)
```
If CTEs were to pass exactly the results and not just a piece of code, you would always see `1000000`

However, due to the fact that we are referring `cte_numbers` twice, random numbers are generated each time and, accordingly, we see different random results, `280501, 392454, 261636, 196227` and so on...

### Automatic materialization {#automatic-cte-materialization}

A non-recursive CTE that is referenced more than once is materialized automatically, as if it was declared `AS MATERIALIZED`, when recomputing it at each reference is likely more expensive than storing its result: when its subquery (or each branch of a `UNION` in it) contains `GROUP BY` or an aggregate function, and does not use `WITH TOTALS`. `DISTINCT` and window functions alone do not make a CTE materialized, as they can output rows as they read. A CTE is not materialized automatically if its `GROUP BY` reads a `MergeTree` table and may be done in order of the sorting key (`optimize_aggregation_in_order`), or if the query uses parallel replicas; see the description of the `enable_automatic_cte_materialization` setting for the other cases where a CTE is inlined.
A CTE that only filters or projects rows is inlined at each reference, so that each reference can use the indexes of the tables and read only the columns it needs.

```sql
WITH top_pages AS (SELECT page, count() AS c FROM hits GROUP BY page ORDER BY c DESC LIMIT 10)
SELECT tp.page, tp.c, o.n
FROM top_pages AS tp
LEFT JOIN (SELECT referer, count() AS n FROM hits WHERE referer IN (SELECT page FROM top_pages) GROUP BY referer) AS o
    ON o.referer = tp.page;
```

Here the aggregation of `top_pages` runs once, and both references read its result.

Automatic materialization does not apply to:
- a CTE declared as `AS NOT MATERIALIZED`, which is always inlined;
- a CTE referenced only once;
- a CTE defined in a `WITH RECURSIVE` clause;
- a CTE whose subquery is correlated or reads a recursive CTE from its recursive member, or resolves differently at different references (for example, because a name in it refers to another CTE at one of the references): such a CTE is inlined at those references.

It is controlled by the setting [enable_automatic_cte_materialization](/reference/settings/session-settings#enable_automatic_cte_materialization), which is enabled by default and does not require the setting `enable_materialized_cte`.

## Materialized Common Table Expressions {#materialized-common-table-expressions}

By default, ClickHouse inlines the subquery of a CTE at each point of reference, re-executing it every time.
Adding the `MATERIALIZED` keyword instructs ClickHouse to execute the CTE subquery **exactly once**, store the results in a temporary table, and serve all references from that table.
This is especially useful when the same CTE is referenced multiple times in a query (e.g., in self-joins or multiple `IN` subqueries), because the underlying computation only happens once.

<Note>
Materialized CTEs are an **experimental** feature.
They require the setting `enable_materialized_cte` to be enabled.
If the setting is disabled, the `MATERIALIZED` keyword is ignored: the CTE is inlined at each reference like an ordinary CTE, and a warning is logged.
</Note>

### Syntax {#materialized-common-table-expressions-syntax}

```sql
WITH <identifier> AS MATERIALIZED (<subquery>)
SELECT ...
```

### When to use {#materialized-cte-when-to-use}

Materialized CTEs are most beneficial when:

- The same CTE is referenced **more than once** in a query.
Without `MATERIALIZED`, each reference re-executes the subquery independently.
- The CTE contains **non-deterministic** functions like `generateRandom`.
Materializing ensures all references see the same data.
- The CTE involves **expensive computations** (aggregations, joins, large scans) that should not be repeated.

<Tip>
If a materialized CTE is only referenced once, ClickHouse automatically inlines it back into a regular subquery to avoid unnecessary overhead. The exception is a reference from a recursive member of a [recursive](#recursive-queries) CTE: the member is re-executed on every recursion step, so the materialized CTE is kept and evaluated once before the recursion starts.
</Tip>

### Examples {#materialized-common-table-expressions-examples}

**Example 1:** Self-join on a materialized CTE

Without `MATERIALIZED`, both sides of the join would execute the subquery independently.
With `MATERIALIZED`, the table is scanned once and both join sides read from the same temporary table.

```sql
SET enable_materialized_cte = 1;

CREATE TABLE users (uid Int16, name String, age Int16) ENGINE = Memory;
INSERT INTO users VALUES (1231, 'John', 33), (6666, 'Ksenia', 48), (8888, 'Alice', 50);

WITH
    a AS MATERIALIZED (SELECT * FROM users WHERE name = 'Alice')
SELECT count() FROM a AS l JOIN a AS r ON l.uid = r.uid;
```

```response
┌─count()─┐
│       1 │
└─────────┘
```

**Example 2:** Deterministic results with non-deterministic functions

Regular CTEs with `generateRandom` produce different results at each reference point.
Materializing the CTE ensures consistency:

```sql
SET enable_materialized_cte = 1;

WITH cte_numbers AS MATERIALIZED
(
    SELECT num
    FROM generateRandom('num UInt64', NULL)
    LIMIT 1000000
)
SELECT count()
FROM cte_numbers
WHERE num IN (SELECT num FROM cte_numbers);
```

Because both references read from the same materialized data, the result is always `1000000`.

**Example 3:** Chaining materialized CTEs

Materialized CTEs can reference other materialized CTEs.
ClickHouse resolves dependencies and materializes them in the correct order:

```sql
SET enable_materialized_cte = 1;

WITH
    a AS MATERIALIZED (SELECT uid, name FROM users),
    b AS MATERIALIZED (SELECT uid FROM a)
SELECT count() FROM b AS l LEFT SEMI JOIN b AS r ON l.uid = r.uid;
```

```response
┌─count()─┐
│       3 │
└─────────┘
```

The order of CTE definitions does not matter — forward references are allowed:

```sql
SET enable_materialized_cte = 1;

WITH
    b AS MATERIALIZED (SELECT uid FROM a),
    a AS MATERIALIZED (SELECT uid FROM users)
SELECT count() FROM b AS l LEFT SEMI JOIN b AS r ON l.uid = r.uid;
```

```response
┌─count()─┐
│       3 │
└─────────┘
```

### Restrictions {#materialized-cte-restrictions}

- **Experimental setting required**: The setting `enable_materialized_cte` must be enabled. If it is disabled, the `MATERIALIZED` keyword is ignored: the CTE is inlined at each reference like an ordinary CTE, and a warning is logged.
- **The recursive CTE itself cannot be materialized**: in a `WITH RECURSIVE` clause, `MATERIALIZED` is allowed only on helper CTEs that do not reference themselves. A helper referenced from a recursive member is materialized once before the recursion starts and every recursion step reads the same snapshot, so such a helper cannot read the recursive CTE. Marking the recursive CTE itself as `MATERIALIZED` results in an `UNSUPPORTED_METHOD` exception.
- **Correlated CTEs are forbidden**: A materialized CTE cannot reference columns from outer query scopes.

## Common Scalar Expressions {#common-scalar-expressions}

ClickHouse allows you to declare aliases to arbitrary scalar expressions in the `WITH` clause.
Common scalar expressions can be referenced in any place in the query.

<Note>
If a common scalar expression references something other than a constant literal, the expression may lead to the presence of [free variables](https://en.wikipedia.org/wiki/Free_variables_and_bound_variables).
ClickHouse resolves any identifier in the closest scope possible, meaning that free variables can reference unexpected entities in case of name clashes or may lead to a correlated subquery.
It is recommended to define CSE as a [lambda function](/reference/functions/regular-functions/overview#arrow-operator-and-lambda) binding all the used identifiers to achieve a more predictable behavior of expression identifiers resolution.
</Note>

### Syntax {#common-scalar-expressions-syntax}

```sql
WITH <expression> AS <identifier>
```

### Examples {#common-scalar-expressions-examples}

**Example 1:** Using constant expression as "variable"

```sql
WITH '2014-03-17 15:23:00' AS ts_upper_bound
SELECT EventTime, URL
FROM datasets.metrica_hits
WHERE
    EventDate = toDate(ts_upper_bound) AND
    EventTime <= ts_upper_bound
LIMIT 10;
```

**Example 2:** Using higher-order functions to bound the identifiers

```sql
WITH
    '.txt' as extension,
    (id, extension) -> concat(lower(id), extension) AS gen_name
SELECT gen_name('test', '.sql') as file_name;
```

```response
   ┌─file_name─┐
1. │ test.sql  │
   └───────────┘
```

**Example 3:** Using higher-order functions with free variables

The following example queries show that unbound identifiers resolve into an entity in the closest scope.
Here, `extension` is not bound in the `gen_name` lambda function body.
Although `extension` is defined to `'.txt'` as a common scalar expression in the scope of `generated_names` definition and usage, it is resolved into a column of the table `extension_list`, because it is available in the `generated_names` subquery.

```sql
CREATE TABLE extension_list
(
    extension String
)
ORDER BY extension
AS SELECT '.sql';

WITH
    '.txt' as extension,
    generated_names as (
        WITH
            (id) -> concat(lower(id), extension) AS gen_name
        SELECT gen_name('test') as file_name FROM extension_list
    )
SELECT file_name FROM generated_names;
```

```response
   ┌─file_name─┐
1. │ test.sql  │
   └───────────┘
```

**Example 4:** Evicting a sum(bytes) expression result from the SELECT clause column list

```sql
WITH sum(bytes) AS s
SELECT
    formatReadableSize(s),
    table
FROM system.parts
GROUP BY table
ORDER BY s;
```

**Example 5:** Using results of a scalar subquery

```sql
/* this example would return TOP 10 of most huge tables */
WITH
    (
        SELECT sum(bytes)
        FROM system.parts
        WHERE active
    ) AS total_disk_usage
SELECT
    (sum(bytes) / total_disk_usage) * 100 AS table_disk_usage,
    table
FROM system.parts
GROUP BY table
ORDER BY table_disk_usage DESC
LIMIT 10;
```

**Example 6:** Reusing a lambda-defined common scalar expression in a subquery

Define the common scalar expression as a lambda so that its argument is explicitly bound:

```sql
WITH (value) -> value + 1 AS increment
SELECT increment(first_result) AS second_increment
FROM
(
    SELECT increment(number) AS first_result
    FROM numbers(3)
);
```

```response
┌─second_increment─┐
│                2 │
│                3 │
│                4 │
└──────────────────┘
```

## Recursive Queries {#recursive-queries}

The optional `RECURSIVE` modifier allows for a WITH query to refer to its own output. Example:

**Example:** Sum integers from 1 through 100

```sql
WITH RECURSIVE test_table AS (
    SELECT 1 AS number
UNION ALL
    SELECT number + 1 FROM test_table WHERE number < 100
)
SELECT sum(number) FROM test_table;
```

```text
┌─sum(number)─┐
│        5050 │
└─────────────┘
```

<Note>
Recursive CTEs rely on the [query analyzer](/guides/clickhouse/performance-and-monitoring/analyzer) introduced in version **`24.3`**, which is the default since that version and mandatory since **`26.9`**. On an older version that still has the analyzer disabled on the instance, the role or the profile, a recursive CTE raises a **`(UNKNOWN_TABLE)`** or **`(UNSUPPORTED_METHOD)`** exception; enable the `enable_analyzer` setting there, or upgrade.
</Note>

The general form of a recursive `WITH` query is always a non-recursive term, then `UNION ALL`, then a recursive term, where only the recursive term can contain a reference to the query's own output. Recursive CTE query is executed as follows:

1. Evaluate the non-recursive term. Place result of non-recursive term query in a temporary working table.
2. As long as the working table is not empty, repeat these steps:
    1. Evaluate the recursive term, substituting the current contents of the working table for the recursive self-reference. Place result of recursive term query in a temporary intermediate table.
    2. Replace the contents of the working table with the contents of the intermediate table, then empty the intermediate table.

Recursive queries are typically used to work with hierarchical or tree-structured data. For example, we can write a query that performs tree traversal:

**Example:** Tree traversal

First let's create tree table:

```sql
DROP TABLE IF EXISTS tree;
CREATE TABLE tree
(
    id UInt64,
    parent_id Nullable(UInt64),
    data String
) ENGINE = MergeTree ORDER BY id;

INSERT INTO tree VALUES (0, NULL, 'ROOT'), (1, 0, 'Child_1'), (2, 0, 'Child_2'), (3, 1, 'Child_1_1');
```

We can traverse those tree with such query:

**Example:** Tree traversal
```sql
WITH RECURSIVE search_tree AS (
    SELECT id, parent_id, data
    FROM tree t
    WHERE t.id = 0
UNION ALL
    SELECT t.id, t.parent_id, t.data
    FROM tree t, search_tree st
    WHERE t.parent_id = st.id
)
SELECT * FROM search_tree;
```

```text
┌─id─┬─parent_id─┬─data──────┐
│  0 │      ᴺᵁᴸᴸ │ ROOT      │
│  1 │         0 │ Child_1   │
│  2 │         0 │ Child_2   │
│  3 │         1 │ Child_1_1 │
└────┴───────────┴───────────┘
```

### Search order {#search-order}

To create a depth-first order, we compute for each result row an array of rows that we have already visited:

**Example:** Tree traversal depth-first order
```sql
WITH RECURSIVE search_tree AS (
    SELECT id, parent_id, data, [t.id] AS path
    FROM tree t
    WHERE t.id = 0
UNION ALL
    SELECT t.id, t.parent_id, t.data, arrayConcat(path, [t.id])
    FROM tree t, search_tree st
    WHERE t.parent_id = st.id
)
SELECT * FROM search_tree ORDER BY path;
```

```text
┌─id─┬─parent_id─┬─data──────┬─path────┐
│  0 │      ᴺᵁᴸᴸ │ ROOT      │ [0]     │
│  1 │         0 │ Child_1   │ [0,1]   │
│  3 │         1 │ Child_1_1 │ [0,1,3] │
│  2 │         0 │ Child_2   │ [0,2]   │
└────┴───────────┴───────────┴─────────┘
```

To create a breadth-first order, standard approach is to add column that tracks the depth of the search:

**Example:** Tree traversal breadth-first order
```sql
WITH RECURSIVE search_tree AS (
    SELECT id, parent_id, data, [t.id] AS path, toUInt64(0) AS depth
    FROM tree t
    WHERE t.id = 0
UNION ALL
    SELECT t.id, t.parent_id, t.data, arrayConcat(path, [t.id]), depth + 1
    FROM tree t, search_tree st
    WHERE t.parent_id = st.id
)
SELECT * FROM search_tree ORDER BY depth;
```

```text
┌─id─┬─parent_id─┬─data──────┬─path────┬─depth─┐
│  0 │      ᴺᵁᴸᴸ │ ROOT      │ [0]     │     0 │
│  1 │         0 │ Child_1   │ [0,1]   │     1 │
│  2 │         0 │ Child_2   │ [0,2]   │     1 │
│  3 │         1 │ Child_1_1 │ [0,1,3] │     2 │
└────┴───────────┴───────────┴─────────┴───────┘
```

### Cycle detection {#cycle-detection}

First let's create graph table:

```sql
DROP TABLE IF EXISTS graph;
CREATE TABLE graph
(
    from UInt64,
    to UInt64,
    label String
) ENGINE = MergeTree ORDER BY (from, to);

INSERT INTO graph VALUES (1, 2, '1 -> 2'), (1, 3, '1 -> 3'), (2, 3, '2 -> 3'), (1, 4, '1 -> 4'), (4, 5, '4 -> 5');
```

We can traverse that graph with such query:

**Example:** Graph traversal without cycle detection
```sql
WITH RECURSIVE search_graph AS (
    SELECT from, to, label FROM graph g
    UNION ALL
    SELECT g.from, g.to, g.label
    FROM graph g, search_graph sg
    WHERE g.from = sg.to
)
SELECT DISTINCT * FROM search_graph ORDER BY from;
```
```text
┌─from─┬─to─┬─label──┐
│    1 │  4 │ 1 -> 4 │
│    1 │  2 │ 1 -> 2 │
│    1 │  3 │ 1 -> 3 │
│    2 │  3 │ 2 -> 3 │
│    4 │  5 │ 4 -> 5 │
└──────┴────┴────────┘
```

But if we add cycle in that graph, previous query will fail with `Maximum recursive CTE evaluation depth` error:

```sql
INSERT INTO graph VALUES (5, 1, '5 -> 1');

WITH RECURSIVE search_graph AS (
    SELECT from, to, label FROM graph g
UNION ALL
    SELECT g.from, g.to, g.label
    FROM graph g, search_graph sg
    WHERE g.from = sg.to
)
SELECT DISTINCT * FROM search_graph ORDER BY from;
```

```text
Code: 306. DB::Exception: Received from localhost:9000. DB::Exception: Maximum recursive CTE evaluation depth (1000) exceeded, during evaluation of search_graph AS (SELECT from, to, label FROM graph AS g UNION ALL SELECT g.from, g.to, g.label FROM graph AS g, search_graph AS sg WHERE g.from = sg.to). Consider raising max_recursive_cte_evaluation_depth setting.: While executing RecursiveCTESource. (TOO_DEEP_RECURSION)
```

The standard method for handling cycles is to compute an array of the already visited nodes:

**Example:** Graph traversal with cycle detection
```sql
WITH RECURSIVE search_graph AS (
    SELECT from, to, label, false AS is_cycle, [tuple(g.from, g.to)] AS path FROM graph g
UNION ALL
    SELECT g.from, g.to, g.label, has(path, tuple(g.from, g.to)), arrayConcat(sg.path, [tuple(g.from, g.to)])
    FROM graph g, search_graph sg
    WHERE g.from = sg.to AND NOT is_cycle
)
SELECT * FROM search_graph WHERE is_cycle ORDER BY from;
```

```text
┌─from─┬─to─┬─label──┬─is_cycle─┬─path──────────────────────┐
│    1 │  4 │ 1 -> 4 │ true     │ [(1,4),(4,5),(5,1),(1,4)] │
│    4 │  5 │ 4 -> 5 │ true     │ [(4,5),(5,1),(1,4),(4,5)] │
│    5 │  1 │ 5 -> 1 │ true     │ [(5,1),(1,4),(4,5),(5,1)] │
└──────┴────┴────────┴──────────┴───────────────────────────┘
```

### Infinite queries {#infinite-queries}

It is also possible to use infinite recursive CTE queries if `LIMIT` is used in outer query:

**Example:** Infinite recursive CTE query
```sql
WITH RECURSIVE test_table AS (
    SELECT 1 AS number
UNION ALL
    SELECT number + 1 FROM test_table
)
SELECT sum(number) FROM (SELECT number FROM test_table LIMIT 100);
```

```text
┌─sum(number)─┐
│        5050 │
└─────────────┘
```

### Keyed recursion {#keyed-recursion}

By default a recursive `CTE` is evaluated naively: every step re-derives rows from the whole working table and the result is the concatenation of all steps, so a recursive query over cyclic data does not terminate on its own and has to be guarded explicitly (see [Cycle detection](#cycle-detection)).

Since version 26.12, the optional `USING KEY (<key columns>)` modifier switches the `CTE` to keyed (semi-naive) evaluation. It is experimental and requires the setting `enable_keyed_recursive_cte` to be enabled:

- The recursion accumulates one row per key. A produced row whose key is already accumulated replaces the accumulated row. If several rows with the same key are produced within one step, the last produced one is kept; which row is the last one is only well-defined when the recursive member orders its result with `ORDER BY`, otherwise rows from different recursive members or from parallel streams may be produced in any order.
- Only rows that actually changed the accumulated state form the working table of the next step, so a row that is re-derived unchanged is not propagated. This is what makes the recursion terminate on cyclic data without a cycle guard.
- The result of the `CTE` is the accumulated keyed table at convergence, not the concatenation of the steps.
- The accumulated state is additionally exposed to the recursive members under the name `<cte_name>_settled`, so a recursive member can compare a candidate row against the currently accumulated one and refute rows that are not an improvement.

The key columns must be a subset of the projection columns of the non-recursive term, and the `CTE` must actually be recursive; otherwise `BAD_ARGUMENTS` is raised. All columns of the `CTE` must have types whose values can be compared for equality, because a produced row is propagated only when it differs from the accumulated one: aggregate function states, also inside `Tuple`, `Array`, `Map` or `Variant`, are rejected with `ILLEGAL_TYPE_OF_ARGUMENT`, and so are `Dynamic` and `JSON`, whose value types are only known at run time; keep the result of `finalizeAggregation` instead.

Further points to keep in mind:

- The name `<cte_name>_settled` is injected into the scope of the recursive members, so within them it shadows any table or `CTE` of that name.
- Unlike the default evaluation, keyed evaluation produces no rows before it converges, so a `LIMIT` in the outer query cannot stop the recursion early.
- A scalar subquery in a recursive member cannot read the working table or `<cte_name>_settled`, because it is evaluated once before the recursion starts; this raises `UNSUPPORTED_METHOD`. So does `EXISTS` while `execute_exists_as_scalar_subquery` is enabled (the default). Use `IN` or a `JOIN` instead, which read the state of every step.

**Example:** Reachability over a cyclic graph

```sql
SET enable_keyed_recursive_cte = 1;

CREATE TABLE edges (u UInt64, v UInt64) ENGINE = Memory;
INSERT INTO edges VALUES (1, 2), (2, 3), (3, 1), (3, 4);

WITH RECURSIVE reach USING KEY (node) AS
(
    SELECT 1 :: UInt64 AS node
    UNION ALL
    SELECT e.v AS node FROM reach r INNER JOIN edges e ON e.u = r.node
)
SELECT node FROM reach ORDER BY node;
```

```text
┌─node─┐
│    1 │
│    2 │
│    3 │
│    4 │
└──────┘
```

**Example:** Shortest paths, refuting non-improving candidates with `<cte_name>_settled`

The predicate compares a candidate against the state accumulated before the step, so several candidates for the same node may pass it within one step. `ORDER BY cost DESC` makes the cheapest of them the last produced one, so it is the one that is kept.

```sql
SET enable_keyed_recursive_cte = 1;

CREATE TABLE w_edges (u UInt64, v UInt64, w Float64) ENGINE = Memory;
INSERT INTO w_edges VALUES (1, 2, 1), (2, 3, 1), (1, 3, 5), (3, 4, 1), (1, 4, 10);

WITH RECURSIVE sp USING KEY (node) AS
(
    SELECT 1 :: UInt64 AS node, 0 :: Float64 AS cost
    UNION ALL
    SELECT e.v AS node, s.cost + e.w AS cost
    FROM sp s
    INNER JOIN w_edges e ON e.u = s.node
    LEFT JOIN sp_settled st ON st.node = e.v
    WHERE s.cost + e.w < if(st.node = 0, 1e308, st.cost)
    ORDER BY cost DESC
)
SELECT node, cost FROM sp ORDER BY node;
```

```text
┌─node─┬─cost─┐
│    1 │    0 │
│    2 │    1 │
│    3 │    2 │
│    4 │    3 │
└──────┴──────┘
```

## Trailing Comma {#trailing-comma}

A comma is allowed after the last element in the `WITH` clause:

```sql
WITH
    (SELECT sum(number) FROM numbers(10)) AS total,
    total * 2 AS doubled,
SELECT total, doubled;
```
)DOCS_MD",
        .syntax = R"(
WITH <expression> AS <identifier>
WITH <identifier> AS [MATERIALIZED] <subquery expression>
WITH RECURSIVE <identifier> AS <subquery expression>
WITH RECURSIVE <identifier> USING KEY (<key columns>) AS <subquery expression>
)",
        .parent = "SELECT",
        .related = {"SELECT", "FROM", "CREATE VIEW"},
    };

    return documentation;
}

}
