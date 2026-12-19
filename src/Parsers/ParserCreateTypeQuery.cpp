#include <Parsers/ParserCreateTypeQuery.h>

#include <Parsers/ASTCreateTypeQuery.h>
#include <Parsers/ASTIdentifier_fwd.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ExpressionListParsers.h>

namespace DB
{

bool ParserCreateTypeQuery::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    if (!ParserKeyword(local ? Keyword::LOCAL : Keyword::CREATE).ignore(pos, expected))
        return false;

    bool or_replace = !local && ParserKeyword(Keyword::OR_REPLACE).ignore(pos, expected);

    ParserIdentifier identifier_p;
    ASTPtr name;
    ASTPtr base_name;
    if (!ParserKeyword(Keyword::TYPE).ignore(pos, expected)
        || !identifier_p.parse(pos, name, expected)
        || !ParserKeyword(Keyword::AS).ignore(pos, expected)
        || !identifier_p.parse(pos, base_name, expected))
        return false;

    auto query = make_intrusive<ASTCreateTypeQuery>();
    query->name = getIdentifierName(name);
    query->base_type = getIdentifierName(base_name);
    query->or_replace = or_replace;
    query->local = local;

    ParserKeyword check_keyword(Keyword::CHECK);
    ParserExpression expression_parser;
    while (check_keyword.ignore(pos, expected))
    {
        ASTPtr check;
        if (!expression_parser.parse(pos, check, expected))
            return false;
        query->children.push_back(std::move(check));
    }

    node = std::move(query);
    return true;
}

MapWithMemoryTracking<String, Documentation> ParserCreateTypeQuery::getDocumentation() const
{
    MapWithMemoryTracking<String, Documentation> documentation;
    documentation["CREATE TYPE"] =
    {
        .description = R"DOCS_MD(
Defines a reusable column type for [CREATE TABLE](/reference/statements/create/table).
Use it to apply the same validation rules to columns in different tables.

**Syntax**

```sql
CREATE [OR REPLACE] TYPE name AS base_type [CHECK expression] [...]
```

The base type must be `Int64`, `UInt64`, or `String`. Names are case-sensitive and shared by all databases on the server.
A name cannot match a built-in type or alias, even with different capitalization.

**Example**

Create a type for customer identifiers and use it in a table.

```sql
CREATE TYPE CustomerId AS UInt64 CHECK VALUE > 0;
CREATE TABLE orders (customer CustomerId) ENGINE = MergeTree ORDER BY customer;

SELECT name, base_type, create_query
FROM system.user_defined_types
WHERE name = 'CustomerId';

SHOW CREATE TABLE orders;
```

The table stores a `UInt64` column with a check for `customer > 0`.
`SHOW CREATE TABLE` includes the definition in the table schema as a `LOCAL TYPE`.
Replacing or dropping the server-wide definition leaves existing tables unchanged.

```sql
CREATE OR REPLACE TYPE CustomerId AS UInt64 CHECK VALUE > 10;
CREATE TABLE new_orders (customer CustomerId) ENGINE = Memory;
DROP TYPE CustomerId;

INSERT INTO orders VALUES (1);
INSERT INTO new_orders VALUES (11);
SELECT customer FROM orders;
```

The last query returns `1`. Inserting `1` into `new_orders` would fail because that table checks `customer > 10`.

**Table-local definitions**

You can also declare a type directly in a table. For example, both columns below use the same local definition.

```sql
CREATE TABLE transfers
(
    LOCAL TYPE CustomerId AS UInt64 CHECK VALUE > 0,
    sender CustomerId,
    recipient CustomerId,
    CONSTRAINT different_customers CHECK sender != recipient
)
ENGINE = MergeTree ORDER BY sender;
```

A local definition takes precedence over a server-wide definition with the same name.
Declare each local name once and use it in at least one column of the table.
The definition belongs to this table only. You can replay the output of `SHOW CREATE TABLE`
on another server that supports `LOCAL TYPE` even if it has no server-wide definition for that name.
When upgrading a cluster, upgrade every node that reads the table schema before using this syntax.

In `system.columns`, `declared_type` gives the original type name and `type` gives the base type.
`system.constraints` lists the checks applied to individual columns, including those from local types.
You cannot drop or modify a check inherited from a type independently of the column.

**Checks**

Each `CHECK` becomes a separate named table constraint. `VALUE` represents the column value after conversion to the base type.
ClickHouse evaluates the constraints on insert, including for default and materialized values.
Expressions, joins and data formats use the base type. For example, subtracting two positive integers can produce a negative result.

Checks can use literals, arithmetic, comparisons, Boolean and conditional expressions, and selected built-in functions
such as `abs`, `length`, `notEmpty`, `startsWith`, and `match`. The result must be `UInt8` or `Bool`, possibly nullable.
The same settings apply as for table constraints, including `least_greatest_legacy_null_behavior` for `least` and `greatest`.
ClickHouse rejects subqueries, user-defined functions, functions that read external data, and time-dependent or random functions.
Use a table constraint for checks that refer to other columns.

**Scope and limitations**

- Use the name as the entire type of a non-nullable column in `CREATE TABLE`. Use the base type in expressions, nested types, and `ALTER TABLE`.
- A type with checks requires a physical column in the `MergeTree` family, `Memory`, `Log`, `TinyLog`, `StripeLog`, or `Null`.
- Physical column names must be distinct from computed check names such as `greater(customer, 0)`.
- `CREATE TYPE` and [DROP TYPE](/reference/statements/drop#drop-type) affect only the current server.
  For `CREATE TABLE ... ON CLUSTER`, only the initiator needs the definition.

**Privileges**

Declaring a local type is part of creating a table. Creating a server-wide definition requires `CREATE TYPE ON *.*`. Replacing one requires both `CREATE TYPE` and `DROP TYPE`.
Grant `SHOW TYPES ON *.*` to allow a user to read [system.user_defined_types](/reference/system-tables/user_defined_types).
Use `SHOW CREATE TABLE` to inspect the local definitions of an existing table.
)DOCS_MD",
        .syntax = R"(
CREATE [OR REPLACE] TYPE name AS base_type [CHECK expression] [...]
)",
        .parent = "CREATE",
        .related = {"CREATE TABLE", "DROP"},
    };

    return documentation;
}

}
