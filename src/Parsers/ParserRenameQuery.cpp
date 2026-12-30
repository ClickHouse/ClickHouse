#include <Parsers/ASTIdentifier_fwd.h>
#include <Parsers/ASTRenameQuery.h>

#include <Parsers/CommonParsers.h>
#include <Parsers/ParserRenameQuery.h>
#include <Parsers/parseDatabaseAndTableName.h>
#include <Common/MapWithMemoryTracking.h>


namespace DB
{

bool ParserRenameQuery::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserKeyword s_rename(Keyword::RENAME);
    ParserKeyword s_rename_table(Keyword::RENAME_TABLE);
    ParserKeyword s_exchange_tables(Keyword::EXCHANGE_TABLES);
    ParserKeyword s_rename_dictionary(Keyword::RENAME_DICTIONARY);
    ParserKeyword s_exchange_dictionaries(Keyword::EXCHANGE_DICTIONARIES);
    ParserKeyword s_rename_database(Keyword::RENAME_DATABASE);
    ParserKeyword s_exchange_databases(Keyword::EXCHANGE_DATABASES);
    ParserKeyword s_if_exists(Keyword::IF_EXISTS);
    ParserKeyword s_to(Keyword::TO);
    ParserKeyword s_and(Keyword::AND);
    ParserToken s_comma(TokenType::Comma);

    bool exchange = false;
    bool dictionary = false;

    bool exchange_databases = s_exchange_databases.ignore(pos, expected);
    if (exchange_databases || s_rename_database.ignore(pos, expected))
    {
        ASTPtr from_db;
        ASTPtr to_db;
        ParserIdentifier db_name_p(true);
        bool if_exists = !exchange_databases && s_if_exists.ignore(pos, expected);
        if (!db_name_p.parse(pos, from_db, expected))
            return false;
        if (!(exchange_databases ? s_and : s_to).ignore(pos, expected))
            return false;
        if (!db_name_p.parse(pos, to_db, expected))
            return false;

        String cluster_str;
        if (ParserKeyword{Keyword::ON}.ignore(pos, expected))
        {
            if (!ASTQueryWithOnCluster::parse(pos, cluster_str, expected))
                return false;
        }
        ASTRenameQuery::Elements rename_elements;
        rename_elements.emplace_back();
        rename_elements.back().if_exists = if_exists;
        rename_elements.back().from.database = from_db;
        rename_elements.back().to.database = to_db;

        auto query = make_intrusive<ASTRenameQuery>(std::move(rename_elements));
        query->database = true;
        query->exchange = exchange_databases;
        query->cluster = cluster_str;
        node = query;
        return true;
    }
    if (s_rename_table.ignore(pos, expected))
        ;
    else if (s_exchange_tables.ignore(pos, expected))
        exchange = true;
    else if (s_rename_dictionary.ignore(pos, expected))
        dictionary = true;
    else if (s_exchange_dictionaries.ignore(pos, expected))
    {
        exchange = true;
        dictionary = true;
    }
    else if (s_rename.ignore(pos, expected))
        ;
    else
        return false;

    const auto ignore_delim = [&] { return exchange ? s_and.ignore(pos, expected) : s_to.ignore(pos, expected); };

    ASTRenameQuery::Elements elements;

    while (true)
    {
        if (!elements.empty() && !s_comma.ignore(pos))
            break;

        ASTRenameQuery::Element & ref = elements.emplace_back();

        if (!exchange)
            ref.if_exists = s_if_exists.ignore(pos, expected);

        if (!parseDatabaseAndTableAsAST(pos, expected, ref.from.database, ref.from.table)
            || !ignore_delim()
            || !parseDatabaseAndTableAsAST(pos, expected, ref.to.database, ref.to.table))
            return false;
    }

    String cluster_str;
    if (ParserKeyword{Keyword::ON}.ignore(pos, expected))
    {
        if (!ASTQueryWithOnCluster::parse(pos, cluster_str, expected))
            return false;
    }

    auto query = make_intrusive<ASTRenameQuery>(std::move(elements));
    query->cluster = cluster_str;
    query->exchange = exchange;
    query->dictionary = dictionary;
    node = query;
    return true;
}

MapWithMemoryTracking<String, Documentation> ParserRenameQuery::getDocumentation() const
{
    MapWithMemoryTracking<String, Documentation> documentation;

    documentation["RENAME"] =
    {
        .description = R"DOCS_MD(
Renames databases, tables, or dictionaries. Several entities can be renamed in a single query.
Note that the `RENAME` query with several entities is non-atomic operation. To swap entities names atomically, use the [EXCHANGE](/reference/statements/exchange) statement.

**Syntax**

```sql
RENAME [DATABASE|TABLE|DICTIONARY] name TO new_name [,...] [ON CLUSTER cluster]
```

## RENAME DATABASE {#rename-database}

Renames databases.

**Syntax**

```sql
RENAME DATABASE atomic_database1 TO atomic_database2 [,...] [ON CLUSTER cluster]
```

Since version 27.1, the stored definitions of views and `TimeSeries` tables follow the rename, in all databases of the server. The query fails and renames nothing if it finds a reference that it cannot rewrite.

These keep the old name:

- Other stored definitions, for example of `Distributed` and `Buffer` tables.
- Names that an expression computes, for example `dictGet(concat('db.', 'dict'), ...)`.

## RENAME TABLE {#rename-table}

Renames one or more tables.

Renaming tables is a light operation. If you pass a different database after `TO`, the table will be moved to this database. However, the directories with databases must reside in the same file system. Otherwise, an error is returned.
If you rename multiple tables in one query, the operation is not atomic. It may be partially executed, and queries in other sessions may get `Table ... does not exist ...` error.

**Syntax**

```sql
RENAME TABLE [db1.]name1 TO [db2.]name2 [,...] [ON CLUSTER cluster]
```

**Example**

```sql
RENAME TABLE table_A TO table_A_bak, table_B TO table_B_bak;
```

And you can use a simpler sql:
```sql
RENAME table_A TO table_A_bak, table_B TO table_B_bak;
```

## RENAME DICTIONARY {#rename-dictionary}

Renames one or several dictionaries. This query can be used to move dictionaries between databases.

**Syntax**

```sql
RENAME DICTIONARY [db0.]dict_A TO [db1.]dict_B [,...] [ON CLUSTER cluster]
```

**See Also**

- [Dictionaries](/reference/statements/create/dictionary)
)DOCS_MD",
        .syntax = R"(
RENAME [DATABASE|TABLE|DICTIONARY] name TO new_name [,...] [ON CLUSTER cluster]
)",
        .related = {"EXCHANGE", "CREATE", "ALTER"},
    };

    documentation["EXCHANGE"] =
    {
        .description = R"DOCS_MD(
Exchanges the names of two tables, dictionaries, or databases atomically.
This task can also be accomplished with a [`RENAME`](/reference/statements/rename) query using a temporary name, but the operation is not atomic in that case.

<Note>
The `EXCHANGE` query is supported by the [`Atomic`](/reference/engines/database-engines/atomic) and [`Shared`](/products/cloud/features/infrastructure/shared-catalog#shared-database-engine) database engines only.
</Note>

**Syntax**

```sql
EXCHANGE TABLES|DICTIONARIES [db0.]name_A AND [db1.]name_B [ON CLUSTER cluster]
EXCHANGE DATABASES db0 AND db1 [ON CLUSTER cluster]
```

## EXCHANGE TABLES {#exchange-tables}

Exchanges the names of two tables.

**Syntax**

```sql
EXCHANGE TABLES [db0.]table_A AND [db1.]table_B [ON CLUSTER cluster]
```

### EXCHANGE MULTIPLE TABLES {#exchange-multiple-tables}

You can exchange multiple table pairs in a single query by separating them with commas.

<Note>
When exchanging multiple table pairs, the exchanges are performed **sequentially, not atomically**. If an error occurs during the operation, some table pairs may have been exchanged while others have not.
</Note>

**Example**

```sql title="Query"
-- Create tables
CREATE TABLE a (a UInt8) ENGINE=Memory;
CREATE TABLE b (b UInt8) ENGINE=Memory;
CREATE TABLE c (c UInt8) ENGINE=Memory;
CREATE TABLE d (d UInt8) ENGINE=Memory;

-- Exchange two pairs of tables in one query
EXCHANGE TABLES a AND b, c AND d;

SHOW TABLE a;
SHOW TABLE b;
SHOW TABLE c;
SHOW TABLE d;
```

```sql title="Response"
-- Now table 'a' has the structure of 'b', and table 'b' has the structure of 'a'
┌─statement──────────────┐
│ CREATE TABLE default.a↴│
│↳(                     ↴│
│↳    `b` UInt8         ↴│
│↳)                     ↴│
│↳ENGINE = Memory        │
└────────────────────────┘
┌─statement──────────────┐
│ CREATE TABLE default.b↴│
│↳(                     ↴│
│↳    `a` UInt8         ↴│
│↳)                     ↴│
│↳ENGINE = Memory        │
└────────────────────────┘

-- Now table 'c' has the structure of 'd', and table 'd' has the structure of 'c'
┌─statement──────────────┐
│ CREATE TABLE default.c↴│
│↳(                     ↴│
│↳    `d` UInt8         ↴│
│↳)                     ↴│
│↳ENGINE = Memory        │
└────────────────────────┘
┌─statement──────────────┐
│ CREATE TABLE default.d↴│
│↳(                     ↴│
│↳    `c` UInt8         ↴│
│↳)                     ↴│
│↳ENGINE = Memory        │
└────────────────────────┘
```

## EXCHANGE DICTIONARIES {#exchange-dictionaries}

Exchanges the names of two dictionaries.

**Syntax**

```sql
EXCHANGE DICTIONARIES [db0.]dict_A AND [db1.]dict_B [ON CLUSTER cluster]
```

**See Also**

- [Dictionaries](/reference/statements/create/dictionary)

## EXCHANGE DATABASES {#exchange-databases}

Exchanges the names of two databases in one atomic step. Every table of `db0` becomes a table of `db1` and vice versa. Each of the two names refers to one of the two databases at every moment, so a query that starts during the exchange finds the databases and the tables that exist in both of them.

`EXCHANGE DATABASES` is supported only for the [`Atomic`](/reference/engines/database-engines/atomic) and [`Replicated`](/reference/engines/database-engines/replicated) database engines, and both databases must use the same engine.

**Syntax**

```sql
EXCHANGE DATABASES db0 AND db1 [ON CLUSTER cluster]
```

The query requires the same privileges as `RENAME DATABASE db0 TO db1` and `RENAME DATABASE db1 TO db0` together.

Stored definitions are not rewritten, unlike the views and `TimeSeries` tables with [`RENAME DATABASE`](/reference/statements/rename#rename-database). A view that names a table as `db0.t` reads from the table that has this name after the exchange. A table that other tables or dictionaries depend on must have a table with the same name in the other database, otherwise the exchange is refused. The settings [`check_table_dependencies`](/reference/settings/session-settings/check#check_table_dependencies) and [`check_referential_table_dependencies`](/reference/settings/session-settings/check#check_referential_table_dependencies) control this check.

For `Replicated` databases, run the query on every replica (for example, with `ON CLUSTER`), because the name of a database is local to a replica. The query fails on a replica that is applying the replication log of one of the databases at that moment, and can be repeated on it. A `Replicated` database or a `ReplicatedMergeTree` table whose engine arguments use the `{database}` macro cannot be exchanged. Tables that are not loaded yet because of the `lazy_load_tables` setting are loaded to check this. Detached tables are not checked.

Queries that run during the exchange are not isolated from it:

- A query that started before the exchange and has not finished resolving its tables can read some tables from one database and some from the other.
- A query that is in progress during the exchange, for example `INSERT` or `DESCRIBE TABLE`, can fail with the `TABLE_UUID_MISMATCH` error and should be retried. This includes a queued asynchronous insert. With `wait_for_async_insert = 0` the client does not get the error and the queued rows are lost.
- [`UNDROP TABLE`](/reference/statements/undrop) restores a table into the database that has the name at the time of the query.

**Example**

```sql
CREATE DATABASE db ENGINE = Atomic;
CREATE DATABASE db_staging ENGINE = Atomic;
CREATE TABLE db.t (x UInt8) ENGINE = MergeTree ORDER BY x;
CREATE TABLE db_staging.t (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO db.t VALUES (1);
INSERT INTO db_staging.t VALUES (2);

EXCHANGE DATABASES db AND db_staging;

SELECT x FROM db.t;
```

```sql title="Response"
┌─x─┐
│ 2 │
└───┘
```
)DOCS_MD",
        .syntax = R"(
EXCHANGE TABLES|DICTIONARIES [db0.]name_A AND [db1.]name_B [ON CLUSTER cluster]
EXCHANGE DATABASES db0 AND db1 [ON CLUSTER cluster]
)",
        .related = {"RENAME", "REPLACE TABLE", "CREATE DATABASE"},
    };

    return documentation;
}

}
