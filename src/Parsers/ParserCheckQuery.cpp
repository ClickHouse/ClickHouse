#include <Parsers/ParserCheckQuery.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ASTCheckQuery.h>
#include <Parsers/ASTCheckDatabaseQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ParserPartition.h>
#include <Parsers/parseDatabaseAndTableName.h>
#include <Common/MapWithMemoryTracking.h>


namespace DB
{

bool ParserCheckQuery::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserKeyword s_check_table(Keyword::CHECK_ALL_TABLES);
    if (s_check_table.ignore(pos, expected))
    {
        auto query = make_intrusive<ASTCheckAllTablesQuery>();
        node = query;
        return true;
    }

    if (parseCheckTable(pos, node, expected))
        return true;

    return parseCheckDatabase(pos, node, expected);
}

bool ParserCheckQuery::parseCheckTable(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserKeyword s_check_table(Keyword::CHECK_TABLE);
    ParserKeyword s_partition(Keyword::PARTITION);
    ParserKeyword s_part(Keyword::PART);
    ParserToken s_dot(TokenType::Dot);

    ParserPartition partition_parser;
    ParserStringLiteral parser_string_literal;

    if (!s_check_table.ignore(pos, expected))
        return false;

    auto query = make_intrusive<ASTCheckTableQuery>();

    if (!parseDatabaseAndTableAsAST(pos, expected, query->database, query->table))
        return false;

    if (s_partition.ignore(pos, expected))
    {
        if (!partition_parser.parse(pos, query->partition, expected))
            return false;
    }
    else if (s_part.ignore(pos, expected))
    {
        ASTPtr ast_part_name;
        if (!parser_string_literal.parse(pos, ast_part_name, expected))
            return false;

        const auto * ast_literal = ast_part_name->as<ASTLiteral>();
        if (!ast_literal || ast_literal->value.getType() != Field::Types::String)
            return false;
        query->part_name = ast_literal->value.safeGet<String>();
        if (query->part_name.empty())
            return false;
    }

    if (query->database)
        query->children.push_back(query->database);

    if (query->table)
        query->children.push_back(query->table);

    if (query->partition)
        query->children.push_back(query->partition);

    node = query;
    return true;
}

bool ParserCheckQuery::parseCheckDatabase(Pos & pos, ASTPtr & node, Expected & expected)
{
    ParserKeyword s_check_database(Keyword::CHECK_DATABASE);

    if (!s_check_database.ignore(pos, expected))
        return false;

    auto query = make_intrusive<ASTCheckDatabaseQuery>();

    if (!parseDatabaseAsAST(pos, expected, query->database))
        return false;

    if (query->database)
        query->children.push_back(query->database);

    node = query;
    return true;
}

MapWithMemoryTracking<String, Documentation> ParserCheckQuery::getDocumentation() const
{
    MapWithMemoryTracking<String, Documentation> documentation;

    documentation["CHECK TABLE"] =
    {
        .description = R"DOCS_MD(
The `CHECK TABLE` query in ClickHouse is used to perform a validation check on a specific table or its partitions. It ensures the integrity of the data by verifying the checksums and other internal data structures.

Particularly it compares actual file sizes with the expected values which are stored on the server. If the file sizes do not match the stored values, it means the data is corrupted. This can be caused, for example, by a system crash during query execution.

<Warning>
The `CHECK TABLE` query may read all the data in the table and hold some resources, making it resource-intensive.
Consider the potential impact on performance and resource utilization before executing this query.
This query will not improve performance of the system and you should not execute it if you are not sure of what you are doing.
</Warning>

## Syntax {#syntax}

The basic syntax of the query is as follows:

```sql
CHECK TABLE table_name [PARTITION partition_expression | PART part_name] [FORMAT format] [SETTINGS check_query_single_value_result = (0|1) [, other_settings]]
```

- `table_name`: Specifies the name of the table that you want to check.
- `partition_expression`: (Optional) If you want to check a specific partition of the table, you can use this expression to specify the partition.
- `part_name`: (Optional) If you want to check a specific part in the table, you can add string literal to specify a part name.
- `FORMAT format`: (Optional) Allows you to specify the output format of the result.
- `SETTINGS`: (Optional) Allows additional settings.
  - (Optional): [check_query_single_value_result](/reference/settings/session-settings/check#check_query_single_value_result): This setting controls if the output is detailed (`0`) or summarized (`1`).
  - (Optional): [check_query_verify_projection_deleted_rows](/reference/settings/session-settings/check#check_query_verify_projection_deleted_rows): Verifies the projections of the parts with a lightweight delete mask against the rows of the part, see [Projections Holding Lightweight-Deleted Rows](#projections-holding-lightweight-deleted-rows).
  - (Optional): [check_query_verify_projection_max_aggregate_groups](/reference/settings/session-settings/check#check_query_verify_projection_max_aggregate_groups): The maximum number of groups of an aggregate projection part which `check_query_verify_projection_deleted_rows` verifies.
  - Other settings can be applied as well. If you don't require a deterministic order for the results, you can set max_threads to a value greater than one to speed up the query.

The query response depends on the value of the `check_query_single_value_result` setting.
In case of `check_query_single_value_result = 1` only `result` column with a single row is returned. Value inside this row is `1` if the integrity check is passed and `0` if data is corrupted.

With `check_query_single_value_result = 0` the query returns the following columns:
    - `part_path`: Indicates the path to the data part or file name.
    - `is_passed`: Returns 1 if the check for this part is successful, 0 otherwise.
    - `message`: Any additional messages related to the check, such as errors or success messages.

The `CHECK TABLE` query supports the following table engines:

- [Log](/reference/engines/table-engines/log-family/log)
- [TinyLog](/reference/engines/table-engines/log-family/tinylog)
- [StripeLog](/reference/engines/table-engines/log-family/stripelog)
- [MergeTree family](/reference/engines/table-engines/mergetree-family/mergetree)

Performed over the tables with another table engines causes an `NOT_IMPLEMENTED` exception.

Engines from the `*Log` family do not provide automatic data recovery on failure. Use the `CHECK TABLE` query to track data loss in a timely manner.

## Examples {#examples}

By default `CHECK TABLE` query shows the general table check status:

```sql title="Query"
CHECK TABLE test_table;
```

```text title="Response"
┌─result─┐
│      1 │
└────────┘
```

If you want to see the check status for every individual data part you may use `check_query_single_value_result` setting.

Also, to check a specific partition of the table, you can use the `PARTITION` keyword.

```sql title="Query"
CHECK TABLE t0 PARTITION ID '201003'
FORMAT PrettyCompactMonoBlock
SETTINGS check_query_single_value_result = 0
```

```text title="Response"
┌─part_path────┬─is_passed─┬─message─┐
│ 201003_7_7_0 │         1 │         │
│ 201003_3_3_0 │         1 │         │
└──────────────┴───────────┴─────────┘
```

Similarly, you can check a specific part of the table by using the `PART` keyword.

```sql title="Query"
CHECK TABLE t0 PART '201003_7_7_0'
FORMAT PrettyCompactMonoBlock
SETTINGS check_query_single_value_result = 0
```

```text title="Response"
┌─part_path────┬─is_passed─┬─message─┐
│ 201003_7_7_0 │         1 │         │
└──────────────┴───────────┴─────────┘
```

Note that when part does not exist, the query returns an error:

```sql title="Query"
CHECK TABLE t0 PART '201003_111_222_0'
```

```text title="Response"
DB::Exception: No such data part '201003_111_222_0' to check in table 'default.t0'. (NO_SUCH_DATA_PART)
```

### Receiving a 'Corrupted' Result {#receiving-a-corrupted-result}

<Warning>
Disclaimer: The procedure described here, including the manual manipulating or removing files directly from the data directory, is for experimental or development environments only. Do **not** attempt this on a production server, as it may lead to data loss or other unintended consequences.
</Warning>

Remove the existing checksum file:

```bash
rm /var/lib/clickhouse-server/data/default/t0/201003_3_3_0/checksums.txt
```

```sql title="Query"
CHECK TABLE t0 PARTITION ID '201003'
FORMAT PrettyCompactMonoBlock
SETTINGS check_query_single_value_result = 0
```

```text title="Response"
┌─part_path────┬─is_passed─┬─message──────────────────────────────────┐
│ 201003_7_7_0 │         1 │                                          │
│ 201003_3_3_0 │         1 │ Checksums recounted and written to disk. │
└──────────────┴───────────┴──────────────────────────────────────────┘
```

If the checksums.txt file is missing, it can be restored. It will be recalculated and rewritten during the execution of the CHECK TABLE command for the specific partition, and the status will still be reported as 'is_passed = 1'.

You can check all existing `(Replicated)MergeTree` tables at once by using the `CHECK ALL TABLES` query. Tables the user has no `CHECK` privilege on are skipped.

```sql
CHECK ALL TABLES
FORMAT PrettyCompactMonoBlock
SETTINGS check_query_single_value_result = 0
```

```text
┌─database─┬─table────┬─part_path───┬─is_passed─┬─message─┐
│ default  │ t2       │ all_1_95_3  │         1 │         │
│ db1      │ table_01 │ all_39_39_0 │         1 │         │
│ default  │ t1       │ all_39_39_0 │         1 │         │
│ db1      │ t1       │ all_39_39_0 │         1 │         │
│ db1      │ table_01 │ all_1_6_1   │         1 │         │
│ default  │ t1       │ all_1_6_1   │         1 │         │
│ db1      │ t1       │ all_1_6_1   │         1 │         │
│ db1      │ table_01 │ all_7_38_2  │         1 │         │
│ db1      │ t1       │ all_7_38_2  │         1 │         │
│ default  │ t1       │ all_7_38_2  │         1 │         │
└──────────┴──────────┴─────────────┴───────────┴─────────┘
```

To check the health of a whole database rather than the integrity of individual tables, use the [`CHECK DATABASE`](/reference/statements/check-database) query. It is primarily intended for databases with the [`DataLakeCatalog`](/reference/engines/database-engines/datalake) engine, where it verifies that the external catalog is reachable.

## Projections Holding Lightweight-Deleted Rows {#projections-holding-lightweight-deleted-rows}

For every part with a lightweight delete mask, the query calculates each projection again from the part and compares it with the projection part. A projection part which holds lightweight-deleted rows fails the check and is marked broken, so queries read the parent part instead of it. The next mutation of the part, for example `ALTER TABLE t0 MATERIALIZE PROJECTION p`, or a merge rebuilds it; until then, every `CHECK TABLE` with the setting reports it. The broken mark is not persistent: run the mutation before the server restarts, or run the check again after the restart. An aggregate projection part which could not be verified is listed in the `message` column of a passed check; rebuild it with `ALTER TABLE ... CLEAR PROJECTION` and `ALTER TABLE ... MATERIALIZE PROJECTION`.

On a `ReplicatedMergeTree` table, the query marks the projection part as broken only on the replica which runs it. If another replica executes the next mutation first, the projection is not rebuilt, and queries can read it again. To rebuild it on every replica, run `ALTER TABLE ... CLEAR PROJECTION` and then `ALTER TABLE ... MATERIALIZE PROJECTION`.

The check reads the columns required by the projections from every checked part with a lightweight delete mask.

Projections whose queries contain functions that are nondeterministic depending on their arguments, such as `arrayReduce` with an unseeded `groupArraySample`, are not reliably verifiable: the check can report false failures for them and mark healthy normal or aggregate projection parts as broken. Functions which are nondeterministic by themselves (for example `rand`, `now`, `dictGet`), subqueries and tables on the right side of `IN` are recognized, and such projections are reported as not verified.

## If the Data Is Corrupted {#if-the-data-is-corrupted}

If the table is corrupted, you can copy the non-corrupted data to another table. To do this:

1.  Create a new table with the same structure as damaged table. To do this execute the query `CREATE TABLE <new_table_name> AS <damaged_table_name>`.
2.  Set the `max_threads` value to 1 to process the next query in a single thread. To do this run the query `SET max_threads = 1`.
3.  Execute the query `INSERT INTO <new_table_name> SELECT * FROM <damaged_table_name>`. This request copies the non-corrupted data from the damaged table to another table. Only the data before the corrupted part will be copied.
4.  Restart the `clickhouse-client` to reset the `max_threads` value.
)DOCS_MD",
        .syntax = R"(
CHECK TABLE table_name [PARTITION partition_expression | PART part_name] [FORMAT format] [SETTINGS check_query_single_value_result = (0|1) [, other_settings]]
)",
        .related = {"CHECK DATABASE", "SYSTEM", "OPTIMIZE"},
    };

    documentation["CHECK DATABASE"] =
    {
        .description = R"DOCS_MD(
The `CHECK DATABASE` query verifies the health of a database.

Its primary use is with the [`DataLakeCatalog`](/reference/engines/database-engines/datalake) database engine, where it checks that the external catalog backing the database is reachable and that its list of tables can be retrieved. This is a lightweight probe: it confirms connectivity and authentication without reading any table data.

## Syntax {#syntax}

The basic syntax of the query is as follows:

```sql
CHECK DATABASE database_name
```

- `database_name`: Specifies the name of the database that you want to check.

The query does not return a result set. If the check succeeds, the query completes without producing any rows. If the check fails - for example, when the catalog cannot be reached or the credentials are no longer valid - the query throws an exception describing the failure.

## Behavior {#behavior}

For a database with the [`DataLakeCatalog`](/reference/engines/database-engines/datalake) engine, `CHECK DATABASE`:

- Connects to the external catalog (for example, AWS Glue, Databricks Unity, Hive Metastore, or an Iceberg REST catalog) and retrieves its list of tables.
- Reports success if the catalog is reachable and authentication is valid.
- Does not require the catalog to contain any tables: an empty but reachable catalog is still considered healthy.

For database engines that do not implement a dedicated health check, `CHECK DATABASE` completes successfully without performing any work.

Executing `CHECK DATABASE` requires the `CHECK` privilege on the database (see [`GRANT`](/reference/statements/grant)).

## Examples {#examples}

Check a `DataLakeCatalog` database named `datalake`:

```sql title="Query"
CHECK DATABASE datalake;
```

If the catalog is reachable and the credentials are valid, the query completes successfully and returns no rows.

If the catalog cannot be reached, the query throws an exception instead. The exact message depends on the catalog type and the underlying failure (for example, a connection error, an HTTP status such as `401 Unauthorized`, or a DNS resolution failure).

## See also {#see-also}

- [`CHECK TABLE`](/reference/statements/check-table)
- [`DataLakeCatalog`](/reference/engines/database-engines/datalake)
)DOCS_MD",
        .syntax = R"(
CHECK DATABASE database_name
)",
        .related = {"CHECK TABLE", "CREATE DATABASE"},
    };

    return documentation;
}

}
