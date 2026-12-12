#include <Parsers/ParserUpdateQuery.h>
#include <Parsers/ASTUpdateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/parseDatabaseAndTableName.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/ParserSetQuery.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ParserPartition.h>
#include <Common/MapWithMemoryTracking.h>

namespace DB
{

bool ParserUpdateQuery::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    auto query = make_intrusive<ASTUpdateQuery>();
    node = query;

    ParserKeyword s_update(Keyword::UPDATE);
    ParserKeyword s_set(Keyword::SET);
    ParserKeyword s_where(Keyword::WHERE);
    ParserKeyword s_on{Keyword::ON};
    ParserKeyword s_settings(Keyword::SETTINGS);
    ParserKeyword s_in_partition(Keyword::IN_PARTITION);

    ParserExpression parser_exp_elem;

    ParserList parser_assignment_list(
        std::make_unique<ParserAssignment>(),
        std::make_unique<ParserToken>(TokenType::Comma));

    if (!s_update.ignore(pos, expected))
        return false;

    if (!parseDatabaseAndTableAsAST(pos, expected, query->database, query->table))
        return false;

    if (s_on.ignore(pos, expected))
    {
        String cluster_str;
        if (!ASTQueryWithOnCluster::parse(pos, cluster_str, expected))
            return false;
        query->cluster = cluster_str;
    }

    if (!s_set.ignore(pos, expected))
        return false;

    if (!parser_assignment_list.parse(pos, query->assignments, expected))
        return false;

    if (s_in_partition.ignore(pos, expected))
    {
        ParserList partition_list_parser(
            std::make_unique<ParserPartition>(), std::make_unique<ParserToken>(TokenType::Comma), false);
        ASTPtr partition_list_ast;
        if (!partition_list_parser.parse(pos, partition_list_ast, expected))
            return false;

        auto & partition_list = partition_list_ast->as<ASTExpressionList &>();
        if (partition_list.children.size() == 1)
            query->partition = std::move(partition_list.children[0]);
        else
            query->partitions = std::move(partition_list_ast);
    }

    if (!s_where.ignore(pos, expected))
        return false;

    if (!parser_exp_elem.parse(pos, query->predicate, expected))
        return false;

    /// ParserExpression, in contrast to ParserExpressionWithOptionalAlias,
    /// does not expect an alias after the expression. However, in certain cases,
    /// it uses ParserExpressionWithOptionalAlias recursively, and use its result.
    /// This is the case when it parses a single expression in parentheses, e.g.,
    /// it does not allow
    /// 1 AS x
    /// but it can parse
    /// (1 AS x)
    /// which we should not allow as well.
    if (!query->predicate->tryGetAlias().empty())
        return false;

    if (s_settings.ignore(pos, expected))
    {
        ParserSetQuery parser_settings(true);
        if (!parser_settings.parse(pos, query->settings_ast, expected))
            return false;
    }

    auto add_to_children = [&](const auto & ast)
    {
        if (ast)
            query->children.push_back(ast);
    };

    add_to_children(query->database);
    add_to_children(query->table);
    add_to_children(query->partition);
    add_to_children(query->partitions);
    add_to_children(query->predicate);
    add_to_children(query->assignments);
    add_to_children(query->settings_ast);

    return true;
}

MapWithMemoryTracking<String, Documentation> ParserUpdateQuery::getDocumentation() const
{
    MapWithMemoryTracking<String, Documentation> documentation;

    documentation["UPDATE"] =
    {
        .description = R"DOCS_MD(
import { BetaBadge } from "/snippets/components/BetaBadge/BetaBadge.jsx";

<BetaBadge/>

<Note>
Lightweight updates are currently beta.
If you run into problems, kindly open an issue in the [ClickHouse repository](https://github.com/clickhouse/clickhouse/issues).
</Note>

The lightweight `UPDATE` statement updates rows in a table `[db.]table` that match the expression `filter_expr`.
It is called "lightweight update" to contrast it to the [`ALTER TABLE ... UPDATE`](/reference/statements/alter/update) query, which is a heavyweight process that rewrites entire columns in data parts.
It is only available for the [`MergeTree`](/reference/engines/table-engines/mergetree-family/mergetree) table engine family.

```sql
UPDATE [db.]table [ON CLUSTER cluster] SET column1 = expr1 [, ...] [IN PARTITION partition_expr1 [, partition_expr2 ...]] WHERE filter_expr;
```

The `filter_expr` must be of type `UInt8`. This query updates values of the specified columns to the values of the corresponding expressions in rows for which the `filter_expr` takes a non-zero value.
Values are cast to the column type using the `CAST` operator. Updating columns used in the calculation of the primary or partition keys, or in a `TTL` expression, is not supported.

The `IN PARTITION` clause limits the update to the listed partitions. Without it, on tables of the `ReplicatedMergeTree` family, when the [optimize_mutations_with_partition_pruning](/reference/settings/session-settings/optimize) setting is enabled (the default), ClickHouse automatically detects partition key conditions in `filter_expr` and only updates the affected partitions. On non-replicated `MergeTree` tables, use an explicit `IN PARTITION` clause to limit an update to specific partitions.

## Examples {#examples}

```sql
UPDATE hits SET Title = 'Updated Title' WHERE EventDate = today();

UPDATE wikistat SET hits = hits + 1, time = now() WHERE path = 'ClickHouse';
```

## Lightweight updates are immediately visible in queries {#lightweight-update-does-not-update-data-immediately}

Lightweight `UPDATE` makes updated values immediately visible in `SELECT` queries by applying **patch parts**. Queries do not need to wait for a merge to read the updated values.
Patch parts are a special kind of data part that contains only the updated columns and rows. Creating them does not immediately modify the original data physically in storage.
The update process is similar to an `INSERT ... SELECT ...` query, and the `UPDATE` query waits until patch part creation is completed before returning.

Query visibility and physical materialization are separate:

- **Query visibility:** `SELECT` queries apply patches to read the updated values before those patches are materialized into the original data parts.
- **Physical materialization:** subsequent merges and mutations incorporate the updated values into the data parts.
- **Cleanup:** patch parts are automatically removed once all active parts have the patches materialized.

For the consistency of concurrent updates, see [Concurrent operations](#concurrent-operations).

## Lightweight updates requirements {#lightweight-update-requirements}

Lightweight updates are supported for [`MergeTree`](/reference/engines/table-engines/mergetree-family/mergetree), [`ReplacingMergeTree`](/reference/engines/table-engines/mergetree-family/replacingmergetree), [`CollapsingMergeTree`](/reference/engines/table-engines/mergetree-family/collapsingmergetree), [`VersionedCollapsingMergeTree`](/reference/engines/table-engines/mergetree-family/versionedcollapsingmergetree) engines and their [`Replicated`](/reference/engines/table-engines/mergetree-family/replication) and [`Shared`](/products/cloud/features/infrastructure/shared-merge-tree) versions.

To use lightweight updates, materialization of `_block_number` and `_block_offset` columns must be enabled using table settings [`enable_block_number_column`](/reference/settings/merge-tree-settings/enable-block#enable_block_number_column) and [`enable_block_offset_column`](/reference/settings/merge-tree-settings/enable-block#enable_block_offset_column).

## Lightweight deletes {#lightweight-delete}

A [lightweight `DELETE`](/reference/statements/delete) query can be run as a lightweight `UPDATE` instead of a `ALTER UPDATE` mutation. The implementation of lightweight `DELETE` is controlled by setting [`lightweight_delete_mode`](/reference/settings/session-settings/lightweight#lightweight_delete_mode).

## Performance considerations {#performance-considerations}

**Advantages of lightweight updates:**
- The latency of the update is comparable to the latency of the `INSERT ... SELECT ...` query
- Only updated columns and values are written, not entire columns in data parts
- No need to wait for currently running merges/mutations to complete, therefore the latency of an update is predictable
- Parallel execution of lightweight updates is possible

**Potential performance impacts:**
- Adds an overhead to `SELECT` queries that need to apply patches
- [Skipping indexes](/reference/engines/table-engines/mergetree-family/mergetree#table_engine-mergetree-data_skipping-indexes) will not be used for columns in data parts that have patches to be applied. [Projections](/reference/engines/table-engines/mergetree-family/mergetree#projections) will not be used if there are patch parts for table, including for data parts that don't have patches to be applied. With the setting `optimize_use_projection_filtering_with_patch_parts` enabled, they can still be used to filter the data read from the table (for example, projections that store `_part_offset`), except in data parts with patches that update a column the projection is built from.
- Small updates which are too frequent may lead to a "too many parts" error. It is recommended to batch several updates into a single query, for example by putting ids for updates in a single `IN` clause in the `WHERE` clause
- Lightweight updates are designed to update small amounts of rows (up to about 10% of the table). If you need to update a larger amount, it is recommended to use the [`ALTER TABLE ... UPDATE`](/reference/statements/alter/update) mutation

## Concurrent operations {#concurrent-operations}

Lightweight updates don't wait for currently running merges/mutations to complete unlike heavy mutations.
The consistency of concurrent lightweight updates is controlled by settings [`update_sequential_consistency`](/reference/settings/session-settings/update#update_sequential_consistency) and [`update_parallel_mode`](/reference/settings/session-settings/update#update_parallel_mode).

## Update permissions {#update-permissions}

`UPDATE` requires the `ALTER UPDATE` privilege. To enable `UPDATE` statements on a specific table for a given user, run:

```sql
GRANT ALTER UPDATE ON db.table TO username;
```

## Details of the implementation {#details-of-the-implementation}

Patch parts are the same as the regular parts, but contain only updated columns and several system columns:
- `_part` - the name of the original part
- `_part_offset` - the row number in the original part
- `_block_number` - the block number of the row in the original part
- `_block_offset` - the block offset of the row in the original part
- `_data_version` - the data version of the updated data (block number allocated for the `UPDATE` query)

On average it gives about 40 bytes (uncompressed data) of overhead per updated row in the patch parts.
System columns help to find rows in the original part which should be updated.
System columns are related to the [virtual columns](/reference/engines/table-engines/mergetree-family/mergetree#virtual-columns) in the original part, which are added for reading if patch parts should be applied.
Patch parts are sorted by `_part` and `_part_offset`.

Patch parts belong to different partitions than the original part.
The partition id of the patch part is `patch-<hash of column names in patch part>-<original_partition_id>`.
Therefore patch parts with different columns are stored in different partitions.
For example three updates `SET x = 1 WHERE <cond>`, `SET y = 1 WHERE <cond>` and `SET x = 1, y = 1 WHERE <cond>` will create three patch parts in three different partitions.

Patch parts can be merged among themselves to reduce the amount of applied patches on `SELECT` queries and reduce the overhead. Merging of patch parts uses the [replacing](/reference/engines/table-engines/mergetree-family/replacingmergetree) merge algorithm with `_data_version` as a version column.
Therefore patch parts always store the latest version for each updated row in the part.

Lightweight updates don't wait for currently running merges and mutations to finish and always use a current snapshot of data parts to execute an update and produce a patch part.
Because of that there can be two cases of applying patch parts.

For example if we read part `A`, we need to apply patch part `X`:
- if `X` contains part `A` itself. It happens if `A` was not participating in merge when `UPDATE` was executed.
- if `X` contains part `B` and `C`, which are covered by part `A`. It happens if there was a merge (`B`, `C`) -> `A` running when `UPDATE` was executed.

For these two cases there are two ways to apply patch parts respectively:
- Using merge by sorted columns `_part`, `_part_offset`.
- Using join by `_block_number`, `_block_offset` columns.

The join mode is slower and requires more memory than the merge mode, but it is used less often.

## Related Content {#related-content}

- [`ALTER UPDATE`](/reference/statements/alter/update) - Heavy `UPDATE` operations
- [Lightweight `DELETE`](/reference/statements/delete) - Lightweight `DELETE` operations
- [`APPLY PATCHES`](/reference/statements/alter/apply-patches) - Force physical materialization of patches to data parts (mutation operation)
)DOCS_MD",
        .syntax = R"(
UPDATE [db.]table [ON CLUSTER cluster] SET column1 = expr1 [, ...] [IN PARTITION partition_expr1 [, partition_expr2 ...]] WHERE filter_expr
)",
        .related = {"ALTER TABLE ... UPDATE", "ALTER TABLE ... APPLY PATCHES", "DELETE", "INSERT INTO"},
    };

    return documentation;
}

}
