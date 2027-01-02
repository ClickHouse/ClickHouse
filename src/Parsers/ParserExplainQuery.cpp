#include <Parsers/ParserExplainQuery.h>

#include <Parsers/ASTExplainQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/ParserSelectWithUnionQuery.h>
#include <Parsers/ParserInsertQuery.h>
#include <Parsers/ParserSetQuery.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/ParserSystemQuery.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SipHash.h>

namespace DB
{

bool ParserExplainQuery::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    ASTExplainQuery::ExplainKind kind = {};

    ParserKeyword s_ast(Keyword::AST);
    ParserKeyword s_explain(Keyword::EXPLAIN);
    ParserKeyword s_syntax(Keyword::SYNTAX);
    ParserKeyword s_query_tree(Keyword::QUERY_TREE);
    ParserKeyword s_pipeline(Keyword::PIPELINE);
    ParserKeyword s_plan(Keyword::PLAN);
    ParserKeyword s_estimates(Keyword::ESTIMATE);
    ParserKeyword s_table_override(Keyword::TABLE_OVERRIDE);
    ParserKeyword s_current_transaction(Keyword::CURRENT_TRANSACTION);
    ParserKeyword s_analyze(Keyword::ANALYZE);
    ParserKeyword s_whatif(Keyword::WHATIF);
    ParserKeyword s_substrait(Keyword::SUBSTRAIT);
    ParserKeyword s_ai(Keyword::AI);

    if (s_explain.ignore(pos, expected))
    {
        kind = ASTExplainQuery::QueryPlan;

        if (s_ast.ignore(pos, expected))
            kind = ASTExplainQuery::ExplainKind::ParsedAST;
        else if (s_syntax.ignore(pos, expected))
            kind = ASTExplainQuery::ExplainKind::AnalyzedSyntax;
        else if (s_query_tree.ignore(pos, expected))
            kind = ASTExplainQuery::ExplainKind::QueryTree;
        else if (s_pipeline.ignore(pos, expected))
            kind = ASTExplainQuery::ExplainKind::QueryPipeline;
        else if (s_plan.ignore(pos, expected))
            kind = ASTExplainQuery::ExplainKind::QueryPlan;
        else if (s_estimates.ignore(pos, expected))
            kind = ASTExplainQuery::ExplainKind::QueryEstimates;
        else if (s_table_override.ignore(pos, expected))
            kind = ASTExplainQuery::ExplainKind::TableOverride;
        else if (s_current_transaction.ignore(pos, expected))
            kind = ASTExplainQuery::ExplainKind::CurrentTransaction;
        else if (s_analyze.ignore(pos, expected))
            kind = ASTExplainQuery::ExplainKind::Analyze;
        else if (s_whatif.ignore(pos, expected))
            kind = ASTExplainQuery::ExplainKind::WhatIf;
        else if (s_substrait.ignore(pos, expected))
            kind = ASTExplainQuery::ExplainKind::Substrait;
        else if (s_ai.ignore(pos, expected))
            kind = ASTExplainQuery::ExplainKind::AI;
    }
    else
        return false;

    auto explain_query = make_intrusive<ASTExplainQuery>(kind);

    {
        ASTPtr settings;
        ParserSetQuery parser_settings(true, false);

        auto begin = pos;
        if (parser_settings.parse(pos, settings, expected))
            explain_query->setSettings(std::move(settings), String(textBetween(begin, pos)));
        else
            pos = begin;
    }

    ParserCreateTableQuery create_p;
    ParserSelectWithUnionQuery select_p;
    ParserInsertQuery insert_p(end, allow_settings_after_format_in_insert);
    ParserSystemQuery system_p;
    ASTPtr query;
    const auto query_begin = pos;
    if (kind == ASTExplainQuery::ExplainKind::ParsedAST)
    {
        ParserQuery p(end, allow_settings_after_format_in_insert);
        bool parsed_query = false;
        if (p.parse(pos, query, expected))
        {
            explain_query->setExplainedQuery(std::move(query));
            parsed_query = true;
        }
        /// Allow parentheses around inner EXPLAIN queries
        if (!parsed_query && pos->type == TokenType::OpeningRoundBracket)
        {
            auto saved = pos;
            ++pos;
            if (p.parse(pos, query, expected) && pos->type == TokenType::ClosingRoundBracket)
            {
                ++pos;
                explain_query->setExplainedQuery(std::move(query));
                parsed_query = true;
            }
            else
            {
                pos = saved;
            }
        }
        if (!parsed_query)
            return false;
    }
    else if (kind == ASTExplainQuery::ExplainKind::TableOverride)
    {
        ASTPtr table_function;
        if (!ParserFunction(true, true).parse(pos, table_function, expected))
            return false;
        ASTPtr table_override;
        if (!ParserTableOverrideDeclaration(false).parse(pos, table_override, expected))
            return false;
        explain_query->setTableFunction(table_function);
        explain_query->setTableOverride(table_override);
    }
    else if (kind == ASTExplainQuery::ExplainKind::QueryTree || kind == ASTExplainQuery::ExplainKind::Substrait)
    {
        if (select_p.parse(pos, query, expected))
            explain_query->setExplainedQuery(std::move(query));
        else
            return false;
    }
    else if (kind == ASTExplainQuery::ExplainKind::CurrentTransaction)
    {
        /// Nothing to parse
    }
    else if (select_only)
    {
        if (select_p.parse(pos, query, expected))
            explain_query->setExplainedQuery(std::move(query));
        else
            return false;
    }
    else if (select_p.parse(pos, query, expected) ||
        create_p.parse(pos, query, expected) ||
        insert_p.parse(pos, query, expected) ||
        system_p.parse(pos, query, expected))
    {
        /// When the inner query is INSERT ... SELECT ... FORMAT <fmt>, the INSERT parser
        /// consumes the trailing FORMAT clause as part of itself. But for EXPLAIN, the
        /// FORMAT should apply to the EXPLAIN output, not to the inner INSERT.
        /// We only do this when there is no second FORMAT keyword following -- if there
        /// is one, the user wrote the double-FORMAT form explicitly and the first FORMAT
        /// genuinely belongs to the INSERT.
        /// We also keep the FORMAT on the INSERT when it describes the insert's input data,
        /// i.e. when the data is read FROM INFILE or via the `input` table function -- in
        /// those cases the format is required for the insert input, not the EXPLAIN output.
        ASTPtr explain_output_format;
        if (auto * insert_query = query->as<ASTInsertQuery>())
        {
            ASTPtr input_function;
            insert_query->tryFindInputFunction(input_function);

            if (insert_query->select && !insert_query->format.empty() && !insert_query->infile && !input_function)
            {
                ParserKeyword s_format(Keyword::FORMAT);
                if (!s_format.checkWithoutMoving(pos, expected))
                {
                    /// We set the output format on the EXPLAIN query directly instead of rewinding
                    /// `pos` and letting ParserQueryWithOutput re-parse it: a `pos` rewind is only
                    /// correct when `FORMAT <name>` is the last thing the INSERT consumed, which is
                    /// not the case when SETTINGS follow the FORMAT
                    /// (allow_settings_after_format_in_insert).
                    explain_output_format = make_intrusive<ASTIdentifier>(insert_query->format);
                    setIdentifierSpecial(explain_output_format);

                    insert_query->format.clear();
                    insert_query->data = nullptr;
                    insert_query->end = nullptr;
                }
            }
        }

        explain_query->setExplainedQuery(std::move(query));

        /// Attach the moved FORMAT only after setExplainedQuery, so that the explained query
        /// is added to the children first, as the rest of the code expects.
        if (explain_output_format)
            explain_query->set(explain_query->format_ast, std::move(explain_output_format));
    }
    else
    {
        return false;
    }

    if (kind == ASTExplainQuery::AI && explain_query->getSettings()
        && explain_query->getSettings()->as<ASTSetQuery &>().changes.tryGet("use_history"))
    {
        const auto text = textBetween(query_begin, pos);
        explain_query->explained_query_hash = sipHash64(text.data(), text.size());
    }
    node = std::move(explain_query);
    return true;
}

MapWithMemoryTracking<String, Documentation> ParserExplainQuery::getDocumentation() const
{
    MapWithMemoryTracking<String, Documentation> documentation;

    documentation["EXPLAIN"] =
    {
        .description = String(R"DOCS_MD(
import { ExperimentalBadge } from "/snippets/components/ExperimentalBadge/ExperimentalBadge.jsx";
import { CloudNotSupportedBadge } from "/snippets/components/CloudNotSupportedBadge/CloudNotSupportedBadge.jsx";

Shows the execution plan of a statement.

<div class='vimeo-container'>
  <Frame>
<iframe src="//www.youtube.com/embed/hP6G2Nlz_cA"
    frameborder="0"
    allow="autoplay;
    fullscreen;
    picture-in-picture"
    allowfullscreen>
  </iframe>
</Frame>
</div>

Syntax:

```sql
EXPLAIN [AST | SYNTAX | QUERY TREE | PLAN | PIPELINE | ANALYZE | ESTIMATE | AI | TABLE OVERRIDE | WHATIF | SUBSTRAIT] [setting = value, ...]
    [
      SELECT ... |
      tableFunction(...) [COLUMNS (...)] [ORDER BY ...] [PARTITION BY ...] [PRIMARY KEY] [SAMPLE BY ...] [TTL ...]
    ]
    [FORMAT ...]

EXPLAIN CURRENT TRANSACTION [FORMAT ...]
```

Example:

```sql
EXPLAIN SELECT sum(number) FROM numbers(10) UNION ALL SELECT sum(number) FROM numbers(10) ORDER BY sum(number) ASC FORMAT TSV;
```

```sql
Output: sum(number)

Union
├──Aggregating
│  │  Keys:
│  │  Aggregates: sum(number)
│  │  Skip merging: 0
│  └──ReadFromSystemNumbers
│        Output: number
└──Sorting (Sorting for ORDER BY)
   │  Sort description: sum(number) ASC
   └──Aggregating
      │  Keys:
      │  Aggregates: sum(number)
      │  Skip merging: 0
      └──ReadFromSystemNumbers
            Output: number
```

## EXPLAIN Types {#explain-types}

- `AST` — Abstract syntax tree.
- `SYNTAX` — Query text after AST-level optimizations.
- `QUERY TREE` — Query tree after Query Tree level optimizations.
- `PLAN` — Query execution plan.
- `PIPELINE` — Query execution pipeline.
- `ANALYZE` — Executes the query and annotates the execution plan with measured runtime metrics.
- `ESTIMATE` — Estimated number of rows, marks and parts to be read from the tables while processing the query.
- `TABLE OVERRIDE` — Validated result of a table override on a table-function schema.
- `SUBSTRAIT` — Query plan serialized to the [Substrait](https://substrait.io/) format.
- `CURRENT TRANSACTION` - The transaction of the current session.

### EXPLAIN AST {#explain-ast}

Dump query AST. Supports all types of queries, not only `SELECT`.

Settings:

- `graph` – Prints AST as a graph described in the [DOT](https://en.wikipedia.org/wiki/DOT_(graph_description_language)) graph description language. Default: 0.

Examples:

```sql
EXPLAIN AST SELECT 1;
```

```sql
SelectWithUnionQuery (children 1)
 ExpressionList (children 1)
  SelectQuery (children 1)
   ExpressionList (children 1)
    Literal UInt64_1
```

```sql
EXPLAIN AST ALTER TABLE t1 DELETE WHERE date = today();
```

```sql
  explain
  AlterQuery  t1 (children 1)
   ExpressionList (children 1)
    AlterCommand 27 (children 1)
     Function equals (children 1)
      ExpressionList (children 2)
       Identifier date
       Function today (children 1)
        ExpressionList
```

### EXPLAIN SYNTAX {#explain-syntax}

Shows the Abstract Syntax Tree (AST) of a query after syntax analysis.

It's done by parsing the query, constructing query AST and query tree, optionally running query analyzer and optimization passes, and then converting the query tree back to the query AST.

Settings:

- `oneline` – Print the query in one line. Default: `0`.
- `run_query_tree_passes` – Run query tree passes before dumping the query tree. Default: `0`.
- `query_tree_passes` – If `run_query_tree_passes` is set, specifies how many passes to run. Without specifying `query_tree_passes` it runs all the passes.
- `single_record` – Return the reformatted query as a single multi-line record instead of one record per line. Default: `1` (controlled by the `explain_syntax_single_record` setting). Set to `0` to restore the historical one-record-per-line output, or set `explain_syntax_single_record = 0` (globally or in per-query `SETTINGS`), or set `compatibility` to any version older than `26.8`.

Examples:

```sql title="Query"
EXPLAIN SYNTAX SELECT * FROM system.numbers AS a, system.numbers AS b, system.numbers AS c WHERE a.number = b.number AND b.number = c.number;
```

```sql title="Response"
SELECT *
FROM system.numbers AS a, system.numbers AS b, system.numbers AS c
WHERE (a.number = b.number) AND (b.number = c.number)
```

With `run_query_tree_passes`:

```sql title="Query"
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT * FROM system.numbers AS a, system.numbers AS b, system.numbers AS c WHERE a.number = b.number AND b.number = c.number;
```

```sql title="Response"
SELECT
    __table1.number AS `a.number`,
    __table2.number AS `b.number`,
    __table3.number AS `c.number`
FROM system.numbers AS __table1
ALL INNER JOIN system.numbers AS __table2 ON __table1.number = __table2.number
ALL INNER JOIN system.numbers AS __table3 ON __table2.number = __table3.number
```

### EXPLAIN QUERY TREE {#explain-query-tree}

Settings:

- `run_passes` — Run all query tree passes before dumping the query tree. Default: `1`.
- `dump_passes` — Dump information about used passes before dumping the query tree. Default: `0`.
- `passes` — Specifies how many passes to run. If set to `-1`, runs all the passes. Default: `-1`.
- `dump_tree` — Display the query tree. Default: `1`.
- `dump_ast` — Display the query AST generated from the query tree. Default: `0`.

Example:
```sql
EXPLAIN QUERY TREE SELECT id, value FROM test_table;
```

```sql
QUERY id: 0
  PROJECTION COLUMNS
    id UInt64
    value String
  PROJECTION
    LIST id: 1, nodes: 2
      COLUMN id: 2, column_name: id, result_type: UInt64, source_id: 3
      COLUMN id: 4, column_name: value, result_type: String, source_id: 3
  JOIN TREE
    TABLE id: 3, table_name: default.test_table
```

### EXPLAIN PLAN {#explain-plan}

Dump query plan steps.

Settings:

- `optimize` — Controls whether query plan optimizations are applied before displaying the plan. Default: 1.
- `header` — Prints output header for step. Default: 0.
- `description` — Prints step description. Default: 1.
- `indexes` — Shows used indexes, the number of filtered parts and the number of filtered granules for every index applied. Default: 0. Supported for [MergeTree](/reference/engines/table-engines/mergetree-family/mergetree) tables. Starting from ClickHouse >= v25.9, this statement only shows reasonable output when used with `SETTINGS use_query_condition_cache = 0, use_skip_indexes_on_data_read = 0`.
- `projections` — Shows all analyzed projections and their effect on part-level filtering based on projection primary key conditions. For each projection, this section includes statistics such as the number of parts, rows, marks, and ranges that were evaluated using the projection's primary key. It also shows how many data parts were skipped due to this filtering, without reading from the projection itself. Whether a projection was actually used for reading or only analyzed for filtering can be determined by the `description` field. Default: 0. Supported for [MergeTree](/reference/engines/table-engines/mergetree-family/mergetree) tables.
- `actions` — Prints detailed information about step actions. Default: 1.
- `sorting` — Prints the sort description for each plan step that produces sorted output. Default: 0.
- `keep_logical_steps` — Keeps logical plan steps for joins instead of converting them to physical join implementations. Default: 0.
- `json` — Prints query plan steps as a row in [JSON](/reference/formats/JSON/JSON) format. Default: 0. It is recommended to use [TabSeparatedRaw (TSVRaw)](/reference/formats/TabSeparated/TabSeparatedRaw) format to avoid unnecessary escaping.
- `input_headers` — Prints input headers for step. Default: 0. Mostly useful only for developers to debug issues related to input-output header mismatch.
- `column_structure` — Prints also the structure of columns in headers on top of their name and type. Default: 0. Mostly useful only for developers to debug issues related to input-output header mismatch.
- `distributed` — Shows query plans executed on remote nodes for distributed tables or parallel replicas. Not supported together with `json`. Default: 0.
- `fragments` — For a query executed by stateless workers (`make_distributed_plan = 1`), prints the plan of every query fragment and the exchanges between the fragments. Requires `optimize = 1`. Not supported together with `distributed`. Default: 0. See [Query fragments](#explain-plan-fragments) and, with `json = 1`, [Query fragments in JSON](#explain-plan-fragments-json).
- `tree` — Draws every step except `Expression` as a box connected to the boxes of its inputs, with the details `EXPLAIN` prints under the step. The nested plans of a step, such as the per-table plans of `ReadFromMerge`, are drawn after the main drawing, each as a plan of its own. For a query executed by stateless workers (`make_distributed_plan = 1`), also draws the query fragments as frames around their steps and the exchanges as edges between the fragments, followed by the exchanges and the levels. Requires `optimize = 1`. Not supported together with `fragments`, `json` or `distributed`. Default: 0. See [Query fragment tree](#explain-plan-fragments-tree).
- `compact` — When enabled, hides expression steps and detailed action info (inputs, functions, aliases, and output positions) from the plan. Only has an effect when `actions = 1`. Default: 1.
- `pretty` — Prints the plan tree using line-drawing characters (├──, └──, │) instead of indentation to visualize the hierarchy. Also formats join step properties inline. Default: 1.

<Note>
By default, `explain_query_plan_default = 'pretty'`, so `actions`, `compact`, and `pretty` are initialized to `1` and the plan is rendered in the compact, pretty, action-annotated form. Specifying any of these options explicitly in the `EXPLAIN` statement (for example, `EXPLAIN actions = 0, compact = 0, pretty = 0 SELECT ...`) always overrides the default.

Prior to ClickHouse 26.7 the defaults for `actions`, `compact`, and `pretty` were `0`. You can still get that output by setting `explain_query_plan_default = 'legacy'` (globally or in per-query `SETTINGS`), or by setting `compatibility` to any version older than `26.7`.

The `json` and `distributed` options do not enable the `pretty` defaults (`actions`, `compact`, and `pretty`), even when `explain_query_plan_default = 'pretty'`. To include action details in their output, set `actions = 1` manually.
</Note>

Example:

```sql
EXPLAIN SELECT sum(number) FROM numbers(10) GROUP BY number % 4  LIMIT 1;
```

```sql
Output: sum(number)

Limit (preliminary LIMIT)
│  Limit 1
│  Offset 0
└──Aggregating
   │  Keys: number MOD 4
   │  Aggregates: sum(number)
   │  Skip merging: 0
   └──ReadFromSystemNumbers
         Output: number
```

<Note>
Step and query cost estimation is not supported.
</Note>

When `json = 1`, the query plan is represented in JSON format. Every node is a dictionary that always has the keys `Node Type`, `Node Id`, and `Plans`. `Node Type` is a string with the step name, and `Node Id` is a unique step identifier (the step name with a numeric suffix, e.g. `Union_10`). `Plans` is an array with child step descriptions. Other optional keys may be added depending on node type and settings. With `fragments = 1`, the document also describes the query fragments and the exchanges between them, see [Query fragments in JSON](#explain-plan-fragments-json).

Example:

```sql
EXPLAIN json = 1, description = 0 SELECT 1 UNION ALL SELECT 2 FORMAT TSVRaw;
```

```json
[
  {
    "Plan": {
      "Node Type": "Union",
      "Node Id": "Union_10",
      "Plans": [
        {
          "Node Type": "Expression",
          "Node Id": "Expression_13",
          "Plans": [
            {
              "Node Type": "ReadFromStorage",
              "Node Id": "ReadFromStorage_0"
            }
          ]
        },
        {
          "Node Type": "Expression",
          "Node Id": "Expression_16",
          "Plans": [
            {
              "Node Type": "ReadFromStorage",
              "Node Id": "ReadFromStorage_4"
            }
          ]
        }
      ]
    }
  }
]
```

With `description` = 1, the `Description` key is added to the step:

```json
{
  "Node Type": "ReadFromStorage",
  "Description": "SystemOne"
}
```

With `header` = 1, the `Header` key is added to the step as an array of columns.

Example:

```sql
EXPLAIN json = 1, description = 0, header = 1 SELECT 1, 2 + dummy;
```

```json
[
  {
    "Plan": {
      "Node Type": "Expression",
      "Node Id": "Expression_5",
      "Header": [
        {
          "Name": "1",
          "Type": "UInt8"
        },
        {
          "Name": "plus(2, dummy)",
          "Type": "UInt16"
        }
      ],
      "Plans": [
        {
          "Node Type": "ReadFromStorage",
          "Node Id": "ReadFromStorage_0",
          "Header": [
            {
              "Name": "dummy",
              "Type": "UInt8"
            }
          ]
        }
      ]
    }
  }
]
```

With `indexes` = 1, the `Indexes` key is added. It contains an array of used indexes. Each index is described as JSON with `Type` key (a string `Partition Min-Max`, `Partition`, `Statistics`, `PrimaryKey` or `Skip`) and optional keys:

The `Statistics` index uses per-part column statistics (min/max values, and the number of `NULL` values for `Nullable` columns) to skip parts that cannot match the query filter.

- `Name` — The index name (currently only used for `Skip` indexes).
- `Keys` — The array of columns used by the index.
- `Condition` —  The used condition.
- `Description` — The index description (currently only used for `Skip` indexes).
- `Parts` — The number of parts after/before the index is applied.
- `Granules` — The number of granules after/before the index is applied.
- `Ranges` — The number of granules ranges after the index is applied.

Example:

```json
"Node Type": "ReadFromMergeTree",
"Indexes": [
  {
    "Type": "Partition Min-Max",
    "Keys": ["y"],
    "Condition": "(y in [1, +inf))",
    "Parts": 4/5,
    "Granules": 11/12
  },
  {
    "Type": "Partition",
    "Keys": ["y", "bitAnd(z, 3)"],
    "Condition": "and((bitAnd(z, 3) not in [1, 1]), and((y in [1, +inf)), (bitAnd(z, 3) not in [1, 1])))",
    "Parts": 3/4,
    "Granules": 10/11
  },
  {
    "Type": "PrimaryKey",
    "Keys": ["x", "y"],
    "Condition": "and((x in [11, +inf)), (y in [1, +inf)))",
    "Parts": 2/3,
    "Granules": 6/10,
    "Search Algorithm": "generic exclusion search"
  },
  {
    "Type": "Skip",
    "Name": "t_minmax",
    "Description": "minmax GRANULARITY 2",
    "Parts": 1/2,
    "Granules": 2/6
  },
  {
    "Type": "Skip",
    "Name": "t_set",
    "Description": "set GRANULARITY 2",
    "": 1/1,
    "Granules": 1/2
  }
]
```

With `projections` = 1, the `Projections` key is added. It contains an array of analyzed projections. Each projection is described as JSON with following keys:

- `Name` — The projection name.
- `Condition` —  The used projection primary key condition.
- `Description` — The description of how the projection is used (e.g. part-level filtering).
- `Selected Parts` — Number of parts selected by the projection.
- `Selected Marks` — Number of marks selected.
- `Selected Ranges` — Number of ranges selected.
- `Selected Rows` — Number of rows selected.
- `Filtered Parts` — Number of parts skipped due to part-level filtering.

Example:

```json
"Node Type": "ReadFromMergeTree",
"Projections": [
  {
    "Name": "region_proj",
    "Description": "Projection has been analyzed and is used for part-level filtering",
    "Condition": "(region in ['us_west', 'us_west'])",
    "Search Algorithm": "binary search",
    "Selected Parts": 3,
    "Selected Marks": 3,
    "Selected Ranges": 3,
    "Selected Rows": 3,
    "Filtered Parts": 2
  },
  {
    "Name": "user_id_proj",
    "Description": "Projection has been analyzed and is used for part-level filtering",
    "Condition": "(user_id in [107, 107])",
    "Search Algorithm": "binary search",
    "Selected Parts": 1,
    "Selected Marks": 1,
    "Selected Ranges": 1,
    "Selected Rows": 1,
    "Filtered Parts": 2
  }
]
```

With `actions` = 1, added keys depend on step type.

Example:

```sql
EXPLAIN json = 1, actions = 1, description = 0 SELECT 1 FORMAT TSVRaw;
```

```json
[
  {
    "Plan": {
      "Node Type": "Expression",
      "Node Id": "Expression_5",
      "Expression": {
        "Inputs": [
          {
            "Name": "dummy",
            "Type": "UInt8"
          }
        ],
        "Actions": [
          {
            "Node Type": "INPUT",
            "Result Type": "UInt8",
            "Result Name": "dummy",
            "Arguments": [0],
            "Removed Arguments": [0],
            "Result": 0
          },
          {
            "Node Type": "COLUMN",
            "Result Type": "UInt8",
            "Result Name": "1",
            "Column": "Const(UInt8)",
            "Arguments": [],
            "Removed Arguments": [],
            "Result": 1
          }
        ],
        "Outputs": [
          {
            "Name": "1",
            "Type": "UInt8"
          }
        ],
        "Positions": [1]
      },
      "Plans": [
        {
          "Node Type": "ReadFromStorage",
          "Node Id": "ReadFromStorage_0"
        }
      ]
    }
  }
]
```

With `compact = 0` and `actions = 1`, the `Expression` steps can be seen along with detailed information about expressions:

```sql
EXPLAIN actions = 1, compact = 0 SELECT sum(number) FROM numbers(10) GROUP BY number % 4;
```

```text
Output: sum(number)

Expression ((Project names + Projection))
│  Actions: INPUT : 0 -> sum(__table1.number) UInt64 : 0
│           INPUT :: 1 -> modulo(__table1.number, 4_UInt8) UInt8 : 1
│           ALIAS sum(__table1.number) :: 0 -> sum(number) UInt64 : 2
│  Positions: 2
└──Aggregating
   │  Keys: number MOD 4
   │  Aggregates: sum(number)
   │  Skip merging: 0
   └──Expression ((Before GROUP BY + Change column names to column identifiers))
      │  Actions: INPUT : 0 -> number UInt64 : 0
      │           COLUMN Const(UInt8) -> 4_UInt8 UInt8 : 1
      │           ALIAS number :: 0 -> __table1.number UInt64 : 2
      │           FUNCTION modulo(__table1.number : 2, 4_UInt8 :: 1) -> modulo(__table1.number, 4_UInt8) UInt8 : 0
      │  Positions: 0 2
      └──ReadFromSystemNumbers
            Output: number
```

With `distributed` = 1, the output includes not only the local query plan but also the query plans that will be executed on remote nodes. This is useful for analyzing and debugging distributed queries.

<Note>
`distributed` is rendered only in the legacy (non-`pretty`) form, because the `pretty` output does not integrate the remote shard plans into the plan tree. For this reason, enabling `distributed` automatically disables the `pretty` defaults (`actions`, `compact`, and `pretty`), regardless of `explain_query_plan_default`. You can still set `actions=1` manually. The `distributed` option is also not supported together with `json`.
</Note>

Example with distributed table:

```sql
EXPLAIN distributed=1 SELECT * FROM remote('127.0.0.{1,2}', numbers(2)) WHERE number = 1;
```

```sql
Union
  Expression ((Project names + (Projection + (Change column names to column identifiers + (Project names + Projection)))))
    Filter ((WHERE + Change column names to column identifiers))
      ReadFromSystemNumbers
  Expression ((Project names + (Projection + Change column names to column identifiers)))
    ReadFromRemote (Read from remote replica)
      Expression ((Project names + Projection))
        Filter ((WHERE + Change column names to column identifiers))
          ReadFromSystemNumbers
```

Example with parallel replicas:

```sql
SET enable_parallel_replicas = 2, max_parallel_replicas = 2, cluster_for_parallel_replicas = 'default';

EXPLAIN distributed=1 SELECT sum(number) FROM test_table GROUP BY number % 4;
```

```sql
Expression ((Project names + Projection))
  MergingAggregated
    Union
      Aggregating
        Expression ((Before GROUP BY + Change column names to column identifiers))
          ReadFromMergeTree (default.test_table)
      ReadFromRemoteParallelReplicas
        BlocksMarshalling
          Aggregating
            Expression ((Before GROUP BY + Change column names to column identifiers))
              ReadFromMergeTree (default.test_table)
```

In both examples, the query plan shows the complete execution flow including local and remote steps.

With `pretty` = 1, the plan tree is displayed using line-drawing characters instead of indentation, and additional information is shown for key steps:

- **Query output columns** are printed at the top of the plan.
- **Expressions** in filters, aggregation keys, sort descriptions, and window functions are displayed in human-readable SQL-like notation (e.g., `a + 1 > 5` instead of `greater(plus(a, 1), 5)`). Internal column identifier prefixes (such as `__table1.`) are removed for clarity.
- **Source steps** (such as `ReadFromMergeTree`) display their output columns.
- **Filter steps** display the filter condition in SQL notation. When runtime join filters are present, they are shown separately.
- **Aggregation steps** display keys and aggregate functions with their arguments (e.g., `sum(c)`, `count()`).
- **IN sets** from tuple literals show their values (truncated for large sets), subquery-based sets are labeled `subquery1`, `subquery2`, etc., and sets from `Set` engine tables show the table name.
- **Join steps** display the join relation using mathematical notation, the estimates the
  join-order optimizer produced for the step (cost, selectivity, output rows, and per-side rows),
  and the input columns of each side. The following symbols are used to represent different join
  types:

| Symbol | Join Type |
|--------|-----------|
| `⋈` | Inner Join |
| `⟕` | Left Join |
| `⟖` | Right Join |
| `⟗` | Full Join |
| `⋉` | Left Semi Join |
| `⋊` | Right Semi Join |
| `⋉` with strikethrough | Left Anti Join |
| `⋊` with strikethrough | Right Anti Join |
| `×` | Cross Join |

For example, `t1 ⟕ t2` means a left join between tables `t1` and `t2`.
The number in brackets after the table name (e.g., `t1[100]`) indicates the estimated row count
when table statistics are available.

Below the join relation, each join step prints the estimates the join-order optimizer produced for it:

```txt
Cost: estimated <cost>
Selectivity: estimated (NDV) <selectivity>
Output rows: estimated <rows>
Left: rows estimated <left_rows>
Right: rows estimated <right_rows>
```

- `Cost` — the cost of the whole join subtree under this step, which is the value the optimizer
  minimizes when it compares candidate join orders. The cost of a join is its estimated number of
  matched row pairs, `<selectivity> * <left_rows> * <right_rows>`, plus the cost of its inputs.
- `Selectivity` — the estimated fraction of the Cartesian product of the two sides that survives
  the join condition. It is derived from the number of distinct values (NDV) of the join keys:
  a key equality keeps about `1 / max(NDV_left, NDV_right)` of the pairs, and the smallest
  fraction over the join conditions is used.
- `Output rows` — the estimated number of rows the join produces:
  `<selectivity> * <left_rows> * <right_rows>` for an inner join, floored at `<left_rows>` for
  `LEFT`, at `<right_rows>` for `RIGHT`, and at `<left_rows> + <right_rows>` for `FULL`, because an
  outer join keeps every row of its preserved side. When a `SEMI` or `ANTI` join takes part in the
  reordering, it is estimated as a fraction of its preserved side,
  `<preserved_rows> * min(1, <selectivity> * <other_rows>)` for `SEMI` and the remaining rows for
  `ANTI`; otherwise it uses the formula of its join kind.
- `Left` / `Right` — the estimated number of rows entering the join from each side.

A value the optimizer could not estimate is reported as `no stats`. This happens when the
join-order optimization did not run — for example, when
[`query_plan_optimize_join_order_limit`](/reference/settings/session-settings/query-plan#query_plan_optimize_join_order_limit)
is `0` — or when there is no basis for the estimate.

The `Input (left):` and `Input (right):` lines list the columns each side feeds into the join.

The `pretty` option works well together with `compact = 1`, which hides `Expression` steps and detailed action info, making the plan easier to read.

A detailed example with joins. The
[`join_runtime_filter_min_probe_rows`](/reference/settings/session-settings/join-runtime#join_runtime_filter_min_probe_rows)
setting is lowered only so that a table this small still builds a runtime join filter:

```sql
SET join_runtime_filter_min_probe_rows = 10;

CREATE TABLE t1 (id UInt64, value String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t2 (id UInt64, value String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t1 SELECT number, toString(number) FROM numbers(100);
INSERT INTO t2 SELECT number, toString(number) FROM numbers(100);

EXPLAIN actions = 1, compact = 1, pretty = 1
SELECT * FROM t1 INNER JOIN t2 ON t1.id = t2.id FORMAT Raw;
```

```text
Output: id, value, id, value

Join (JOIN FillRightFirst)
│  t1[100] ⋈ t2[100]
│  Type: inner | Strictness: all | Algorithm: SpillingHashJoin(HashJoin)
│  Cost: estimated 100.00
│  Selectivity: estimated (NDV) 0.01
│  Output rows: estimated 100.00
│  Left: rows estimated 100.00
│  Right: rows estimated 100.00
│  Join conditions: id = id
│  Input (left): id, value
│  Input (right): id, value
├──ReadFromMergeTree (default.t1)
│     Read type: Default
│     Parts: 1 | Granules: 1
│     Output: id, value
│     Runtime filters: RF1(id, id from default.t2)
└──BuildRuntimeFilter (Build runtime join filter on id)
   │  Filter id: RF1
   │  Source table: default.t2
   └──ReadFromMergeTree (default.t2)
         Read type: Default
         Parts: 1 | Granules: 1
         Output: id, value
```

#### Query fragments {#explain-plan-fragments}

With `fragments` = 1, a query that is executed by stateless workers (`make_distributed_plan = 1`) is shown as it is cut for execution: one plan per query fragment. A query fragment is a part of the plan that is executed as one or more parallel tasks. The fragments are printed in the reverse order of their ids: the fragment that produces the result of the query comes first, and every fragment comes before the fragments it reads from, so that data flows upward as in a plan tree. Every fragment starts with a header `Query fragment <id> (<stage name>) · tasks=<N>` that shows its id, its stage name and its number of tasks. The send and receive steps show the name of the exchange they write to or read from.

The fragments are followed by two sections, which refer to query fragment `<id>` as `F<id>`:

- `Exchanges` — one line per exchange, with the fragment that sends the data and the fragment that reads it (`F0 -> F2`), and how the data is transferred: by the hash of the keys (`hash(...)`), to every task of the consumer (`broadcast`), into one task (`gather`, with `sorted by` when the sort order is kept) or without regard to the values (`any`); whether it is sent over the network while it is produced (`streaming`) or written to temporary files first (`persisted`, see [`distributed_plan_force_exchange_kind`](/reference/settings/session-settings/distributed-plan#distributed_plan_force_exchange_kind)), in which case the consumer starts only after the producer has finished; and the number of source and destination buckets.
- `Levels` — fragment ids grouped by their depth, from the fragments without dependencies to the fragment that produces the result. The fragments of one level do not depend on each other.

The sets of `IN` subqueries are not shown yet: the plan names such a set (for example `bid IN subquery1`), but no fragment builds it.

A distributed query without exchanges is printed as one query fragment that sends the result through the `final_result` exchange.

When the query is not distributed, the plan is printed as without `fragments`. If the query could not be distributed and fell back to local execution, the reason is printed after the plan as `Not distributed: <reason>`.

Example:

```sql
EXPLAIN fragments = 1
SELECT count()
FROM big, small
WHERE small.sid = (big.bid + 1) % 5000
SETTINGS make_distributed_plan = 1, explain_query_plan_default = 'legacy';
```

```text
Query fragment 3 (main) · tasks=1
GatherSend (final_result)
  Expression ((Project names + Projection))
    MergingAggregated (merge)
      GatherReceive (exchange_2)

Query fragment 2 (stage_2) · tasks=3
GatherSend (exchange_2)
  Aggregating (partial)
    Expression (Before GROUP BY)
      JoinLogical
        ShuffleReceive (exchange_0)
        BroadcastReceive (exchange_1)

Query fragment 1 (stage_1) · tasks=1
BroadcastSend (exchange_1)
  Expression (Change column names to column identifiers)
    ReadFromMergeTree (default.small)

Query fragment 0 (stage_0) · tasks=1
ShuffleSend (exchange_0)
  Expression (Change column names to column identifiers)
    ReadFromMergeTree (default.big)

Exchanges:
  exchange_0: any, streaming, F0 -> F2, buckets 1 -> 3
  exchange_1: broadcast, streaming, F1 -> F2, buckets 1 -> 3
  exchange_2: gather, streaming, F2 -> F3, buckets 3 -> 1
Levels: [F0, F1] -> [F2] -> [F3]
```

#### Query fragments in JSON {#explain-plan-fragments-json}

With `fragments` = 1 and `json` = 1, a query that is executed by stateless workers is described as one JSON document with these keys:

- `resultFragment` — the id of the query fragment that produces the result.
- `fragments` — the query fragments by ascending id, each with `id`, `stage` (the stage name), `tasks` (the number of tasks), `root` (the `nodeId` of the root step of the fragment, the first element of `steps`) and `steps`.
- `exchanges` — the exchanges by ascending id, each with `id`, `name`, `from` and `to` (the ids of the fragment that sends the data and of the fragment that reads it), `kind` (`hash`, `broadcast`, `gather` or `any`), `keys` for `hash`, `sortDescription` for a `gather` that keeps the sort order, `mode` (`streaming` or `persisted`), `sourceBuckets`, `destinationBuckets` and, with `estimates` = 1 when the planner has an estimate, `estimatedRows`.
- `levels` — the fragment ids grouped by their depth, as arrays, from the fragments without dependencies to the fragment that produces the result.

`steps` is a flat array of the steps of the fragment, root first, each parent before its inputs. A step has the same keys as with `json` = 1 without `fragments`, in camelCase (see below), but instead of `plans` it has `children`: the `nodeId` of its inputs in input order, such as the left and the right side of a join, then of the root steps of its nested plans, whose steps are in the same array. `nodeId` is unique within the query.

The send and receive steps of an exchange have the key `exchangeId` with the id of the exchange. The send step of the result (`final_result`) sends it to the client, not to an exchange, and has no `exchangeId`. Column names are not shortened, whatever the value of `pretty`.

All the keys of the document are written in camelCase, also the keys of the steps, such as those of `actions` = 1 or `indexes` = 1: a key is split into words at every character that is not a letter or a digit, the first word is lowercased, the next words start with a capital letter, and a word in capitals only is lowercased first. For example, `Node Type` with `json` = 1 is `nodeType`, and `HAVING Pre-filter` is `havingPreFilter`. Values are not changed.

When the query is not distributed, the document is the same as without `fragments`, with the nested `plan`, except that the keys are in camelCase. If the query could not be distributed and fell back to local execution, the document has the key `fallbackReason` after `plan`.

Example (trimmed):

```sql
EXPLAIN fragments = 1, json = 1, description = 0
SELECT bid % 10 AS k, sum(bid)
FROM big
GROUP BY k
SETTINGS make_distributed_plan = 1
FORMAT TSVRaw;
```

```json
[
  {
    "resultFragment": 2,
    "fragments": [
      {"id": 0, "stage": "stage_0", "tasks": 3, "root": "ShuffleSend_17", "steps": [
        {"nodeType": "ShuffleSend", "nodeId": "ShuffleSend_17", "exchangeId": 0, "children": ["Aggregating_10"]},
        {"nodeType": "Aggregating", "nodeId": "Aggregating_10", "children": ["Expression_6"]},
        ...
        {"nodeType": "ReadFromMergeTree", "nodeId": "ReadFromMergeTree_0", "children": []}]},
      {"id": 1, "stage": "stage_1", "tasks": 3, "root": "GatherSend_19", "steps": [ ... ]},
      {"id": 2, "stage": "main", "tasks": 1, "root": "GatherSend_21", "steps": [
        {"nodeType": "GatherSend", "nodeId": "GatherSend_21", "children": ["GatherReceive_20"]},
        {"nodeType": "GatherReceive", "nodeId": "GatherReceive_20", "exchangeId": 1, "children": []}]}
    ],
    "exchanges": [
      {"id": 0, "name": "exchange_0", "from": 0, "to": 1, "kind": "hash", "keys": ["modulo(__table1.bid, 10_UInt8)"], "mode": "streaming", "sourceBuckets": 3, "destinationBuckets": 3},
      {"id": 1, "name": "exchange_1", "from": 1, "to": 2, "kind": "gather", "mode": "streaming", "sourceBuckets": 3, "destinationBuckets": 1}
    ],
    "levels": [[0], [1], [2]]
  }
]
```

#### Query fragment tree {#explain-plan-fragments-tree}

With `tree` = 1, a query that is executed by stateless workers is drawn as it is cut for execution. Every step of the plan is a box, connected to the boxes of its inputs as in the plan tree, so data flows upward in the drawing, downstream from the reads to the result. The steps of one query fragment are surrounded by a frame titled `F<id> · <stage name>`, and every fragment is drawn under the fragment that reads it. An exchange is an edge from the sending step of the producer up to the receiving step of the consumer, crossing both frames (`┼`), with a label: the exchange name and how the data is distributed, then the mode and the number of source and destination buckets. The edge is `│` for a `streaming` exchange and `╎` for a `persisted` one, whose consumer starts only after the producer has finished; the label of a persisted exchange also starts its second line with `⛁`.

A box shows the name of the step and, with `description` = 1, its description, where `pretty` = 1 drops the table prefix of column names, as in the labels. Under a separator, the box shows the lines that `EXPLAIN` prints under the step with the same options (`header`, `actions`, `indexes`, `projections`, `sorting`), such as the keys of an aggregation or the number of parts and granules a read selects. The nested plans of a step, such as the per-table plans of `ReadFromMerge` or the plans of lazy `FINAL`, are numbered `N1`, `N2`, and so on, and the box of the step ends with their ids, as in `ReadFromMerge ← N1, N2`. After the main drawing, every nested plan is drawn the same way, without a frame, under the line `N<id> · nested plan of <step>`; the nested plans of its steps get the next ids and are drawn after it. `Expression` steps are not drawn, whatever the value of `compact`: the box of their input takes their place. With `estimates` = 1, the label of an exchange also shows the estimated number of rows the producer sends (`~<N> rows`). The text of a step is wrapped to lines of 40 columns, at a space where possible, so a box shows all of it, with the description limited by `query_plan_max_step_description_length` as in `EXPLAIN` without `tree`; the detail lines are cut at 60 columns and the first line of an exchange label at 48, with `…`, and the `Exchanges` section after the drawing repeats the full label. The drawing does not depend on the width of the terminal. When the query is not distributed, its steps are drawn the same way, without a frame and without the `Exchanges` and `Levels` sections, followed by `Not distributed: <reason>` if the query fell back to local execution. The `tree` option of `EXPLAIN PLAN` is unrelated to the `EXPLAIN QUERY TREE` statement.

Example:

```sql
EXPLAIN tree = 1
SELECT small.sid, count()
FROM big, small
WHERE small.sid = (big.bid + 1) % 5000
GROUP BY small.sid
SETTINGS make_distributed_plan = 1, distributed_plan_max_rows_to_broadcast = 0;
```

```text
                                                    ┌─ F4 · main ────────────────────┐
                                                    │                                │
                                                    │  ┌───────────────────────────┐ │
                                                    │  │ GatherSend (final_result) │ │
                                                    │  └─────────────▲─────────────┘ │
                                                    │                │               │
                                                    │ ┌──────────────┴─────────────┐ │
                                                    │ │ GatherReceive (exchange_3) │ │
                                                    │ └──────────────▲─────────────┘ │
                                                    └────────────────┼───────────────┘
                                                                     │ exchange_3 · gather
                                                                     │ streaming · 8 → 1
                                                    ┌─ F3 · stage_3 ─┼────────────────┐
                                                    │                │                │
                                                    │   ┌────────────┴────────────┐   │
                                                    │   │ GatherSend (exchange_3) │   │
                                                    │   └────────────▲────────────┘   │
                                                    │                │                │
                                                    │  ┌─────────────┴─────────────┐  │
                                                    │  │ MergingAggregated (merge) │  │
                                                    │  ├───────────────────────────┤  │
                                                    │  │ Keys: sid                 │  │
                                                    │  │ Aggregates: count()       │  │
                                                    │  └─────────────▲─────────────┘  │
                                                    │                │                │
                                                    │ ┌──────────────┴──────────────┐ │
                                                    │ │ ShuffleReceive (exchange_2) │ │
                                                    │ └──────────────▲──────────────┘ │
                                                    └────────────────┼────────────────┘
                                                                     │ exchange_2 · hash(sid)
                                                                     │ streaming · 8 → 8
                 ┌─ F2 · stage_2 ────────────────────────────────────┼───────────────────────────────────────────────────┐
                 │                                                   │                                                   │
                 │                                     ┌─────────────┴────────────┐                                      │
                 │                                     │ ShuffleSend (exchange_2) │                                      │
                 │                                     └─────────────▲────────────┘                                      │
                 │                                                   │                                                   │
                 │                                       ┌───────────┴───────────┐                                       │
                 │                                       │ Aggregating (partial) │                                       │
                 │                                       ├───────────────────────┤                                       │
                 │                                       │ Keys: sid             │                                       │
                 │                                       │ Aggregates: count()   │                                       │
                 │                                       │ Skip merging: 0       │                                       │
                 │                                       └───────────▲───────────┘                                       │
                 │                                                   │                                                   │
                 │                   ┌───────────────────────────────┴──────────────────────────────┐                    │
                 │                   │ JoinLogical                                                  │                    │
                 │                   ├──────────────────────────────────────────────────────────────┤                    │
                 │                   │ Join: big[100000] ⋈ small[1000]                              │                    │
                 │                   │ ResultRows: 101626                                           │                    │
                 │                   │ Type: INNER                                                  │                    │
                 │                   │ Strictness: ALL                                              │                    │
                 │                   │ Locality: UNSPECIFIED                                        │                    │
                 │                   │ Expression: equals(__table2.sid, modulo(plus(__table1.bid, … │                    │
                 │                   └───────────────────────────────▲──────────────────────────────┘                    │
                 │                                                   │                                                   │
                 │                ┌──────────────────────────────────┴──────────────────────────────────┐                │
                 │ ┌──────────────┴──────────────┐                                       ┌──────────────┴──────────────┐ │
                 │ │ ShuffleReceive (exchange_0) │                                       │ ShuffleReceive (exchange_1) │ │
                 │ └──────────────▲──────────────┘                                       └──────────────▲──────────────┘ │
                 └────────────────┼─────────────────────────────────────────────────────────────────────┼────────────────┘
                                  │ exchange_0 · hash((bid + 1) MOD 5000)                               │ exchange_1 · hash(sid)
                                  │ streaming · 1 → 8                                                   │ streaming · 1 → 8
┌─ F0 · stage_0 ──────────────────┼────────────────────────────────┐             ┌─ F1 · stage_1 ───────┼─────────────────────┐
│                                 │                                │             │                      │                     │
│                   ┌─────────────┴────────────┐                   │             │        ┌─────────────┴────────────┐        │
│                   │ ShuffleSend (exchange_0) │                   │             │        │ ShuffleSend (exchange_1) │        │
│                   └─────────────▲────────────┘                   │             │        └─────────────▲────────────┘        │
│                                 │                                │             │                      │                     │
│ ┌───────────────────────────────┴──────────────────────────────┐ │             │ ┌────────────────────┴───────────────────┐ │
│ │ Filter (((Apply runtime join filter +                        │ │             │ │ BuildRuntimeFilter (Build runtime join │ │
│ │ Calculate left join keys) + Change                           │ │             │ │ filter on sid)                         │ │
│ │ column names to column identifiers))                         │ │             │ ├────────────────────────────────────────┤ │
│ ├──────────────────────────────────────────────────────────────┤ │             │ │ Filter id: RF1                         │ │
│ │ Filter column: RF1(_CAST(modulo(plus(bid, 1_UInt8), 5000_UI… │ │             │ │ Source table: default.small            │ │
│ └───────────────────────────────▲──────────────────────────────┘ │             │ └────────────────────▲───────────────────┘ │
│                                 │                                │             │                      │                     │
│                ┌────────────────┴────────────────┐               │             │    ┌─────────────────┴─────────────────┐   │
│                │ ReadFromMergeTree (default.big) │               │             │    │ ReadFromMergeTree (default.small) │   │
│                ├─────────────────────────────────┤               │             │    ├───────────────────────────────────┤   │
│                │ Read type: Default              │               │             │    │ Read type: Default                │   │
│                │ Parts: 1 | Granules: 12         │               │             │    │ Parts: 1 | Granules: 1            │   │
│                │ Output: bid                     │               │             │    │ Output: sid                       │   │
│                └─────────────────────────────────┘               │             │    └───────────────────────────────────┘   │
└──────────────────────────────────────────────────────────────────┘             └────────────────────────────────────────────┘

Exchanges:
  exchange_0: hash((bid + 1) MOD 5000), streaming, F0 -> F2, buckets 1 -> 8
  exchange_1: hash(sid), streaming, F1 -> F2, buckets 1 -> 8
  exchange_2: hash(sid), streaming, F2 -> F3, buckets 8 -> 8
  exchange_3: gather, streaming, F3 -> F4, buckets 8 -> 1
Levels: [F0, F1] -> [F2] -> [F3] -> [F4]
```

### EXPLAIN PIPELINE {#explain-pipeline}

Settings:

- `header` — Prints header for each output port. Default: 0.
- `graph` — Prints a graph described in the [DOT](https://en.wikipedia.org/wiki/DOT_(graph_description_language)) graph description language. Default: 0.
- `compact` — Prints graph in compact mode if `graph` setting is enabled. Default: 1.
- `compact_repeated_processor_chains` — Compacts adjacent repeated processor chains in text output by showing one copy of the chain with a repetition count. This can make parallel pipelines easier to read when the same chain appears many times, for example in joins. It does not affect graph output. Default: 0.

```text
Resize 16 → 1
  FillingRightJoinSide          │
    SimpleSquashingTransform    │ × 16
      Resize 1 → 16
```

When `compact=0` and `graph=1` processor names will contain an additional suffix with unique processor identifier.

Example:

```sql
EXPLAIN PIPELINE SELECT sum(number) FROM numbers_mt(100000) GROUP BY number % 4;
```

```sql
(Union)
(Expression)
ExpressionTransform
  (Expression)
  ExpressionTransform
    (Aggregating)
    Resize 2 → 1
      AggregatingTransform × 2
        (Expression)
        ExpressionTransform × 2
          (SettingQuotaAndLimits)
            (ReadFromStorage)
            NumbersRange × 2 0 → 1
```
)DOCS_MD") +
R"DOCS_MD(
### EXPLAIN ANALYZE {#explain-analyze}

`EXPLAIN ANALYZE` actually runs the query, discards the result rows, and prints the same plan tree as `EXPLAIN PLAN` with each step annotated by what really happened at run time.

Settings:

`EXPLAIN ANALYZE` accepts the same display options as `EXPLAIN PLAN` (documented in the [EXPLAIN PLAN](#explain-plan) section).

- `header` — see [EXPLAIN PLAN](#explain-plan) section.
- `description` — see [EXPLAIN PLAN](#explain-plan) section.
- `projections` — see [EXPLAIN PLAN](#explain-plan) section.
- `sorting` — see [EXPLAIN PLAN](#explain-plan) section.
- `input_headers` — see [EXPLAIN PLAN](#explain-plan) section.
- `column_structure` — see [EXPLAIN PLAN](#explain-plan) section.
- `actions` — see [EXPLAIN PLAN](#explain-plan) section. Default: 1.
- `indexes` — see [EXPLAIN PLAN](#explain-plan) section. Default: 1.
- `compact` — see [EXPLAIN PLAN](#explain-plan) section. Default: 1.
- `pretty` — see [EXPLAIN PLAN](#explain-plan) section. Default: 1.
- `processors` — For `EXPLAIN ANALYZE`, prints an additional line per stage with the per-processor elapsed time distribution: `min`, `median`, `max`, and `sum`. Useful to spot load skew across parallel processors. Default: 0.
- `matches` — For `EXPLAIN ANALYZE`, makes join steps do the extra bookkeeping needed for the `matched`, `match rate` and `fanout` metrics in the cases where those numbers cannot be derived from what the join produces anyway. Where they can, they are reported without this option. See [Join steps](#explain-analyze-join-steps). Default: 0.
- `time` — For `EXPLAIN ANALYZE`, prints per-step `Time` and `Concurrency` lines with the wall-clock time and the concurrency level of the step and of its branch. See [Step and branch wall-clock time and concurrency levels](#explain-analyze-concurrency). Default: 1.

<Note>
Because `EXPLAIN ANALYZE` actually executes the wrapped query, it behaves like that
query — and unlike the non-executing `EXPLAIN` forms — in several ways:
- **Quotas and limits.** It is charged against the same [quotas](/concepts/features/configuration/server-config/quotas)
  and subject to the same [limits](/concepts/features/configuration/settings/query-complexity)
  (e.g. `query_selects`, `read_rows`) as running the query directly. Sources exempt from quotas during planning
  (such as `system.one`) are not charged.
- **Failed transactions.** Inside a [transaction](/concepts/features/operations/insert/transactions)
  that has already failed (`ROLLED_BACK`), it is rejected with `INVALID_TRANSACTION`,
  just like a plain `SELECT` — issue `ROLLBACK` first.
- **Streaming reads.** Over a streaming (`FROM ... STREAM`) read it is rejected with
  `NOT_IMPLEMENTED`, because such a read never completes.
- **Distributed queries.** It is not supported for queries executed in
  [distributed](/reference/engines/table-engines/special/distributed) mode.
</Note>

Example:

```sql
EXPLAIN ANALYZE SELECT number % 10 AS k, count() FROM numbers_mt(1000000) GROUP BY k;
```

```text
Query summary:
  Time:        22.65 ms (planning 7.98 ms · execution 14.66 ms)
  Execution:   in steps 3.46 ms (23.60%) · outside steps 16.60 us (0.11%) · idle 11.19 ms (76.29%)
  Read:        1.00 million rows, 8.00 MB (68.20 million rows/s., 545.59 MB/s.)
  Peak memory: 16.00 KiB

Output: number MOD 10, count()

Expression ((Project names + Projection))
│  I/O: rows 10 → 10 · 90 B → 90 B
│  Time: step 12.09 us (0.08%) · branch 3.46 ms (23.60%)
│  Concurrency: step 1.00/16 · branch 4.96/16
│    time 12.36 us (0.08%) · parallelism 0.98/1
└──Aggregating
   │  Keys: number MOD 10
   │  Aggregates: count()
   │  Skip merging: 0
   │  I/O: rows 1.00 million → 10 (0.00%) · 1.00 MB → 90 B
   │  Time: step 2.03 ms (13.85%) · branch 3.45 ms (23.52%)
   │  Concurrency: step 5.93/16 · branch 4.97/16
   │    Stage (partial aggregation): time 1.69 ms (11.50%) · parallelism 1.80/15
   │    Stage (final aggregation): time 351.39 us (2.40%) · parallelism 1.10/16
   └──Expression ((Before GROUP BY + Change column names to column identifiers))
      │  I/O: rows 1.00 million → 1.00 million · 8.00 MB → 1.00 MB
      │  Time: step 2.02 ms (13.78%) · branch 2.76 ms (18.81%)
      │  Concurrency: step 7.13/16 · branch 5.87/16
      │    time 2.02 ms (13.81%) · parallelism 2.26/11
      └──ReadFromSystemNumbers
            Output: number
            I/O: rows 0 → 1.00 million · 0 B → 8.00 MB
            Time: step 2.58 ms (17.57%) · branch 2.58 ms (17.57%)
            Concurrency: step 5.98/16 · branch 5.98/16
              time 2.58 ms (17.58%) · parallelism 3.55/15
```

Let's examine the output. First let's look at the header.

```txt
   Query summary:
     Time:        <total> (planning <planning> · execution <execution>)
     Execution:   in steps <t> (<share>%) · outside steps <t> (<share>%) · idle <t> (<share>%)
     Read:        <rows> rows, <bytes> (<rows/s>, <bytes/s>)
     Peak memory: <peak>
```

- `Time` — total time split into planning (i.e. creation of plan + optimization of plan + pipeline construction) and execution (running the pipeline) phases.
- `Execution` — not printed with `time = 0`. Splits the execution time into `in steps`, `outside steps` and `idle`. The parts add up to `execution`. See [Step and branch wall-clock time and concurrency levels](#explain-analyze-concurrency).
- `Read` — rows and uncompressed bytes read from tables, with throughput - the same numbers the normal query footer reports as "Processed".
- `Peak memory` — peak memory the query used.

Now let's look at the new lines that appear in the query plan.

```txt
I/O: rows <in> → <out> (<selectivity>%) · <bytes_in> → <bytes_out>
  [Stage (<stage>): ]time <t> (<share>%) · parallelism <avg>/<max>
```

Rows and bytes are reported once for the whole step (the `I/O` line). Time and parallelism are reported per stage of the step on the following indented line(s).

- `rows <in> → <out>` — rows that entered and left the step; (`<selectivity>`%) shows how much the step filtered (`out/in`) or expanded the data, it is hidden when input rows equals output rows and when input rows equals `0`.
- `<bytes_in> → <bytes_out>` — uncompressed in-memory bytes flowing through the step (omitted when both are zero).
- `time <t> (<share>%)` — wall-clock time the stage was active, and its share of query execution time (i.e. without build time). Note shares can add up to more than 100% because stages and steps run concurrently.
- `parallelism <avg>/<max>` — average number of CPU threads working within this stage at once, out of the maximum it could use. This metric is local to the stage: threads that work on other steps of the query at the same time do not count. A value near max means the stage was well parallelized; near 1 means it ran mostly serially.
- `Stage (<stage>)` — the name of the stage. A step with a single stage prints the time line directly, without a `Stage (...)` label. Steps with several stages print one labeled line per stage, e.g. `Aggregating` shows `Stage (partial aggregation)` and `Stage (final aggregation)`, and a hash join shows `Stage (build)` and `Stage (probe)`.

<Note>
ClickHouse parallelizes not only execution of tasks within a plan step, but also the execution of plan steps. The `parallelism` metric reflects only the work of this step. Other steps may run concurrently, so this number does not show how the step's parallelism compares to the whole query. For that query-wide view, see the `Concurrency` metric printed with `time = 1` ([Step and branch wall-clock time and concurrency levels](#explain-analyze-concurrency)).
</Note>

<Note>
The maximum number in `parallelism` is computed as a minimum between:
1. total number of tasks within the plan step;
2. The maximum number of query processing threads set in `max_threads`.
</Note>

#### Spilling in aggregation, sorting, and distinct steps {#explain-analyze-spilling}

When a `GROUP BY`, `ORDER BY`, or `DISTINCT` step spills data to temporary storage, it reports:

```txt
Spill: spilled <compressed_bytes>
```

This is the cumulative number of compressed bytes written by the whole step, including its parallel processors.
The total includes temporary files already consumed or deleted, and counts each write when data is spilled more than once.
The line is omitted when no data was spilled.

#### Join steps {#explain-analyze-join-steps}

For a join step `EXPLAIN ANALYZE` prints lines comparing the join-order optimizer's estimates with what actually happened (see [Estimated vs. actual join metrics](#explain-analyze-join-estimation)) and per-side *participation* lines — `Left` and `Right` — followed by any lines specific to the join implementation. `Left` and `Right` correspond to logical SQL sides. In most of the cases `Left` would also be the probe side of the join, and `Right` would be the build side of the join. However this is not always the case due to the swap that can happen during execution of the join. Every value of [`join_algorithm`](/reference/settings/session-settings/join#join_algorithm) is covered (`hash`, `parallel_hash`, `grace_hash`, `partial_merge`, `full_sorting_merge`, `parallel_full_sorting_merge`, `direct`), and so are the three implementations that setting cannot select: a `CROSS` or `COMMA` join, the [block nested loop join](/reference/statements/select/join#join-with-an-arbitrary-on-condition) that takes an `ON` section determining no join key, and the [`Join`](/reference/engines/table-engines/special/join) table engine. Most of them report both sides; some report only the side they materialize (for example `direct` prints only `Left:`).

The per-side lines share the same shape:

```txt
Left:  rows estimated <estimated_left_rows>  · rows <left_rows>  · q-error <ratio> · matched <matched_left_rows>  · match rate <match_rate>% · fanout <fanout>
Right: rows estimated <estimated_right_rows> · rows <right_rows> · q-error <ratio> · matched <matched_right_rows> · match rate <match_rate>% · fanout <fanout>
```

For each side `EXPLAIN ANALYZE` reports:

- `rows estimated <estimated_rows>` — the join-order optimizer's estimate of that side's rows, printed for comparison with the actual `rows` next to it; `no stats` when the optimizer produced no estimate (see [Estimated vs. actual join metrics](#explain-analyze-join-estimation)).
- `rows <rows>` — the total number of rows of that side that passed through the join.
- `q-error <ratio>`: `max(<estimated_rows> / <rows>, <rows> / <estimated_rows>)` of that side, as for `Output rows`; printed when both are non-zero. For a side that is a filtered table read, it is the q-error of the filter estimate. Join runtime filters remove rows from the side they apply to, and no estimate accounts for that; set `enable_join_runtime_filters = 0` to compare the estimate alone. Likewise, a hash join sharded by primary-key ranges (`query_plan_join_shard_by_pk_ranges`) does not read the probe-side rows of a range whose build side is empty when they cannot appear in the result; set `query_plan_join_shard_by_pk_ranges = 0` to compare the estimate alone.
- `matched <matched_rows>` — the number of rows of that side that found at least one join partner on the other side. This counts *rows*, not keys: if a key occurs three times on the right and matches, all three right rows count as matched.
- `match rate <match_rate>%` — the percentage of that side's rows that matched, computed as `100 * <matched_rows> / <rows>`.
- `fanout <fanout>` — how many output rows an average matched row of that side produced.

A number that cannot be derived exactly is reported as `not collected` rather than as `0`. `match rate` and `fanout` are derived from `matched`, so a side without it reports all three as `not collected`.

#### Estimated vs. actual join metrics {#explain-analyze-join-estimation}

A join step carries the join-order optimizer's estimates — the same ones `EXPLAIN PLAN` shows (see the [EXPLAIN PLAN](#explain-plan) section) — and `EXPLAIN ANALYZE` prints each of them next to the measured value:

```txt
Cost: estimated <cost> · actual <cost>
Selectivity: estimated (NDV) <selectivity> · actual (cartesian) <selectivity>
Output rows: estimated <rows> · actual <rows> · q-error <ratio>
```

- `Cost` — both values count matched output rows. The estimate is the optimizer's cost of the join subtree: `<selectivity> * <left_rows> * <right_rows>` plus the cost of its inputs. The actual value is measured the same way — the matched output rows of this join plus the actual cost of every join below it that belongs to the same reorder cluster.
- `Selectivity` — the estimate is derived from the number of distinct values of the join keys; the actual value is the measured fraction of the Cartesian product that ended up in the output: `<matched output rows> / (<left rows> * <right rows>)`, since this is what optimizer tries to estimate.
- `Output rows` — the estimated and the actual number of rows the join produced. When both are non-zero, `q-error` reports `max(estimated / actual, actual / estimated)`, the standard measure of cardinality-estimation quality: `1.00` means a perfect estimate, and a large value means the optimizer picked the join order using a badly wrong cardinality.

An estimate that was never made is reported as `no stats` — for example, when the join-order optimization did not run because [`query_plan_optimize_join_order_limit`](/reference/settings/session-settings/query-plan#query_plan_optimize_join_order_limit) is `0`. This is distinct from `not collected`, which marks an actual value the execution could not measure. Joins with a pre-filled right side (the [`Join`](/reference/engines/table-engines/special/join) table engine, `direct` joins) do not go through the join-order optimizer and print only the participation lines.

The join step also prints `Input (left):` and `Input (right):` lines with the columns each side feeds into the join.

For the tables of the [EXPLAIN PLAN](#explain-plan) join example, the join step of `EXPLAIN ANALYZE SELECT * FROM t1 INNER JOIN t2 ON t1.id = t2.id` looks like this:

```text
Join (JOIN FillRightFirst)
│  t1[100] ⋈ t2[100]
│  Type: inner | Strictness: all | Algorithm: SpillingHashJoin(HashJoin)
│  Join conditions: id = id
│  Cost: estimated 100.00 · actual 100.00
│  Selectivity: estimated (NDV) 0.01 · actual (cartesian) 0.01
│  Output rows: estimated 100.00 · actual 100.00 · q-error 1.00
│  Left: rows estimated 100.00 · rows 100.00 · q-error 1.00 · matched 100.00 · match rate 100.00% · fanout 1.00
│  Right: rows estimated 100.00 · rows 100.00 · q-error 1.00 · matched not collected · match rate not collected · fanout not collected
│  Hash table: unique keys 100.00 · memory 6.27 KB
│  Input (left): id, value
│  Input (right): id, value
│  I/O: rows 200 → 100 (50.00%) · 3.58 KB → 3.58 KB
│    Stage (build): time 127.45 us (1.2%) · parallelism 0.99/1
│    Stage (probe): time 124.99 us (1.2%) · parallelism 0.99/1
```

#### Fanout {#explain-analyze-fanout}

`fanout` measures row multiplication:

```txt
matched output rows = <output_rows> - <NULL-padded rows of both sides>
fanout              = <matched output rows> / <matched_rows of that side>
```

An outer join emits one `NULL`-padded output row for every row of a preserved side that found no partner. Those rows are subtracted so that they do not dilute the ratio. Only a preserved side has them — the right side for `RIGHT` and `FULL`, the left one for `LEFT` and `FULL`:

- `fanout = 0` — the matched rows produced no output row at all, which is what an `ANTI` join does: it emits only the rows that found no partner.
- `fanout = 1` — a clean 1:1 join; every matched row produced exactly one output row.
- `fanout > 1` — a 1:N join; duplicate keys on the other side multiplied the rows. A large value on both sides at once is the signature of an unintended Cartesian blowup.

#### When the numbers require `matches = 1` {#explain-analyze-matches}

Most of these numbers fall out of data the join builds anyway and are reported by a plain `EXPLAIN ANALYZE`. The rest need bookkeeping the join would otherwise not do, so they are only reported with `EXPLAIN ANALYZE matches = 1`. Which ones those are depends on the algorithm; in the hash family they are two cases:

- the **right** side of `ALL INNER` and `ALL LEFT`, which requires marking every matched right row;
- the **left** side of `ALL LEFT` and `ALL FULL`, but only when the query selects nothing from the
  right table and the `ON` section is a plain key equality. Otherwise the probe already records
  which left rows matched — either to materialize the right columns or to evaluate the residual
  condition — and the count is exact without the option.

`partial_merge` needs it for the **right** side of the four `ALL` kinds, for the same reason.
`full_sorting_merge` and `parallel_full_sorting_merge` need it for **both** sides of the `ANY` kinds. The
`ALL` kinds need nothing.

<Note>
The option is off by default because the extra bookkeeping is not free, and what it costs is measurement fidelity. The work is done inside the probe loop and grows with the number of output rows. Use `matches = 1` when you need to know the exact matches that left and right rows found on the other side.
</Note>

`matches = 1` does not make every combination collectable. Which side a join can report follows
from what that join has to do anyway, so it depends on the algorithm as well as on the kind and
strictness.

**Hash family.** `hash`, `parallel_hash` and `grace_hash` always agree with each other:

| Join | `matched` left | `matched` right |
|------|----------------|-----------------|
| `ALL INNER`, `ALL LEFT`, `ALL RIGHT`, `ALL FULL` | yes | yes |
| `SEMI LEFT`, `ANTI LEFT` | yes | no |
| `ANY RIGHT`, `ANTI RIGHT` | no | yes |
| `ASOF` (inner) | yes | no |
| `SEMI RIGHT` | no | no |
| `ANY INNER`, `ANY LEFT`, `ASOF LEFT` | no | no |

The right side is unavailable whenever the join keeps only one row per key in its hash table, which `ANY`, `SEMI` and `ANTI` joins do: the duplicate right rows are never stored, so they cannot be counted. The left side is unavailable when the join suppresses the output of a left row whose partner was already claimed by another left row, which makes the emitted rows an undercount of the matched ones.

For `RIGHT` and `FULL` kinds the right side is the right rows minus the ones the join emits without a partner, after all probing. A query that stops before the join emitted all of them, for example on a `LIMIT`, reports it as `not collected`.

Enabling [`any_join_distinct_right_table_keys`](/reference/settings/session-settings/other#any_join_distinct_right_table_keys) switches `ANY` to the older `RightAny` semantics, which emits one row per left row and therefore keeps both counts. `ANY RIGHT` and `ANY FULL` then report **both** sides, and `ANY INNER` is rewritten to `SEMI LEFT`.

The [`Join`](/reference/engines/table-engines/special/join) table engine follows the same table, using the kind and strictness declared in the engine: `Join(ALL, INNER, …)` reports both sides, `Join(ANY, LEFT, …)` neither.

**Merge algorithms.** `full_sorting_merge` and `parallel_full_sorting_merge` accept the four `ALL` kinds, `ANY INNER`, `ANY LEFT`, `ANY RIGHT`, `ASOF` and `ASOF LEFT`. They report **both** sides for every kind except `ASOF` and `ASOF LEFT`, where the right side is `not collected`, and without `matches = 1` — they walk the two sorted inputs and see every row of an equal range as they consume it, so nothing has to be reconstructed afterwards.

`partial_merge` accepts `ALL INNER`, `ALL LEFT`, `ALL RIGHT`, `ALL FULL`, `ANY INNER`, `ANY LEFT` and `SEMI LEFT`. It reports both sides for the four `ALL` kinds, the right one with `matches = 1`; for `ANY INNER`, `ANY LEFT` and `SEMI LEFT` the right side is `not collected`.

**`direct`.** The left side only. The right side is a key-value store that is never materialized into rows, so it has no `Right:` line at all.

**`CROSS`, `COMMA` and a constant `ON`.** Neither side, as described [above](#explain-analyze-join-algorithm-lines).

**Block nested loop join.** The operator that takes an `ON` section determining no join key, unless one of the paths before it claims the condition (see [`allow_block_nested_loop_join`](/reference/settings/session-settings/allow)). It accepts every kind and strictness except `ASOF`, `PASTE` and `ANY FULL`:

| Join | `matched` left | `matched` right |
|------|----------------|-----------------|
| `ALL FULL` | yes | yes |
| `ALL LEFT`, `ANY LEFT`, `SEMI LEFT`, `ANTI LEFT`, `ANY INNER` | yes | no |
| `ALL RIGHT`, `ANY RIGHT`, `SEMI RIGHT`, `ANTI RIGHT` | with `matches = 1` | yes |
| `ALL INNER` | with `matches = 1` | no |

The left side is reported without the option wherever the operator already records which left rows matched: every kind that keeps the unmatched left rows needs that record, and so does every strictness that takes at most one pair per left row. The right side is reported wherever the operator keeps its match flags, which is what `RIGHT`, `FULL` and a right-driven `SEMI`/`ANTI` need. `ANY INNER` keeps them too, but only in order to give a right row to a single left row: it stops claiming for a left row that already has its pair, so the flags mark the pairs of the result rather than every match, and are not reported. `ALL INNER` reaches the operator only when `hash` is disabled, since otherwise the condition becomes a `CROSS JOIN` with a filter.

Enabling [`any_join_distinct_right_table_keys`](/reference/settings/session-settings/other#any_join_distinct_right_table_keys) switches `ANY` to the `RightAny` semantics here as well, which reports the left side for every kind and the right side for `RIGHT` and `FULL`; `ANY INNER` is rewritten to `SEMI LEFT`.

Where two algorithms both report a number, the numbers agree. The merge algorithms simply have more information; they do not disagree about what a match is.

#### Algorithm-specific lines {#explain-analyze-join-algorithm-lines}

Let's take a look at the lines each join implementation adds on top of those.

For `hash` and `parallel_hash` joins, and for the `Join` table engine, a `Hash table:` line describes the hash table built from the right table:

```txt
Hash table: unique keys <unique_keys> · memory <peak_memory>
```

- `unique keys <unique_keys>` — the number of unique keys stored in the hash table during the build phase.
- `memory <peak_memory>` — the peak memory used by the hash table during the build phase.

For `grace_hash` join the `Hash table:` line additionally reports how the join adapted to the memory limit, and a `Spill:` line reports whether data was spilled to disk:

```txt
Hash table: unique keys <unique_keys> · memory <peak_memory> · buckets <buckets> · rehashes <rehashes>
Spill: yes · left spilled <left_spilled_bytes> · right spilled <right_spilled_bytes>
```

- `buckets <buckets>` — the number of buckets the grace hash join ended up with by the end of execution. This is always a power of `2`.
- `rehashes <rehashes>` — how many times the number of buckets had to be doubled in order to fit into the memory limit.
- `Spill:` — a `yes`/`no` flag telling whether any spilling to disk happened. When it did, `left spilled <left_spilled_bytes>` and `right spilled <right_spilled_bytes>` report the compressed bytes spilled from the left (probe) and right (build) sides; when nothing was spilled the line is simply `Spill: no`.

For `partial_merge` join the `Right:` line carries extra information about how the right table was buffered and sorted, and the sorting time is shown on the `Stage (build)` and `Stage (probe)` lines:

```txt
Right: rows estimated <estimated_right_rows> · rows <right_rows> · q-error <ratio> · matched <matched_right_rows> · size <right_size> · blocks <right_blocks> · storage <in-memory|external> · match rate <match_rate>% · fanout <fanout>
  Stage (build): time <t> (<share>%) · parallelism <avg>/<max> · sort time <build_sort_time> · sort share <build_sort_share>%
  Stage (probe): time <t> (<share>%) · parallelism <avg>/<max> · sort time <probe_sort_time> · sort share <probe_sort_share>%
```

- `size <right_size>` — the memory size of the blocks of right table.
- `blocks <right_blocks>` — the number of blocks the right table was buffered into.
- `storage <in-memory|external>` — whether the right table fit into memory (`in-memory`) or had to be spilled to disk (`external`). When it is `external`, an extra `spilled <spilled_bytes>` reports the compressed bytes written to disk.
- `sort time <sort_time>` — the time spent sorting the right table (on the build stage) and each incoming left block (on the probe stage).
- `sort share <sort_share>%` — `sort time` as a share of *that stage's own busy time* (the sum of its processors' elapsed time), unlike the stage `time` percentage, which is a share of the *whole query's execution time*.

For `full_sorting_merge` join only the common `Left:` and `Right:` lines are printed.

For `direct` join only the `Left:` line is printed, since the right side is a key-value store that is looked up directly rather than materialized into rows.

For a `CROSS` or `COMMA` join, and for an `ALL INNER JOIN` whose `ON` section has no key equality — which the planner turns into a `CROSS JOIN` with that condition as a filter — a `Buffer:` line describes how the right table was held in memory and a `Spill:` line reports whether it went to disk:

```txt
Buffer: memory <peak_memory> · compressed <yes|no>
Spill: yes · right spilled <right_spilled_bytes>
```

- `memory <peak_memory>` — the peak memory the buffered right table occupied.
- `compressed <yes|no>` — whether at least one buffered block was compressed; readers then decompress every stored block.
- `Spill:` — the same `yes`/`no` flag as for `grace_hash`, with `right spilled <right_spilled_bytes>` reporting the compressed bytes written to disk.

Both sides report `matched not collected` here: a constant predicate either pairs every left row with every right row or with none, so asking which individual rows matched has no answer.

The block nested loop join, which takes every other `ON` section without a key equality, prints the same two lines about the right table it materializes:

```txt
Buffer: memory <peak_memory> · compressed <yes|no>
Spill: yes · right spilled <right_spilled_bytes>
```

- `memory <peak_memory>` — the peak memory the stored right table occupied. It is `0` when every block was written to disk as it arrived, since none of them was ever held in memory.
- `compressed <yes|no>` — whether at least one stored block was compressed; readers then decompress every stored block.
- `Spill:` — the same `yes`/`no` flag as for `grace_hash`, with `right spilled <right_spilled_bytes>` reporting the compressed bytes written to disk.

Unlike the `CROSS` case, both sides can report `matched` here, since the operator evaluates a real condition on each pair it examines; which of them does is in the table [above](#explain-analyze-matches).

For a join against the [`Join`](/reference/engines/table-engines/special/join) table engine both sides are reported, together with the `Hash table:` line describing the pre-built table. The right side counts the rows stored in the engine, not the rows of some per-query build.

#### Per-processor times {#explain-analyze-processors}

With `processors = 1`, an extra line is printed under each stage, showing the distribution of elapsed time across the stage's processors:

```txt
Time per processor (<n>): min <t> · median <t> · max <t> · sum <t>
```

`<n>` is the number of processors in the stage. A large gap between `median` and `max` points to load skew between parallel processors.

#### Step and branch wall-clock time and concurrency levels {#explain-analyze-concurrency}

Unless `time = 0`, two more lines are printed for every query plan step:

```txt
Time: step <t> (<share>%) · branch <t> (<share>%)
Concurrency: step <n>/<m> · branch <n>/<m>
```

Here `step` refers to the step itself. `branch` refers to the subtree rooted at the step: the step together with all steps below it in the plan.

- `Time` — the wall-clock time during which at least one thread did work for the step (`step`), or for any step of the subtree (`branch`). `<share>` is that time as a percentage of the query execution time.
- `Concurrency` — the average number of threads that were busy with *any* step of the query — not only this one — while the step (`step`) or its subtree (`branch`) was active. `<m>` is the maximum number of threads the query could use. Steps that own no processors, for example `Union` when its inputs already have the same header, print `Unknown` for `step`: there is no work to measure. `branch` is still reported.

Both metrics are derived from work intervals. Each time a thread finishes a piece of work, the executor records an interval: the start time, the end time, and the step the work belongs to.

`Time` of a step is the length of the union of that step's intervals. Gaps, where no thread worked on the step, do not count. `Time` of a branch unites the intervals of all steps of the subtree first.

The `branch` of the root step is the whole plan, but its share is normally below 100%. The `Execution` line of the query summary shows where the rest of the execution time went (see the query summary in the example above):

- `in steps` — the union of the intervals of every step of the plan. This is the `branch` time of the root step, and the share is the same number.
- `outside steps` — the time when at least one thread ran a processor, but none of them belonged to a step of this plan: the output sink, `Resize`, converting transforms, and the steps of plans that are not reachable from this one.
- `idle` — the time when no thread ran any processor: the start-up and shutdown of the executor, and the moments when every thread waited.

The `Time` shares, the per-stage `time` shares, and the `Execution` shares use the same denominator, so they can be compared with each other.

`Concurrency` is the total busy time of all query threads inside that union, divided by the length of the union. It counts threads busy with *any* step of the query, unlike the per-stage `parallelism` metric, which counts only the threads of the stage itself. It answers: "while this step (branch) was active, how busy was the query as a whole?" A value near `<m>` means the query stayed fully parallel during that step's lifetime. A value near `1` means the query serialized during that time: for `step`, the single busy thread was working on this step itself, which makes the step a serialization point; for `branch`, the thread was working somewhere in the subtree, not necessarily on this step. A serialized step is a real bottleneck only when its `Time` share is also significant.

### EXPLAIN ESTIMATE {#explain-estimate}

Shows the estimated number of rows, marks and parts to be read from the tables while processing the query. Works with tables in the [MergeTree](/reference/engines/table-engines/mergetree-family/mergetree) family.

**Example**

Creating a table:

```sql title="Query"
CREATE TABLE ttt (i Int64) ENGINE = MergeTree() ORDER BY i SETTINGS index_granularity = 16, write_final_mark = 0;
INSERT INTO ttt SELECT number FROM numbers(128);
OPTIMIZE TABLE ttt;
```

```sql title="Query"
EXPLAIN ESTIMATE SELECT * FROM ttt;
```

```text title="Response"
┌─database─┬─table─┬─parts─┬─rows─┬─marks─┐
│ default  │ ttt   │     1 │  128 │     8 │
└──────────┴───────┴───────┴──────┴───────┘
```

### EXPLAIN AI {#explain-ai}

Runs the local `SELECT` with stand-ins for AI responses and returns a table of estimated requests, tokens and cost. It reads the data and applies the query's filters, joins and limits without calling the AI provider.

`inputs` counts non-null inputs, excluding empty strings for embeddings. `unique_inputs` counts distinct inputs. `cached_inputs` counts distinct inputs available from the cache or an earlier call with the same request key. For example, `aiEmbed` and `aiSimilarity` can reuse the same embedding. The report keeps functions and named collections separate.

`requests` estimates how many requests the full query needs before quotas. `requests_without_reuse` assumes every input is sent. Both count embedding batches per block and exclude retries. `api_call_limit` is the query's hard request cap, or 0 if disabled. `would_exceed_quota` compares the totals across all functions with the query's request and token limits. It is NULL if the available estimates cannot determine the result. Token limits depend on provider-reported usage and can be exceeded by requests already in flight.

`estimated_eviction_misses` counts extra inputs expected to miss the cache. It uses the estimated size of responses accessed between repeats and the cache capacity. Each request prefix assumes the full cache is available. Concurrent queries, expiry and the retention of frequently used entries can change the result. The column is NULL without caching, with sampling or when the response size is unknown.

`sample_rate` is 1 until the set reaches 1,048,576 distinct keys. At rate 2 the estimator tracks half the keys and weights subsequent accesses by two. It retains the requests and evictions counted before sampling. The estimate can miss changes in access order and batching.

`depends_on_ai_result` marks calls whose inputs or row counts can depend on AI responses, including through `LIMIT BY` and `DISTINCT`. The estimate uses the longest category for `aiClassify`, a match for `aiFilter`, and the input text for `aiTranslate` and `aiRedact`. For `aiSimilarity`, identical non-empty texts score 1 and other valid pairs score 0. For `aiEmbed`, explicit `dimensions` produce a unit vector along the first axis. Without `dimensions`, the placeholder is an empty array.

`bytes_per_token` (default 4) converts the size of the message, instruction and response schema to estimated input tokens. Each HTTP request rounds up separately. For embeddings this includes all texts in one batch.

For a single `aiGenerate` or `aiExtract` call, set `output_tokens` to an estimated response length or enable `use_history = 1`. The latter reads up to 32 successful executions of the same SQL text by the same user in the same database over the last seven days from the local `system.query_log`. The lookup can scan the entire period. The explicit estimate takes precedence. `output_tokens_source` identifies the source and `history_samples` counts matching executions.

The named collection can specify `price_per_million_input_tokens` and `price_per_million_output_tokens` in the same currency. A model override does not inherit the collection's prices. `cost_without_reuse` assumes every input is sent. If the result depends on AI responses, cache sampling or a quota, `cost` is NULL and `scenario_cost` estimates the full workload under the chosen assumptions. Missing required prices or output lengths leave the cost unknown.

```sql title="Query"
EXPLAIN AI
SELECT aiClassify(toString(number % 3), ['spam', 'normal'], map('credentials', 'test'))
FROM numbers(8)
SETTINGS use_ai_call_result_cache = 1;
```

With a cold cache, the eight inputs yield three requests. `EXPLAIN AI` rejects remote execution and views that run under a different user's privileges or with `SQL SECURITY NONE`.

### EXPLAIN WHATIF {#explain-whatif}

Estimates the benefit a hypothetical skip index would have on a `SELECT` query, *without* materializing the index on disk. Define one or more candidates with [`CREATE HYPOTHETICAL INDEX`](/reference/statements/hypothetical-index#create-hypothetical-index), then run `EXPLAIN WHATIF SELECT ...` to see whether each candidate applies. An estimate that reads granules also gives the estimated marks read, estimated bytes and skip ratio. An estimate from column statistics gives `row_selectivity` instead.

On large tables the index estimate reads a sample of index windows (see `index_scan_budget_rows`). A window is the `GRANULARITY` granules that one index granule covers. The estimate scales the sampled count to the baseline, and `marks_span` gives the range that the sampling error allows.

Hypothetical projections defined with [`CREATE HYPOTHETICAL PROJECTION`](/reference/statements/hypothetical-projection#create-hypothetical-projection) are candidates too. For a normal projection, the estimate builds its primary index in memory over the parts that the query would read. It prunes the index as the optimizer prunes a materialized projection. For an aggregate projection, the estimate first aggregates the rows of each part into one row for each group, as in a materialized projection part. It estimates an aggregate projection only from a full scan. When a part has more groups than `max_rows_to_group_by` of the query, the estimate is `unsupported`.

The report gives the marks and rows it would read, a `read_ratio` against the base-table read, and a `verdict` on whether the optimizer would choose it. With `force_optimize_projection = 1` or `prefer_optimize_projection = 1` the optimizer uses any usable projection, so one it would not pick by cost is reported as `chosen (forced)`.

When the result depends on how the projection part would be laid out, `marks_span` gives the range, and a decision that could go either way is reported as `too close to call`. On large tables the estimate reads a sample of granules (see `projection_scan_budget_rows`).

WHATIF reports projections with their own skip indexes, and aggregate projections without `GROUP BY` keys, as `not_applicable`. It also reports projections with a commit-order key, a virtual-column key or a stored `_block_number` as `not_applicable`. The same applies to normal projections that do not have every column that the query reads. WHATIF ignores `force_optimize_projection_name` and `preferred_optimize_projection_name`, and `force_optimize_projection` does not fail the statement.

**Syntax**

```sql
EXPLAIN WHATIF [empirical = 0] SELECT ...
```

**Settings**

- `index_scan_budget_rows` — how many rows an index estimate may read before it switches to a sample of index windows. Default: `10000000`. `0` means no limit. `max_rows_to_read` can lower it. A sample reads at least about 30 windows and one per part, and when `max_rows_to_read` does not allow that the empirical estimate is `unsupported`.
- `projection_scan_budget_rows` — how many rows a projection estimate may read before it switches to a sample of granules. Default: `10000000`. `0` means no limit; `max_rows_to_read` can lower it. A sample reads at least about 30 granules and one per part, and when `max_rows_to_read` does not allow that the estimate is `unsupported`.
- `empirical` — `1` (default) runs the index over the baseline-pruned granules in memory to measure the skip ratio (an upper bound). `0` skips that path. Either way, if empirical doesn't produce a result (disabled, or the index can't be evaluated in memory) the estimator falls back to column [statistics](/reference/engines/table-engines/mergetree-family/mergetree#column-statistics), and finally to an applicability-only summary if neither is available.

Since version 27.1, `max_rows_to_read` and `max_bytes_to_read` apply to the whole `EXPLAIN WHATIF` statement: they count the rows and bytes that the statement reads, in its subqueries and in all its estimates together. Once the statement has reached one of these limits, the remaining estimates do not scan the table. The candidates that scan share the row limit. Each one plans its scan against `max_rows_to_read`, less the rows that the subqueries of the statement read before the estimates, divided by the number of candidates that scan. A candidate that is not applicable, or whose estimate would not scan the table even as the only candidate, takes no share. `index_scan_budget_rows` and `projection_scan_budget_rows` stay limits for one estimate.

**Output**

```text
Baseline (after PK + partition + existing indexes):
  table:       db.t
  parts:       1
  marks:       100
  rows:        10000
  est_bytes:   1.50 MiB             (only when the query reads rows)

With idx_b (minmax, hypothetical):
  status:       applicable
  marks:        1
  marks_span:   0 to 3              (only when the estimate used a sample)
  est_bytes:    15.00 KiB           (only when baseline bytes are known)
  skip_ratio:   99.0%

Estimation:
  source:           empirical | statistical | applicability_only
  row_selectivity:  0.1%            (only when source = statistical)
  empirical_status: ok | unsupported | disabled
  empirical_reason: <reason>        (only when empirical_status = unsupported)
  sampled_parts:    50 / 100        (only when source = empirical)
  sampled_marks:    50 / 100        (only when source = empirical)
  elapsed_us:       631             (only when source = empirical)
```

- `source` — how the estimate was produced.
  - `empirical`: built the index in memory over the baseline-pruned granules and counted the granules the index would skip. This is an upper bound — see the limitations in [`CREATE HYPOTHETICAL INDEX`](/reference/statements/hypothetical-index#limitations).
  - `statistical`: derived from column statistics. Used when empirical is disabled (`empirical = 0`) or empirical couldn't produce a result, and column statistics are defined on the relevant columns. It reports `row_selectivity` and no `marks`, `est_bytes` or `skip_ratio`. A filter with a condition that statistics cannot estimate, such as `hasToken` or `LIKE`, gets `applicability_only` instead.
  - `applicability_only`: the index is applicable to the predicate but neither empirical nor statistical estimation produced a result (e.g. `empirical = 0` and no column statistics defined). Since version 27.1, it reports no `marks`, `est_bytes` or `skip_ratio`, because nothing was measured.
- `empirical_reason` — why the empirical estimate could not run. Shown only with `empirical_status: unsupported`. For example, a non-zero `merge_tree_min_rows_for_seek` or `merge_tree_min_bytes_for_seek` makes a real read coalesce mark ranges, which the per-granule count does not model, so the estimate falls back to `statistical` or `applicability_only`.
- `row_selectivity`: the share of the rows of the selected parts that pass the filter, from column statistics. It is not a share of granules: the rows that pass can lie in any number of granules. Shown only with `source: statistical`. Since version 27.1, the `statistical` source reports `row_selectivity` in place of `marks`, `est_bytes` and `skip_ratio`.
- `sampled_parts` / `sampled_marks` — `<baseline-pruned> / <total in the table>`. Shows what fraction of the table survived PK, partition, and existing-index pruning, i.e. the input to the hypothetical index. For an index estimate from a sample, the first number of `sampled_marks` counts only the baseline marks in the sampled windows. Thus it is below the baseline `marks`. For a projection, `sampled_marks` is `<marks read> / <marks in the parts the query reads>`, and a first number below the second means the estimate used a sample.
- `est_bytes`: an estimate of the bytes read, derived from the table's average row size, so it is approximate and varies with storage and compression. The baseline line appears only when the query reads rows; the per-candidate line only when the candidate has `marks` and the baseline byte estimate is known.

The setting is written inline between `WHATIF` and the `SELECT` — there is no `SETTINGS` keyword (this matches how other `EXPLAIN` variants accept their options).

If neither hypothetical indexes nor hypothetical projections are defined for the table, `EXPLAIN WHATIF` reports `status: not_applicable` with a hint to create one.

**Combined row (multiple candidates)**

When two or more candidates are evaluated empirically, `EXPLAIN WHATIF` appends one extra block named `(combined: idx_a, idx_b, ...)` after the per-candidate rows. It reports the joint benefit of having *all* of those indexes at once: a real read keeps a granule only if it survives *every* skip index, so the combined estimate is the intersection of the candidates' surviving granules. Its `skip_ratio` is therefore at least as high as the best single candidate — complementary indexes prune more together, while redundant ones leave it unchanged.

Only candidates with `source: empirical` contribute, because the combined row is built by intersecting their per-granule survival sets. Candidates estimated `statistical` or `applicability_only` have no per-granule data and are excluded; consequently the combined block appears only when at least two candidates produced an empirical estimate, and is omitted otherwise (for example under `empirical = 0`). Its estimation fields read the same as a per-candidate empirical block, except `elapsed_us` is `0` — the combined estimate is derived from the per-candidate scans, not a new scan. The synthetic `(combined: ...)` name is a report label only and cannot be used with `force_data_skipping_indices`. When the estimate of a contributing candidate used a sample, the windows out of the sample are unknown. Then the combined block has `empirical_status: unsupported` and no `marks`.

**Empirical example**

```sql
CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 100;

INSERT INTO t SELECT number, number FROM numbers(10000);

CREATE HYPOTHETICAL INDEX idx_b ON t (b) TYPE minmax GRANULARITY 1;

EXPLAIN WHATIF SELECT * FROM t WHERE b = 42;
```

```text
Baseline (after PK + partition + existing indexes):
  table:       default.t
  parts:       1
  marks:       100
  rows:        10000
  est_bytes:   85.52 KiB

With idx_b (minmax, hypothetical):
  status:       applicable
  marks:        1
  est_bytes:    875.00 B
  skip_ratio:   99.0%

Estimation:
  source:           empirical
  empirical_status: ok
  sampled_parts:    1 / 1
  sampled_marks:    100 / 100
```

The hypothetical `minmax` would prune from 100 marks down to 1 — `skip_ratio: 99.0%`. (`est_bytes` is an estimate from the average row size, so the exact figure varies.)

**Statistical example**

Column [statistics](/reference/engines/table-engines/mergetree-family/mergetree#column-statistics) are off by default. To exercise the `statistical` path, define them on the relevant columns first and wait for the materialize mutation to finish:

```sql
ALTER TABLE t ADD STATISTICS b TYPE tdigest;
ALTER TABLE t MATERIALIZE STATISTICS b SETTINGS mutations_sync = 1;
```

Then disable the empirical path so the estimator falls back to column statistics:

```sql
EXPLAIN WHATIF empirical = 0 SELECT * FROM t WHERE b < 10;
```

```text
With idx_b (minmax, hypothetical):
  status:       applicable

Estimation:
  source:           statistical
  row_selectivity:  0.1%
  empirical_status: disabled
```

The number comes from the column-statistic selectivity of `b < 10` (about 10 rows out of 10000). It is a share of rows, not of granules, so the report gives no `marks` or `skip_ratio`. There are no `sampled_parts` / `sampled_marks`, because no data was read.

If neither path is available (e.g. `empirical = 0` and no column statistics defined), the estimator reports `source: applicability_only` and no `marks`, `est_bytes` or `skip_ratio`.

**Hypothetical projections**

A normal projection is estimated the same way, against the parts the query would read after primary-key and partition pruning:

```sql
CREATE TABLE t (a UInt64, b UInt64, v UInt64) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 100;
INSERT INTO t SELECT number, number % 100, number FROM numbers(10000);
CREATE HYPOTHETICAL PROJECTION p_b ON t (SELECT a, b, v ORDER BY b);
EXPLAIN WHATIF SELECT count() FROM t WHERE b = 42;
```

```text
Baseline (after PK + partition + existing indexes):
  table:       default.t
  parts:       1
  marks:       100
  rows:        10000
  est_bytes:   80.79 KiB

With p_b (normal projection, hypothetical):
  status:       applicable
  marks:        2
  rows:         200
  read_ratio:   0.02x
  verdict:      chosen
  reason:       2 marks would be read instead of 100 from the base table

Estimation:
  source:           empirical
  empirical_status: ok
  sampled_parts:    1 / 1
  sampled_marks:    100 / 100
  elapsed_us:       1126
```

`marks` and `rows` are what the projection read itself would touch, not a share of the base-table read, because a projection granule holds different rows than a base granule. `read_ratio` is those marks over the marks of the base table that the optimizer compares the projection with, so `0.02x` is fifty times less work and `15x` is fifteen times more. The baseline can show fewer marks than that: it counts the marks after the skip indexes of the table, and with `use_skip_indexes_on_data_read = 1` the optimizer can compare the projection before it applies them. `verdict` applies the optimizer's own rule — fewer marks than the base table, or the same number when the projection serves the query's `ORDER BY` — so a candidate can be `applicable` and still not be chosen.

### EXPLAIN CURRENT TRANSACTION {#explain-current-transaction}

Introduced in: v22.4.0

<ExperimentalBadge/>
<CloudNotSupportedBadge/>

<Note>
This statement is part of an experimental feature set.
Enable experimental transaction support by adding this setting to your [configuration](/concepts/features/configuration/server-config/configuration-files):

```xml
<clickhouse>
    <allow_experimental_transactions>1</allow_experimental_transactions>
</clickhouse>
```

For more information see the page [Transactional (ACID) support](/concepts/features/operations/insert/transactions#transactions-commit-and-rollback).
</Note>

Shows the [transaction](/reference/statements/transactions) of the current session: its identifier, state and snapshot.
A read-only transaction is marked `readonly`. For a transaction that changed data, the output lists per table the parts that the transaction creates and removes, and its mutations.
Outside a transaction, the output is `<no current transaction>`.
`EXPLAIN CURRENT TRANSACTION` also works after a query of the transaction failed, and then shows the state `ROLLED_BACK`.
Settings are not supported and throw an `UNKNOWN_SETTING` exception.

**Example**

```sql title="Query"
SET async_insert = 0;
BEGIN TRANSACTION;
INSERT INTO t VALUES (1);
EXPLAIN CURRENT TRANSACTION FORMAT TSVRaw;
```

```text title="Response"
(105, 33, 42343455-b083-479e-b5d5-d50cf2ec2f58, 3) state: RUNNING, snapshot: 105, affects 1 tables:
	default.t (95eb57a8-1f63-45f7-81f8-74436fc9d63a):
		creating parts:
			all_1_1_0
```

### EXPLAIN TABLE OVERRIDE {#explain-table-override}

Shows the result of a table override on a table schema accessed through a table function.
Also does some validation, throwing an exception if the override would have caused some kind of failure.

**Example**

Assume you have a remote MySQL table like this:

```sql title="Query"
CREATE TABLE db.tbl (
    id INT PRIMARY KEY,
    created DATETIME DEFAULT now()
)
```

```sql title="Query"
EXPLAIN TABLE OVERRIDE mysql('127.0.0.1:3306', 'db', 'tbl', 'root', 'clickhouse')
PARTITION BY toYYYYMM(assumeNotNull(created))
```

```text title="Response"
┌─explain─────────────────────────────────────────────────┐
│ PARTITION BY uses columns: `created` Nullable(DateTime) │
└─────────────────────────────────────────────────────────┘
```

<Note>
The validation is not complete, so a successful query does not guarantee that the override would not cause issues.
</Note>

### EXPLAIN SUBSTRAIT {#explain-substrait}

<Note>
This is an experimental feature. To use it, set `enable_substrait = 1`.
</Note>

Serializes the optimized query plan of a `SELECT` query to a [Substrait](https://substrait.io/) plan and prints it as JSON. The JSON is the standard protobuf JSON form of the `substrait.Plan` message, so tools that read Substrait plans in JSON accept it as is.
If a step of the plan has no Substrait representation, the statement fails with a `NOT_IMPLEMENTED` exception. The message names the blocking steps (the lowest unsupported step of each branch of the plan) with the reasons.

**Example**

```sql title="Query"
CREATE TABLE t (id Int64, value Float64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, 1.5), (2, 2.5);

SET enable_substrait = 1;
EXPLAIN SUBSTRAIT SELECT id FROM t WHERE value > 2 FORMAT TSVRaw;
```

```text title="Response"
{
 "extensions": [
  {
   "extensionFunction": {
    "functionAnchor": 1,
    "name": "gt:any_any",
    "extensionUrnReference": 1
   }
  }
 ],
 "relations": [
...
}
```

For a compact text view of the plan, convert the JSON with [`substrait-explain`](https://github.com/DataDog/substrait-explain):

```bash
clickhouse-client --enable_substrait 1 --query "EXPLAIN SUBSTRAIT SELECT id FROM t WHERE value > 2 FORMAT TSVRaw" | substrait-explain convert -f json -t text
```

```text title="Response"
=== Version 0.102.0
  producer: ClickHouse
=== Extensions
URNs:
  @  1: extension:io.substrait:functions_comparison
Functions:
  #  1 @  1: gt:any_any

=== Plan
Root[id]
  Project[$0]
    Filter[gt($1, 2):boolean => $0, $1]
      Read[default.t => id:i64, value:fp64]
```
)DOCS_MD",
        .syntax = R"(
EXPLAIN [AST | SYNTAX | QUERY TREE | PLAN | PIPELINE | ANALYZE | ESTIMATE | AI | TABLE OVERRIDE | WHATIF | SUBSTRAIT] [setting = value, ...]
    [
      SELECT ... |
      tableFunction(...) [COLUMNS (...)] [ORDER BY ...] [PARTITION BY ...] [PRIMARY KEY] [SAMPLE BY ...] [TTL ...]
    ]
    [FORMAT ...]
EXPLAIN CURRENT TRANSACTION [FORMAT ...]
)",
        .related = {"SELECT", "HYPOTHETICAL INDEX", "ALTER TABLE ... STATISTICS", "BEGIN TRANSACTION"},
    };

    return documentation;
}

}
