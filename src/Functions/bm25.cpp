#include <Columns/IColumn.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Storages/MergeTree/BM25Params.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// `bm25([k1[, b]])`: the BM25 relevance score of a row for the text-search predicates of the query.
/// The function is a placeholder for the query planner: `processAndOptimizeTextIndexFunctions`
/// replaces every occurrence by an expression over per-predicate score columns that the text index
/// reader fills, and throws when it cannot. The function itself is never executed.
class FunctionBM25 final : public IFunction
{
public:
    static constexpr auto name = "bm25";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionBM25>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    /// The score is not a function of its (constant) arguments, so it must survive analysis unchanged.
    [[nodiscard]] bool isSuitableForConstantFolding() const override { return false; }
    /// The score of a row depends on the statistics of all parts the query reads, so the result of a condition on it
    /// for a granule cannot be reused across queries (e.g. by the query condition cache).
    [[nodiscard]] bool isDeterministic() const override { return false; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        parseBM25FunctionArguments(arguments);
        return make_intrusive<DataTypeFloat32>();
    }

    /// Header computation and constant analysis run the function on zero or one row in dry-run mode
    /// (`ActionsDAG::evaluatePartialResult`): give them a plain column, never a constant to fold.
    [[nodiscard]] ColumnPtr
    executeImplDryRun(const ColumnsWithTypeAndName &, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        return result_type->createColumn()->cloneResized(input_rows_count);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName &, const DataTypePtr &, size_t) const override
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Function bm25 must be rewritten by the query planner and cannot be executed. It is supported only in a query "
            "that reads a MergeTree table with a text index created with `scoring = 'bm25'` and filters by `hasToken`, `hasAnyTokens` "
            "or `hasAllTokens` on the indexed column with the direct read from the text index, and not above a JOIN or an aggregation");
    }
};

}

REGISTER_FUNCTION(BM25)
{
    FunctionDocumentation::Description description = R"(
Returns the [BM25](https://en.wikipedia.org/wiki/Okapi_BM25) relevance score of a row for the text-search predicates of the query.

The function requires a query that reads a `MergeTree` table with a text index created with `scoring = 'bm25'`
and filters by `hasToken`, `hasAnyTokens` or `hasAllTokens` on the indexed column. The direct read from the text index (`query_plan_direct_read_from_text_index`) must be enabled.
The query planner replaces the function with an expression over the scores of the text-search predicates of the filter, following its boolean structure:
every matching predicate adds its score, a conjunction adds the scores of its predicates only when all of them match, a predicate under `NOT` and any non-text predicate add nothing.

Limitations:

- The text-search predicates of a query must use exactly one scoring-enabled text index, and all `bm25` calls of a query must have the same arguments.
- Every text-search predicate that adds to the score must be evaluated by the direct read from the text index, so `PREWHERE` and `WHERE` cannot both have one.
- The statistics come from all active parts of the table on the server, regardless of the filter of the query.
- The function throws a `BAD_ARGUMENTS` exception while any part of the table has rows deleted by a lightweight `DELETE` or has pending lightweight updates, because the statistics stored in the index would be stale. Run `ALTER TABLE ... APPLY DELETED MASK`, `ALTER TABLE ... APPLY PATCHES` or `OPTIMIZE TABLE ... FINAL` first.
- In a `Distributed` query each shard scores its rows with the statistics of its own parts, so the scores of rows from different shards are computed against different collections.
- A query that computes `bm25` does not use automatic parallel replicas. With `parallel_replicas_plan_based`, it is not distributed to parallel replicas either, if `bm25` is computed above another step, e.g. in the `SELECT` list of a query sorted by something else.

The function is experimental and requires the setting `allow_experimental_bm25_scoring`.
    )";
    FunctionDocumentation::Syntax syntax = "bm25([k1[, b]])";
    FunctionDocumentation::Arguments arguments = {
        {"k1", "Optional. The term-frequency saturation parameter, a non-negative constant. Default: `1.2`.", {"Float64"}},
        {"b", "Optional. The document-length normalization parameter, a constant in `[0, 1]`. Default: `0.75`.", {"Float64"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the BM25 score of the row.", {"Float32"}};
    FunctionDocumentation::Examples examples = {
    {
        "Rank the rows matching a text-search predicate",
        R"(
CREATE TABLE tab (
    id UInt32,
    body String,
    INDEX idx(body) TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'bitpacking', scoring = 'bm25')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_scoring = 1;

INSERT INTO tab VALUES
    (1, 'raft consensus'),
    (2, 'the raft leader election and the raft log'),
    (3, 'paxos is a consensus protocol'),
    (4, 'column store');

SELECT id, bm25()
FROM tab
WHERE hasAnyTokens(body, ['consensus', 'raft'])
ORDER BY bm25() DESC
LIMIT 3
SETTINGS allow_experimental_bm25_scoring = 1;
        )",
        R"(
┌─id─┬─────bm25()─┐
│  1 │  1.7695363 │
│  2 │  0.7635848 │
│  3 │ 0.64647645 │
└────┴────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {27, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::StringSearch;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionBM25>(documentation);
}

}
