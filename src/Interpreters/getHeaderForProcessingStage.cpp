#include <Analyzer/QueryNode.h>
#include <Analyzer/Utils.h>
#include <Core/Settings.h>
#include <Interpreters/getHeaderForProcessingStage.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/Context.h>
#include <Storages/IStorage.h>
#include <Storages/StorageDummy.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Planner/Utils.h>
#include <Processors/Sources/SourceFromSingleChunk.h>

namespace DB
{
namespace Setting
{
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

bool hasJoin(const ASTSelectQuery & select)
{
    const auto & tables = select.tables();
    if (!tables || tables->children.size() < 2)
        return false;

    const auto & joined_table = tables->children[1]->as<ASTTablesInSelectQueryElement &>();
    return joined_table.table_join != nullptr;
}

bool hasArrayJoin(const ASTSelectQuery & select)
{
    const auto & tables = select.tables();
    if (!tables || tables->children.size() < 2)
        return false;

    const auto & joined_table = tables->children[1]->as<ASTTablesInSelectQueryElement &>();
    return joined_table.array_join != nullptr;
}

SharedHeader getHeaderForProcessingStage(
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    const SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum processed_stage)
{
    switch (processed_stage)
    {
        case QueryProcessingStage::FetchColumns:
        {
            Block header = storage_snapshot->getSampleBlockForColumns(column_names);
            header = SourceStepWithFilter::applyPrewhereActions(header, query_info.row_level_filter, query_info.prewhere_info);
            return std::make_shared<const Block>(std::move(header));
        }
        case QueryProcessingStage::WithMergeableState:
        case QueryProcessingStage::Complete:
        case QueryProcessingStage::WithMergeableStateAfterAggregation:
        case QueryProcessingStage::WithMergeableStateAfterAggregationAndLimit:
        case QueryProcessingStage::MAX:
        {
            ASTPtr query = query_info.query;
            bool query_rewritten_for_join = false;
            if (const auto * select = query_info.query->as<ASTSelectQuery>(); select && hasJoin(*select))
            {
                query_rewritten_for_join = true;

                if (!query_info.planner_context)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Query is not analyzed: no planner context");

                const auto & query_node = query_info.query_tree->as<QueryNode &>();
                auto join_tree = query_node.getJoinTreeNodeTyped();
                auto left_table_expression = extractLeftTableExpression(join_tree);

                auto & table_expression_data = query_info.planner_context->getTableExpressionDataOrThrow(left_table_expression);
                const auto & query_context = query_info.planner_context->getQueryContext();

                NamesAndTypes columns;
                const auto & column_name_to_column = table_expression_data.getColumnNameToColumn();
                for (const auto & column_name : table_expression_data.getSelectedColumnsNames())
                    columns.push_back(column_name_to_column.at(column_name));

                auto new_query_node = buildSubqueryToReadColumnsFromTableExpression(columns, left_table_expression, query_context);
                query = new_query_node->toAST();
            }

            SharedHeader result;

            auto storage = std::make_shared<StorageDummy>(storage_snapshot->storage.getStorageID(),
                                                          storage_snapshot->getAllColumnsDescription(),
                                                          storage_snapshot);
            /// Reuse the already-analyzed query tree (the query-tree ctor applies no passes) instead of
            /// re-analyzing the reconstructed AST. Re-analysis re-runs the query-tree optimizer, which is
            /// not idempotent here and can drop a column, yielding a header inconsistent with the one the
            /// initiator computed from the same tree.
            if (query_info.query_tree && !query_rewritten_for_join)
            {
                /// replaceStorageInQueryTree does a cloneAndReplace, so the original tree is untouched.
                QueryTreeNodePtr query_tree = query_info.query_tree;
                replaceStorageInQueryTree(query_tree, context, storage);
                result = InterpreterSelectQueryAnalyzer::getSampleBlock(
                    query_tree, context, SelectQueryOptions(processed_stage).analyze());
            }
            else
            {
                InterpreterSelectQueryAnalyzer interpreter(query, context, SelectQueryOptions(processed_stage).analyze(), storage);
                result = interpreter.getSampleBlock();
            }

            return result;
        }
        case QueryProcessingStage::QueryPlan:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot get header for QueryPlan stage.");
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown processed stage.");
}

}
