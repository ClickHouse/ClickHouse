#include <Analyzer/Passes/RewriteAggregateFunctionOrNullPass.h>

#include <AggregateFunctions/AggregateFunctionSkipNaN.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/typeid_cast.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <Storages/IStorage.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageSnapshot.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool aggregate_functions_null_for_empty;
    extern const SettingsBool aggregate_functions_skip_nan;
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
    extern const SettingsBool optimize_rewrite_aggregate_function_or_null;
}

namespace
{

using FunctionNames = UnorderedSetWithMemoryTracking<String>;

/// Collects what the rewrite depends on from the whole query.
class CollectQueryInfoVisitor : public InDepthQueryTreeVisitorWithContext<CollectQueryInfoVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<CollectQueryInfoVisitor>;
    using Base::Base;

    /// The text of the query, or of a part of it, can be analyzed once more: it is sent to another server
    /// for a table that is not on this server and for parallel replicas, and other kinds of tables can analyze
    /// the text of the query again themselves, like a view does. So this is a query that reads from something
    /// other than `MergeTree` tables of this server, or that has parallel replicas enabled in any of its subqueries.
    bool can_be_analyzed_again = false;

    /// The aggregate functions whose states the projections of the tables store.
    FunctionNames functions_in_projections;

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (const auto * table_node = node->as<TableNode>())
        {
            const auto & storage = table_node->getStorage();
            if (!storage->isMergeTree() || storage->isRemote())
                can_be_analyzed_again = true;

            for (const auto & projection : table_node->getStorageSnapshot()->metadata->projections)
                for (const auto & column : projection.sample_block)
                    if (const auto * type = typeid_cast<const DataTypeAggregateFunction *>(column.type.get()))
                        functions_in_projections.insert(type->getFunctionName());
        }
        else if (node->as<TableFunctionNode>())
        {
            can_be_analyzed_again = true;
        }
        else if (node->as<QueryNode>() || node->as<UnionNode>())
        {
            /// The settings of a subquery are the ones of its `SETTINGS` clause.
            if (getSettings()[Setting::allow_experimental_parallel_reading_from_replicas] > 0)
                can_be_analyzed_again = true;
        }
    }
};

class RewriteAggregateFunctionOrNullVisitor : public InDepthQueryTreeVisitorWithContext<RewriteAggregateFunctionOrNullVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<RewriteAggregateFunctionOrNullVisitor>;

    RewriteAggregateFunctionOrNullVisitor(ContextPtr context, bool query_can_be_analyzed_again_, FunctionNames functions_in_projections_)
        : Base(std::move(context))
        , query_can_be_analyzed_again(query_can_be_analyzed_again_)
        , functions_in_projections(std::move(functions_in_projections_))
    {
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        const auto & settings = getSettings();
        if (!settings[Setting::optimize_rewrite_aggregate_function_or_null])
            return;

        /// With `aggregate_functions_null_for_empty` the analysis turns the plain function into the `-OrNull` form.
        /// It would do so again with the plain function made here, if another server analyzes the text of this query:
        /// a shard or a parallel replica, which must calculate the same aggregate functions as the initiator expects,
        /// and name the set of an `IN` subquery by the same hash of it. The pass does not run there.
        /// The setting is the one of the subquery that the function is in.
        if (settings[Setting::aggregate_functions_null_for_empty] && query_can_be_analyzed_again)
            return;

        auto * function_node = node->as<FunctionNode>();
        if (!function_node || !function_node->isAggregationCall() || function_node->getNullsAction() != NullsAction::EMPTY)
            return;

        /// The type of the node is not the type of the function.
        if (function_node->isConvertedToNullable())
            return;

        if (!function_node->getParameters().getNodes().empty())
            return;

        const auto & arguments = function_node->getArguments().getNodes();
        if (arguments.size() != 1)
            return;

        /// The name of the function itself, not the one in the query: `SUMOrNull` is `sumOrNull`.
        static constexpr std::string_view suffix = "OrNull";
        const String function_name = function_node->getAggregateFunction()->getName();
        if (!function_name.ends_with(suffix))
            return;

        /// A projection with the `-OrNull` function answers the `-OrNull` function, and not the plain one.
        if (functions_in_projections.contains(function_name))
            return;

        /// The functions that return NULL for a `Nullable` argument if there was no value other than NULL,
        /// and that the optimizations of plain aggregate functions are about.
        const String plain_function_name = function_name.substr(0, function_name.size() - suffix.size());
        if (plain_function_name != "sum" && plain_function_name != "avg" && plain_function_name != "min" && plain_function_name != "max")
            return;

        /// The type cannot be inside `Nullable`, like `Array`: `-OrNull` returns the default value of it.
        const auto result_type = function_node->getResultType();
        if (!result_type->isNullable())
            return;

        auto plain_function = std::make_shared<FunctionNode>(plain_function_name);
        plain_function->getArguments().getNodes().push_back(arguments.front());
        resolveAggregateFunctionNodeByName(*plain_function, plain_function_name);

        QueryTreeNodePtr result;

        const auto argument_type = arguments.front()->getResultType();
        if (argument_type->isNullable() || argument_type->isLowCardinalityNullable())
        {
            /// Both forms skip NULLs, and return NULL if nothing is left.
            result = std::move(plain_function);
        }
        else
        {
            /// With `aggregate_functions_skip_nan`, `count()` counts the rows with NaN, while the plain function skips
            /// them, so for only NaN values the result would be the default of the plain function instead of NULL.
            if (settings[Setting::aggregate_functions_skip_nan] && canAggregateFunctionSkipNaN(*function_node->getAggregateFunction()))
                return;

            /// `-OrNull` returns NULL if there was no row, and every row counts for an argument that cannot be NULL.
            auto count_function = std::make_shared<FunctionNode>("count");
            resolveAggregateFunctionNodeByName(*count_function, "count");

            auto no_rows = std::make_shared<FunctionNode>("equals");
            no_rows->markAsOperator();
            no_rows->getArguments().getNodes() = {std::move(count_function), std::make_shared<ConstantNode>(static_cast<UInt64>(0))};
            resolveOrdinaryFunctionNodeByName(*no_rows, "equals", getContext());

            auto if_function = std::make_shared<FunctionNode>("if");
            if_function->getArguments().getNodes() = {std::move(no_rows), std::make_shared<ConstantNode>(Field{}), std::move(plain_function)};
            resolveOrdinaryFunctionNodeByName(*if_function, "if", getContext());

            result = std::move(if_function);
        }

        if (!result->getResultType()->equals(*result_type))
            return;

        if (node->hasAlias())
            result->setAlias(node->getAlias());

        node = std::move(result);
    }

private:
    const bool query_can_be_analyzed_again;
    const FunctionNames functions_in_projections;
};

}

void RewriteAggregateFunctionOrNullPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    CollectQueryInfoVisitor query_info(context);
    query_info.visit(query_tree_node);

    const bool query_can_be_analyzed_again = query_info.can_be_analyzed_again
        || context->getSettingsRef()[Setting::allow_experimental_parallel_reading_from_replicas] > 0;

    RewriteAggregateFunctionOrNullVisitor visitor(std::move(context), query_can_be_analyzed_again, std::move(query_info.functions_in_projections));
    visitor.visit(query_tree_node);
}

}
