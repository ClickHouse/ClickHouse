#include <Analyzer/IQueryTreeNode.h>
#include <Planner/CollectSets.h>

#include <Storages/StorageSet.h>
#include <Storages/StorageProxy.h>
#if CLICKHOUSE_CLOUD
#include <Storages/StorageSharedSetJoin.h>
#endif

#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/Passes/RemoveUnusedProjectionColumnsPass.h>
#include <Analyzer/SetUtils.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Settings.h>
#include <Interpreters/misc.h>
#include <DataTypes/DataTypeTuple.h>
#include <Interpreters/Set.h>
#include <Planner/Planner.h>
#include <Planner/PlannerContext.h>

#include <unordered_set>


namespace DB
{
namespace Setting
{
    extern const SettingsBool transform_null_in;
    extern const SettingsBool validate_enum_literals_in_operators;
}

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
    extern const int LOGICAL_ERROR;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

DataTypes getSetElementTypes(const ColumnsWithTypeAndName & set, const String & in_function_name, const Settings & settings)
{
    if (set.empty())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Function '{}' second argument evaluated to Block with no columns",
            in_function_name);

    DataTypes set_element_types;
    set_element_types.reserve(set.size());
    /// Get the `set_element_types` from `set` instead of `in_first_argument` because
    /// inside `getSetElementsForConstantValue`, we already do necessary transformation including
    /// getting `dictionaryType` from `DataTypeLowCardinality`. Therefore, we can skip some steps here if
    /// we directly use `set` to get the `set_element_types`.
    for (const auto & elem : set)
        set_element_types.push_back(elem.type);

    return Set::getElementTypes(std::move(set_element_types), settings[Setting::transform_null_in]);
}

class CollectSetsVisitor : public InDepthQueryTreeVisitorWithContext<CollectSetsVisitor>
{
public:
    CollectSetsVisitor(PlannerContext & planner_context_, std::vector<QueryTreeNodePtr> & pending_source_expressions_)
        : InDepthQueryTreeVisitorWithContext(planner_context_.getQueryContext())
        , planner_context(planner_context_)
        , pending_source_expressions(pending_source_expressions_)
    {}

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (const auto * constant_node = node->as<ConstantNode>())
            /// Collect sets from source expression as well.
            /// Most likely we will not build them, but those sets could be requested during analysis.
            /// A source expression is not a query tree child, and a chain of them can be arbitrarily
            /// long, so it is queued for a separate visit rather than descended into from here.
            if (constant_node->hasSourceExpression())
                pending_source_expressions.push_back(constant_node->getSourceExpression());

        auto * function_node = node->as<FunctionNode>();
        if (!function_node)
            return;

        const auto & function_name = function_node->getFunctionName();
        if (!isNameOfInFunction(function_name) || function_name.ends_with("IgnoreSet"))
            return;

        if (function_node->getArguments().getNodes().size() < 2)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Function '{}' is expected to have at least 2 arguments, got {}",
                function_node->getFunctionName(),
                function_node->getArguments().getNodes().size());

        auto in_first_argument = function_node->getArguments().getNodes().at(0);
        auto in_second_argument = function_node->getArguments().getNodes().at(1);
        auto in_second_argument_node_type = in_second_argument->getNodeType();

        const auto & settings = planner_context.getQueryContext()->getSettingsRef();
        auto & sets = planner_context.getPreparedSets();

        /// Tables and table functions are replaced with subquery at Analysis stage, except special Set table.
        auto * second_argument_table = in_second_argument->as<TableNode>();
        std::shared_ptr<StorageSet> storage_set = second_argument_table != nullptr ? getSetStorageFromTable(second_argument_table->getStorage(), planner_context.getQueryContext()) : nullptr;

        if (storage_set)
        {
            storage_set->checkNoRowPolicy(planner_context.getQueryContext());

            /// Handle storage_set as ready set.
            auto set_key = in_second_argument->getTreeHash({.ignore_cte = true});
            if (sets.findStorage(set_key))
                return;

            auto ast = in_second_argument->toAST();
#if CLICKHOUSE_CLOUD
            if (storage_set->getName() == "SharedSet")
                sets.addFromStorage(set_key, std::move(ast), static_cast<StorageSharedSet *>(storage_set.get())->getSet(planner_context.getQueryContext()), second_argument_table->getStorageID());
            else
#endif
                sets.addFromStorage(set_key, std::move(ast), storage_set->getSet(), second_argument_table->getStorageID());
        }
        else if (const auto * constant_node = in_second_argument->as<ConstantNode>())
        {
            const GetSetElementParams params{
                .transform_null_in = settings[Setting::transform_null_in],
                .forbid_unknown_enum_values = settings[Setting::validate_enum_literals_in_operators],
            };

            std::optional<ColumnsWithTypeAndName> set_from_values;
            if (const auto deferred_values = constant_node->tryGetDeferredValues())
                set_from_values = tryGetSetElementsForTupleOfPlainValues(in_first_argument->getResultType(), deferred_values, params);

            auto set = set_from_values
                ? std::move(*set_from_values)
                : getSetElementsForConstantValue(
                      in_first_argument->getResultType(), constant_node->getColumn(), constant_node->getResultType(), params);

            auto set_element_types = getSetElementTypes(set, function_node->getFunctionName(), settings);
            auto set_key = in_second_argument->getTreeHash({.ignore_cte = true});

            if (sets.findTuple(set_key, set_element_types))
                return;

            sets.addFromTuple(set_key, /*ast=*/ nullptr, std::move(set), settings, /*source_node=*/ in_second_argument->clone());
        }
        else if (auto scalar_column = tryGetScalarConstantColumn(in_second_argument, planner_context.getQueryContext()))
        {
            auto set = getSetElementsForConstantValue(
                in_first_argument->getResultType(), scalar_column, in_second_argument->getResultType(),
                GetSetElementParams{
                    .transform_null_in = settings[Setting::transform_null_in],
                    .forbid_unknown_enum_values = settings[Setting::validate_enum_literals_in_operators],
                });
            auto set_element_types = getSetElementTypes(set, function_node->getFunctionName(), settings);
            auto set_key = in_second_argument->getTreeHash({.ignore_cte = true});

            if (sets.findTuple(set_key, set_element_types))
                return;

            sets.addFromTuple(set_key, in_second_argument->toAST(), std::move(set), settings);
        }
        else if (in_second_argument_node_type == QueryTreeNodeType::QUERY ||
            in_second_argument_node_type == QueryTreeNodeType::UNION ||
            in_second_argument_node_type == QueryTreeNodeType::TABLE)
        {
            auto set_key = in_second_argument->getTreeHash({.ignore_cte = true});
            const bool external_table_expected = isNameOfGlobalInFunction(function_node->getFunctionName());

            if (auto subquery_set = sets.findSubquery(set_key))
            {
                if (external_table_expected)
                    subquery_set->markExternalTableExpected();
                return;
            }

            auto subquery_to_execute = in_second_argument;
            if (in_second_argument->as<TableNode>())
            {
                subquery_to_execute = buildSubqueryToReadColumnsFromTableExpression(static_pointer_cast<TableNode>(subquery_to_execute), planner_context.getQueryContext());
            }
            else
            {
                subquery_to_execute = RemoveUnusedProjectionColumnsPass::removeDeferred(in_second_argument, planner_context.getQueryContext());

                /** A subquery whose unused columns are still in the query tree gives the name to the set,
                  * and the set is the one of the subquery without these columns: it is found by both hashes.
                  * So the subqueries that differ only in the unused columns have one set.
                  */
                if (subquery_to_execute != in_second_argument)
                {
                    auto executed_set_key = subquery_to_execute->getTreeHash({.ignore_cte = true});
                    if (executed_set_key != set_key)
                    {
                        auto subquery_set = sets.findSubquery(executed_set_key);
                        if (!subquery_set)
                        {
                            auto executed_ast = subquery_to_execute->toAST({ .set_subquery_cte_name = false });
                            subquery_set = sets.addFromSubquery(executed_set_key, std::move(executed_ast), std::move(subquery_to_execute), settings);
                        }

                        sets.addSubqueryAlias(set_key, executed_set_key);
                        if (external_table_expected)
                            subquery_set->markExternalTableExpected();
                        return;
                    }
                }
            }

            auto ast = in_second_argument->toAST({ .set_subquery_cte_name = false });
            auto subquery_set = sets.addFromSubquery(set_key, std::move(ast), std::move(subquery_to_execute), settings);
            if (external_table_expected)
                subquery_set->markExternalTableExpected();
        }
        else
        {
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                "Function '{}' is supported only if second argument is constant or table expression",
                function_node->getFunctionName());
        }
    }

    static bool needChildVisit(QueryTreeNodePtr &, QueryTreeNodePtr & child_node)
    {
        auto child_node_type = child_node->getNodeType();
        return !(child_node_type == QueryTreeNodeType::QUERY || child_node_type == QueryTreeNodeType::UNION);
    }

private:
    PlannerContext & planner_context;
    std::vector<QueryTreeNodePtr> & pending_source_expressions;
};

class FindSetsFromSubqueriesVisitor : public ConstInDepthQueryTreeVisitor<FindSetsFromSubqueriesVisitor>
{
public:
    explicit FindSetsFromSubqueriesVisitor(VectorWithMemoryTracking<QueryTreeNodePtr> & pending_source_expressions_)
        : pending_source_expressions(pending_source_expressions_)
    {}

    bool found = false;

    void visitImpl(const QueryTreeNodePtr & node)
    {
        if (found)
            return;

        if (const auto * constant_node = node->as<ConstantNode>(); constant_node && constant_node->hasSourceExpression())
            pending_source_expressions.push_back(constant_node->getSourceExpression());

        const auto * function_node = node->as<FunctionNode>();
        if (!function_node)
            return;

        const auto & function_name = function_node->getFunctionName();
        const auto & arguments = function_node->getArguments().getNodes();
        if (!isNameOfInFunction(function_name) || function_name.ends_with("IgnoreSet") || arguments.size() < 2)
            return;

        const auto & in_second_argument = arguments[1];
        const auto in_second_argument_node_type = in_second_argument->getNodeType();
        if (in_second_argument_node_type == QueryTreeNodeType::QUERY || in_second_argument_node_type == QueryTreeNodeType::UNION)
            found = true;
        else if (const auto * table_node = in_second_argument->as<TableNode>())
            found = !castStorage<StorageSet>(table_node->getStorage(), DeferredTable::Load);
    }

    [[nodiscard]] bool needChildVisit(const QueryTreeNodePtr &, const QueryTreeNodePtr & child_node) const
    {
        auto child_node_type = child_node->getNodeType();
        return !found && !(child_node_type == QueryTreeNodeType::QUERY || child_node_type == QueryTreeNodeType::UNION);
    }

private:
    VectorWithMemoryTracking<QueryTreeNodePtr> & pending_source_expressions;
};

}

void collectSets(const QueryTreeNodePtr & node, PlannerContext & planner_context)
{
    std::vector<QueryTreeNodePtr> pending_source_expressions{node};
    /// Every link of a `DEFAULT` chain is reachable from each link above it, so without this the
    /// worklist would visit link `i` once per link above it: `2 * N^2` root visits for a chain of N
    /// columns, against `4 * N` with it. Skipping a repeat visit changes nothing, because every set
    /// registration in `enterImpl` is already guarded by `findTuple`, `findStorage` or `findSubquery`.
    std::unordered_set<QueryTreeNodePtr> visited_source_expressions;

    while (!pending_source_expressions.empty())
    {
        auto node_to_visit = pending_source_expressions.back();
        pending_source_expressions.pop_back();

        if (!visited_source_expressions.insert(node_to_visit).second)
            continue;

        /// Each pending node is visited as a root: needChildVisit refuses QUERY and UNION
        /// children, so a source expression that is itself a query must start its own visit.
        CollectSetsVisitor visitor(planner_context, pending_source_expressions);
        visitor.visit(node_to_visit);
    }
}

bool hasSetsFromSubqueries(const QueryTreeNodePtr & node)
{
    VectorWithMemoryTracking<QueryTreeNodePtr> pending_source_expressions{node};
    UnorderedSetWithMemoryTracking<QueryTreeNodePtr> visited_source_expressions;
    FindSetsFromSubqueriesVisitor visitor(pending_source_expressions);

    while (!visitor.found && !pending_source_expressions.empty())
    {
        auto node_to_visit = pending_source_expressions.back();
        pending_source_expressions.pop_back();

        if (visited_source_expressions.insert(node_to_visit).second)
            visitor.visit(node_to_visit);
    }

    return visitor.found;
}

}
