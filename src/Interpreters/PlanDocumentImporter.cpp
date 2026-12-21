#include <Interpreters/PlanDocumentImporter.h>

#include <Analyzer/IdentifierNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/QueryTreePassManager.h>
#include <Analyzer/TableNode.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/PlanDocument.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/ParserSelectWithUnionQuery.h>
#include <Parsers/parseQuery.h>
#include <Planner/Planner.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Storages/StorageDummy.h>

#include <Poco/String.h>
#include <fmt/ranges.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace Setting
{
    extern const SettingsUInt64 max_query_size;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_parser_backtracks;
}

namespace
{

/// The analyzer needs a database name for every table. No database with this name exists.
constexpr auto INPUT_TABLES_DATABASE = "__plan_document";

/// The name that the `SELECT` of a node gives to its input at this position.
String inputTableName(size_t position)
{
    return "__plan_input_" + std::to_string(position);
}

PlanShape::ReadMode toShapeReadMode(PlanDocument::ReadMode mode)
{
    switch (mode)
    {
        case PlanDocument::ReadMode::Single: return PlanShape::ReadMode::Single;
        case PlanDocument::ReadMode::Parallel: return PlanShape::ReadMode::Parallel;
        case PlanDocument::ReadMode::Replicated: return PlanShape::ReadMode::Replicated;
    }
    UNREACHABLE();
}

PlanShape::ExchangeKind toShapeExchangeKind(PlanDocument::ExchangeKind kind)
{
    switch (kind)
    {
        case PlanDocument::ExchangeKind::Gather: return PlanShape::ExchangeKind::Gather;
        case PlanDocument::ExchangeKind::Shuffle: return PlanShape::ExchangeKind::Shuffle;
        case PlanDocument::ExchangeKind::Broadcast: return PlanShape::ExchangeKind::Broadcast;
        case PlanDocument::ExchangeKind::Scatter: return PlanShape::ExchangeKind::Scatter;
    }
    UNREACHABLE();
}

bool hasSubquery(const ASTPtr & ast)
{
    if (ast->as<ASTSubquery>() || ast->as<ASTSelectQuery>() || ast->as<ASTSelectWithUnionQuery>())
        return true;
    for (const auto & child : ast->children)
        if (hasSubquery(child))
            return true;
    return false;
}

String commaSeparated(const Names & texts)
{
    String result;
    for (const auto & text : texts)
        result += (result.empty() ? "" : ", ") + text;
    return result;
}

String backQuotedColumns(const Names & names)
{
    Names quoted;
    for (const auto & name : names)
        quoted.push_back(backQuote(name));
    return commaSeparated(quoted);
}

void replaceInputTables(
    QueryTreeNodePtr & node, const VectorWithMemoryTracking<StoragePtr> & input_storages, const ContextPtr & context, size_t & replaced)
{
    if (const auto * identifier = node->as<IdentifierNode>())
    {
        for (size_t position = 0; position < input_storages.size(); ++position)
        {
            if (identifier->getIdentifier().getFullName() == inputTableName(position))
            {
                node = std::make_shared<TableNode>(input_storages[position], context);
                ++replaced;
                return;
            }
        }
        return;
    }

    for (auto & child : node->getChildren())
        if (child)
            replaceInputTables(child, input_storages, context, replaced);
}

class PlanDocumentImporter
{
public:
    PlanDocumentImporter(const PlanDocument & document_, const ContextPtr & context_)
        : document(document_)
        , context(context_)
        , is_distributed(document_.hasExchange())
        , shape(std::make_shared<PlanShape>())
    {
    }

    ImportedPlanDocument import()
    {
        fillShapeNodes();

        ImportedPlanDocument result;
        result.plan = importNode(document.result);
        if (is_distributed)
            result.shape = shape;
        return result;
    }

private:
    using Node = PlanDocument::Node;
    using NodeKind = PlanDocument::NodeKind;

    void fillShapeNodes()
    {
        shape->root = document.result;
        for (const auto & node : document.nodes)
        {
            auto & shape_node = shape->nodes.emplace_back();
            shape_node.id = node.id;
            shape_node.inputs = node.inputs;

            switch (node.kind)
            {
                case NodeKind::Read:
                    shape_node.kind = PlanShape::NodeKind::Read;
                    shape_node.read_mode = toShapeReadMode(node.read_mode);
                    break;
                case NodeKind::Project:
                    shape_node.kind = PlanShape::NodeKind::Project;
                    break;
                case NodeKind::Aggregate:
                    if (node.phase == PlanDocument::Phase::Partial)
                        shape_node.kind = PlanShape::NodeKind::PartialAggregate;
                    else if (node.phase == PlanDocument::Phase::Final)
                        shape_node.kind = PlanShape::NodeKind::FinalAggregate;
                    break;
                case NodeKind::Sort:
                    if (node.phase == PlanDocument::Phase::Partial)
                        shape_node.kind = PlanShape::NodeKind::PartialSort;
                    else if (node.phase == PlanDocument::Phase::Final)
                        shape_node.kind = PlanShape::NodeKind::FinalSort;
                    break;
                case NodeKind::Exchange:
                    shape_node.kind = PlanShape::NodeKind::Exchange;
                    shape_node.exchange_kind = toShapeExchangeKind(node.exchange_kind);
                    shape_node.exchange_keys = node.keys;
                    break;
                default:
                    break;
            }
        }
    }

    /// Parses a text of the document with `parser`, which must take the whole text, and returns it formatted
    /// again. The `SELECT` of a node is made of such texts, so a text cannot continue into the rest of the `SELECT`.
    String checkedText(IParser & parser, const String & text, const Node & node, const char * what) const
    {
        const auto & settings = context->getSettingsRef();
        const ASTPtr ast = parseQuery(
            parser, text, fmt::format("{} of the plan node '{}'", what, node.id),
            settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);

        if (hasSubquery(ast))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: {} of the node '{}' has a subquery. A plan document reads tables only in `read` nodes", what, node.id);

        return ast->formatWithSecretsOneLine();
    }

    String checkedExpression(const String & text, const Node & node, const char * what) const
    {
        ParserExpression parser;
        return checkedText(parser, text, node, what);
    }

    Names checkedExpressionsWithAliases(const Names & texts, const Node & node, const char * what) const
    {
        Names result;
        for (const auto & text : texts)
        {
            ParserExpressionWithOptionalAlias parser(/*allow_alias_without_as_keyword=*/ false);
            result.push_back(checkedText(parser, text, node, what));
        }
        return result;
    }

    Names checkedExpressions(const Names & texts, const Node & node, const char * what) const
    {
        Names result;
        for (const auto & text : texts)
            result.push_back(checkedExpression(text, node, what));
        return result;
    }

    QueryPlan importNode(size_t index)
    {
        const auto & node = document.nodes[index];
        switch (node.kind)
        {
            case NodeKind::Exchange:
            {
                /// The plan has no step for an exchange: `shape` keeps its place.
                auto input = importNode(node.inputs.front());
                for (const auto & key : node.keys)
                    if (!input.getCurrentHeader()->has(key))
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Plan document: the key '{}' of the exchange node '{}' is not a column of its input. The input has: {}",
                            key, node.id, fmt::join(input.getCurrentHeader()->getNames(), ", "));
                return input;
            }
            case NodeKind::Read:
                return importRead(index);
            case NodeKind::Filter:
                return importFilter(index);
            case NodeKind::Project:
                return importProject(index);
            case NodeKind::Join:
                return importJoin(index);
            case NodeKind::Aggregate:
                return importAggregate(index);
            case NodeKind::Sort:
                return importSort(index);
            case NodeKind::Limit:
                return importLimit(index);
        }
        UNREACHABLE();
    }

    QueryPlan importRead(size_t index)
    {
        const auto & node = document.nodes[index];
        if (!is_distributed && node.read_mode != PlanDocument::ReadMode::Single)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the read node '{}' has a mode for a cluster, but the document has no exchange nodes, "
                "so it is a plan for one node", node.id);

        ParserCompoundIdentifier table_parser;
        const auto table = checkedText(table_parser, node.table, node, "the table name");

        String select = fmt::format("SELECT {} FROM {}", backQuotedColumns(node.columns), table);
        if (!node.condition.empty())
            select += fmt::format(" WHERE {}", checkedExpression(node.condition, node, "the filter"));

        return planSelect(index, select, {}, Context::createCopy(context));
    }

    QueryPlan importFilter(size_t index)
    {
        const auto & node = document.nodes[index];
        auto input = importNode(node.inputs.front());
        const auto select = fmt::format("SELECT {} FROM {} WHERE {}",
            backQuotedColumns(input.getCurrentHeader()->getNames()), inputTableName(0),
            checkedExpression(node.condition, node, "the condition"));
        return planSelect(index, select, makeInputs(std::move(input)), Context::createCopy(context));
    }

    QueryPlan importProject(size_t index)
    {
        const auto & node = document.nodes[index];
        auto input = importNode(node.inputs.front());
        const auto select = fmt::format("SELECT {} FROM {}",
            commaSeparated(checkedExpressionsWithAliases(node.columns, node, "a column")), inputTableName(0));
        return planSelect(index, select, makeInputs(std::move(input)), Context::createCopy(context));
    }

    QueryPlan importJoin(size_t index)
    {
        const auto & node = document.nodes[index];

        static const NameSet kinds{"inner", "left", "right", "full"};
        static const NameSet strictnesses{"all", "any", "semi", "anti"};
        if (!kinds.contains(node.join_kind))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: unknown kind '{}' of the join node '{}', expected one of: inner, left, right, full",
                node.join_kind, node.id);
        if (!strictnesses.contains(node.join_strictness))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: unknown strictness '{}' of the join node '{}', expected one of: all, any, semi, anti",
                node.join_strictness, node.id);

        auto left = importNode(node.inputs[0]);
        auto right = importNode(node.inputs[1]);
        const auto left_names = left.getCurrentHeader()->getNames();
        const auto right_names = right.getCurrentHeader()->getNames();

        const NameSet left_name_set(left_names.begin(), left_names.end());
        for (const auto & name : right_names)
            if (left_name_set.contains(name))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: both inputs of the join node '{}' have a column '{}'. "
                    "Give one of them another name in a `project` node",
                    node.id, name);

        /// A semi or anti join returns the rows of one side only.
        const bool only_one_side = node.join_strictness == "semi" || node.join_strictness == "anti";
        if (only_one_side && node.join_kind != "left" && node.join_kind != "right")
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the join node '{}' with the strictness '{}' must have the kind left or right",
                node.id, node.join_strictness);

        Names result_names;
        if (!only_one_side || node.join_kind == "left")
            result_names.insert(result_names.end(), left_names.begin(), left_names.end());
        if (!only_one_side || node.join_kind == "right")
            result_names.insert(result_names.end(), right_names.begin(), right_names.end());

        String join_keywords = Poco::toUpper(node.join_kind);
        if (node.join_strictness != "all")
            join_keywords += " " + Poco::toUpper(node.join_strictness);

        const auto select = fmt::format("SELECT {} FROM {} {} JOIN {} ON {}",
            backQuotedColumns(result_names), inputTableName(0), join_keywords, inputTableName(1),
            checkedExpression(node.condition, node, "the `on` expression"));

        auto node_context = Context::createCopy(context);
        if (!node.join_algorithm.empty())
            node_context->setSetting("join_algorithm", node.join_algorithm);

        return planSelect(index, select, makeInputs(std::move(left), std::move(right)), node_context);
    }

    /// The `partial` node below a `final` node of the same operator, with only exchanges between them.
    size_t findPartialNode(size_t final_index, const char * operator_name) const
    {
        const auto & final_node = document.nodes[final_index];
        size_t index = final_node.inputs.front();
        while (document.nodes[index].kind == NodeKind::Exchange)
            index = document.nodes[index].inputs.front();

        const auto & partial_node = document.nodes[index];
        if (partial_node.kind != final_node.kind || partial_node.phase != PlanDocument::Phase::Partial)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the final {0} node '{1}' must have a partial {0} node below it, with only exchange "
                "nodes between them, but the node '{2}' is there", operator_name, final_node.id, partial_node.id);
        return index;
    }

    QueryPlan importAggregate(size_t index)
    {
        const auto & node = document.nodes[index];
        if (node.phase == PlanDocument::Phase::Partial)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the partial aggregate node '{}' must be below a final aggregate node, with only exchange "
                "nodes between them", node.id);

        const auto keys = checkedExpressions(node.keys, node, "a key");
        const auto aggregates = checkedExpressionsWithAliases(node.aggregates, node, "an aggregate");

        size_t input_owner_index = index;
        if (node.phase == PlanDocument::Phase::Final)
        {
            if (!is_distributed)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the aggregate node '{}' has a phase, but the document has no exchange nodes, so it is a plan "
                    "for one node, where an aggregation has one phase", node.id);

            /// Both nodes describe one aggregation, so they must name the same keys and aggregates.
            input_owner_index = findPartialNode(index, "aggregate");
            const auto & partial_node = document.nodes[input_owner_index];
            if (checkedExpressions(partial_node.keys, partial_node, "a key") != keys
                || checkedExpressionsWithAliases(partial_node.aggregates, partial_node, "an aggregate") != aggregates)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the final aggregate node '{}' and its partial aggregate node '{}' must have the same keys "
                    "and the same aggregates", node.id, partial_node.id);
        }

        auto input = importNode(document.nodes[input_owner_index].inputs.front());

        Names select_list = keys;
        select_list.insert(select_list.end(), aggregates.begin(), aggregates.end());
        String select = fmt::format("SELECT {} FROM {}", commaSeparated(select_list), inputTableName(0));
        if (!keys.empty())
            select += fmt::format(" GROUP BY {}", commaSeparated(keys));

        auto plan = planSelect(index, select, makeInputs(std::move(input)), Context::createCopy(context), input_owner_index);
        if (node.phase == PlanDocument::Phase::Final)
            nameKeysOfExchangesAbovePartial(index, keys, plan);
        return plan;
    }

    /// An exchange between a `final` node and its `partial` node moves aggregation states, and its keys in the document
    /// are keys of the aggregation. The plan has no step with these names: the aggregation step has its own names for the
    /// key columns, so the keys of such an exchange get those names.
    void nameKeysOfExchangesAbovePartial(size_t final_index, const Names & checked_keys, QueryPlan & plan)
    {
        const auto & final_node = document.nodes[final_index];

        const AggregatingStep * aggregating_step = nullptr;
        for (const auto * plan_node = plan.getRootNode(); plan_node && !aggregating_step;
             plan_node = plan_node->children.empty() ? nullptr : plan_node->children.front())
            aggregating_step = typeid_cast<const AggregatingStep *>(plan_node->step.get());
        if (!aggregating_step)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The plan of the aggregate node '{}' has no aggregation step", final_node.id);

        const auto & step_keys = aggregating_step->getParams().keys;
        if (step_keys.size() != checked_keys.size())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the planner made an aggregation with {} keys for the node '{}', which has {} keys",
                step_keys.size(), final_node.id, checked_keys.size());

        for (size_t exchange_index = final_node.inputs.front(); document.nodes[exchange_index].kind == NodeKind::Exchange;
             exchange_index = document.nodes[exchange_index].inputs.front())
        {
            const auto & exchange = document.nodes[exchange_index];
            Names exchange_keys;
            for (const auto & key : exchange.keys)
            {
                size_t position = 0;
                while (position < checked_keys.size() && final_node.keys[position] != key && checked_keys[position] != key)
                    ++position;
                if (position == checked_keys.size())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Plan document: the key '{}' of the exchange node '{}' is not a key of the aggregate node '{}'. "
                        "An exchange between the two phases of an aggregation can have only keys of the aggregation",
                        key, exchange.id, final_node.id);
                exchange_keys.push_back(step_keys[position]);
            }
            shape->nodes[exchange_index].exchange_keys = std::move(exchange_keys);
        }
    }

    Names checkedSortElements(const Node & node) const
    {
        Names sort_elements;
        for (const auto & text : node.sort_by)
        {
            ParserOrderByElement parser;
            sort_elements.push_back(checkedText(parser, text, node, "a sort element"));
        }
        return sort_elements;
    }

    /// The partial node of the final sort node at `index`. Checks that the two nodes describe one sort and that the
    /// exchanges between them keep the order of the rows.
    size_t findPartialSort(size_t index) const
    {
        const auto & node = document.nodes[index];
        if (!is_distributed)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the sort node '{}' has a phase, but the document has no exchange nodes, so it is a plan "
                "for one node, where a sort has one phase", node.id);

        const size_t partial_index = findPartialNode(index, "sort");
        const auto & partial_node = document.nodes[partial_index];
        if (checkedSortElements(partial_node) != checkedSortElements(node) || partial_node.limit != node.limit)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the final sort node '{}' and its partial sort node '{}' must have the same sort elements "
                "and the same limit", node.id, partial_node.id);

        for (size_t exchange_index = node.inputs.front(); document.nodes[exchange_index].kind == NodeKind::Exchange;
             exchange_index = document.nodes[exchange_index].inputs.front())
        {
            const auto & exchange = document.nodes[exchange_index];
            if (exchange.exchange_kind != PlanDocument::ExchangeKind::Gather)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Plan document: the exchange node '{}' between the final sort node '{}' and its partial sort node must be "
                    "a gather: only a gather keeps the sort order of the rows", exchange.id, node.id);
        }
        return partial_index;
    }

    QueryPlan importSort(size_t index)
    {
        const auto & node = document.nodes[index];
        if (node.phase == PlanDocument::Phase::Partial)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Plan document: the partial sort node '{}' must be below a final sort node, with only exchange "
                "nodes between them", node.id);

        /// A sort in two phases is one sort over the input of its partial node. The optimizer has the two phases of it.
        const size_t input_owner_index = node.phase == PlanDocument::Phase::Final ? findPartialSort(index) : index;
        auto input = importNode(document.nodes[input_owner_index].inputs.front());

        String select = fmt::format("SELECT {} FROM {} ORDER BY {}",
            backQuotedColumns(input.getCurrentHeader()->getNames()), inputTableName(0), commaSeparated(checkedSortElements(node)));
        if (node.limit)
            select += fmt::format(" LIMIT {}", *node.limit);

        return planSelect(index, select, makeInputs(std::move(input)), Context::createCopy(context), input_owner_index);
    }

    QueryPlan importLimit(size_t index)
    {
        const auto & node = document.nodes[index];
        auto input = importNode(node.inputs.front());
        const auto select = fmt::format("SELECT {} FROM {} LIMIT {} OFFSET {}",
            backQuotedColumns(input.getCurrentHeader()->getNames()), inputTableName(0), *node.limit, node.offset);
        return planSelect(index, select, makeInputs(std::move(input)), Context::createCopy(context));
    }

    template <typename... Plans>
    static VectorWithMemoryTracking<QueryPlan> makeInputs(Plans &&... plans)
    {
        VectorWithMemoryTracking<QueryPlan> inputs;
        (inputs.push_back(std::move(plans)), ...);
        return inputs;
    }

    /// Plans the `SELECT` of the node at `index`, puts the plans of the inputs in the places of the reads from the
    /// input tables, and records which node each new step belongs to. The steps below the aggregation or the sort of
    /// the node belong to the node `owner_of_partial_steps`: for an operator in two phases this is the partial node.
    QueryPlan planSelect(
        size_t index,
        const String & select,
        VectorWithMemoryTracking<QueryPlan> inputs,
        const ContextMutablePtr & node_context,
        std::optional<size_t> owner_of_partial_steps = {})
    {
        const auto & node = document.nodes[index];
        const auto & settings = context->getSettingsRef();

        /// An input gives whole columns. With this setting the analyzer would read a part of a column, such as an
        /// element of a tuple, from the input table as its own column, which the plan of the input does not have.
        if (!inputs.empty())
            node_context->setSetting("optimize_functions_to_subcolumns", false);

        ParserSelectWithUnionQuery parser;
        const ASTPtr ast = parseQuery(
            parser, select, fmt::format("the plan node '{}'", node.id),
            settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);

        auto query_tree = buildQueryTree(ast, node_context);
        auto * query_node = query_tree->as<QueryNode>();
        if (!query_node)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The plan node '{}' is not planned as one query", node.id);

        /// Each input is a table with the columns of the input's plan. It only stands for the input while the
        /// node is planned, so it has no data.
        VectorWithMemoryTracking<StoragePtr> input_storages;
        for (size_t position = 0; position < inputs.size(); ++position)
            input_storages.push_back(std::make_shared<StorageDummy>(
                StorageID{INPUT_TABLES_DATABASE, inputTableName(position)},
                ColumnsDescription(inputs[position].getCurrentHeader()->getNamesAndTypesList())));

        size_t replaced = 0;
        replaceInputTables(query_node->getJoinTreeNode(), input_storages, node_context, replaced);
        if (replaced != inputs.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The plan node '{}' has {} inputs, but its query reads {} of them",
                node.id, inputs.size(), replaced);

        QueryPlan plan;
        try
        {
            QueryTreePassManager pass_manager(node_context);
            addQueryTreePasses(pass_manager);
            pass_manager.run(query_tree);

            SelectQueryOptions select_query_options;
            Planner planner(query_tree, select_query_options);
            planner.buildQueryPlanIfNeeded();
            plan = std::move(planner).extractQueryPlan();
        }
        catch (Exception & exception)
        {
            /// The message has the `SELECT` of the node, which the client did not write.
            exception.addMessage("While planning the node '{}' of the plan document", node.id);
            throw;
        }

        putInputPlans(plan, node, input_storages, std::move(inputs));
        setStepOwners(plan.getRootNode(), node.kind, index, owner_of_partial_steps.value_or(index));
        return plan;
    }

    static void collectPlanNodes(QueryPlan::Node * plan_node, VectorWithMemoryTracking<QueryPlan::Node *> & plan_nodes)
    {
        plan_nodes.push_back(plan_node);
        for (auto * child : plan_node->children)
            collectPlanNodes(child, plan_nodes);
    }

    static void putInputPlans(
        QueryPlan & plan,
        const Node & node,
        const VectorWithMemoryTracking<StoragePtr> & input_storages,
        VectorWithMemoryTracking<QueryPlan> inputs)
    {
        VectorWithMemoryTracking<QueryPlan::Node *> plan_nodes;
        collectPlanNodes(plan.getRootNode(), plan_nodes);

        for (size_t position = 0; position < inputs.size(); ++position)
        {
            QueryPlan::Node * input_read = nullptr;
            for (auto * plan_node : plan_nodes)
            {
                const auto * read_step = typeid_cast<const ReadFromDummy *>(plan_node->step.get());
                if (!read_step || &read_step->getStorage() != input_storages[position].get())
                    continue;
                if (input_read)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "The plan of the node '{}' reads the input {} twice", node.id, position);
                input_read = plan_node;
            }

            /// The planner can leave a read out, for example when it sees that no row passes a constant condition.
            /// Then the plan does not have the input that the document has, so it is not the plan of the document.
            if (!input_read)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: the planner made a plan for the node '{}' that does not read its input {}", node.id, position);

            plan.replaceNodeWithPlan(input_read, std::move(inputs[position]));
        }
    }

    /// The steps of the inputs have their owners already, so the walk stops at them. The steps below the aggregation
    /// of an `aggregate` node, or below the sort of a `sort` node, belong to `owner_of_partial_steps`.
    void setStepOwners(QueryPlan::Node * plan_node, NodeKind kind, size_t owner, size_t owner_of_partial_steps)
    {
        if (!shape->owner_of_step.emplace(plan_node->step.get(), owner).second)
            return;

        const auto * step = plan_node->step.get();
        const bool is_operator_of_node = (kind == NodeKind::Aggregate && typeid_cast<const AggregatingStep *>(step))
            || (kind == NodeKind::Sort && typeid_cast<const SortingStep *>(step));
        if (is_operator_of_node)
            owner = owner_of_partial_steps;

        for (auto * child : plan_node->children)
            setStepOwners(child, kind, owner, owner_of_partial_steps);
    }

    const PlanDocument & document;
    ContextPtr context;
    const bool is_distributed;
    std::shared_ptr<PlanShape> shape;
};

}

ImportedPlanDocument importPlanDocument(const PlanDocument & document, const ContextPtr & context)
{
    return PlanDocumentImporter(document, context).import();
}

}
