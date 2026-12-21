#include <Interpreters/PlanDocumentExporter.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/Utils.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/StringUtils.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Core/Block.h>
#include <DataTypes/IDataType.h>
#include <Functions/IFunction.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/PreparedSets.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/BroadcastExchangeStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/GatherExchangeStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromCommonBufferStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SaveSubqueryResultToBufferStep.h>
#include <Processors/QueryPlan/ScatterExchangeStep.h>
#include <Processors/QueryPlan/ShuffleExchangeStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Storages/SelectQueryInfo.h>

#include <fmt/ranges.h>

#include <functional>
#include <ranges>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

using Node = PlanDocument::Node;
using NodeKind = PlanDocument::NodeKind;

/// The rows that a node of the document returns: the position of the node and the names of its columns.
struct Relation
{
    size_t node = 0;
    Names columns;
};

/// Gives each column of the plan a name for the document. A column that the planner names `__table3.l_orderkey`
/// gets the name `l_orderkey`, so the steps of the plan that only change `l_orderkey` to `__table3.l_orderkey`
/// change nothing in the document. The same column of a second use of the table gets `l_orderkey_2`. A column that
/// is an expression, such as `sum(__table3.l_quantity)`, gets the name of its function and a number: `sum_1`.
class DocumentNames
{
public:
    const String & get(const String & plan_name)
    {
        auto it = name_of_plan_column.find(plan_name);
        if (it == name_of_plan_column.end())
            it = name_of_plan_column.emplace(plan_name, make(plan_name)).first;
        return it->second;
    }

private:
    String make(const String & plan_name)
    {
        static constexpr std::string_view table_prefix = "__table";

        String base = plan_name;
        const auto dot = plan_name.find('.');
        const bool has_table_prefix = plan_name.starts_with(table_prefix) && dot != String::npos;
        if (has_table_prefix)
            base = plan_name.substr(dot + 1);

        if (isValidIdentifier(base))
        {
            /// A column as its table names it, or a name from the query: the name stays.
            if (!has_table_prefix)
                return base;
            return makeUnique(base, /*always_numbered=*/ false);
        }

        size_t word_length = 0;
        while (word_length < base.size() && isWordCharASCII(base[word_length]))
            ++word_length;
        String word = base.substr(0, word_length);
        if (!isValidIdentifier(word))
            word = "expr";
        return makeUnique(word, /*always_numbered=*/ true);
    }

    String makeUnique(const String & word, bool always_numbered)
    {
        if (!always_numbered && given_names.insert(word).second)
            return word;

        for (size_t number = always_numbered ? 1 : 2;; ++number)
        {
            String name = fmt::format("{}_{}", word, number);
            if (given_names.insert(name).second)
                return name;
        }
    }

    MapWithMemoryTracking<String, String> name_of_plan_column;
    /// The names given to the columns that are not table columns as the table names them.
    NameSet given_names;
};

String formatExpression(const ASTPtr & ast)
{
    return ast->formatWithSecretsOneLine();
}

String identifierText(const String & name)
{
    return backQuoteIfNeed(name);
}

const ColumnSet * tryGetSet(const ActionsDAG::Node & node)
{
    if (!node.column)
        return nullptr;

    const IColumn * column = node.column.get();
    if (const auto * constant = typeid_cast<const ColumnConst *>(column))
        column = &constant->getDataColumn();
    return typeid_cast<const ColumnSet *>(column);
}

/// True for a function that the formatter can write as an operator with this number of arguments. Other functions
/// are written as calls.
bool isOperator(std::string_view function, size_t arguments)
{
    static constexpr std::string_view binary[]{
        "plus", "minus", "multiply", "divide", "modulo", "equals", "notEquals", "less", "greater", "lessOrEquals",
        "greaterOrEquals", "like", "notLike", "in", "notIn"};

    if (function == "and" || function == "or")
        return arguments >= 2;
    if (function == "not")
        return arguments == 1;
    return arguments == 2 && std::ranges::find(binary, function) != std::end(binary);
}

ASTPtr makeConjunction(ASTs conditions)
{
    if (conditions.size() == 1)
        return conditions.front();

    auto conjunction = makeASTOperator("and");
    conjunction->arguments->children = std::move(conditions);
    return conjunction;
}

/// Adds the plan of a set to the document and returns the id of the root node of that plan.
/// The function that applies a runtime filter: its first argument is the key of the filter, the second is the column.
bool isApplyRuntimeFilter(const ActionsDAG::Node & node)
{
    return node.type == ActionsDAG::ActionType::FUNCTION && node.function_base && node.function_base->getName() == "__applyFilter";
}

/// The conditions that `AND` joins in `condition`.
void collectConjuncts(const ActionsDAG::Node & condition, VectorWithMemoryTracking<const ActionsDAG::Node *> & conjuncts)
{
    const auto * node = &condition;
    while (node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.at(0);

    const bool is_and = node->type == ActionsDAG::ActionType::FUNCTION && node->function_base
        && node->function_base->getName() == "and" && !(node->column && isColumnConst(*node->column));
    if (!is_and)
    {
        conjuncts.push_back(node);
        return;
    }
    for (const auto * child : node->children)
        collectConjuncts(*child, conjuncts);
}

using SetExporter = std::function<String(const FutureSetFromSubquery &)>;

/// Writes the expressions of an `ActionsDAG` as SQL expressions over the columns of the inputs.
class ExpressionWriter
{
public:
    /// `columns_` are the columns of the node below, which the expressions can use.
    ExpressionWriter(DocumentNames & names_, const Names & columns_, SetExporter export_set_)
        : names(names_)
        , columns(columns_.begin(), columns_.end())
        , export_set(std::move(export_set_))
    {
    }

    /// The ids of the root nodes of the plans of the sets that the written expressions use.
    [[nodiscard]] const Names & getSets() const { return sets; }

    ASTPtr write(const ActionsDAG::Node & node)
    {
        checkStackSize();

        switch (node.type)
        {
            case ActionsDAG::ActionType::INPUT:
                return writeInput(node);
            case ActionsDAG::ActionType::ALIAS:
                return write(*node.children.at(0));
            case ActionsDAG::ActionType::COLUMN:
                return writeConstant(node);
            case ActionsDAG::ActionType::FUNCTION:
                /// The planner has the value of a function of constants already.
                if (node.column && isColumnConst(*node.column) && !tryGetSet(node))
                    return writeConstant(node);
                return writeFunction(node);
            case ActionsDAG::ActionType::ARRAY_JOIN:
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: `ARRAY JOIN` has no form in a plan document");
            case ActionsDAG::ActionType::PLACEHOLDER:
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: a column of an outer query ({}) has no form in a plan document", node.result_name);
        }
        UNREACHABLE();
    }

    /// The input of `node`, when `node` only gives the column of that input, maybe with another name.
    static const ActionsDAG::Node * tryGetInput(const ActionsDAG::Node & node)
    {
        const auto * current = &node;
        while (current->type == ActionsDAG::ActionType::ALIAS)
            current = current->children.at(0);
        return current->type == ActionsDAG::ActionType::INPUT ? current : nullptr;
    }

private:
    ASTPtr writeInput(const ActionsDAG::Node & node)
    {
        const auto & name = names.get(node.result_name);
        if (!columns.contains(name))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: an expression uses the column '{}' ({} in the plan), which the node below it in the document "
                "does not return", name, node.result_name);
        return make_intrusive<ASTIdentifier>(name);
    }

    static ASTPtr writeConstant(const ActionsDAG::Node & node)
    {
        if (!node.column || !isColumnConst(*node.column))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the column '{}' of the plan is not a constant and not a result of an expression", node.result_name);
        if (tryGetSet(node))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the set '{}' is not the right argument of an `IN`", node.result_name);

        /// The text of the constant has a cast when a literal alone would get another type.
        return std::make_shared<ConstantNode>((*node.column)[0], node.result_type)->toAST();
    }

    /// The right side of an `IN`: the constants, or the id of the root node of the plan that makes the rows.
    ASTPtr writeSet(const ColumnSet & set, const String & function)
    {
        const auto future_set = set.getData();
        if (const auto * set_of_constants = typeid_cast<const FutureSetFromTuple *>(future_set.get()))
        {
            const auto source = set_of_constants->getSourceAST();
            if (!source)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: the constants of the set of an `IN` are not known");
            return source->clone();
        }

        const auto * set_of_plan = typeid_cast<const FutureSetFromSubquery *>(future_set.get());
        if (!set_of_plan)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: an `IN` with the rows of a table of the `Set` engine has no form in a plan document");
        if (isNameOfGlobalInFunction(function))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: a `GLOBAL IN` has no form in a plan document");

        auto id = id_of_set.find(set_of_plan);
        if (id == id_of_set.end())
        {
            id = id_of_set.emplace(set_of_plan, export_set(*set_of_plan)).first;
            sets.push_back(id->second);
        }
        return make_intrusive<ASTIdentifier>(id->second);
    }

    ASTPtr writeFunction(const ActionsDAG::Node & node)
    {
        /// A filter names such a call in its field `apply_runtime_filters`, see `exportFilter`. No text has it.
        if (isApplyRuntimeFilter(node))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a runtime filter has a form in a plan document only as a condition of a filter that `AND` "
                "joins to the other conditions");

        ASTs arguments;
        for (const auto * child : node.children)
        {
            if (WhichDataType(child->result_type).isFunction())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: the lambda argument of the function `{}` has no form in a plan document",
                    node.function_base->getName());

            const auto * set = tryGetSet(*child);
            arguments.push_back(set ? writeSet(*set, node.function_base->getName()) : write(*child));
        }

        const auto name = node.function_base->getName();
        auto function = makeASTFunction(name);
        function->setIsOperator(isOperator(name, arguments.size()));
        function->arguments->children = std::move(arguments);
        return function;
    }

    DocumentNames & names;
    NameSet columns;
    SetExporter export_set;
    MapWithMemoryTracking<const FutureSetFromSubquery *, String> id_of_set;
    Names sets;
};

class PlanDocumentExporter
{
public:
    explicit PlanDocumentExporter(const PlansOfSets & plans_of_sets_)
        : plans_of_sets(plans_of_sets_)
    {
    }

    PlanDocument run(const QueryPlan & plan)
    {
        checkAllStepsHaveForm(*plan.getRootNode());
        collectStepsThatSaveRows(*plan.getRootNode());

        auto result = exportStep(*plan.getRootNode());
        if (partial_nodes_without_final != 0)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the plan has the first phase of a sort with a limit or of a `DISTINCT` without the final phase "
                "above it, with only exchanges between them; such a plan has no form in a plan document");

        result = withNamesOfResult(std::move(result), *plan.getRootNode()->step->getOutputHeader());
        document.result = result.node;
        checkRuntimeFiltersHaveBothEnds();
        return std::move(document);
    }

private:
    static bool hasForm(const IQueryPlanStep & step)
    {
        return typeid_cast<const ReadFromMergeTree *>(&step) || typeid_cast<const ExpressionStep *>(&step)
            || typeid_cast<const FilterStep *>(&step) || typeid_cast<const JoinStepLogical *>(&step)
            || typeid_cast<const AggregatingStep *>(&step) || typeid_cast<const MergingAggregatedStep *>(&step)
            || typeid_cast<const SortingStep *>(&step) || typeid_cast<const LimitStep *>(&step)
            || typeid_cast<const DistinctStep *>(&step) || dynamic_cast<const LogicalExchangeStep *>(&step)
            || typeid_cast<const DelayedCreatingSetsStep *>(&step) || typeid_cast<const SaveSubqueryResultToBufferStep *>(&step)
            || typeid_cast<const ReadFromCommonBufferStep *>(&step) || typeid_cast<const BuildRuntimeFilterStep *>(&step);
    }

    static void collectStepsWithoutForm(const QueryPlan::Node & plan_node, MapWithMemoryTracking<String, size_t> & steps)
    {
        checkStackSize();
        if (!hasForm(*plan_node.step))
            ++steps[plan_node.step->getName()];
        for (const auto * child : plan_node.children)
            collectStepsWithoutForm(*child, steps);
    }

    /// Names all kinds of such steps at once: a reader then sees everything that the plan needs.
    static void checkAllStepsHaveForm(const QueryPlan::Node & root)
    {
        MapWithMemoryTracking<String, size_t> steps;
        collectStepsWithoutForm(root, steps);
        if (steps.empty())
            return;

        Names descriptions;
        for (const auto & [name, count] : steps)
            descriptions.push_back(fmt::format("{} ({})", name, count));

        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Plan document: the plan has steps that have no form in a plan document: {}", fmt::join(descriptions, ", "));
    }

    /// The steps that save their rows for a step that reads them in another place of the plan.
    void collectStepsThatSaveRows(const QueryPlan::Node & plan_node)
    {
        checkStackSize();
        if (const auto * save = typeid_cast<const SaveSubqueryResultToBufferStep *>(plan_node.step.get()))
            node_that_saves_rows.emplace(save->getBufferId(), &plan_node);
        for (const auto * child : plan_node.children)
            collectStepsThatSaveRows(*child);
    }

    /// A step that saves its rows returns the rows of its input, and the step that reads the saved rows returns
    /// columns of them. In the document the two steps are two uses of one node: the input of the step that saves.
    /// That input goes to the document at the first of the uses.
    Relation exportSavedInput(const QueryPlan::Node & node_of_save_step)
    {
        auto relation = relation_of_saved_input.find(&node_of_save_step);
        if (relation == relation_of_saved_input.end())
            relation = relation_of_saved_input.emplace(&node_of_save_step, exportStep(*node_of_save_step.children.front())).first;
        return relation->second;
    }

    Relation exportStep(const QueryPlan::Node & plan_node)
    {
        checkStackSize();

        const auto & step = *plan_node.step;
        if (typeid_cast<const SaveSubqueryResultToBufferStep *>(&step))
            return exportSavedInput(plan_node);
        if (const auto * read = typeid_cast<const ReadFromCommonBufferStep *>(&step))
        {
            const auto node_of_save_step = node_that_saves_rows.find(read->getBufferId());
            if (node_of_save_step == node_that_saves_rows.end())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: a step of the plan reads rows that a step of another plan saves, which has no form "
                    "in a plan document");
            return withColumnsOf(exportSavedInput(*node_of_save_step->second), *step.getOutputHeader());
        }

        if (typeid_cast<const JoinStepLogical *>(&step))
            collectStepsThatMakeRuntimeFilters(plan_node);

        VectorWithMemoryTracking<Relation> inputs;
        for (const auto * child : plan_node.children)
            inputs.push_back(exportStep(*child));

        auto relation = exportStepOverInputs(step, std::move(inputs));
        return withColumnsOf(std::move(relation), *step.getOutputHeader());
    }

    Relation exportStepOverInputs(const IQueryPlanStep & step, VectorWithMemoryTracking<Relation> inputs)
    {
        if (const auto * read = typeid_cast<const ReadFromMergeTree *>(&step))
            return exportRead(*read);
        if (const auto * expression = typeid_cast<const ExpressionStep *>(&step))
            return exportColumns(expression->getExpression(), *step.getOutputHeader(), std::move(inputs.at(0)));
        if (const auto * filter = typeid_cast<const FilterStep *>(&step))
            return exportFilter(filter->getExpression(), filter->getFilterColumnName(), *step.getOutputHeader(), std::move(inputs.at(0)));
        if (const auto * join = typeid_cast<const JoinStepLogical *>(&step))
            return exportJoin(*join, std::move(inputs.at(0)), std::move(inputs.at(1)));
        if (const auto * aggregating = typeid_cast<const AggregatingStep *>(&step))
            return exportAggregating(*aggregating, std::move(inputs.at(0)));
        if (const auto * merging = typeid_cast<const MergingAggregatedStep *>(&step))
            return exportMergingAggregated(*merging, std::move(inputs.at(0)));
        if (const auto * sorting = typeid_cast<const SortingStep *>(&step))
            return exportSorting(*sorting, std::move(inputs.at(0)));
        if (const auto * limit = typeid_cast<const LimitStep *>(&step))
            return exportLimit(*limit, std::move(inputs.at(0)));
        if (const auto * distinct = typeid_cast<const DistinctStep *>(&step))
            return exportDistinct(*distinct, std::move(inputs.at(0)));
        if (const auto * exchange = dynamic_cast<const LogicalExchangeStep *>(&step))
            return exportExchange(*exchange, std::move(inputs.at(0)));
        /// The step only holds the sets. The plan of a set goes to the document when an expression uses the set.
        if (typeid_cast<const DelayedCreatingSetsStep *>(&step))
            return std::move(inputs.at(0));
        /// The step passes its rows on. The join above it names the filter that the step makes, see `exportJoin`.
        if (const auto * build = typeid_cast<const BuildRuntimeFilterStep *>(&step))
        {
            if (!steps_of_joins_that_make_runtime_filters.contains(build))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: a step that makes a runtime filter has a form in a plan document only below an input of "
                    "a join, with only expressions between them");
            return std::move(inputs.at(0));
        }

        throw Exception(ErrorCodes::LOGICAL_ERROR, "The step {} has no form in a plan document", step.getName());
    }

    ExpressionWriter makeWriter(const Names & columns)
    {
        return ExpressionWriter(names, columns, [this](const FutureSetFromSubquery & set) { return exportSet(set); });
    }

    /// Adds the plan of the set to the document. The result of that plan has the columns of the set in their order.
    String exportSet(const FutureSetFromSubquery & set)
    {
        const auto known_plan = plans_of_sets.find(&set);
        const auto * plan = known_plan != plans_of_sets.end() ? &known_plan->second : set.getQueryPlan();
        if (!plan || !plan->getRootNode())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the set of an `IN` does not have its plan any more, so it has no form in a plan document");

        checkAllStepsHaveForm(*plan->getRootNode());
        collectStepsThatSaveRows(*plan->getRootNode());
        const auto relation = withNamesOfResult(exportStep(*plan->getRootNode()), *plan->getCurrentHeader());
        const auto & id = document.nodes[relation.node].id;
        position_of_set.emplace(id, relation.node);
        return id;
    }

    [[nodiscard]] VectorWithMemoryTracking<size_t> positionsOfSets(const ExpressionWriter & writer) const
    {
        VectorWithMemoryTracking<size_t> positions;
        for (const auto & id : writer.getSets())
            positions.push_back(position_of_set.at(id));
        return positions;
    }

    /// Only a `read` node and a `filter` node name sets.
    static void checkHasNoSets(const ExpressionWriter & writer, const char * what)
    {
        if (!writer.getSets().empty())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: an `IN` with the rows of a subquery in {} has no form in a plan document. It has a form in the "
                "condition of a filter", what);
    }

    Node & addNode(NodeKind kind, const char * name, VectorWithMemoryTracking<size_t> inputs)
    {
        auto & node = document.nodes.emplace_back();
        node.kind = kind;
        node.id = fmt::format("{}_{}", name, document.nodes.size());
        node.inputs = std::move(inputs);
        return node;
    }

    /// Two columns of a header can be one column of the document, see `exportColumns`. The result has it one time.
    Names namesOf(const Block & header)
    {
        Names result;
        NameSet seen;
        for (const auto & column : header)
        {
            const auto & name = names.get(column.name);
            if (seen.insert(name).second)
                result.push_back(name);
        }
        return result;
    }

    static void checkNoSameNames(const Names & columns, const char * what)
    {
        NameSet seen;
        for (const auto & column : columns)
            if (!seen.insert(column).second)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: two columns of {} get the same name '{}' in the document", what, column);
    }

    static bool haveSameColumns(const Names & left, const Names & right)
    {
        return left.size() == right.size() && NameSet(left.begin(), left.end()) == NameSet(right.begin(), right.end());
    }

    Relation addProject(const Relation & input, Names expressions, Names result_columns)
    {
        checkNoSameNames(result_columns, "a step of the plan");
        auto & node = addNode(NodeKind::Project, "project", {input.node});
        node.columns = std::move(expressions);
        return Relation{.node = document.nodes.size() - 1, .columns = std::move(result_columns)};
    }

    /// A step of the plan returns the columns of its header only. A node of the document can return more: a `filter`
    /// node returns the columns of its condition too, a `join` node returns all columns of its inputs. A `project`
    /// node then removes them, so that the rows are not wider than in the plan.
    Relation withColumnsOf(Relation relation, const Block & header)
    {
        auto expected = namesOf(header);
        if (haveSameColumns(relation.columns, expected))
            return relation;
        /// A step without columns gives only the number of its rows, for example to `count()`. A `project` node has
        /// one column or more, so the node keeps its columns.
        if (expected.empty())
            return relation;

        const NameSet available(relation.columns.begin(), relation.columns.end());
        Names expressions;
        for (const auto & column : expected)
        {
            if (!available.contains(column))
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The node '{}' of the plan document does not return the column '{}', which the step of the plan returns",
                    document.nodes[relation.node].id, column);
            expressions.push_back(identifierText(column));
        }
        return addProject(relation, std::move(expressions), std::move(expected));
    }

    /// The result of the document has the names and the order of the columns that the query returns.
    Relation withNamesOfResult(Relation relation, const Block & header)
    {
        const auto result_names = header.getNames();
        if (relation.columns == result_names)
            return relation;

        Names expressions;
        for (const auto & result_name : result_names)
        {
            const auto & name = names.get(result_name);
            expressions.push_back(name == result_name
                ? identifierText(name)
                : fmt::format("{} AS {}", identifierText(name), identifierText(result_name)));
        }
        return addProject(relation, std::move(expressions), result_names);
    }

    /// The columns of `header`, each computed by the output of `dag` with its name, over the columns of `input`.
    Relation exportColumns(const ActionsDAG & dag, const Block & header, Relation input)
    {
        auto writer = makeWriter(input.columns);

        Names expressions;
        Names result_columns;
        /// The result columns that are the columns of the input with the same name.
        NameSet unchanged_columns;
        bool changes_nothing = true;
        for (const auto & column : header)
        {
            const auto & name = names.get(column.name);
            const auto * output = dag.tryFindInOutputs(column.name);

            bool is_same_column = false;
            String expression;
            if (output)
            {
                const auto * input_node = ExpressionWriter::tryGetInput(*output);
                is_same_column = input_node && names.get(input_node->result_name) == name;
                expression = formatExpression(writer.write(*output));
            }
            else
            {
                /// The expression does not name this column of the input, so the step returns it as it is.
                if (std::ranges::find(input.columns, name) == input.columns.end())
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "The column '{}' of a plan step is not an output of its expression and not a column of its input", column.name);
                is_same_column = true;
                expression = identifierText(name);
            }

            /// A step can return a column of its input two times: with the name that the input has, and with the name
            /// that the planner gives it. Both have one name in the document, so the document has the column one time.
            if (is_same_column && !unchanged_columns.insert(name).second)
                continue;

            changes_nothing &= is_same_column;
            expressions.push_back(is_same_column ? expression : fmt::format("{} AS {}", expression, identifierText(name)));
            result_columns.push_back(name);
        }

        checkHasNoSets(writer, "a column of the result of a step");
        if (result_columns.empty() || (changes_nothing && haveSameColumns(result_columns, input.columns)))
            return input;
        return addProject(input, std::move(expressions), std::move(result_columns));
    }

    Relation exportRead(const ReadFromMergeTree & read)
    {
        if (read.isQueryWithFinal())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: a read with `FINAL` has no form in a plan document");
        if (read.isQueryWithSampling())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: a read with `SAMPLE` has no form in a plan document");
        if (&read.getStorageSnapshot()->storage != &read.getMergeTreeData())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: a read from a projection has no form in a plan document");

        const auto & header = *read.getOutputHeader();
        const auto prewhere = read.getPrewhereInfo();

        /// The columns that the read takes from the table: the columns of its header that `PREWHERE` does not compute,
        /// and the columns that `PREWHERE` uses.
        Names table_columns;
        NameSet seen_columns;
        for (const auto & column : header)
            if ((!prewhere || !prewhere->prewhere_actions.tryFindInOutputs(column.name)) && seen_columns.insert(column.name).second)
                table_columns.push_back(column.name);
        if (prewhere)
            for (const auto * input : prewhere->prewhere_actions.getInputs())
                if (seen_columns.insert(input->result_name).second)
                    table_columns.push_back(input->result_name);

        auto & node = addNode(NodeKind::Read, "read", {});
        node.table = read.getStorageID().getFullTableName();
        node.columns = table_columns;

        /// The optimizer makes one part of the rows for each node of the cluster, or one part with all rows that
        /// every node reads.
        const size_t parts_of_rows = read.getDistributedReadBucketCount();
        node.read_mode = parts_of_rows == 0 ? PlanDocument::ReadMode::Single
            : (parts_of_rows == 1 ? PlanDocument::ReadMode::Replicated : PlanDocument::ReadMode::Parallel);

        Relation relation{.node = document.nodes.size() - 1, .columns = table_columns};

        /// A `read` node returns the columns with the names that the table has.
        Names expressions;
        Names result_columns;
        bool has_other_names = false;
        for (const auto & column : table_columns)
        {
            const auto & name = names.get(column);
            has_other_names |= name != column;
            expressions.push_back(name == column ? identifierText(column) : fmt::format("{} AS {}", identifierText(column), name));
            result_columns.push_back(name);
        }
        if (has_other_names)
            relation = addProject(relation, std::move(expressions), std::move(result_columns));

        if (!prewhere)
            return relation;
        return exportFilter(prewhere->prewhere_actions, prewhere->prewhere_column_name, header, std::move(relation));
    }

    /// The steps that make runtime filters for the join: below an input of the join, with only expressions between
    /// them. In the document the join node names these filters.
    void collectStepsThatMakeRuntimeFilters(const QueryPlan::Node & join_node)
    {
        auto & filters_of_inputs = runtime_filters_made_for_join[join_node.step.get()];
        filters_of_inputs.resize(join_node.children.size());
        for (size_t input = 0; input < join_node.children.size(); ++input)
        {
            /// From the join down.
            VectorWithMemoryTracking<const ExpressionStep *> expressions_above;
            for (const auto * plan_node = join_node.children[input]; plan_node->children.size() == 1;
                 plan_node = plan_node->children.front())
            {
                if (const auto * build = typeid_cast<const BuildRuntimeFilterStep *>(plan_node->step.get()))
                {
                    filters_of_inputs[input].push_back(MadeRuntimeFilter{
                        .step = build, .key_at_join = nameAbove(build->getFilterColumnName(), expressions_above)});
                    steps_of_joins_that_make_runtime_filters.insert(build);
                }
                else if (const auto * expression = typeid_cast<const ExpressionStep *>(plan_node->step.get()))
                    expressions_above.push_back(expression);
                else
                    break;
            }
        }
    }

    /// The name that the column `name` has above the expression steps, which are in the order from the top one down.
    /// Nothing when one of them does not return the column as it is.
    static std::optional<String> nameAbove(String name, const VectorWithMemoryTracking<const ExpressionStep *> & expressions_above)
    {
        for (const auto * expression : expressions_above | std::views::reverse)
        {
            const auto & outputs = expression->getExpression().getOutputs();
            const auto same_column = std::ranges::find_if(outputs, [&](const ActionsDAG::Node * output)
            {
                const auto * input = ExpressionWriter::tryGetInput(*output);
                return input && input->result_name == name;
            });

            if (same_column != outputs.end())
                name = (*same_column)->result_name;
            /// The step returns a column of its input that its expression does not name with the name of the input.
            else if (!expression->getOutputHeader()->has(name))
                return {};
        }
        return name;
    }

    /// The id that the document gives to the runtime filter that the steps of the plan find by `lookup_key`.
    const String & runtimeFilterId(const String & lookup_key)
    {
        auto id = id_of_runtime_filter.find(lookup_key);
        if (id == id_of_runtime_filter.end())
            id = id_of_runtime_filter.emplace(lookup_key, fmt::format("rf_{}", id_of_runtime_filter.size() + 1)).first;
        return id->second;
    }

    /// `call` is a call of `__applyFilter` over the columns of `input`.
    PlanDocument::RuntimeFilterUse exportAppliedRuntimeFilter(const ActionsDAG::Node & call, const Relation & input)
    {
        const bool has_two_arguments = call.children.size() == 2;
        const auto * lookup_key = has_two_arguments ? typeid_cast<const ColumnConst *>(call.children[0]->column.get()) : nullptr;
        const auto * column = has_two_arguments ? ExpressionWriter::tryGetInput(*call.children[1]) : nullptr;
        if (!lookup_key || !column)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a runtime filter that checks an expression, and not a column as it is, has no form in a plan "
                "document");

        const auto & name = names.get(column->result_name);
        if (std::ranges::find(input.columns, name) == input.columns.end())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a runtime filter checks the column '{}' ({} in the plan), which the node below it in the "
                "document does not return", name, column->result_name);

        return PlanDocument::RuntimeFilterUse{.id = runtimeFilterId(String(lookup_key->getDataAt(0))), .key = name};
    }

    /// A filter by the output `filter_column` of `dag`, which returns the columns of `header`.
    Relation exportFilter(const ActionsDAG & dag, const String & filter_column, const Block & header, Relation input)
    {
        const auto * condition_node = dag.tryFindInOutputs(filter_column);
        if (!condition_node)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The filter column '{}' is not an output of its expression", filter_column);

        VectorWithMemoryTracking<const ActionsDAG::Node *> conjuncts;
        collectConjuncts(*condition_node, conjuncts);
        const bool applies_runtime_filters
            = std::ranges::any_of(conjuncts, [](const ActionsDAG::Node * conjunct) { return isApplyRuntimeFilter(*conjunct); });

        auto condition_writer = makeWriter(input.columns);
        String condition;
        PlanDocument::RuntimeFilterUses runtime_filters;
        if (applies_runtime_filters)
        {
            /// The runtime filters go to their own field. The other conditions make the condition of the node.
            ASTs other_conditions;
            for (const auto * conjunct : conjuncts)
            {
                if (isApplyRuntimeFilter(*conjunct))
                    runtime_filters.push_back(exportAppliedRuntimeFilter(*conjunct, input));
                else
                    other_conditions.push_back(condition_writer.write(*conjunct));
            }
            if (!other_conditions.empty())
                condition = formatExpression(makeConjunction(std::move(other_conditions)));
        }
        else
            condition = formatExpression(condition_writer.write(*condition_node));
        const auto sets = positionsOfSets(condition_writer);

        Relation filtered = input;
        if (document.nodes[input.node].kind == NodeKind::Read)
        {
            /// The condition goes to the `read` node, so that the read can use it for the indexes of the table.
            auto & read = document.nodes[input.node];
            if (!condition.empty())
                read.condition = read.condition.empty() ? condition : fmt::format("({}) AND ({})", read.condition, condition);
            read.sets.insert(read.sets.end(), sets.begin(), sets.end());
            read.apply_runtime_filters.insert(read.apply_runtime_filters.end(), runtime_filters.begin(), runtime_filters.end());
        }
        else
        {
            auto & node = addNode(NodeKind::Filter, "filter", {input.node});
            node.condition = condition;
            node.sets = sets;
            node.apply_runtime_filters = std::move(runtime_filters);
            filtered.node = document.nodes.size() - 1;
        }

        return exportColumns(dag, header, std::move(filtered));
    }

    static String joinKindName(JoinKind kind)
    {
        switch (kind)
        {
            case JoinKind::Inner: return "inner";
            case JoinKind::Left: return "left";
            case JoinKind::Right: return "right";
            case JoinKind::Full: return "full";
            case JoinKind::Cross:
            case JoinKind::Comma:
            case JoinKind::Paste:
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: a {} join has no form in a plan document", toString(kind));
        }
        UNREACHABLE();
    }

    static String joinStrictnessName(JoinStrictness strictness)
    {
        switch (strictness)
        {
            case JoinStrictness::Unspecified:
            case JoinStrictness::All: return "all";
            case JoinStrictness::Any: return "any";
            case JoinStrictness::Semi: return "semi";
            case JoinStrictness::Anti: return "anti";
            case JoinStrictness::RightAny:
            case JoinStrictness::Asof:
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: a join with the strictness {} has no form in a plan document",
                    toString(strictness));
        }
        UNREACHABLE();
    }

    static ASTs writeConditions(ExpressionWriter & writer, const VectorWithMemoryTracking<JoinActionRef> & conditions)
    {
        ASTs result;
        for (const auto & condition : conditions)
            result.push_back(writer.write(*condition.getNode()));
        return result;
    }

    Relation exportJoin(const JoinStepLogical & join, Relation left, Relation right)
    {
        const auto & join_operator = join.getJoinOperator();
        if (join_operator.locality == JoinLocality::Global)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: a `GLOBAL` join has no form in a plan document");
        if (join_operator.set_operation != JoinSetOperation::None)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a join for `INTERSECT` or `EXCEPT` has no form in a plan document");
        if (join_operator.expression.empty())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: a join without a condition has no form in a plan document");

        const auto kind = joinKindName(join_operator.kind);
        const auto strictness = joinStrictnessName(join_operator.strictness);

        Names all_columns = left.columns;
        all_columns.insert(all_columns.end(), right.columns.begin(), right.columns.end());
        checkNoSameNames(all_columns, "the inputs of a join");
        auto condition_writer = makeWriter(all_columns);

        /// A condition after an inner join removes the same rows as the same condition in `ON`. After another join
        /// it also removes the rows that the join made for the rows without a match, so it stays a filter.
        auto conditions = writeConditions(condition_writer, join_operator.expression);
        ASTs conditions_after_join = writeConditions(condition_writer, join_operator.residual_filter);
        checkHasNoSets(condition_writer, "a condition of a join");
        if (kind == "inner" && strictness == "all")
        {
            conditions.insert(conditions.end(), conditions_after_join.begin(), conditions_after_join.end());
            conditions_after_join.clear();
        }

        auto & node = addNode(NodeKind::Join, "join", {left.node, right.node});
        node.join_kind = kind;
        node.join_strictness = strictness;
        node.condition = formatExpression(makeConjunction(std::move(conditions)));
        node.build_runtime_filters = exportMadeRuntimeFilters(join, left, right);

        Relation joined{.node = document.nodes.size() - 1, .columns = std::move(all_columns)};

        if (!conditions_after_join.empty())
        {
            if (strictness == "semi" || strictness == "anti")
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: a {} join with a condition after the join has no form in a plan document", strictness);
            auto & filter = addNode(NodeKind::Filter, "filter", {joined.node});
            filter.condition = formatExpression(makeConjunction(std::move(conditions_after_join)));
            joined.node = document.nodes.size() - 1;
        }

        return exportColumns(join.getActionsDAG(), *join.getOutputHeader(), std::move(joined));
    }

    /// The runtime filters that the steps below the inputs of the join make, see `collectStepsThatMakeRuntimeFilters`.
    PlanDocument::RuntimeFilterUses exportMadeRuntimeFilters(const JoinStepLogical & join, const Relation & left, const Relation & right)
    {
        PlanDocument::RuntimeFilterUses filters;
        const auto filters_of_inputs = runtime_filters_made_for_join.find(&join);
        if (filters_of_inputs == runtime_filters_made_for_join.end())
            return filters;

        for (size_t input = 0; input < filters_of_inputs->second.size(); ++input)
        {
            const auto & columns = input == 0 ? left.columns : right.columns;
            for (const auto & [build, key_at_join] : filters_of_inputs->second[input])
            {
                /// A filter for an anti join drops the rows that have a match, so it must know all key values.
                if (!build->allowsNotExactFilter())
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Plan document: a runtime filter that drops the rows with a match has no form in a plan document");

                const auto & plan_name = build->getFilterColumnName();
                const auto & key_type = build->getInputHeaders().front()->getByName(plan_name).type;
                const bool is_column_of_input = key_at_join && std::ranges::find(columns, names.get(*key_at_join)) != columns.end();
                if (!is_column_of_input || !key_type->equals(*build->getFilterColumnType()))
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Plan document: a runtime filter is made from the column '{}' of the plan, which is not a column of "
                        "the join's input in the document or is converted to another type first", plan_name);

                filters.push_back(PlanDocument::RuntimeFilterUse{
                    .id = runtimeFilterId(build->getFilterKey()), .key = names.get(*key_at_join)});
            }
        }
        return filters;
    }

    /// The document has a filter where a join makes it and where a node applies it. A plan can have one of the two
    /// without the other, for example a filter that the hash table of a join makes, and not a step.
    void checkRuntimeFiltersHaveBothEnds() const
    {
        NameSet made;
        NameSet applied;
        for (const auto & node : document.nodes)
        {
            for (const auto & filter : node.build_runtime_filters)
                made.insert(filter.id);
            for (const auto & filter : node.apply_runtime_filters)
                applied.insert(filter.id);
        }
        if (made != applied)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the plan applies a runtime filter that no step below a join makes, or makes one that no "
                "filter applies. Such a plan has no form in a plan document");
    }

    /// The call of an aggregate function over the columns of the input, with the name of its result.
    String aggregateText(const AggregateDescription & aggregate, const Relation & input)
    {
        const NameSet available(input.columns.begin(), input.columns.end());

        auto function = makeASTFunction(aggregate.function->getName());
        for (const auto & argument : aggregate.argument_names)
        {
            const auto & name = names.get(argument);
            if (!available.contains(name))
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The argument '{}' of an aggregate function is not a column of its input", argument);
            function->arguments->children.push_back(make_intrusive<ASTIdentifier>(name));
        }

        if (!aggregate.parameters.empty())
        {
            function->parameters = make_intrusive<ASTExpressionList>();
            for (const auto & parameter : aggregate.parameters)
                function->parameters->children.push_back(make_intrusive<ASTLiteral>(parameter));
            function->children.push_back(function->parameters);
        }

        return fmt::format("{} AS {}", formatExpression(function), identifierText(names.get(aggregate.column_name)));
    }

    Relation exportAggregating(const AggregatingStep & aggregating, Relation input)
    {
        const auto & params = aggregating.getParams();
        if (aggregating.isGroupingSets())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: `GROUPING SETS` have no form in a plan document");
        if (params.overflow_row)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: an aggregation `WITH TOTALS` has no form in a plan document");
        if (params.only_merge)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: an aggregation that only merges states has no form in a plan document");

        Names keys;
        Names result_columns;
        for (const auto & key : params.keys)
        {
            const auto & name = names.get(key);
            keys.push_back(identifierText(name));
            result_columns.push_back(name);
        }

        Names aggregates;
        for (const auto & aggregate : params.aggregates)
        {
            aggregates.push_back(aggregateText(aggregate, input));
            result_columns.push_back(names.get(aggregate.column_name));
        }

        auto & node = addNode(NodeKind::Aggregate, "aggregate", {input.node});
        node.keys = std::move(keys);
        node.aggregates = std::move(aggregates);
        node.phase = aggregating.isFinal() ? PlanDocument::Phase::Single : PlanDocument::Phase::Partial;
        return Relation{.node = document.nodes.size() - 1, .columns = std::move(result_columns)};
    }

    static bool isPartial(const Node & node, NodeKind kind)
    {
        return node.kind == kind && node.phase == PlanDocument::Phase::Partial;
    }

    /// The node of `relation`, or the node below the exchanges when it is an exchange.
    const Node & operatorBelowExchanges(const Relation & relation) const
    {
        size_t index = relation.node;
        while (document.nodes[index].kind == NodeKind::Exchange)
            index = document.nodes[index].inputs.front();
        return document.nodes[index];
    }

    /// The `partial` aggregate node below `input`, with only exchanges between them.
    const Node & findPartialAggregate(const Relation & input) const
    {
        const auto & node = operatorBelowExchanges(input);
        if (!isPartial(node, NodeKind::Aggregate))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a merge of aggregation states must have the aggregation that makes the states below it, with only "
                "exchanges between them, but the plan has other steps there (document node '{}')", node.id);
        return node;
    }

    Relation exportMergingAggregated(const MergingAggregatedStep & merging, Relation input)
    {
        if (merging.isGroupingSets())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: `GROUPING SETS` have no form in a plan document");
        if (!merging.isFinal())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a merge of aggregation states that returns states has no form in a plan document");

        /// Both nodes describe one aggregation, so the final node repeats the keys and the aggregates.
        const auto & partial = findPartialAggregate(input);
        auto keys = partial.keys;
        auto aggregates = partial.aggregates;

        auto & node = addNode(NodeKind::Aggregate, "aggregate", {input.node});
        node.keys = std::move(keys);
        node.aggregates = std::move(aggregates);
        node.phase = PlanDocument::Phase::Final;
        return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
    }

    String sortElementText(const SortColumnDescription & element, const Relation & input)
    {
        if (element.collator)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: a sort with a collation has no form in a plan document");
        if (element.with_fill)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: a sort `WITH FILL` has no form in a plan document");

        const auto & name = names.get(element.column_name);
        if (std::ranges::find(input.columns, name) == input.columns.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The sort column '{}' is not a column of the input of the sort", element.column_name);

        /// `NULL` values are last when nothing is written, in both directions.
        String text = identifierText(name) + (element.direction > 0 ? " ASC" : " DESC");
        if (element.nulls_direction != element.direction)
            text += " NULLS FIRST";
        return text;
    }

    Relation exportSorting(const SortingStep & sorting, Relation input)
    {
        if (sorting.getType() == SortingStep::Type::PartitionedFinishSorting)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a sort of each partition on its own has no form in a plan document");

        Names sort_by;
        for (const auto & element : sorting.getSortDescription())
            sort_by.push_back(sortElementText(element, input));

        auto & node = addNode(NodeKind::Sort, "sort", {input.node});
        node.sort_by = std::move(sort_by);
        if (sorting.getLimit() > 0)
            node.limit = sorting.getLimit();

        /// The sort of each node for a sort with a limit in two phases. The limit above the exchange that merges the
        /// sorted rows of the nodes becomes the final node.
        if (sorting.isPartialTopN())
        {
            node.phase = PlanDocument::Phase::Partial;
            ++partial_nodes_without_final;
        }
        return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
    }

    Relation exportLimit(const LimitStep & limit, Relation input)
    {
        if (limit.withTies())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: a limit `WITH TIES` has no form in a plan document");

        /// A `sort` node with a limit returns the first rows only, so the same limit above it changes nothing.
        const auto & input_node = document.nodes[input.node];
        if (input_node.kind == NodeKind::Sort && limit.getOffset() == 0 && input_node.limit == limit.getLimit())
            return input;

        /// The limit above the exchange that merges the sorted rows of the nodes is the final phase of the sort. Both
        /// nodes describe one sort, so the final node repeats the sort elements and the limit.
        const auto & partial_sort = operatorBelowExchanges(input);
        const bool is_final_phase_of_sort = input_node.kind == NodeKind::Exchange && isPartial(partial_sort, NodeKind::Sort)
            && limit.getOffset() == 0 && partial_sort.limit == limit.getLimit();
        if (is_final_phase_of_sort)
        {
            auto sort_by = partial_sort.sort_by;
            auto & node = addNode(NodeKind::Sort, "sort", {input.node});
            node.sort_by = std::move(sort_by);
            node.limit = limit.getLimit();
            node.phase = PlanDocument::Phase::Final;
            --partial_nodes_without_final;
            return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
        }

        auto & node = addNode(NodeKind::Limit, "limit", {input.node});
        node.limit = limit.getLimit();
        node.offset = limit.getOffset();
        return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
    }

    Relation exportDistinct(const DistinctStep & distinct, Relation input)
    {
        /// A `distinct` node is by all columns of its input.
        NameSet distinct_columns;
        for (const auto & column : distinct.getColumnNames())
            distinct_columns.insert(names.get(column));
        if (distinct_columns != NameSet(input.columns.begin(), input.columns.end()))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a `DISTINCT` by a part of the columns of its input has no form in a plan document");

        /// The step that removes a part of the equal rows in each stream is the partial node.
        if (distinct.isPreliminary())
        {
            auto & node = addNode(NodeKind::Distinct, "distinct", {input.node});
            node.phase = PlanDocument::Phase::Partial;
            ++partial_nodes_without_final;
            return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
        }

        /// The planner puts the two steps of a `DISTINCT` one above the other. Together they are one node.
        if (isPartial(document.nodes[input.node], NodeKind::Distinct))
        {
            document.nodes[input.node].phase = PlanDocument::Phase::Single;
            --partial_nodes_without_final;
            return input;
        }

        const bool has_partial_node = isPartial(operatorBelowExchanges(input), NodeKind::Distinct);
        auto & node = addNode(NodeKind::Distinct, "distinct", {input.node});
        if (has_partial_node)
        {
            node.phase = PlanDocument::Phase::Final;
            --partial_nodes_without_final;
        }
        return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
    }

    Names keyNames(const Names & plan_keys, const Relation & input)
    {
        Names keys;
        for (const auto & plan_key : plan_keys)
        {
            const auto & name = names.get(plan_key);
            if (std::ranges::find(input.columns, name) == input.columns.end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The key '{}' of an exchange is not a column of its input", plan_key);
            keys.push_back(name);
        }
        return keys;
    }

    Relation exportExchange(const LogicalExchangeStep & exchange, Relation input)
    {
        /// An exchange merges sorted rows only for a sort with a limit in two phases: there the order of the rows is
        /// the order of the partial `sort` node below the exchange, so the document does not repeat it.
        const bool merges_sorted_rows = exchange.getMaintainSortDescription().has_value();
        const bool is_above_partial_sort = isPartial(document.nodes[input.node], NodeKind::Sort);
        if (merges_sorted_rows && !is_above_partial_sort)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: an exchange that merges sorted rows ({}) has a form in a plan document only above the sort of "
                "each node for a sort with a limit", exchange.getName());
        if (!merges_sorted_rows && is_above_partial_sort)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: an exchange above the sort of each node for a sort with a limit ({}) has a form in a plan document "
                "only when it merges the sorted rows", exchange.getName());

        PlanDocument::ExchangeKind kind = PlanDocument::ExchangeKind::Gather;
        Names keys;
        if (typeid_cast<const GatherExchangeStep *>(&exchange))
        {
            kind = PlanDocument::ExchangeKind::Gather;
        }
        else if (typeid_cast<const BroadcastExchangeStep *>(&exchange))
        {
            kind = PlanDocument::ExchangeKind::Broadcast;
        }
        else if (const auto * shuffle = typeid_cast<const ShuffleExchangeStep *>(&exchange))
        {
            kind = PlanDocument::ExchangeKind::Shuffle;
            keys = keyNames(shuffle->getKeys(), input);
        }
        else if (const auto * scatter = typeid_cast<const ScatterExchangeStep *>(&exchange))
        {
            kind = PlanDocument::ExchangeKind::Scatter;
            keys = keyNames(scatter->getKeys(), input);
        }
        else
        {
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the exchange {} has no form in a plan document", exchange.getName());
        }

        auto & node = addNode(NodeKind::Exchange, "exchange", {input.node});
        node.exchange_kind = kind;
        node.keys = std::move(keys);
        return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
    }

    const PlansOfSets & plans_of_sets;
    PlanDocument document;
    DocumentNames names;
    /// For the id of the root node of the plan of each set: the position of that node.
    MapWithMemoryTracking<String, size_t> position_of_set;
    /// The number of partial `sort` and `distinct` nodes for which the document has no final node yet.
    size_t partial_nodes_without_final = 0;
    /// The plan node of the step that saves its rows to a buffer, by the id of the buffer.
    MapWithMemoryTracking<UUID, const QueryPlan::Node *> node_that_saves_rows;
    /// What the document has for the input of such a step, by the plan node of the step.
    MapWithMemoryTracking<const QueryPlan::Node *, Relation> relation_of_saved_input;

    /// A step that makes a runtime filter for a join, and the name that its key column has in the input of the join.
    struct MadeRuntimeFilter
    {
        const BuildRuntimeFilterStep * step = nullptr;
        std::optional<String> key_at_join;
    };
    /// For the step of each join: the runtime filters that the steps below each of its inputs make.
    MapWithMemoryTracking<const IQueryPlanStep *, VectorWithMemoryTracking<VectorWithMemoryTracking<MadeRuntimeFilter>>>
        runtime_filters_made_for_join;
    SetWithMemoryTracking<const BuildRuntimeFilterStep *> steps_of_joins_that_make_runtime_filters;
    /// The id of each runtime filter in the document, by the key that the steps of the plan find the filter by.
    MapWithMemoryTracking<String, String> id_of_runtime_filter;
};

}

PlanDocument exportPlanDocument(const QueryPlan & plan, const PlansOfSets & plans_of_sets)
{
    return PlanDocumentExporter(plans_of_sets).run(plan);
}

}
