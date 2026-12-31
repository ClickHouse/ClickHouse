#include <Interpreters/PlanDocumentExporter.h>

#include <Access/ContextAccess.h>
#include <Access/EnabledRowPolicies.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnSet.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorToString.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <base/scope_guard.h>
#include <Core/Block.h>
#include <Core/ConstantValue.h>
#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/IDataType.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <Functions/indexHint.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSampleRatio.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/parseQuery.h>
#include <Parsers/stripQuerySettings.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/BroadcastExchangeStep.h>
#include <Processors/QueryPlan/CommonSubplanReferenceStep.h>
#include <Processors/QueryPlan/CommonSubplanStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/CubeStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/IntersectOrExceptStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FillingStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/GatherExchangeStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/OffsetStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromCommonBufferStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/RollupStep.h>
#include <Processors/QueryPlan/SaveSubqueryResultToBufferStep.h>
#include <Processors/QueryPlan/ScatterExchangeStep.h>
#include <Processors/QueryPlan/ShuffleExchangeStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/QueryPlan/WindowStep.h>
#include <Storages/IStorage.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageMerge.h>
#include <Storages/System/StorageSystemOne.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <TableFunctions/ITableFunction.h>

#include <fmt/ranges.h>

#include <functional>
#include <ranges>

namespace DB
{

namespace Setting
{
    extern const SettingsBool empty_result_for_aggregation_by_empty_set;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsBool sql_compatible_division_for_integers;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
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

    /// For a plan column whose plan name is an internal one: a new name starts with `word`.
    const String & get(const String & plan_name, const String & word)
    {
        auto it = name_of_plan_column.find(plan_name);
        if (it == name_of_plan_column.end())
            it = name_of_plan_column.emplace(plan_name, makeUnique(word, /*always_numbered=*/ true)).first;
        return it->second;
    }

    /// Tells that the plan has a column with this name. A name with a number, such as `sum_1`, is never made equal
    /// to a name that a column of the plan keeps. Call it for the columns of the plan before the first `get`.
    void reserve(const String & plan_name)
    {
        const auto base = withoutTablePrefix(plan_name);
        if (isValidIdentifier(base))
            kept_names.insert(String(base));
    }

    /// The id of a node of the document, such as `read_1`. An expression names a set by the id of a node, so an id is
    /// never equal to a name of a column or of an argument of a lambda.
    String makeNodeId(const String & word, size_t number)
    {
        String id = makeUniqueWithNumber(word, number);
        node_ids.insert(id);
        return id;
    }

    String makeSetId(size_t number)
    {
        /// The number comes after `_`, which the prefix has already.
        return makeNodeId(String(PLAN_DOCUMENT_SET_PREFIX.substr(0, PLAN_DOCUMENT_SET_PREFIX.size() - 1)), number);
    }

    [[nodiscard]] bool isNodeId(const String & name) const { return node_ids.contains(name); }

private:
    static std::string_view withoutTablePrefix(std::string_view plan_name)
    {
        static constexpr std::string_view table_prefix = "__table";

        const auto dot = plan_name.find('.');
        if (plan_name.starts_with(table_prefix) && dot != std::string_view::npos)
            return plan_name.substr(dot + 1);
        return plan_name;
    }

    String make(const String & plan_name)
    {
        String base(withoutTablePrefix(plan_name));
        const bool has_table_prefix = base.size() != plan_name.size();

        /// The planner's own name for the elements of a column of `ARRAY JOIN`.
        if (base.starts_with("__array_join_exp_"))
            return makeUnique("element", /*always_numbered=*/ true);

        if (isValidIdentifier(base))
        {
            if (has_table_prefix)
                return makeUnique(base, /*always_numbered=*/ false);

            /// A column as its table names it, or a name from the query: the name stays. Without this check a column
            /// that was not reserved could get the name that another column already has with a number.
            if (numbered_names.contains(base))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: the plan has the column `{}`, and the document already uses this name for another column",
                    base);
            kept_names.insert(base);
            return base;
        }

        size_t word_length = 0;
        while (word_length < base.size() && isWordCharASCII(base[word_length]))
            ++word_length;
        String word = base.substr(0, word_length);
        if (!isValidIdentifier(word))
            word = "expr";
        /// The planner has its own functions for a call of `grouping`: `__groupingForRollup` and others.
        if (word.starts_with("__groupingFor"))
            word = "grouping";
        return makeUnique(word, /*always_numbered=*/ true);
    }

    String makeUnique(const String & word, bool always_numbered)
    {
        if (!always_numbered && given_names.insert(word).second)
        {
            kept_names.insert(word);
            return word;
        }

        return makeUniqueWithNumber(word, always_numbered ? 1 : 2);
    }

    String makeUniqueWithNumber(const String & word, size_t first_number)
    {
        for (size_t number = first_number;; ++number)
        {
            String name = fmt::format("{}_{}", word, number);
            if (!kept_names.contains(name) && given_names.insert(name).second)
            {
                numbered_names.insert(name);
                return name;
            }
        }
    }

    MapWithMemoryTracking<String, String> name_of_plan_column;
    /// The names given to the columns that are not table columns as the table names them, and the ids of the nodes.
    NameSet given_names;
    /// The names among them that have a number.
    NameSet numbered_names;
    /// The names that columns of the plan have in the document without a number: the name of a table column or a
    /// name from the query. Also the names of the arguments of lambdas.
    NameSet kept_names;
    NameSet node_ids;
};

String formatExpression(const ASTPtr & ast)
{
    return ast->formatWithSecretsOneLine();
}

/// The value that the server reads from the text of `ast`.
ConstantValue readValueOfText(const ASTPtr & ast, const ContextPtr & context)
{
    const auto text = formatExpression(ast);
    const auto & settings = context->getSettingsRef();
    ParserExpression parser;
    const auto parsed = parseQuery(
        parser, text, "a constant of a plan document",
        /*max_query_size=*/ 0, settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
    return evaluateConstantExpressionAsColumn(parsed, context);
}

/// Returns `ast`, with a cast when its text alone has another type than `value`: for example, a `UUID` has the text of a
/// `String`. Throws when the text still gives another value. For example, every NaN has the text `nan`, but functions of
/// its bits, `GROUP BY` and `IN` see a difference between NaN values such as `0/0` and `nan`.
ASTPtr withExactText(ASTPtr ast, const ConstantValue & value, const ContextPtr & context)
{
    auto value_of_text = readValueOfText(ast, context);
    if (!value_of_text.getType()->equals(*value.getType()))
    {
        ast = makeASTFunction("_CAST", std::move(ast), make_intrusive<ASTLiteral>(value.getType()->getName()));
        value_of_text = readValueOfText(ast, context);
    }

    /// A comparison of the columns would say that all NaN values are equal.
    const auto hash_of = [](const ConstantValue & constant)
    {
        SipHash hash;
        constant.getColumn()->updateHashWithValue(0, hash);
        return hash.get128();
    };
    if (!value_of_text.getType()->equals(*value.getType()) || hash_of(value_of_text) != hash_of(value))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Plan document: the constant '{}' of type {} has no exact form in a plan document: its text gives a different value",
            formatExpression(ast), value.getType()->getName());
    return ast;
}

ASTPtr constantToAST(const ConstantValue & value, const ContextPtr & context)
{
    return withExactText(std::make_shared<ConstantNode>(value)->toAST(), value, context);
}

/// The constant in the first row of `column`. A constant column of the plan can have no rows.
ASTPtr constantToAST(const ColumnPtr & column, const DataTypePtr & type, const ContextPtr & context)
{
    const ColumnPtr one_row = isColumnConst(*column) ? column->cloneResized(1) : column->cut(0, 1);
    return constantToAST(ConstantValue(ConstantValue::wrapToColumnConst(one_row), type), context);
}

/// The constant parameters of an aggregate function or of a window function.
ASTPtr parametersToAST(const Array & parameters, const ContextPtr & context)
{
    auto list = make_intrusive<ASTExpressionList>();
    for (const auto & parameter : parameters)
    {
        const ASTPtr literal = make_intrusive<ASTLiteral>(parameter);
        list->children.push_back(withExactText(literal, evaluateConstantExpressionAsColumn(literal, context), context));
    }
    return list;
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
/// The condition that a read gets from a sort with a limit above it: it drops the rows that cannot be in the result.
/// The server adds it again to a plan that has the sort and the limit, so a plan document does not have it.
bool isTopKFilter(const ActionsDAG::Node & node)
{
    return node.type == ActionsDAG::ActionType::FUNCTION && node.function_base && node.function_base->getName() == "__topKFilter";
}

const FunctionIndexHint * tryGetIndexHint(const ActionsDAG::Node & node)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base)
        return nullptr;
    return FunctionIndexHint::tryGet(node.function_base);
}

/// A call of `indexHint` that the server made from the other conditions of the same `AND`. It removes no row of the
/// result, and the server makes it again from these conditions, so a plan document does not have it.
bool isImpliedIndexHint(const ActionsDAG::Node & node)
{
    const auto * index_hint = tryGetIndexHint(node);
    return index_hint && index_hint->isImplied();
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
/// Gets the texts of the keys of a call of `grouping` and the name for its value. Returns the name of the column of
/// the node below that has the value.
using GroupingExporter = std::function<String(const Names & keys, const String & name)>;

/// The column that says which subtotal a row of `ROLLUP` or `CUBE` is. The document has no such column: an `aggregate`
/// node gives the values of `grouping` as its own columns.
bool isColumnOfSubtotalNumber(const String & plan_name)
{
    return plan_name == "__grouping_set";
}

/// The names of the values that a filter computes and also returns, by the node that computes the value.
using NamesOfValues = MapWithMemoryTracking<const ActionsDAG::Node *, String>;

/// Writes the expressions of an `ActionsDAG` as SQL expressions over the columns of the inputs.
class ExpressionWriter
{
public:
    /// `columns_` are the columns of the node below, which the expressions can use.
    ExpressionWriter(
        DocumentNames & names_, const Names & columns_, SetExporter export_set_, GroupingExporter export_grouping_,
        const ContextPtr & context_, bool can_show_secrets_)
        : names(names_)
        , columns(columns_.begin(), columns_.end())
        , export_set(std::move(export_set_))
        , export_grouping(std::move(export_grouping_))
        , context(context_)
        , can_show_secrets(can_show_secrets_)
    {
    }

    /// The ids of the root nodes of the plans of the sets that the written expressions use.
    [[nodiscard]] const Names & getSets() const { return sets; }

    /// The first use of each of these values is written as `(expression AS name)`, and the next uses as `name`.
    void setNamesToGive(NamesOfValues names_to_give_) { names_to_give = std::move(names_to_give_); }

    /// The node below computes these values already, so each use is written as `name`.
    void setGivenNames(NamesOfValues given_names_) { given_names = std::move(given_names_); }

    [[nodiscard]] const NamesOfValues & getGivenNames() const { return given_names; }

    /// The names that the written expressions give, in the order of the text.
    [[nodiscard]] const Names & getNamesInText() const { return names_in_text; }

    ASTPtr write(const ActionsDAG::Node & node)
    {
        checkStackSize();

        if (const auto given = given_names.find(&node); given != given_names.end())
            return make_intrusive<ASTIdentifier>(given->second);

        auto result = writeExpression(node);
        /// A name that the body of a lambda gives is not known outside of the lambda.
        const auto name = lambdas_around == 0 ? names_to_give.find(&node) : names_to_give.end();
        if (name != names_to_give.end() && result->as<ASTFunction>() && result->tryGetAlias().empty())
        {
            result->setAlias(name->second);
            given_names.insert(*name);
            names_in_text.push_back(name->second);
        }
        return result;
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
    ASTPtr writeExpression(const ActionsDAG::Node & node)
    {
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

    /// What the body of a lambda can use: the arguments of the lambda, by their names in the document, and the columns
    /// that the lambda takes from the expression around it, as the texts of that expression.
    struct LambdaScope
    {
        MapWithMemoryTracking<String, String> name_of_argument;
        MapWithMemoryTracking<String, ASTPtr> text_of_outer_column;
    };

    ASTPtr writeInput(const ActionsDAG::Node & node)
    {
        if (!lambda_scopes.empty())
            return writeInputOfLambdaBody(node);

        /// Only a call of `grouping` has this column, see `writeGrouping`.
        if (isColumnOfSubtotalNumber(node.result_name))
            return make_intrusive<ASTIdentifier>(node.result_name);

        const auto & name = names.get(node.result_name);
        if (!columns.contains(name))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: an expression uses the column '{}' ({} in the plan), which the node below it in the document "
                "does not return", name, node.result_name);
        return make_intrusive<ASTIdentifier>(name);
    }

    ASTPtr writeInputOfLambdaBody(const ActionsDAG::Node & node) const
    {
        const auto & scope = lambda_scopes.back();
        if (const auto argument = scope.name_of_argument.find(node.result_name); argument != scope.name_of_argument.end())
            return make_intrusive<ASTIdentifier>(argument->second);
        if (const auto outer = scope.text_of_outer_column.find(node.result_name); outer != scope.text_of_outer_column.end())
            return outer->second->clone();
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The body of a lambda uses the column '{}', which is not its argument and not a column of the expression around it",
            node.result_name);
    }

    /// The argument keeps its name from the query when no column that the expression can use and no node has this
    /// name. With an equal name, the body would read the argument where the plan reads the column.
    String nameOfLambdaArgument(const String & plan_name, const LambdaScope & scope_of_argument) const
    {
        const auto has_argument = [](const LambdaScope & scope, const String & name)
        {
            return std::ranges::any_of(scope.name_of_argument, [&](const auto & argument) { return argument.second == name; });
        };
        const auto is_free = [&](const String & name)
        {
            return !columns.contains(name) && !names.isNodeId(name) && !has_argument(scope_of_argument, name)
                && !std::ranges::contains(names_to_give | std::views::values, name)
                && !std::ranges::contains(given_names | std::views::values, name)
                && std::ranges::none_of(lambda_scopes, [&](const auto & scope) { return has_argument(scope, name); });
        };

        String base = isValidIdentifier(plan_name) ? plan_name : "x";
        if (is_free(base))
            return base;
        for (size_t number = 2;; ++number)
            if (auto name = fmt::format("{}_{}", base, number); is_free(name))
                return name;
    }

    /// What the two forms of a lambda in a plan have in common.
    struct LambdaParts
    {
        const LambdaCapture * capture = nullptr;
        const ActionsDAG * body = nullptr;
        /// The texts of the columns that the body takes from the expression around it, in the order of
        /// `capture->captured_names`.
        ASTs outer_columns;
    };

    /// In the plan a lambda is a function of the columns that its body takes from the expression around it. When all
    /// of them are constants, or the body takes no column, the planner has the lambda as a constant already.
    LambdaParts getPartsOfLambda(const ActionsDAG::Node & node)
    {
        LambdaParts parts;

        const auto * function = node.type == ActionsDAG::ActionType::FUNCTION
            ? typeid_cast<const FunctionCapture *>(node.function_base.get()) : nullptr;
        if (function)
        {
            parts.capture = &function->getCapture();
            parts.body = &function->getActionsDAGForSemanticAnalysis();
            for (const auto * child : node.children)
                parts.outer_columns.push_back(write(*child));
            return parts;
        }

        const auto * constant = node.column ? typeid_cast<const ColumnConst *>(node.column.get()) : nullptr;
        const auto * column = constant ? typeid_cast<const ColumnFunction *>(&constant->getDataColumn()) : nullptr;
        const auto * function_of_column = column ? typeid_cast<const FunctionExpression *>(column->getFunction().get()) : nullptr;
        if (!function_of_column)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a lambda that the expression does not define itself ({}) has no form in a plan document",
                node.result_name);

        parts.capture = &function_of_column->getCapture();
        parts.body = &function_of_column->getActionsDAGForSemanticAnalysis();
        for (const auto & outer_column : column->getCapturedColumns())
            parts.outer_columns.push_back(constantToAST(outer_column.column, outer_column.type, context));
        return parts;
    }

    ASTPtr writeLambda(const ActionsDAG::Node & argument_of_function)
    {
        const auto * node = &argument_of_function;
        while (node->type == ActionsDAG::ActionType::ALIAS)
            node = node->children.at(0);

        ++lambdas_around;
        SCOPE_EXIT({ --lambdas_around; });

        /// The columns of the expression around the lambda are written before the scope of the lambda starts.
        auto parts = getPartsOfLambda(*node);
        const auto & capture = *parts.capture;
        if (capture.captured_names.size() != parts.outer_columns.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A lambda takes {} columns from the expression around it, but has {} inputs",
                capture.captured_names.size(), parts.outer_columns.size());

        LambdaScope scope;
        for (size_t position = 0; position < parts.outer_columns.size(); ++position)
            scope.text_of_outer_column.emplace(capture.captured_names[position], std::move(parts.outer_columns[position]));

        Names arguments;
        for (const auto & argument : capture.lambda_arguments)
        {
            arguments.push_back(nameOfLambdaArgument(argument.name, scope));
            names.reserve(arguments.back());
            scope.name_of_argument.emplace(argument.name, arguments.back());
        }

        const auto * result = parts.body->tryFindInOutputs(capture.return_name);
        if (!result)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The body of a lambda does not return its result '{}'", capture.return_name);

        lambda_scopes.push_back(std::move(scope));
        SCOPE_EXIT({ lambda_scopes.pop_back(); });
        auto body = write(*result);

        auto lambda = makeASTLambda(arguments, std::move(body));
        lambda->setIsOperator(true);
        /// Without this, more than one argument would be written as `tuple(x, y) -> ...`, which the parser does not read.
        lambda->arguments->children.front()->as<ASTFunction &>().setIsOperator(true);
        return lambda;
    }

    ASTPtr writeConstant(const ActionsDAG::Node & node) const
    {
        if (!node.column || !isColumnConst(*node.column))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the column '{}' of the plan is not a constant and not a result of an expression", node.result_name);
        if (tryGetSet(node))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the set '{}' is not the right argument of an `IN`", node.result_name);

        return constantToAST(node.column, node.result_type, context);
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
            return withExactText(source->clone(), evaluateConstantExpressionAsColumn(source, context), context);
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
            /// Two objects of the plan can use one set, which has one plan in the document.
            if (std::ranges::find(sets, id->second) == sets.end())
                sets.push_back(id->second);
        }
        return make_intrusive<ASTIdentifier>(id->second);
    }

    ASTPtr writeFunction(const ActionsDAG::Node & node)
    {
        /// The plan keeps the condition of the hint inside the function, and the read below can return other rows
        /// without it. A text `indexHint()` would be a document that returns other rows than the query.
        const auto * index_hint = tryGetIndexHint(node);
        if (index_hint && !index_hint->isImplied())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a call of `indexHint` in the query has no form in a plan document");

        const auto name = node.function_base->getName();
        /// The implied hints of an `AND` are not in the document, see `isImpliedIndexHint`.
        const bool leaves_out_implied_hints = name == "and"
            && !std::ranges::all_of(node.children, [](const ActionsDAG::Node * child) { return isImpliedIndexHint(*child); });

        ASTs arguments;
        for (const auto * child : node.children)
        {
            if (leaves_out_implied_hints && isImpliedIndexHint(*child))
                continue;

            if (WhichDataType(child->result_type).isFunction())
            {
                arguments.push_back(writeLambda(*child));
                continue;
            }

            const auto * set = tryGetSet(*child);
            arguments.push_back(set ? writeSet(*set, name) : write(*child));
        }

        if (leaves_out_implied_hints && arguments.size() == 1)
            return arguments.front();

        if (name == "__groupingForRollup" || name == "__groupingForCube" || name == "__groupingForGroupingSets")
            return writeGrouping(node, arguments);

        /// A view or an `ALIAS` column can have it from the time when the setting was off.
        if (name == "divide" && context->getSettingsRef()[Setting::sql_compatible_division_for_integers])
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the plan has the function `divide`, and with the setting `sql_compatible_division_for_integers` a "
                "plan document can only have `divideExact`. Turn the setting off to get and to run the document");

        auto function = makeASTFunction(name);
        function->setIsOperator(isOperator(name, arguments.size()));
        function->arguments->children = std::move(arguments);

        /// The server runs the expressions of a document as they are, so a secret argument has no hidden form there.
        if (!can_show_secrets && function->hasSecretParts())
            throw Exception(ErrorCodes::ACCESS_DENIED,
                "Plan document: the function `{}` has a secret argument, and a plan document would show it. "
                "Enable `format_display_secrets_in_show_and_select` to get the document", name);
        checkCallHasOwnText(node, function);
        return function;
    }

    /// The server computes equal texts in one node of a document one time. Two calls of a function such as `rand` in a
    /// plan have different values, so they must not get the same text.
    void checkCallHasOwnText(const ActionsDAG::Node & node, const ASTPtr & function)
    {
        if (node.function_base->isDeterministicInScopeOfQuery())
            return;
        const auto [call, inserted] = non_deterministic_calls.emplace(formatExpression(function), &node);
        if (!inserted && call->second != &node)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: one step of the plan calls `{}` two times with different results, which has no form in a plan "
                "document. Give the calls different arguments", call->first);
    }

    /// The planner gives `grouping` the column of the subtotal number, then the keys that the query names, then three
    /// constants. In the document the `aggregate` node below computes `grouping` of these keys.
    ASTPtr writeGrouping(const ActionsDAG::Node & node, const ASTs & arguments)
    {
        constexpr size_t constants_after_keys = 3;
        const bool has_subtotal_number = !node.children.empty() && isColumnOfSubtotalNumber(node.children.front()->result_name);
        if (!has_subtotal_number || arguments.size() <= 1 + constants_after_keys)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The call of `grouping` '{}' has other arguments than expected", node.result_name);

        Names keys;
        for (size_t position = 1; position + constants_after_keys < arguments.size(); ++position)
            keys.push_back(formatExpression(arguments[position]));
        return make_intrusive<ASTIdentifier>(export_grouping(keys, names.get(node.result_name, "grouping")));
    }

    DocumentNames & names;
    NameSet columns;
    SetExporter export_set;
    GroupingExporter export_grouping;
    const ContextPtr context;
    const bool can_show_secrets;
    MapWithMemoryTracking<const FutureSetFromSubquery *, String> id_of_set;
    Names sets;
    /// The lambdas whose bodies are written now, the outer one first.
    VectorWithMemoryTracking<LambdaScope> lambda_scopes;
    size_t lambdas_around = 0;
    NamesOfValues names_to_give;
    NamesOfValues given_names;
    Names names_in_text;
    MapWithMemoryTracking<String, const ActionsDAG::Node *> non_deterministic_calls;
};

class PlanDocumentExporter
{
public:
    PlanDocumentExporter(const PlansOfSets & plans_of_sets_, const ContextPtr & context_, bool can_show_secrets_)
        : plans_of_sets(plans_of_sets_)
        , context(context_)
        , can_show_secrets(can_show_secrets_)
    {
    }

    PlanDocument run(const QueryPlan & plan)
    {
        checkHasOneScopeOfSettings(plan);
        checkAllStepsHaveForm(*plan.getRootNode());
        collectStepsThatSaveRows(*plan.getRootNode());
        reserveNamesOfColumns(plan);

        auto result = exportStep(*plan.getRootNode());
        if (partial_sorts_without_final != 0)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the plan has the first phase of a sort with a limit without the final phase above it, with "
                "only exchanges between them; such a plan has no form in a plan document");
        if (!set_operations_without_distinct.empty())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the plan has the step of `INTERSECT DISTINCT` or `EXCEPT DISTINCT` without the `DISTINCT` "
                "step directly above it; such a plan has no form in a plan document");

        result = withNamesOfResult(std::move(result), *plan.getRootNode()->step->getOutputHeader());
        document.result = result.node;
        return std::move(document);
    }

private:
    static bool hasForm(const IQueryPlanStep & step)
    {
        return typeid_cast<const ReadFromMergeTree *>(&step) || typeid_cast<const ExpressionStep *>(&step)
            || typeid_cast<const FilterStep *>(&step) || typeid_cast<const JoinStepLogical *>(&step)
            || typeid_cast<const AggregatingStep *>(&step) || typeid_cast<const MergingAggregatedStep *>(&step)
            || typeid_cast<const SortingStep *>(&step) || typeid_cast<const FillingStep *>(&step)
            || typeid_cast<const LimitStep *>(&step) || typeid_cast<const WindowStep *>(&step)
            || typeid_cast<const UnionStep *>(&step) || typeid_cast<const RollupStep *>(&step)
            || typeid_cast<const CubeStep *>(&step) || typeid_cast<const IntersectOrExceptStep *>(&step)
            || typeid_cast<const DistinctStep *>(&step) || dynamic_cast<const LogicalExchangeStep *>(&step)
            || typeid_cast<const DelayedCreatingSetsStep *>(&step) || typeid_cast<const SaveSubqueryResultToBufferStep *>(&step)
            || typeid_cast<const ReadFromCommonBufferStep *>(&step) || typeid_cast<const CommonSubplanStep *>(&step)
            || typeid_cast<const CommonSubplanReferenceStep *>(&step)
            || typeid_cast<const LimitByStep *>(&step) || typeid_cast<const ArrayJoinStep *>(&step)
            || typeid_cast<const OffsetStep *>(&step) || typeid_cast<const ReadFromSystemOneStep *>(&step)
            || tryGetOtherTableOfRead(step);
    }

    /// The table of a step that alone reads a table which is not a `MergeTree` table. The other steps that read a
    /// `MergeTree` table, such as a read of an index, do not return the rows of the table. A remote table can return
    /// states of the query in the place of rows.
    static const IStorage * tryGetOtherTableOfRead(const IQueryPlanStep & step)
    {
        const IStorage * storage = nullptr;
        if (const auto * read = typeid_cast<const ReadFromStorageStep *>(&step))
            storage = read->getStorage().get();
        else if (const auto * source = dynamic_cast<const SourceStepWithFilter *>(&step); source && source->getStorageSnapshot())
            storage = &source->getStorageSnapshot()->storage;

        const bool has_form = storage && !storage->isMergeTree() && !storage->isRemote();
        return has_form ? storage : nullptr;
    }

    static void collectStepsWithoutForm(const QueryPlan::Node & plan_node, MapWithMemoryTracking<String, size_t> & steps)
    {
        checkStackSize();
        if (!hasForm(*plan_node.step))
            ++steps[plan_node.step->getName()];
        for (const auto * child : plan_node.children)
            collectStepsWithoutForm(*child, steps);
    }

    /// A document runs with the settings of one query. A function can take its behaviour from a setting, so with the
    /// value of another scope the same text can give other rows. The plan has the context of each query that it is made of.
    void checkHasOneScopeOfSettings(const QueryPlan & plan) const
    {
        for (const auto & query_context : plan.getInterpretersContexts())
        {
            if (query_context->settingsDifferFromEnclosingScope())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: a `SETTINGS` clause of a subquery or a view changes the value of a setting, which has no "
                    "form in a plan document. Set the value for the whole query");
            checkSettingsOfDefiner(*query_context);
        }
    }

    /// A view with `SQL SECURITY DEFINER` runs with the settings of the profile of its definer.
    void checkSettingsOfDefiner(const Context & query_context) const
    {
        if (!query_context.isSQLSecurityOverriddenBody() || !query_context.getUserID())
            return;

        /// The query of a view has no limits of the result, as a subquery has none.
        auto context_of_subquery = Context::createCopy(context);
        updateContextForSubqueryExecution(context_of_subquery);
        auto context_of_view = Context::createCopy(query_context.shared_from_this());
        updateContextForSubqueryExecution(context_of_view);

        for (const auto & change : query_context.getAccess()->getDefaultSettings())
            if (context_of_view->getSettingsRef().get(change.name) != context_of_subquery->getSettingsRef().get(change.name))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: the definer of a view gives another value to the setting `{}` than this query, which has no form "
                    "in a plan document", change.name);
    }

    /// Whether the read computes a column from a `DEFAULT` that can give other values when the read passes other rows to
    /// it, such as `rowNumberInAllBlocks`.
    static bool computesDefaultsFromRowsOfRead(SourceStepWithFilter & read)
    {
        if (const auto * merge_tree_read = typeid_cast<const ReadFromMergeTree *>(&read))
            return merge_tree_read->computesColumnsNonDeterministically(DeterminismScope::OneQuery);

        /// The tables of a `Merge` table have their own defaults.
        if (auto * read_from_merge = typeid_cast<ReadFromMerge *>(&read))
            return std::ranges::any_of(read_from_merge->getChildPlans(/*for_explain=*/ false),
                [](const QueryPlan * plan) { return hasReadThatComputesDefaultsFromItsRows(*plan->getRootNode()); });

        const auto & snapshot = read.getStorageSnapshot();
        return snapshot && !getNonDeterministicDefaults(
            read.getOutputHeader()->getNames(), snapshot->metadata->getColumns(), [](const String &) { return true; },
            read.getContext(), DeterminismScope::OneQuery).empty();
    }

    static bool hasReadThatComputesDefaultsFromItsRows(const QueryPlan::Node & plan_node)
    {
        checkStackSize();
        auto * read = dynamic_cast<SourceStepWithFilter *>(plan_node.step.get());
        return (read && computesDefaultsFromRowsOfRead(*read))
            || std::ranges::any_of(plan_node.children, [](const auto * child) { return hasReadThatComputesDefaultsFromItsRows(*child); });
    }

    /// `PREWHERE` drops rows before the read computes its defaults. A `read` node does not say when its condition runs.
    static void checkPrewhereDoesNotChangeDefaults(IQueryPlanStep & step)
    {
        auto * read = dynamic_cast<SourceStepWithFilter *>(&step);
        if (read && read->getPrewhereInfo() && computesDefaultsFromRowsOfRead(*read))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the plan reads a table with `PREWHERE` and computes a column from a `DEFAULT` that depends on the "
                "rows of the read. A plan document does not say which of them is first");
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

    /// The names of all columns that the steps of the plan and of the plans of its sets return, and of all columns of the
    /// tables, see `DocumentNames::reserve`.
    void reserveNamesOfColumns(const QueryPlan & plan)
    {
        reserveNamesOfColumns(*plan.getRootNode());
        /// The walk below does not reach the sets of a plan in `plans_of_sets`: that plan does not have the step with
        /// its sets.
        for (const auto & [_, plan_of_set] : plans_of_sets)
            if (plan_of_set.getRootNode())
                reserveNamesOfColumns(*plan_of_set.getRootNode());

        forEachSubquerySet(&plan, [this](FutureSetFromSubquery & set)
        {
            if (const auto * plan_of_set = planOfSet(set); plan_of_set && plan_of_set->getRootNode())
                reserveNamesOfColumns(*plan_of_set->getRootNode());
            return true;
        });
    }

    /// The plan that the document gets for a set: the plan in `plans_of_sets`, or the plan that the set still has.
    [[nodiscard]] const QueryPlan * planOfSet(const FutureSetFromSubquery & set) const
    {
        const auto known_plan = plans_of_sets.find(set.getSetAndKey().get());
        return known_plan != plans_of_sets.end() ? &known_plan->second : set.getQueryPlan();
    }

    void reserveNamesOfColumns(const QueryPlan::Node & plan_node)
    {
        checkStackSize();
        for (const auto & column : *plan_node.step->getOutputHeader())
            names.reserve(column.name);

        /// A read does not return a column that only its `PREWHERE` uses, but the document names it.
        if (const auto * read = dynamic_cast<const SourceStepWithFilterBase *>(plan_node.step.get()))
            if (const auto prewhere = read->getPrewhereInfo())
                for (const auto * input : prewhere->prewhere_actions.getInputs())
                    names.reserve(input->result_name);

        /// The importer refuses an id of a set that is the name of any column of the table, also of one that nothing reads.
        if (const auto * read = dynamic_cast<const SourceStepWithFilter *>(plan_node.step.get()); read && read->getStorageSnapshot())
        {
            for (const auto & column : read->getStorageSnapshot()->metadata->getColumns())
            {
                names.reserve(column.name);
                columns_of_tables.insert(column.name);
            }
        }

        for (const auto * child : plan_node.children)
            reserveNamesOfColumns(*child);
    }

    /// A step that saves its rows returns the rows of its input, and the step that reads the saved rows returns
    /// columns of them. In the document the two steps are two uses of one node: the input of the step that saves.
    /// That input goes to the document at the first of the uses.
    Relation exportSavedInput(const QueryPlan::Node & node_of_save_step)
    {
        auto relation = relation_of_saved_input.find(&node_of_save_step);
        if (relation == relation_of_saved_input.end())
        {
            relation = relation_of_saved_input.emplace(&node_of_save_step, exportStep(*node_of_save_step.children.front())).first;
            nodes_of_saved_inputs.insert(relation->second.node);
        }
        return relation->second;
    }

    /// More than one node of the document reads the rows of such a node. A change of the node for one of them
    /// would change the rows of the others too.
    [[nodiscard]] bool hasSeveralUses(size_t position) const
    {
        return nodes_of_saved_inputs.contains(position);
    }

    /// The server plans each node as a query of its own, and a query cannot return a column of the type `Nothing`.
    static void checkNodeCanReturnColumn(const String & name, const DataTypePtr & type)
    {
        if (isNothing(type))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the plan has the column '{}' of the type `Nothing`, such as an element of the empty array `[]`, "
                "which has no form in a plan document. Give the array a type, for example `[]::Array(UInt8)`", name);
    }

    Relation exportStep(const QueryPlan::Node & plan_node)
    {
        checkStackSize();

        const auto & step = *plan_node.step;
        for (const auto & column : *step.getOutputHeader())
            checkNodeCanReturnColumn(column.name, column.type);
        if (typeid_cast<const SaveSubqueryResultToBufferStep *>(&step) || typeid_cast<const CommonSubplanStep *>(&step))
            return exportSavedInput(plan_node);
        /// The plan of a document that was not optimized has this step in the place of the one that reads the saved rows.
        if (const auto * reference = typeid_cast<const CommonSubplanReferenceStep *>(&step))
            return withColumnsOf(exportSavedInput(*reference->getSubplanReferenceRoot()), *step.getOutputHeader());
        if (const auto * read = typeid_cast<const ReadFromCommonBufferStep *>(&step))
        {
            const auto node_of_save_step = node_that_saves_rows.find(read->getBufferId());
            if (node_of_save_step == node_that_saves_rows.end())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: a step of the plan reads rows that a step of another plan saves, which has no form "
                    "in a plan document");
            return withColumnsOf(exportSavedInput(*node_of_save_step->second), *step.getOutputHeader());
        }

        checkPrewhereDoesNotChangeDefaults(*plan_node.step);

        if (const auto * window = typeid_cast<const WindowStep *>(&step))
        {
            auto relation = exportWindow(*window, exportStep(*plan_node.children.front()));
            return withColumnsOf(std::move(relation), *step.getOutputHeader());
        }

        if (const auto * filter = typeid_cast<const FilterStep *>(&step))
            if (const auto * read = typeid_cast<const ReadFromMergeTree *>(plan_node.children.front()->step.get()))
                if (passesAllRowsOfRead(*filter, *read))
                    return withColumnsOf(exportReadBelowFilterThatPassesAllRows(*filter, *read), *step.getOutputHeader());

        if (const auto * limit = typeid_cast<const LimitStep *>(&step))
        {
            const auto & input_node = *plan_node.children.front();
            const auto * sorting_below = typeid_cast<const SortingStep *>(input_node.step.get());
            auto relation = exportLimit(*limit, exportStep(input_node), sorting_below);
            return withColumnsOf(std::move(relation), *step.getOutputHeader());
        }

        VectorWithMemoryTracking<Relation> inputs;
        for (const auto * child : plan_node.children)
            inputs.push_back(exportStep(*child));

        auto relation = exportStepOverInputs(step, std::move(inputs));
        return withColumnsOf(std::move(relation), *step.getOutputHeader());
    }

    Relation exportStepOverInputs(const IQueryPlanStep & step, VectorWithMemoryTracking<Relation> inputs)
    {
        if (const auto * read = typeid_cast<const ReadFromMergeTree *>(&step))
            return exportRead(*read, *read->getOutputHeader());
        if (typeid_cast<const ReadFromSystemOneStep *>(&step))
            return exportReadOfTable(StorageID("system", "one"), nullptr, *step.getOutputHeader(), ReadModifiers{});
        if (const auto * table = tryGetOtherTableOfRead(step))
            return exportReadOfOtherTable(step, *table);
        if (const auto * limit_by = typeid_cast<const LimitByStep *>(&step))
            return exportLimitBy(*limit_by, std::move(inputs.at(0)));
        if (const auto * array_join = typeid_cast<const ArrayJoinStep *>(&step))
            return exportArrayJoin(*array_join, std::move(inputs.at(0)));
        if (const auto * offset = typeid_cast<const OffsetStep *>(&step))
            return exportOffset(*offset, std::move(inputs.at(0)));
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
        if (const auto * filling = typeid_cast<const FillingStep *>(&step))
            return exportFilling(*filling, std::move(inputs.at(0)));
        if (const auto * distinct = typeid_cast<const DistinctStep *>(&step))
            return exportDistinct(*distinct, std::move(inputs.at(0)));
        if (const auto * rollup = typeid_cast<const RollupStep *>(&step))
            return exportSubtotals("rollup", rollup->getDescription().group_by_use_nulls, std::move(inputs.at(0)));
        if (const auto * cube = typeid_cast<const CubeStep *>(&step))
            return exportSubtotals("cube", cube->getDescription().group_by_use_nulls, std::move(inputs.at(0)));
        if (const auto * union_step = typeid_cast<const UnionStep *>(&step))
            return exportUnion(*union_step, std::move(inputs));
        if (const auto * intersect_or_except = typeid_cast<const IntersectOrExceptStep *>(&step))
            return exportIntersectOrExcept(*intersect_or_except, std::move(inputs));
        if (const auto * exchange = dynamic_cast<const LogicalExchangeStep *>(&step))
            return exportExchange(*exchange, std::move(inputs.at(0)));
        /// The step only holds the sets. The plan of a set goes to the document when an expression uses the set.
        if (typeid_cast<const DelayedCreatingSetsStep *>(&step))
            return std::move(inputs.at(0));
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The step {} has no form in a plan document", step.getName());
    }

    /// `input_node` is the position of the node whose columns the expressions use, when they use one node.
    ExpressionWriter makeWriter(const Names & columns, std::optional<size_t> input_node = {})
    {
        return ExpressionWriter(
            names, columns,
            [this](const FutureSetFromSubquery & set) { return exportSet(set); },
            [this, input_node](const Names & keys, const String & name) { return exportGrouping(input_node, keys, name); },
            context, can_show_secrets);
    }

    /// Adds `grouping` of `keys` to the `aggregate` node with `ROLLUP`, `CUBE` or `GROUPING SETS` below `input_node`.
    /// The nodes between them must return all columns of their input, so that the new column comes to the node that
    /// uses it.
    String exportGrouping(std::optional<size_t> input_node, const Names & keys, const String & name)
    {
        auto position = input_node;
        const auto returns_all_columns_of_input = [](NodeKind kind)
        {
            return kind == NodeKind::Filter || kind == NodeKind::Sort || kind == NodeKind::Fill || kind == NodeKind::Limit
                || kind == NodeKind::Exchange;
        };
        VectorWithMemoryTracking<size_t> filters_with_named_columns;
        while (position && returns_all_columns_of_input(document.nodes[*position].kind))
        {
            if (!document.nodes[*position].columns.empty())
                filters_with_named_columns.push_back(*position);
            position = document.nodes[*position].inputs.front();
        }

        const bool is_aggregation = position && document.nodes[*position].kind == NodeKind::Aggregate
            && document.nodes[*position].phase != PlanDocument::Phase::Partial && !hasSeveralUses(*position);
        /// The `partial` node has the fields of an aggregation in two phases.
        if (is_aggregation && document.nodes[*position].phase == PlanDocument::Phase::Final)
            position = positionBelowExchanges(document.nodes[*position].inputs.front());

        if (!is_aggregation || (document.nodes[*position].grouping.empty() && document.nodes[*position].grouping_sets.empty()))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the function `grouping` has a form in a plan document only above an aggregation with `ROLLUP`, "
                "`CUBE` or `GROUPING SETS`, with only filters, sorts, limits and exchanges between them");

        for (const size_t filter : filters_with_named_columns)
            if (auto & filter_columns = document.nodes[filter].columns; !std::ranges::contains(filter_columns, name))
                filter_columns.push_back(name);

        const auto text = fmt::format("grouping({}) AS {}", fmt::join(keys, ", "), identifierText(name));
        auto & aggregate = document.nodes[*position];
        if (std::ranges::find(aggregate.aggregates, text) != aggregate.aggregates.end())
            return name;

        aggregate.aggregates.push_back(text);
        return name;
    }

    [[nodiscard]] size_t positionBelowExchanges(size_t position) const
    {
        while (document.nodes[position].kind == NodeKind::Exchange)
            position = document.nodes[position].inputs.front();
        return position;
    }

    /// The step merges the aggregation states of its input, adds the rows of the subtotals and gives the values of the
    /// aggregate functions. With the aggregation that makes the states it is one `aggregate` node. With exchanges
    /// between the two steps, the aggregation is the partial node and this step is the final node.
    Relation exportSubtotals(const char * grouping, bool use_nulls, Relation input)
    {
        const size_t partial_position = positionBelowExchanges(input.node);
        if (!isPartial(document.nodes[partial_position], NodeKind::Aggregate) || !document.nodes[partial_position].grouping.empty()
            || hasSeveralUses(partial_position))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: `ROLLUP` and `CUBE` have a form in a plan document only above the aggregation that makes "
                "the states, with only exchanges between them");

        document.nodes[partial_position].grouping = grouping;
        document.nodes[partial_position].use_nulls = use_nulls;
        if (partial_position == input.node)
        {
            document.nodes[partial_position].phase = PlanDocument::Phase::Single;
            return input;
        }

        auto & node = addNode(NodeKind::Aggregate, "aggregate", {input.node});
        node.phase = PlanDocument::Phase::Final;
        return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
    }

    /// Adds the plan of the set to the document. The result of that plan has the columns of the set in their order.
    /// The conditions of more than one step can have one set: the server copies a condition with an `IN` to the other
    /// input of a join. The document then has the plan of the set one time, and each of these nodes names it.
    String exportSet(const FutureSetFromSubquery & set)
    {
        const auto * state = set.getSetAndKey().get();
        if (const auto exported = id_of_exported_set.find(state); exported != id_of_exported_set.end())
            return exported->second;

        const auto * plan = planOfSet(set);
        if (!plan || !plan->getRootNode())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the set of an `IN` does not have its plan any more, so it has no form in a plan document");

        checkHasOneScopeOfSettings(*plan);
        checkAllStepsHaveForm(*plan->getRootNode());
        collectStepsThatSaveRows(*plan->getRootNode());
        const auto relation = withNamesOfResult(exportStep(*plan->getRootNode()), *plan->getCurrentHeader());
        /// The node got a usual id when it was made, before it was known that its rows are a set.
        auto & id = document.nodes[relation.node].id;
        if (!id.starts_with(PLAN_DOCUMENT_SET_PREFIX))
            id = names.makeSetId(relation.node + 1);
        position_of_set.emplace(id, relation.node);
        id_of_exported_set.emplace(state, id);
        return id;
    }

    [[nodiscard]] VectorWithMemoryTracking<size_t> positionsOfSets(const ExpressionWriter & writer) const
    {
        VectorWithMemoryTracking<size_t> positions;
        for (const auto & id : writer.getSets())
            positions.push_back(position_of_set.at(id));
        return positions;
    }

    /// Only a `read` node, a `filter` node and a `project` node name sets.
    static void checkHasNoSets(const ExpressionWriter & writer, const char * what)
    {
        if (!writer.getSets().empty())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: an `IN` with the rows of a subquery in {} has no form in a plan document. It has a form in the "
                "condition of a filter and in a column of the result of a step", what);
    }

    Node & addNode(NodeKind kind, const char * name, VectorWithMemoryTracking<size_t> inputs)
    {
        auto & node = document.nodes.emplace_back();
        node.kind = kind;
        node.id = names.makeNodeId(name, document.nodes.size());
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
            if (isColumnOfSubtotalNumber(column.name))
                continue;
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
    /// node returns the columns of its condition too, a `join` node returns all columns of its inputs. The node then
    /// names the columns that it returns, or a `project` node above it removes the others, so that the rows are not
    /// wider than in the plan.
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

        auto & node = document.nodes[relation.node];
        const bool can_name_columns = node.kind == NodeKind::Read || node.kind == NodeKind::Filter || node.kind == NodeKind::Join;
        if (can_name_columns && !hasSeveralUses(relation.node))
        {
            node.columns = expected;
            relation.columns = std::move(expected);
            return relation;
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

        /// A query can return one column two times with one name, so the names of the result can repeat.
        auto & node = addNode(NodeKind::Project, "project", {relation.node});
        node.columns = std::move(expressions);
        return Relation{.node = document.nodes.size() - 1, .columns = result_names};
    }

    /// A query can also give the name of the subtotal number to a column of its own. The document would lose that column.
    static void checkIsSubtotalNumber(const ActionsDAG::Node * output, const Relation & input)
    {
        const auto * input_node = output ? ExpressionWriter::tryGetInput(*output) : nullptr;
        const bool is_computed = output && !(input_node && isColumnOfSubtotalNumber(input_node->result_name));
        if (is_computed || std::ranges::any_of(input.columns, isColumnOfSubtotalNumber))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the query has a column with the name `__grouping_set`, which is the name of an internal column of "
                "`ROLLUP`, `CUBE` and `GROUPING SETS`. Give another name to the column");
    }

    /// A document finds a column by its name, so all columns of `header` with one name in the document must have one value.
    /// Columns with different values get one name when the query gives them one name, as in `SELECT x, y AS x` with
    /// `prefer_column_name_to_alias`, or when an alias of the query looks like a name of the planner, such as `__table1.x`.
    void checkEachNameHasOneValue(const ActionsDAG & dag, const Block & header)
    {
        /// What gives the value: a node of `dag`, or a column of the input by its name in the document.
        using ValueSource = std::pair<const ActionsDAG::Node *, String>;
        MapWithMemoryTracking<String, ValueSource> source_of_name;
        const auto add_source = [&](const String & column_name, const ValueSource & source)
        {
            const auto [known, is_new] = source_of_name.emplace(names.get(column_name), source);
            if (!is_new && known->second != source)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: two columns of the query get the name '{}' in the document and have different values. Give them "
                    "different names", known->first);
        };

        for (const auto & column : header)
        {
            if (isColumnOfSubtotalNumber(column.name))
                continue;

            size_t output_count = 0;
            for (const auto * output : dag.getOutputs())
            {
                if (output->result_name != column.name)
                    continue;
                ++output_count;
                const auto & value = withoutAliases(*output);
                const bool is_input = value.type == ActionsDAG::ActionType::INPUT;
                add_source(column.name, is_input ? ValueSource{nullptr, names.get(value.result_name)} : ValueSource{&value, ""});
            }

            /// A column of the input that the expression does not name is in `header` and not in the outputs.
            const size_t header_count = std::ranges::count_if(header, [&](const auto & other) { return other.name == column.name; });
            if (output_count < header_count)
                add_source(column.name, {nullptr, names.get(column.name)});
        }
    }

    /// The columns of `header`, each computed by the output of `dag` with its name, over the columns of `input`.
    /// `computed_by_input` are the values of `dag` that the node of `input` computes and returns.
    Relation exportColumns(const ActionsDAG & dag, const Block & header, Relation input, NamesOfValues computed_by_input = {})
    {
        auto writer = makeWriter(input.columns, input.node);
        writer.setGivenNames(std::move(computed_by_input));

        Names expressions;
        Names result_columns;
        NameSet seen_columns;
        bool has_repeated_names = false;
        bool changes_nothing = true;
        for (const auto & column : header)
        {
            const auto * output = dag.tryFindInOutputs(column.name);
            if (isColumnOfSubtotalNumber(column.name))
            {
                checkIsSubtotalNumber(output, input);
                continue;
            }
            const auto & name = names.get(column.name);

            bool is_same_column = false;
            String expression;
            if (output)
            {
                const auto * input_node = ExpressionWriter::tryGetInput(*output);
                expression = formatExpression(writer.write(*output));
                /// Also a column that a node below computes for this step, such as `grouping`.
                is_same_column = (input_node && names.get(input_node->result_name) == name) || expression == identifierText(name);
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

            /// A step can return a column two times: a column of its input with the name that the input has and with the
            /// name that the planner gives it, or one expression that the query names two times. Both have one name in
            /// the document, so the document has the column one time.
            if (!seen_columns.insert(name).second)
            {
                has_repeated_names = true;
                continue;
            }

            changes_nothing &= is_same_column;
            expressions.push_back(is_same_column ? expression : fmt::format("{} AS {}", expression, identifierText(name)));
            result_columns.push_back(name);
        }
        if (has_repeated_names)
            checkEachNameHasOneValue(dag, header);

        /// When the step only removes columns, `withColumnsOf` removes them. A column that a node below computes for this
        /// step, such as `grouping`, is not a column of `input` yet.
        const auto is_column_of_input = [&](const String & name) { return std::ranges::find(input.columns, name) != input.columns.end(); };
        if (result_columns.empty() || (changes_nothing && std::ranges::all_of(result_columns, is_column_of_input)))
            return input;
        auto project = addProject(input, std::move(expressions), std::move(result_columns));
        document.nodes[project.node].sets = positionsOfSets(writer);
        return project;
    }

    static const ActionsDAG::Node & withoutAliases(const ActionsDAG::Node & node)
    {
        const auto * result = &node;
        while (result->type == ActionsDAG::ActionType::ALIAS)
            result = result->children.at(0);
        return *result;
    }

    /// True when the `Filter` step above the read removes no row: each of its conditions is a condition that the
    /// `PREWHERE` of the read has checked, or a call of `indexHint` that the server made from the other conditions.
    /// The planner leaves such a step when all conditions of `WHERE` go to `PREWHERE` and only these calls stay.
    static bool passesAllRowsOfRead(const FilterStep & filter, const ReadFromMergeTree & read)
    {
        const auto prewhere = read.getPrewhereInfo();
        /// Without `need_filter` the read can return rows that `PREWHERE` refuses.
        if (!prewhere || !prewhere->need_filter)
            return false;

        const auto * condition_of_prewhere = prewhere->prewhere_actions.tryFindInOutputs(prewhere->prewhere_column_name);
        const auto * condition = filter.getExpression().tryFindInOutputs(filter.getFilterColumnName());
        if (!condition_of_prewhere || !condition)
            return false;

        VectorWithMemoryTracking<const ActionsDAG::Node *> checked_by_prewhere;
        collectConjuncts(*condition_of_prewhere, checked_by_prewhere);
        checked_by_prewhere.push_back(&withoutAliases(*condition_of_prewhere));

        VectorWithMemoryTracking<const ActionsDAG::Node *> conjuncts;
        collectConjuncts(*condition, conjuncts);
        for (const auto * conjunct : conjuncts)
        {
            if (isImpliedIndexHint(*conjunct))
                continue;
            if (conjunct->type != ActionsDAG::ActionType::INPUT)
                return false;

            const auto * column_of_read = prewhere->prewhere_actions.tryFindInOutputs(conjunct->result_name);
            if (!column_of_read || std::ranges::find(checked_by_prewhere, &withoutAliases(*column_of_read)) == checked_by_prewhere.end())
                return false;
        }
        return true;
    }

    static void collectInputNames(const ActionsDAG::Node & node, NameSet & names_of_inputs)
    {
        if (node.type == ActionsDAG::ActionType::INPUT)
            names_of_inputs.insert(node.result_name);
        for (const auto * child : node.children)
            collectInputNames(*child, names_of_inputs);
    }

    /// The read below a `Filter` step that removes no row. The document has no node for the step. The read returns
    /// only the columns that the result of the step uses, so the conditions of `PREWHERE` are not computed again.
    Relation exportReadBelowFilterThatPassesAllRows(const FilterStep & filter, const ReadFromMergeTree & read)
    {
        const auto & dag = filter.getExpression();
        const auto & header = *filter.getOutputHeader();

        NameSet used_columns;
        for (const auto & column : header)
        {
            if (const auto * output = dag.tryFindInOutputs(column.name))
                collectInputNames(*output, used_columns);
            else
                used_columns.insert(column.name);
        }

        Block used_header;
        for (const auto & column : *read.getOutputHeader())
            if (used_columns.contains(column.name))
                used_header.insert(column);

        return exportColumns(dag, header, exportRead(read, used_header));
    }

    /// What a `read` node says about the read besides the table, the columns and the condition.
    struct ReadModifiers
    {
        bool is_final = false;
        PlanDocument::ReadMode mode = PlanDocument::ReadMode::Single;
        std::optional<ASTSampleRatio::Rational> sample = std::nullopt;
        std::optional<ASTSampleRatio::Rational> sample_offset = std::nullopt;
    };

    /// The server adds the row policy of the table to each `read` node, so a document does not have it. This is right only
    /// when the read of the plan has the same policy inside. It can have another one, or none: a storage that cannot
    /// filter has the policy in a step above the read, a view can read as another user, and a materialized view and an
    /// `Alias` table have policies of their own.
    void checkRowPolicyOfRead(const SelectQueryInfo & query_info, const ContextPtr & context_of_read, const IStorage & storage) const
    {
        const auto expression_of = [](const RowPolicyFilterPtr & policy)
        {
            return policy ? policy->expression->formatWithSecretsOneLine() : String{};
        };

        const String added_by_import = expression_of(getEffectiveRowPolicyFilter(storage, context));
        String inside_read;
        if (query_info.row_level_filter)
        {
            const auto * table = query_info.table_expression ? query_info.table_expression->as<TableNode>() : nullptr;
            if (table)
                inside_read = expression_of(getEffectiveRowPolicyFilter(*table->getStorage(), table->getStorageID(), context_of_read));
            if (inside_read.empty())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: the row policy in the read of the table {} has no form in a plan document",
                    storage.getStorageID().getNameForLogs());
        }

        if (inside_read != added_by_import)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: `RUN PLAN` would not apply the row policies to the table {} in the same way as this query",
                storage.getStorageID().getNameForLogs());

        /// The same policy can give other rows to another user: it can call a function such as `currentRoles`.
        const bool is_read_as_this_user = context_of_read->getUserID() == context->getUserID()
            && context_of_read->getCurrentRoles() == context->getCurrentRoles()
            && context_of_read->getEnabledRoles() == context->getEnabledRoles();
        if (!inside_read.empty() && !is_read_as_this_user)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a view reads the table {} as another user or with other roles, and the table has a row policy. "
                "`RUN PLAN` reads the table as the user who runs it, so it could return other rows",
                storage.getStorageID().getNameForLogs());
    }

    /// `header` has the columns of the read that the plan above it uses.
    Relation exportRead(const ReadFromMergeTree & read, const Block & header)
    {
        /// A read also samples the table without `SAMPLE` in the query: with `parallel_replicas_count` each replica
        /// reads a part of the values of the sampling key. A `read` node has no form for that.
        const auto & query_info = read.getQueryInfo();
        if (read.isQueryWithSampling() && !query_info.getSampleSizeRatio())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a read that samples the table for `parallel_replicas_count` has no form in a plan document");
        if (&read.getStorageSnapshot()->storage != &read.getMergeTreeData())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: a read from a projection has no form in a plan document");
        checkRowPolicyOfRead(query_info, read.getContext(), read.getMergeTreeData());

        const auto prewhere = read.getPrewhereInfo();
        if (read.isQueryWithFinal() && prewhere && !usesOnlySortingKeyColumns(*prewhere, read))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a read with `FINAL` and a `PREWHERE` over columns that are not in the sorting key of the table "
                "has no form in a plan document");

        /// The optimizer makes one part of the rows for each node of the cluster, or one part with all rows that
        /// every node reads.
        const size_t parts_of_rows = read.getDistributedReadBucketCount();
        const auto mode = parts_of_rows == 0 ? PlanDocument::ReadMode::Single
            : (parts_of_rows == 1 ? PlanDocument::ReadMode::Replicated : PlanDocument::ReadMode::Parallel);

        return exportReadOfTable(read.getStorageID(), prewhere, header,
            ReadModifiers{
                .is_final = read.isQueryWithFinal(),
                .mode = mode,
                .sample = query_info.getSampleSizeRatio(),
                .sample_offset = query_info.getSampleOffsetRatio()});
    }

    /// A `read` node applies its condition to the rows that `FINAL` returns, and `PREWHERE` drops rows before `FINAL`
    /// chooses among the rows of one sorting key. The two give the same rows when all rows of a sorting key have the
    /// same values of the columns of the condition, so the condition drops all of them or none.
    static bool usesOnlySortingKeyColumns(const PrewhereInfo & prewhere, const ReadFromMergeTree & read)
    {
        const auto sorting_key_columns = read.getStorageMetadata()->getSortingKeyColumns();
        for (const auto * input : prewhere.prewhere_actions.getInputs())
            if (std::ranges::find(sorting_key_columns, input->result_name) == sorting_key_columns.end())
                return false;
        return true;
    }

    /// The read of a table that is not a `MergeTree` table: a `Memory` table, a system table and others. The step
    /// knows its table, and the `read` node of the table gives the same step again.
    Relation exportReadOfOtherTable(const IQueryPlanStep & step, const IStorage & storage)
    {
        const auto table = storage.getStorageID();
        if (table.database_name == ITableFunction::getDatabaseName())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a read from the table function `{}` has no form in a plan document", table.table_name);
        if (table.database_name == DatabaseCatalog::TEMPORARY_DATABASE)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: a read from a temporary table has no form in a plan document");
        if (const auto * read_from_merge = typeid_cast<const ReadFromMerge *>(&step); read_from_merge && read_from_merge->hasPushedDownFilters())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a filter inside the read of the `Merge` table {} has no form in a plan document. "
                "Set `query_plan_filter_push_down = 0` to keep the filter above the read", table.getNameForLogs());

        const auto * source = dynamic_cast<const SourceStepWithFilter *>(&step);
        const auto & query_info = source ? source->getQueryInfo() : typeid_cast<const ReadFromStorageStep &>(step).getQueryInfo();
        checkRowPolicyOfRead(query_info, source ? source->getContext() : typeid_cast<const ReadFromStorageStep &>(step).getContext(), storage);
        if (query_info.getSampleSizeRatio())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a read with `SAMPLE` from the table {}, which is not a `MergeTree` table, has no form in a plan "
                "document", table.getNameForLogs());
        if (query_info.isStream())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: a read of a stream has no form in a plan document");

        /// A `read` node applies its condition after `FINAL`, see `usesOnlySortingKeyColumns`.
        const auto prewhere = source ? source->getPrewhereInfo() : nullptr;
        if (query_info.isFinal() && prewhere)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a read with `FINAL` and `PREWHERE` from the table {} has no form in a plan document",
                table.getNameForLogs());

        return exportReadOfTable(table, prewhere, *step.getOutputHeader(), ReadModifiers{.is_final = query_info.isFinal()});
    }

    Relation exportReadOfTable(const StorageID & table, const PrewhereInfoPtr & prewhere, const Block & header, ReadModifiers modifiers)
    {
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
        node.table = table.getFullTableName();
        node.columns = table_columns;
        node.read_mode = modifiers.mode;
        node.is_final = modifiers.is_final;
        if (modifiers.sample)
            node.sample = ASTSampleRatio::toString(*modifiers.sample);
        if (modifiers.sample_offset)
            node.sample_offset = ASTSampleRatio::toString(*modifiers.sample_offset);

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

    /// The names for the columns of `header` that the step of a filter computes. When the condition uses the value of
    /// such a column, the node of the filter gives it this name and returns it, so it is computed one time.
    NamesOfValues namesOfComputedColumns(const ActionsDAG & dag, const Block & header, const Relation & input)
    {
        NamesOfValues result;
        for (const auto & column : header)
        {
            const auto * output = dag.tryFindInOutputs(column.name);
            if (!output)
                continue;
            const auto & node = withoutAliases(*output);
            if (node.type != ActionsDAG::ActionType::FUNCTION || (node.column && isColumnConst(*node.column)))
                continue;

            /// In the condition, a name of a column is this column.
            const auto & name = names.get(column.name);
            const bool is_other_column = columns_of_tables.contains(name) || std::ranges::contains(input.columns, name)
                || std::ranges::contains(result | std::views::values, name);
            if (!is_other_column)
                result.emplace(&node, name);
        }
        return result;
    }

    /// The step of a filter computes its columns on all rows of its input. The document computes the ones that the
    /// condition does not use in a node above the filter, on the rows that pass. A function whose result depends on more
    /// than its arguments, such as `rowNumberInBlock`, would give other values there, so a plan with such a column has no
    /// document. `computed_by_filter` are the values that the node of the filter returns.
    static void checkColumnsCanBeComputedAfterFilter(
        const ActionsDAG & dag, const Block & header, const NamesOfValues & computed_by_filter)
    {
        VectorWithMemoryTracking<const ActionsDAG::Node *> nodes_to_check;
        for (const auto * output : dag.getOutputs())
            if (header.has(output->result_name))
                nodes_to_check.push_back(output);

        SetWithMemoryTracking<const ActionsDAG::Node *> checked;
        while (!nodes_to_check.empty())
        {
            const auto * node = nodes_to_check.back();
            nodes_to_check.pop_back();
            if (computed_by_filter.contains(node) || !checked.insert(node).second)
                continue;

            const bool is_function = node->type == ActionsDAG::ActionType::FUNCTION && node->function_base;
            if (is_function && (!node->function_base->isDeterministicInScopeOfQuery() || node->function_base->isStateful()))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: a filter of the plan returns a column that the function `{}` makes. The plan computes the "
                    "column before the filter removes rows, and a plan document computes it after that, which gives other values",
                    node->function_base->getName());

            nodes_to_check.insert(nodes_to_check.end(), node->children.begin(), node->children.end());
        }
    }

    /// A filter by the output `filter_column` of `dag`, which returns the columns of `header`.
    Relation exportFilter(const ActionsDAG & dag, const String & filter_column, const Block & header, Relation input)
    {
        const auto * condition_node = dag.tryFindInOutputs(filter_column);
        if (!condition_node)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The filter column '{}' is not an output of its expression", filter_column);

        VectorWithMemoryTracking<const ActionsDAG::Node *> conjuncts;
        collectConjuncts(*condition_node, conjuncts);
        const bool has_conditions_of_the_server = std::ranges::any_of(conjuncts, [](const ActionsDAG::Node * conjunct)
        {
            return isTopKFilter(*conjunct) || isImpliedIndexHint(*conjunct);
        });

        auto condition_writer = makeWriter(input.columns, input.node);
        condition_writer.setNamesToGive(namesOfComputedColumns(dag, header, input));
        String condition;
        if (has_conditions_of_the_server)
        {
            /// The server makes these conditions again at import, so the document has only the other ones.
            ASTs other_conditions;
            for (const auto * conjunct : conjuncts)
                if (!isTopKFilter(*conjunct) && !isImpliedIndexHint(*conjunct))
                    other_conditions.push_back(condition_writer.write(*conjunct));
            if (!other_conditions.empty())
                condition = conditionText(makeConjunction(std::move(other_conditions)));
        }
        else
            condition = conditionText(condition_writer.write(*condition_node));
        const auto sets = positionsOfSets(condition_writer);
        const auto & computed_by_filter = condition_writer.getGivenNames();
        const auto & computed_columns = condition_writer.getNamesInText();
        checkColumnsCanBeComputedAfterFilter(dag, header, computed_by_filter);

        /// The value of a function such as `rowNumberInBlock` or `blockSize` depends on the rows that it sees, which must be
        /// only the rows that passed the filters below it. So two filters do not become one condition if one of them has
        /// such a function.
        const bool depends_on_other_rows = dag.hasNonDeterministicOrStatefulFunctions();
        const bool can_join_condition_of_read = document.nodes[input.node].condition.empty()
            || (!depends_on_other_rows && !reads_whose_condition_depends_on_other_rows.contains(input.node));

        Relation filtered = input;
        if (document.nodes[input.node].kind == NodeKind::Read && !hasSeveralUses(input.node) && can_join_condition_of_read)
        {
            /// The condition goes to the `read` node, so that the read can use it for the indexes of the table. A
            /// `read` node with several uses keeps all its rows: the condition of one use gets its own `filter` node.
            auto & read = document.nodes[input.node];
            if (!condition.empty())
                read.condition = read.condition.empty() ? condition : fmt::format("({}) AND ({})", read.condition, condition);
            read.columns.insert(read.columns.end(), computed_columns.begin(), computed_columns.end());
            if (depends_on_other_rows)
                reads_whose_condition_depends_on_other_rows.insert(input.node);
            for (const size_t set : sets)
                if (std::ranges::find(read.sets, set) == read.sets.end())
                    read.sets.push_back(set);
        }
        else if (!condition.empty())
        {
            auto & node = addNode(NodeKind::Filter, "filter", {input.node});
            node.condition = condition;
            node.sets = sets;
            filtered.node = document.nodes.size() - 1;
            if (!computed_columns.empty())
            {
                node.columns = input.columns;
                node.columns.insert(node.columns.end(), computed_columns.begin(), computed_columns.end());
            }
        }
        filtered.columns.insert(filtered.columns.end(), computed_columns.begin(), computed_columns.end());

        return exportColumns(dag, header, std::move(filtered), computed_by_filter);
    }

    /// Without the parentheses, a name of the whole condition would not be a part of the expression.
    static String conditionText(const ASTPtr & condition)
    {
        const auto text = formatExpression(condition);
        return condition->tryGetAlias().empty() ? text : fmt::format("({})", text);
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
                return "cross";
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
            case JoinStrictness::Asof: return "asof";
            case JoinStrictness::RightAny:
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

    /// The algorithm that the plan names for the join, or an empty text when the server that runs the document chooses it.
    /// It can change the result: a merge join finds a match for two `NaN` with different bits, and a hash join does not.
    static String joinAlgorithmText(const JoinStepLogical & join)
    {
        const auto & join_operator = join.getJoinOperator();
        /// The join that the planner makes for `INTERSECT DISTINCT` or `EXCEPT DISTINCT` always has this algorithm.
        if (join_operator.set_operation != JoinSetOperation::None)
            return "hash";
        if (isCrossOrComma(join_operator.kind))
            return {};
        if (const auto planned_algorithm = join.getPlannedAlgorithm())
            return SettingFieldJoinAlgorithm(*planned_algorithm).toString();

        const auto & join_settings = join.getJoinSettings();
        if (join_settings.hasDefaultJoinAlgorithms())
            return {};
        /// `hash` and `parallel_hash` are one algorithm, so a list can have it two times.
        std::vector<JoinAlgorithm> algorithms;
        for (const auto algorithm : join_settings.join_algorithms)
            if (!std::ranges::contains(algorithms, algorithm))
                algorithms.push_back(algorithm);
        return SettingFieldJoinAlgorithm(std::move(algorithms)).toString();
    }

    /// A join computes some of its result columns from one input before it looks for matches: a cast of a `USING` key, or
    /// `toNullable` for `join_use_nulls`. A row without a match gets the default of the type of such a value, for example
    /// `NULL`. After the join, the expression would get the default of the column of the input, for example `0`. So a
    /// `project` node computes these values below the join. `computed_values` gets their names.
    Relation exportValuesBeforeJoin(
        const JoinStepLogical & join, JoinTableSide side, Relation input, NamesOfValues & computed_values)
    {
        const auto kind = join.getJoinOperator().kind;
        const bool can_have_no_match = side == JoinTableSide::Left ? isRightOrFull(kind) : isLeftOrFull(kind);
        if (!can_have_no_match)
            return input;

        auto writer = makeWriter(input.columns, input.node);
        Names expressions;
        Names result_columns = input.columns;
        for (const auto * action : join.getActionsAfterJoin())
        {
            const auto & value = withoutAliases(*action);
            const JoinActionRef value_ref(&value, join.getExpressionActions());
            const bool is_of_side = side == JoinTableSide::Left ? value_ref.fromLeft() : value_ref.fromRight();
            if (!is_of_side || value.type == ActionsDAG::ActionType::INPUT || computed_values.contains(&value))
                continue;

            const auto & name = names.get(value.result_name);
            expressions.push_back(fmt::format("{} AS {}", formatExpression(writer.write(value)), identifierText(name)));
            result_columns.push_back(name);
            computed_values.emplace(&value, name);
        }
        if (expressions.empty())
            return input;

        auto columns_of_input = input.columns | std::views::transform([](const auto & name) { return identifierText(name); });
        expressions.insert(expressions.begin(), columns_of_input.begin(), columns_of_input.end());
        auto project = addProject(input, std::move(expressions), std::move(result_columns));
        document.nodes[project.node].sets = positionsOfSets(writer);
        return project;
    }

    static String joinSetOperationName(JoinSetOperation set_operation)
    {
        switch (set_operation)
        {
            case JoinSetOperation::None: return {};
            case JoinSetOperation::IntersectDistinct: return "intersect";
            case JoinSetOperation::ExceptDistinct: return "except";
        }
    }

    Relation exportJoin(const JoinStepLogical & join, Relation left, Relation right)
    {
        const auto & join_operator = join.getJoinOperator();
        if (join_operator.locality == JoinLocality::Global)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: a `GLOBAL` join has no form in a plan document");
        auto kind = joinKindName(join_operator.kind);
        const auto strictness = joinStrictnessName(join_operator.strictness);
        /// An inner join without a condition returns each pair of rows, as a cross join does.
        const bool has_no_conditions = join_operator.expression.empty() && join_operator.residual_filter.empty();
        if (has_no_conditions && kind == "inner" && strictness == "all")
            kind = "cross";
        if (has_no_conditions && kind != "cross")
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a {} join without a condition has no form in a plan document", kind);

        NamesOfValues computed_values;
        left = exportValuesBeforeJoin(join, JoinTableSide::Left, std::move(left), computed_values);
        right = exportValuesBeforeJoin(join, JoinTableSide::Right, std::move(right), computed_values);

        Names all_columns = left.columns;
        all_columns.insert(all_columns.end(), right.columns.begin(), right.columns.end());
        checkNoSameNames(all_columns, "the inputs of a join");
        auto condition_writer = makeWriter(all_columns);

        /// A condition after an inner join removes the same rows as the same condition in `ON`. After another join
        /// it also removes the rows that the join made for the rows without a match, so it stays a filter.
        auto conditions = writeConditions(condition_writer, join_operator.expression);
        condition_writer.setGivenNames(computed_values);
        ASTs conditions_after_join = writeConditions(condition_writer, join_operator.residual_filter);
        checkHasNoSets(condition_writer, "a condition of a join");
        if (kind == "inner" && strictness == "all")
        {
            conditions.insert(conditions.end(), conditions_after_join.begin(), conditions_after_join.end());
            conditions_after_join.clear();
        }
        if (kind == "cross" && !conditions.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A cross join of the plan has a condition");

        auto & node = addNode(NodeKind::Join, "join", {left.node, right.node});
        node.join_kind = kind;
        node.join_strictness = strictness;
        if (!conditions.empty())
            node.condition = formatExpression(makeConjunction(std::move(conditions)));
        node.join_algorithm = joinAlgorithmText(join);
        node.join_set_operation = joinSetOperationName(join_operator.set_operation);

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

        return exportColumns(join.getActionsDAG(), *join.getOutputHeader(), std::move(joined), std::move(computed_values));
    }

    /// The call of an aggregate or window function over the columns of the input, with the name of its result.
    String functionText(
        const String & function_name, const Names & arguments, const Array & parameters, const String & result_name, const Relation & input)
    {
        const NameSet available(input.columns.begin(), input.columns.end());

        auto function = makeASTFunction(function_name);
        for (const auto & argument : arguments)
        {
            const auto & name = names.get(argument);
            if (!available.contains(name))
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The argument '{}' of the function '{}' is not a column of its input", argument, function_name);
            function->arguments->children.push_back(make_intrusive<ASTIdentifier>(name));
        }

        if (!parameters.empty())
        {
            function->parameters = parametersToAST(parameters, context);
            function->children.push_back(function->parameters);
        }

        return fmt::format("{} AS {}", formatExpression(function), identifierText(names.get(result_name)));
    }

    Relation exportAggregating(const AggregatingStep & aggregating, Relation input)
    {
        const auto & description = aggregating.getDescription();
        if (description.overflow_row)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: an aggregation `WITH TOTALS` has no form in a plan document");
        if (description.only_merge)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: an aggregation that only merges states has no form in a plan document");
        /// The planner removes constant keys, and without rows such an aggregation returns no row. An `aggregate` node without
        /// keys would return one row.
        const bool has_only_constant_keys = description.keys.empty()
            && aggregating.getSettings().empty_result_for_aggregation_by_empty_set
            && !context->getSettingsRef()[Setting::empty_result_for_aggregation_by_empty_set];
        if (has_only_constant_keys)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a `GROUP BY` with only constant keys has no form in a plan document");

        Names keys;
        Names result_columns;
        for (const auto & key : aggregating.getKeyNames())
        {
            const auto & name = names.get(key);
            keys.push_back(identifierText(name));
            result_columns.push_back(name);
        }

        Names aggregates;
        for (const auto & aggregate : aggregating.getAggregateDescriptions())
        {
            aggregates.push_back(functionText(
                aggregate.function->getName(), aggregate.argument_names, aggregate.parameters, aggregate.column_name, input));
            result_columns.push_back(names.get(aggregate.column_name));
        }

        auto & node = addNode(NodeKind::Aggregate, "aggregate", {input.node});
        node.keys = std::move(keys);
        node.aggregates = std::move(aggregates);
        node.phase = aggregating.isFinal() ? PlanDocument::Phase::Single : PlanDocument::Phase::Partial;
        for (const auto & set : aggregating.getGroupingSetsParamsList())
        {
            auto & keys_of_set = node.grouping_sets.emplace_back();
            for (const auto & key : set.used_keys)
                keys_of_set.push_back(identifierText(names.get(key)));
        }
        /// Without grouping sets the step makes no row that does not group by one of its keys.
        node.use_nulls = aggregating.isGroupingSets() && aggregating.isGroupByUseNulls();
        return Relation{.node = document.nodes.size() - 1, .columns = std::move(result_columns)};
    }

    static bool isPartial(const Node & node, NodeKind kind)
    {
        return node.kind == kind && node.phase == PlanDocument::Phase::Partial;
    }

    /// The node of `relation`, or the node below the exchanges when it is an exchange.
    [[nodiscard]] const Node & operatorBelowExchanges(const Relation & relation) const
    {
        return document.nodes[positionBelowExchanges(relation.node)];
    }

    /// The `final` node takes its fields from the `partial` node below `input`, with only exchanges between them.
    void checkIsAbovePartialAggregate(const Relation & input) const
    {
        const auto & node = operatorBelowExchanges(input);
        if (!isPartial(node, NodeKind::Aggregate))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a merge of aggregation states must have the aggregation that makes the states below it, with only "
                "exchanges between them, but the plan has other steps there (document node '{}')", node.id);
    }

    Relation exportMergingAggregated(const MergingAggregatedStep & merging, Relation input)
    {
        if (!merging.isFinal())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a merge of aggregation states that returns states has no form in a plan document");

        checkIsAbovePartialAggregate(input);
        auto & node = addNode(NodeKind::Aggregate, "aggregate", {input.node});
        node.phase = PlanDocument::Phase::Final;
        return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
    }

    String sortElementText(const SortColumnDescription & element, const Relation & input)
    {
        auto text = orderElementText(element);
        if (std::ranges::find(input.columns, names.get(element.column_name)) == input.columns.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The sort column '{}' is not a column of the input of the sort", element.column_name);
        return text;
    }

    /// An element of an order of the rows. Its column can be one that the plan removed after the sort.
    String orderElementText(const SortColumnDescription & element)
    {
        if (element.collator)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: a sort with a collation has no form in a plan document");

        /// `NULL` values are last when nothing is written, in both directions.
        String text = identifierText(names.get(element.column_name)) + (element.direction > 0 ? " ASC" : " DESC");
        if (element.nulls_direction != element.direction)
            text += " NULLS FIRST";
        return text;
    }

    Relation exportSorting(const SortingStep & sorting, Relation input)
    {
        if (sorting.getType() == SortingStep::Type::PartitionedFinishSorting)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a sort of each partition on its own has no form in a plan document");

        /// The sort for a merge join gives the rows to a fixed number of threads, the same for the two inputs of the join.
        if (sorting.hasPartitions() && (sorting.isSortingForMergeJoin() || sorting.getScatterPartitions() != 0))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a sort that gives the rows to threads by the keys of a merge join has no form in a plan document");

        Names sort_by;
        for (const auto & element : sorting.getSortDescription())
            sort_by.push_back(sortElementText(element, input));

        Names partition_by;
        for (const auto & element : sorting.getPartitionByDescription())
            partition_by.push_back(identifierText(names.get(element.column_name)));

        auto & node = addNode(NodeKind::Sort, "sort", {input.node});
        node.sort_by = std::move(sort_by);
        node.keys = std::move(partition_by);
        if (sorting.getLimit() > 0)
            node.limit = sorting.getLimit();

        /// The sort of each node for a sort with a limit in two phases. The limit above the exchange that merges the
        /// sorted rows of the nodes becomes the final node.
        if (sorting.isPartialTopN())
        {
            node.phase = PlanDocument::Phase::Partial;
            ++partial_sorts_without_final;
        }
        return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
    }

    [[nodiscard]] String fillBoundText(const Field & value, const DataTypePtr & type) const
    {
        return formatExpression(constantToAST(ConstantValue(value, type), context));
    }

    /// The text of the step or of the staleness of a `WITH FILL` clause: a number, or an interval of time.
    static String fillStepText(const Field & value, const std::optional<IntervalKind> & interval_kind)
    {
        const String number = applyVisitor(FieldVisitorToString(), value);
        return interval_kind ? fmt::format("INTERVAL {} {}", number, interval_kind->toKeyword()) : number;
    }

    [[nodiscard]] String fillClauseText(const SortColumnDescription & element) const
    {
        const auto & fill = element.fill_description;
        String text = " WITH FILL";
        if (!fill.fill_from.isNull())
            text += " FROM " + fillBoundText(fill.fill_from, fill.fill_from_type);
        if (!fill.fill_to.isNull())
            text += " TO " + fillBoundText(fill.fill_to, fill.fill_to_type);

        /// The step of a clause that names no step: one in the direction of the sort.
        const bool is_default_step = !fill.step_kind && fill.fill_step == Field(static_cast<Int64>(element.direction));
        if (!is_default_step)
            text += " STEP " + fillStepText(fill.fill_step, fill.step_kind);
        if (!fill.fill_staleness.isNull())
            text += " STALENESS " + fillStepText(fill.fill_staleness, fill.staleness_kind);
        return text;
    }

    /// The step adds rows between the rows of its input, which come in the order of the elements of the step.
    Relation exportFilling(const FillingStep & filling, Relation input)
    {
        if (filling.getInterpolateDescription())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Plan document: `INTERPOLATE` has no form in a plan document");

        Names sort_by;
        for (const auto & element : filling.getSortDescription())
            sort_by.push_back(sortElementText(element, input) + (element.with_fill ? fillClauseText(element) : ""));

        auto & node = addNode(NodeKind::Fill, "fill", {input.node});
        node.sort_by = std::move(sort_by);
        return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
    }

    Relation exportWindow(const WindowStep & window, Relation input)
    {
        const auto & description = window.getWindowDescription();

        Names partition_by;
        for (const auto & element : description.partition_by)
        {
            const auto & name = names.get(element.column_name);
            if (std::ranges::find(input.columns, name) == input.columns.end())
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The partition column '{}' of a window is not a column of its input", element.column_name);
            partition_by.push_back(identifierText(name));
        }

        Names order_by;
        for (const auto & element : description.order_by)
            order_by.push_back(sortElementText(element, input));

        Names functions;
        Names result_columns = input.columns;
        for (const auto & window_function : window.getWindowFunctions())
        {
            functions.push_back(functionText(
                window_function.getFunctionName(), window_function.argument_names, window_function.function_parameters,
                window_function.column_name, input));
            result_columns.push_back(names.get(window_function.column_name));
        }

        auto & node = addNode(NodeKind::Window, "window", {input.node});
        node.keys = std::move(partition_by);
        node.sort_by = std::move(order_by);
        if (!description.frame.is_default)
            node.frame = description.frame.toString();
        node.aggregates = std::move(functions);
        return Relation{.node = document.nodes.size() - 1, .columns = std::move(result_columns)};
    }

    /// A node that returns `columns` in this order: the `project` node `relation` when it does, or a new `project` node.
    Relation withColumnsInOrder(const Relation & relation, const Names & columns)
    {
        if (document.nodes[relation.node].kind == NodeKind::Project && relation.columns == columns)
            return relation;

        const NameSet available(relation.columns.begin(), relation.columns.end());
        Names expressions;
        for (const auto & column : columns)
        {
            if (!available.contains(column))
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The node '{}' of the plan document does not return the column '{}', which the step of the plan returns",
                    document.nodes[relation.node].id, column);
            expressions.push_back(identifierText(column));
        }
        return addProject(relation, std::move(expressions), columns);
    }

    /// A `union`, `intersect` or `except` node finds the columns of its inputs by their position, so each input has its
    /// columns in the order of the step's header. Returns the nodes of the inputs, and the columns of the first input
    /// in `result_columns`.
    VectorWithMemoryTracking<size_t> inputsWithColumnsInOrder(
        const SharedHeaders & headers, const VectorWithMemoryTracking<Relation> & inputs, Names & result_columns)
    {
        VectorWithMemoryTracking<size_t> input_nodes;
        for (size_t position = 0; position < inputs.size(); ++position)
        {
            auto columns = namesOf(*headers[position]);
            if (columns.size() != headers[position]->columns())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Plan document: an input of a set operation that has one column two times has no form in a plan document");

            input_nodes.push_back(withColumnsInOrder(inputs[position], columns).node);
            if (position == 0)
                result_columns = std::move(columns);
        }
        return input_nodes;
    }

    Relation exportUnion(const UnionStep & union_step, VectorWithMemoryTracking<Relation> inputs)
    {
        /// The server also makes unions of its own, for example of the parts of one aggregation.
        if (!union_step.isUnionOfQuery())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: a union that is not a `UNION ALL` of the query has no form in a plan document");

        Names result_columns;
        auto input_nodes = inputsWithColumnsInOrder(union_step.getInputHeaders(), inputs, result_columns);
        addNode(NodeKind::Union, "union", std::move(input_nodes));
        return Relation{.node = document.nodes.size() - 1, .columns = std::move(result_columns)};
    }

    Relation exportIntersectOrExcept(const IntersectOrExceptStep & step, VectorWithMemoryTracking<Relation> inputs)
    {
        if (inputs.size() != 2)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: an `INTERSECT` or `EXCEPT` step with {} inputs has no form in a plan document", inputs.size());

        using Operator = IntersectOrExceptStep::Operator;
        const auto operation = step.getOperator();
        const bool is_intersect = operation == Operator::INTERSECT_ALL || operation == Operator::INTERSECT_DISTINCT;
        const bool is_distinct = operation == Operator::INTERSECT_DISTINCT || operation == Operator::EXCEPT_DISTINCT;

        Names result_columns;
        auto input_nodes = inputsWithColumnsInOrder(step.getInputHeaders(), inputs, result_columns);
        auto & node = is_intersect
            ? addNode(NodeKind::Intersect, "intersect", std::move(input_nodes))
            : addNode(NodeKind::Except, "except", std::move(input_nodes));
        node.is_distinct = is_distinct;

        /// This step leaves equal rows, and the `DISTINCT` step above it removes them. The node is both steps.
        const size_t position = document.nodes.size() - 1;
        if (is_distinct)
            set_operations_without_distinct.insert(position);
        return Relation{.node = position, .columns = std::move(result_columns)};
    }

    /// `sorting_below` is the step directly below the limit, when it is a sort.
    Relation exportLimit(const LimitStep & limit, Relation input, const SortingStep * sorting_below)
    {
        /// A limit `WITH TIES` is a node of its own: it has the columns to compare, and the plan can have steps
        /// between it and the sort.
        if (limit.withTies())
        {
            Names sorted_by;
            for (const auto & element : limit.getTiesDescription())
                sorted_by.push_back(sortElementText(element, input));

            auto & node = addNode(NodeKind::Limit, "limit", {input.node});
            node.limit = limit.getLimit();
            node.offset = limit.getOffset();
            node.sort_by = std::move(sorted_by);
            return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
        }

        /// A `sort` node with a limit returns the first rows only, so the same limit above it changes nothing.
        auto & input_node = document.nodes[input.node];
        const auto limit_of_sort = input_node.phase == PlanDocument::Phase::Final
            ? document.nodes[positionBelowExchanges(input_node.inputs.front())].limit : input_node.limit;
        if (input_node.kind == NodeKind::Sort && limit.getOffset() == 0 && limit_of_sort == limit.getLimit())
            return input;

        /// The sort and the limit of `ORDER BY ... LIMIT ... OFFSET ...`: the sort keeps the rows to skip and the rows
        /// to return, and the limit skips the first of them. Both are one `sort` node with a limit and an offset. The
        /// node is the node of the sort step directly below, so no other step reads its rows.
        const bool is_node_of_sorting_below = sorting_below && sorting_below->getLimit() != 0 && input_node.kind == NodeKind::Sort
            && input_node.phase == PlanDocument::Phase::Single && input_node.offset == 0
            && input_node.limit == sorting_below->getLimit() && !hasSeveralUses(input.node);
        const bool skips_first_rows_of_sort = limit.getOffset() != 0 && sorting_below && sorting_below->getLimit() >= limit.getOffset()
            && sorting_below->getLimit() - limit.getOffset() == limit.getLimit();
        if (is_node_of_sorting_below && skips_first_rows_of_sort)
        {
            input_node.limit = limit.getLimit();
            input_node.offset = limit.getOffset();
            return input;
        }

        /// The limit above the exchange that merges the sorted rows of the nodes is the final phase of the sort.
        const auto & partial_sort = operatorBelowExchanges(input);
        const bool is_final_phase_of_sort = input_node.kind == NodeKind::Exchange && isPartial(partial_sort, NodeKind::Sort)
            && limit.getOffset() == 0 && partial_sort.limit == limit.getLimit();
        if (is_final_phase_of_sort)
        {
            auto & node = addNode(NodeKind::Sort, "sort", {input.node});
            node.phase = PlanDocument::Phase::Final;
            --partial_sorts_without_final;
            return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
        }

        auto & node = addNode(NodeKind::Limit, "limit", {input.node});
        node.limit = limit.getLimit();
        node.offset = limit.getOffset();
        return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
    }

    /// `OFFSET` without `LIMIT` is a `limit` node with only an offset.
    Relation exportOffset(const OffsetStep & offset, Relation input)
    {
        if (offset.getOffset() == 0)
            return input;

        auto & node = addNode(NodeKind::Limit, "limit", {input.node});
        node.offset = offset.getOffset();
        return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
    }

    Relation exportLimitBy(const LimitByStep & limit_by, Relation input)
    {
        auto keys = columnNames(limit_by.getColumns(), input, "a `LIMIT BY`");
        auto & node = addNode(NodeKind::LimitBy, "limit_by", {input.node});
        node.keys = std::move(keys);
        node.limit = limit_by.getGroupLength();
        node.offset = limit_by.getGroupOffset();
        return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
    }

    Relation exportArrayJoin(const ArrayJoinStep & array_join, Relation input)
    {
        if (array_join.isUnaligned())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: an `ARRAY JOIN` of arrays with different sizes has no form in a plan document");
        if (array_join.hasElementFilter())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: an `ARRAY JOIN` step with a filter of the elements has no form in a plan document");

        /// The node returns the elements also when the step does not.
        for (const auto & column : array_join.getColumns())
            if (const auto * array = typeid_cast<const DataTypeArray *>(array_join.getInputHeaders().front()->getByName(column).type.get()))
                checkNodeCanReturnColumn(column, array->getNestedType());

        auto columns = columnNames(array_join.getColumns(), input, "an `ARRAY JOIN`");
        input = withArraysOfSizes(array_join, std::move(input));

        /// The step puts the elements in the place of the arrays, so the columns keep their names.
        auto & node = addNode(NodeKind::ArrayJoin, "array_join", {input.node});
        node.columns = std::move(columns);
        node.is_left = array_join.isLeft();
        return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
    }

    /// When the query uses no element of an array, the step can get the size of the array in its place. The node needs
    /// arrays, so a `project` node makes arrays of these sizes.
    Relation withArraysOfSizes(const ArrayJoinStep & array_join, Relation input)
    {
        NameSet columns_with_sizes;
        for (const auto & column : array_join.getColumnsWithOnlySizes())
            if (isUInt64(array_join.getInputHeaders().front()->getByName(column).type))
                columns_with_sizes.insert(names.get(column));
        if (columns_with_sizes.empty())
            return input;

        Names expressions;
        for (const auto & name : input.columns)
        {
            const auto identifier = identifierText(name);
            expressions.push_back(
                columns_with_sizes.contains(name) ? fmt::format("arrayWithConstant({}, 0) AS {}", identifier, identifier) : identifier);
        }
        return addProject(input, std::move(expressions), input.columns);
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

        const bool is_partial = distinct.isPreliminary();
        if (!is_partial && set_operations_without_distinct.erase(input.node) != 0)
            return input;

        /// The planner puts the two steps of a `DISTINCT` one above the other. Together they are a node without a phase.
        if (!is_partial && isPartial(document.nodes[input.node], NodeKind::Distinct) && !hasSeveralUses(input.node))
        {
            document.nodes[input.node].phase = PlanDocument::Phase::Single;
            return input;
        }

        auto & node = addNode(NodeKind::Distinct, "distinct", {input.node});
        node.phase = is_partial ? PlanDocument::Phase::Partial : PlanDocument::Phase::Single;
        return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
    }

    /// The names that the document has for the columns of its input which the step `step_description` names.
    Names columnNames(const Names & plan_columns, const Relation & input, const char * step_description)
    {
        Names result;
        for (const auto & plan_column : plan_columns)
        {
            const auto & name = names.get(plan_column);
            if (std::ranges::find(input.columns, name) == input.columns.end())
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The column '{}' of {} is not a column of its input", plan_column, step_description);
            result.push_back(name);
        }
        return result;
    }

    Relation exportExchange(const LogicalExchangeStep & exchange, Relation input)
    {
        /// For a sort with a limit in two phases the exchange merges sorted rows: there the order of the rows is the
        /// order of the partial `sort` node below the exchange, so the document does not repeat it. In other places a
        /// gather that merges sorted rows names their order.
        const bool merges_sorted_rows = exchange.getMaintainSortDescription().has_value();
        const bool is_above_partial_sort = isPartial(document.nodes[input.node], NodeKind::Sort);
        const bool is_gather = typeid_cast<const GatherExchangeStep *>(&exchange) != nullptr;
        if (merges_sorted_rows && !is_above_partial_sort && !is_gather)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: an exchange that merges sorted rows ({}) has a form in a plan document only when it is a gather",
                exchange.getName());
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
            keys = columnNames(shuffle->getKeys(), input, "an exchange");
        }
        else if (const auto * scatter = typeid_cast<const ScatterExchangeStep *>(&exchange))
        {
            kind = PlanDocument::ExchangeKind::Scatter;
            keys = columnNames(scatter->getKeys(), input, "an exchange");
        }
        else
        {
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Plan document: the exchange {} has no form in a plan document", exchange.getName());
        }

        Names sorted_by;
        if (merges_sorted_rows && !is_above_partial_sort)
            for (const auto & element : *exchange.getMaintainSortDescription())
                sorted_by.push_back(sortElementText(element, input));

        auto & node = addNode(NodeKind::Exchange, "exchange", {input.node});
        node.exchange_kind = kind;
        node.keys = std::move(keys);
        node.sort_by = std::move(sorted_by);
        return Relation{.node = document.nodes.size() - 1, .columns = input.columns};
    }

    const PlansOfSets & plans_of_sets;
    const ContextPtr context;
    const bool can_show_secrets;
    PlanDocument document;
    DocumentNames names;
    /// For the id of the root node of the plan of each set: the position of that node.
    MapWithMemoryTracking<String, size_t> position_of_set;
    /// The id of the root node of the plan of each set that the document has, by the state that the set fills.
    MapWithMemoryTracking<const SetAndKey *, String> id_of_exported_set;
    /// The `read` nodes whose condition has a function such as `rowNumberInBlock`, see `exportFilter`.
    SetWithMemoryTracking<size_t> reads_whose_condition_depends_on_other_rows;
    /// The number of partial `sort` and `distinct` nodes for which the document has no final node yet.
    size_t partial_sorts_without_final = 0;
    /// The positions of the `intersect` and `except` nodes with `DISTINCT` whose `DISTINCT` step is not exported yet.
    SetWithMemoryTracking<size_t> set_operations_without_distinct;
    /// The plan node of the step that saves its rows to a buffer, by the id of the buffer.
    MapWithMemoryTracking<UUID, const QueryPlan::Node *> node_that_saves_rows;
    /// What the document has for the input of such a step, by the plan node of the step.
    MapWithMemoryTracking<const QueryPlan::Node *, Relation> relation_of_saved_input;
    /// The names of all columns of the tables that the plan reads.
    NameSet columns_of_tables;
    /// The positions of the nodes that stand for these inputs, see `hasSeveralUses`.
    SetWithMemoryTracking<size_t> nodes_of_saved_inputs;
};

}

PlanDocument exportPlanDocument(
    const QueryPlan & plan, const PlansOfSets & plans_of_sets, const ContextPtr & context, bool can_show_secrets)
{
    return PlanDocumentExporter(plans_of_sets, context, can_show_secrets).run(plan);
}

namespace
{

constexpr auto settings_without_plan_document_form = std::to_array<std::string_view>(
{
    /// The server adds the runtime filters again when it gets the document. They do not change the costs of a plan.
    "enable_join_runtime_filters",
    "optimize_trivial_count_query",
    "optimize_use_projections",
    "query_plan_optimize_lazy_materialization",
    "query_plan_optimize_lazy_final",
    "cascades_aggregation_pushdown",
    "query_plan_fuse_filter_into_array_join",
    /// The read would return the distances from the index in a column that a read without the index does not fill.
    "query_plan_try_use_vector_search",
    /// The server reads from the text index again when it runs the document.
    "query_plan_direct_read_from_text_index",
});

}

void disablePlanningWithoutPlanDocumentForm(const ContextMutablePtr & context)
{
    for (const auto setting : settings_without_plan_document_form)
        context->setSetting(setting, false);
}

ASTPtr withoutSettingsWithoutPlanDocumentForm(const ASTPtr & query)
{
    auto result = query->clone();
    removeSettingsFromQuery(result, settings_without_plan_document_form);
    return result;
}

}
