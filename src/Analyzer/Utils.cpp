#include <Analyzer/Utils.h>
#include <Formats/FormatSettings.h>

#include <Core/Settings.h>

#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTStreamSettings.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>

#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/parseDateTimeBestEffort.h>

#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeQBit.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/TypeTree.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/validateColumnType.h>

#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/FieldVisitorToString.h>
#include <Common/SipHash.h>
#include <Common/checkStackSize.h>
#include <Common/typeid_cast.h>

#include <base/unit.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <WindowFunctions/WindowFunctionFactory.h>

#include <Functions/DateTimeTransforms.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedWebAssembly.h>

#include <Storages/IStorage.h>
#include <Storages/StorageView.h>

#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <TableFunctions/ITableFunction.h>
#include <Interpreters/castColumn.h>

#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Core/ConstantValue.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>

#include <Analyzer/Resolve/IdentifierResolveScope.h>

#include <algorithm>
#include <ranges>

namespace DB
{
namespace Setting
{
    extern const SettingsDistributedProductMode distributed_product_mode;
    extern const SettingsBool extremes;
    extern const SettingsUInt64 max_result_bytes;
    extern const SettingsUInt64 max_result_rows;
    extern const SettingsBool prefer_global_in_and_join;
    extern const SettingsBool transform_null_in;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int TYPE_MISMATCH;
}

bool isNodePartOfTree(const IQueryTreeNode * node, const IQueryTreeNode * root)
{
    std::vector<const IQueryTreeNode *> nodes_to_process;
    nodes_to_process.push_back(root);

    while (!nodes_to_process.empty())
    {
        const auto * subtree_node = nodes_to_process.back();
        nodes_to_process.pop_back();

        if (subtree_node == node)
            return true;

        for (const auto & child : subtree_node->getChildren())
        {
            if (child)
                nodes_to_process.push_back(child.get());
        }
    }

    return false;
}

bool isStorageUsedInTree(const StoragePtr & storage, const IQueryTreeNode * root)
{
    std::vector<const IQueryTreeNode *> nodes_to_process;
    nodes_to_process.push_back(root);

    while (!nodes_to_process.empty())
    {
        const auto * subtree_node = nodes_to_process.back();
        nodes_to_process.pop_back();

        const auto * table_node = subtree_node->as<TableNode>();
        const auto * table_function_node = subtree_node->as<TableFunctionNode>();

        if (table_node || table_function_node)
        {
            const auto & table_storage = table_node ? table_node->getStorage() : table_function_node->getStorage();
            if (table_storage && table_storage->getStorageID() == storage->getStorageID())
                return true;
        }

        for (const auto & child : subtree_node->getChildren())
        {
            if (child)
                nodes_to_process.push_back(child.get());
        }
    }

    return false;
}

bool isNameOfInFunction(const std::string & function_name)
{
    bool is_special_function_in = function_name == "in" ||
        function_name == "globalIn" ||
        function_name == "notIn" ||
        function_name == "globalNotIn" ||
        function_name == "nullIn" ||
        function_name == "globalNullIn" ||
        function_name == "notNullIn" ||
        function_name == "globalNotNullIn" ||
        function_name == "inIgnoreSet" ||
        function_name == "globalInIgnoreSet" ||
        function_name == "notInIgnoreSet" ||
        function_name == "globalNotInIgnoreSet" ||
        function_name == "nullInIgnoreSet" ||
        function_name == "globalNullInIgnoreSet" ||
        function_name == "notNullInIgnoreSet" ||
        function_name == "globalNotNullInIgnoreSet";

    return is_special_function_in;
}

bool isNameOfLocalInFunction(const std::string & function_name)
{
    bool is_special_function_in = function_name == "in" ||
        function_name == "notIn" ||
        function_name == "nullIn" ||
        function_name == "notNullIn" ||
        function_name == "inIgnoreSet" ||
        function_name == "notInIgnoreSet" ||
        function_name == "nullInIgnoreSet" ||
        function_name == "notNullInIgnoreSet";

    return is_special_function_in;
}

bool isNameOfGlobalInFunction(const std::string & function_name)
{
    bool is_special_function_in = function_name == "globalIn" ||
        function_name == "globalNotIn" ||
        function_name == "globalNullIn" ||
        function_name == "globalNotNullIn" ||
        function_name == "globalInIgnoreSet" ||
        function_name == "globalNotInIgnoreSet" ||
        function_name == "globalNullInIgnoreSet" ||
        function_name == "globalNotNullInIgnoreSet";

    return is_special_function_in;
}

std::string getGlobalInFunctionNameForLocalInFunctionName(const std::string & function_name)
{
    if (function_name == "in")
        return "globalIn";
    if (function_name == "notIn")
        return "globalNotIn";
    if (function_name == "nullIn")
        return "globalNullIn";
    if (function_name == "notNullIn")
        return "globalNotNullIn";
    if (function_name == "inIgnoreSet")
        return "globalInIgnoreSet";
    if (function_name == "notInIgnoreSet")
        return "globalNotInIgnoreSet";
    if (function_name == "nullInIgnoreSet")
        return "globalNullInIgnoreSet";
    if (function_name == "notNullInIgnoreSet")
        return "globalNotNullInIgnoreSet";

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid local IN function name {}", function_name);
}

std::string_view getNullInFunctionName(std::string_view function_name)
{
    if (function_name == "in")
        return "nullIn";
    if (function_name == "notIn")
        return "notNullIn";
    if (function_name == "globalIn")
        return "globalNullIn";
    if (function_name == "globalNotIn")
        return "globalNotNullIn";

    return function_name;
}

std::optional<String> getInFunctionNameForPassCreatedNode(
    const String & in_function_name, const DataTypePtr & left_argument_type, const ContextPtr & context)
{
    if (!context->getSettingsRef()[Setting::transform_null_in])
        return in_function_name;

    const auto null_in_function_name = getNullInFunctionName(in_function_name);
    if (null_in_function_name == in_function_name)
        return in_function_name;

    /// `canContainNull`, not `isNullable`: a `Variant` or `Dynamic` carries NULL via a discriminator
    /// without being wrapped in `Nullable`. `hasDynamicStructure` covers a `Dynamic` nested in a
    /// container, which both names reject alike.
    if (canContainNull(*left_argument_type) || left_argument_type->hasDynamicStructure())
        return {};

    return String(null_in_function_name);
}

void makeUniqueColumnNamesInBlock(Block & block, const NameSet & taken_names)
{
    NameSet block_column_names = taken_names;
    size_t unique_column_name_counter = 1;

    for (auto & column_with_type : block)
    {
        if (block_column_names.insert(column_with_type.name).second)
            continue;

        /// The base name collides with a name we have already kept or produced.
        /// Loop until we find a suffix that is unused anywhere in the block,
        /// including by names we are about to keep and by names we have already
        /// renamed. Register the renamed name to prevent further collisions.
        ///
        /// Example: for input `a, a, a_1`, the second `a` is renamed to `a_1`
        /// and the third column (`a_1`) is renamed to `a_2`, instead of leaving
        /// the block with two `a_1` columns.
        String new_name;
        do
        {
            new_name = column_with_type.name + '_' + std::to_string(unique_column_name_counter);
            ++unique_column_name_counter;
        } while (!block_column_names.insert(new_name).second);

        column_with_type.name = std::move(new_name);
    }
}

bool isExpressionNodeType(QueryTreeNodeType node_type)
{
    return node_type == QueryTreeNodeType::CONSTANT || node_type == QueryTreeNodeType::COLUMN || node_type == QueryTreeNodeType::FUNCTION
        || node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION;
}

bool isFunctionExpressionNodeType(QueryTreeNodeType node_type)
{
    return node_type == QueryTreeNodeType::LAMBDA;
}

bool isSubqueryNodeType(QueryTreeNodeType node_type)
{
    return node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION;
}

bool isTableExpressionNodeType(QueryTreeNodeType node_type)
{
    return node_type == QueryTreeNodeType::TABLE || node_type == QueryTreeNodeType::TABLE_FUNCTION ||
        isSubqueryNodeType(node_type);
}

bool isQueryOrUnionNode(const IQueryTreeNode * node)
{
    auto node_type = node->getNodeType();
    return node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION;
}

bool isQueryOrUnionNode(const QueryTreeNodePtr & node)
{
    return isQueryOrUnionNode(node.get());
}

bool isCorrelatedQueryOrUnionNode(const QueryTreeNodePtr & node)
{
    auto * query_node = node->as<QueryNode>();
    auto * union_node = node->as<UnionNode>();

    return (query_node != nullptr && query_node->isCorrelated()) || (union_node != nullptr && union_node->isCorrelated());
}

bool containsCorrelatedSubquery(const QueryTreeNodePtr & node)
{
    if (isCorrelatedQueryOrUnionNode(node))
        return true;

    for (const auto & child : node->getChildren())
    {
        if (child && containsCorrelatedSubquery(child))
            return true;
    }

    return false;
}

namespace
{

/// The nodes of the trees rooted at `nodes_to_process`, not descending into subqueries. If `kept` is set, the subqueries and the
/// lambda arguments are added to it.
UnorderedSetWithMemoryTracking<const IQueryTreeNode *> collectNodes(
    VectorWithMemoryTracking<const QueryTreeNodePtr *> nodes_to_process, IQueryTreeNode::ReplacementMap * kept = nullptr)
{
    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> nodes;
    while (!nodes_to_process.empty())
    {
        const auto & node = *nodes_to_process.back();
        nodes_to_process.pop_back();
        if (!nodes.insert(node.get()).second)
            continue;
        /// A subquery inside a lambda can read its arguments.
        if (kept && (isQueryOrUnionNode(node) || node->getNodeType() == QueryTreeNodeType::LAMBDA_ARGS))
            kept->emplace(node->asTableExpression(), std::static_pointer_cast<ITableExpressionNode>(node));
        if (isQueryOrUnionNode(node))
            continue;
        for (const auto & child : node->getChildren())
            if (child)
                nodes_to_process.push_back(&child);
    }
    return nodes;
}

}

UnorderedSetWithMemoryTracking<const IQueryTreeNode *> copyFiltersSharingNodes(QueryNode & query_node, bool keep_subqueries)
{
    VectorWithMemoryTracking<const QueryTreeNodePtr *> roots;
    /// Compare slots, not nodes: HAVING or QUALIFY can hold the very node WHERE holds.
    for (const auto & child : query_node.getChildren())
        if (child && &child != &query_node.getJoinTreeNode() && &child != &query_node.getPrewhere() && &child != &query_node.getWhere())
            roots.push_back(&child);
    auto nodes = collectNodes(std::move(roots));

    for (auto * filter : {&query_node.getPrewhere(), &query_node.getWhere()})
    {
        if (!*filter)
            continue;
        IQueryTreeNode::ReplacementMap kept;
        auto filter_nodes = collectNodes({filter}, keep_subqueries ? &kept : nullptr);
        auto is_shared = [&](const auto * node) { return node->getNodeType() != QueryTreeNodeType::LAMBDA_ARGS && nodes.contains(node); };
        if (std::ranges::any_of(filter_nodes, is_shared))
            *filter = (*filter)->cloneAndReplace(kept);
    }
    return nodes;
}

bool checkCorrelatedColumn(
    const IdentifierResolveScope * scope_to_check,
    const QueryTreeNodePtr & column
)
{
    const auto * current_scope = scope_to_check;
    chassert(column->getNodeType() == QueryTreeNodeType::COLUMN);
    auto * column_node = column->as<ColumnNode>();
    auto column_source = column_node->getColumnSource();

    /// The case of lambda argument. Example:
    /// arrayMap(X -> X + Y, [0])
    ///
    /// X would have the lambda arguments node as a source node
    /// Y comes from outer scope and requires ordinary check.
    ///
    /// Similarly, INTERPOLATE creates fake columns with InterpolateNode as the source.
    /// These are expression arguments, not real table expressions, so they cannot be correlated.
    auto source_type = column_source->getNodeType();
    if (source_type == QueryTreeNodeType::LAMBDA_ARGS || source_type == QueryTreeNodeType::INTERPOLATE)
        return false;

    bool is_correlated = false;

    while (scope_to_check != nullptr)
    {
        /// Check if column source is in the FROM section of the current scope (query).
        if (scope_to_check->registered_table_expression_nodes.contains(column_source))
            break;

        /// Previous check wouldn't work in the case of resolution of alias columns.
        /// In that case table expression is not registered yet and table expression data is being computed.
        if (scope_to_check->table_expressions_in_resolve_process.contains(column_source.get()))
            break;

        if (isQueryOrUnionNode(scope_to_check->scope_node))
        {
            is_correlated = true;
            if (auto * query_node = scope_to_check->scope_node->as<QueryNode>())
                query_node->addCorrelatedColumn(column);
            else if (auto * union_node = scope_to_check->scope_node->as<UnionNode>())
                union_node->addCorrelatedColumn(column);
        }
        scope_to_check = scope_to_check->parent_scope;
    }
    if (!scope_to_check)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot find the original scope of the column '{}'. Current scope: {}",
            column_node->getColumnName(),
            current_scope->scope_node->formatASTForErrorMessage());

    return is_correlated;
}

DataTypePtr getExpressionNodeResultTypeOrNull(const QueryTreeNodePtr & query_tree_node)
{
    auto node_type = query_tree_node->getNodeType();

    switch (node_type)
    {
        case QueryTreeNodeType::CONSTANT:
            [[fallthrough]];
        case QueryTreeNodeType::COLUMN:
        {
            return query_tree_node->getResultType();
        }
        case QueryTreeNodeType::FUNCTION:
        {
            auto & function_node = query_tree_node->as<FunctionNode &>();
            if (function_node.isResolved())
                return function_node.getResultType();
            break;
        }
        default:
        {
            break;
        }
    }

    return nullptr;
}

QueryTreeNodePtr buildCastFunction(const QueryTreeNodePtr & expression,
    const DataTypePtr & type,
    const ContextPtr & context,
    bool resolve)
{
    std::string cast_type = type->getName();
    auto cast_type_constant_node = std::make_shared<ConstantNode>(std::move(cast_type), make_intrusive<DataTypeString>());

    std::string cast_function_name = "_CAST";
    auto cast_function_node = std::make_shared<FunctionNode>(cast_function_name);
    cast_function_node->getArguments().getNodes().push_back(expression);
    cast_function_node->getArguments().getNodes().push_back(std::move(cast_type_constant_node));

    if (resolve)
    {
        auto cast_function = FunctionFactory::instance().get(cast_function_name, context);
        cast_function_node->resolveAsFunction(cast_function->build(cast_function_node->getArgumentColumns()));
    }

    return cast_function_node;
}

std::optional<bool> tryExtractConstantFromConditionNode(const QueryTreeNodePtr & condition_node)
{
    const auto * constant_node = condition_node ? condition_node->as<ConstantNode>() : nullptr;
    if (!constant_node)
        return {};

    const auto & value = constant_node->getValue();
    auto constant_type = constant_node->getResultType();
    constant_type = removeNullable(removeLowCardinality(constant_type));

    auto which_constant_type = WhichDataType(constant_type);
    if (!which_constant_type.isUInt8() && !which_constant_type.isNothing())
        return {};

    if (value.isNull())
        return false;

    auto predicate_value = static_cast<UInt8>(value.safeGet<UInt8>());
    return predicate_value > 0;
}

const Names & getColumnAliasesToRestore(const QueryTreeNodePtr & query_or_union_node)
{
    static const Names no_aliases;

    QueryTreeNodePtr current = query_or_union_node;
    while (current)
    {
        if (const auto * query_node = current->as<QueryNode>())
            /// On a resolved node the stored list can be longer than the projection, because column
            /// pruning shrinks the projection columns but not the list.
            return query_node->isResolved() ? no_aliases : query_node->getProjectionAliasesToOverride();

        const auto * union_node = current->as<UnionNode>();
        if (!union_node)
            return no_aliases;

        const auto & queries = union_node->getQueries().getNodes();
        current = queries.empty() ? nullptr : queries[0];
    }

    return no_aliases;
}

static ASTPtr convertIntoTableExpressionAST(
    const QueryTreeNodePtr & table_expression_node,
    const ConvertToASTOptions & convert_to_ast_options
)
{
    ASTPtr table_expression_node_ast;
    auto node_type = table_expression_node->getNodeType();

    if (node_type == QueryTreeNodeType::IDENTIFIER)
    {
        const auto & identifier_node = table_expression_node->as<IdentifierNode &>();
        const auto & identifier = identifier_node.getIdentifier();

        table_expression_node_ast = make_intrusive<ASTTableIdentifier>(std::vector<String>(identifier.getParts()));

        table_expression_node_ast->setAlias(identifier_node.getAlias());
    }
    else
    {
        table_expression_node_ast = table_expression_node->toAST(convert_to_ast_options);
    }

    auto result_table_expression = make_intrusive<ASTTableExpression>();
    result_table_expression->children.push_back(table_expression_node_ast);

    std::optional<TableExpressionModifiers> table_expression_modifiers;

    if (node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION)
    {
        result_table_expression->subquery = result_table_expression->children.back();

        /// Restore the subquery column alias list, e.g. `(SELECT 1) AS t(x)`.
        const auto & column_aliases = getColumnAliasesToRestore(table_expression_node);
        if (!column_aliases.empty())
        {
            auto column_aliases_ast = make_intrusive<ASTExpressionList>();
            column_aliases_ast->children.reserve(column_aliases.size());
            for (const auto & column_alias : column_aliases)
                column_aliases_ast->children.push_back(make_intrusive<ASTIdentifier>(column_alias));

            result_table_expression->column_aliases = std::move(column_aliases_ast);
            result_table_expression->children.push_back(result_table_expression->column_aliases);
        }
    }
    else if (node_type == QueryTreeNodeType::TABLE || node_type == QueryTreeNodeType::IDENTIFIER)
    {
        if (auto * table_node = table_expression_node->as<TableNode>())
            table_expression_modifiers = table_node->getTableExpressionModifiers();
        else if (auto * identifier_node = table_expression_node->as<IdentifierNode>())
            table_expression_modifiers = identifier_node->getTableExpressionModifiers();

        result_table_expression->database_and_table_name = result_table_expression->children.back();
    }
    else if (node_type == QueryTreeNodeType::TABLE_FUNCTION)
    {
        if (auto * table_function_node = table_expression_node->as<TableFunctionNode>())
            table_expression_modifiers = table_function_node->getTableExpressionModifiers();

        result_table_expression->table_function = result_table_expression->children.back();
    }
    else
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Expected identifier, table, query, union or table function. Actual {}",
            table_expression_node->formatASTForErrorMessage());
    }

    if (table_expression_modifiers)
    {
        result_table_expression->final = table_expression_modifiers->hasFinal();

        const auto & sample_size_ratio = table_expression_modifiers->getSampleSizeRatio();
        if (sample_size_ratio.has_value())
        {
            result_table_expression->sample_size = make_intrusive<ASTSampleRatio>(*sample_size_ratio);
            result_table_expression->children.push_back(result_table_expression->sample_size);
        }

        const auto & sample_offset_ratio = table_expression_modifiers->getSampleOffsetRatio();
        if (sample_offset_ratio.has_value())
        {
            result_table_expression->sample_offset = make_intrusive<ASTSampleRatio>(*sample_offset_ratio);
            result_table_expression->children.push_back(result_table_expression->sample_offset);
        }

        const auto & stream_settings = table_expression_modifiers->getStreamSettings();
        if (stream_settings.has_value())
        {
            auto ast_stream_settings = make_intrusive<ASTStreamSettings>();
            ast_stream_settings->setSubscribeForUpdates(stream_settings->subscribe_for_updates);
            ast_stream_settings->setUnordered(stream_settings->unordered);
            ast_stream_settings->setTail(stream_settings->tail);
            if (stream_settings->cursor)
                ast_stream_settings->setCursor(stream_settings->cursor->clone());
            if (stream_settings->time)
                ast_stream_settings->setTime(stream_settings->time->clone());
            if (stream_settings->window)
                ast_stream_settings->setWindow(stream_settings->window->clone());

            result_table_expression->stream_settings = std::move(ast_stream_settings);
            result_table_expression->children.push_back(result_table_expression->stream_settings);
        }
    }

    return result_table_expression;
}

void addTableExpressionOrJoinIntoTablesInSelectQuery(
    ASTPtr & tables_in_select_query_ast,
    const QueryTreeNodePtr & table_expression,
    const ConvertToASTOptions & convert_to_ast_options
)
{
    auto table_expression_node_type = table_expression->getNodeType();

    switch (table_expression_node_type)
    {
        case QueryTreeNodeType::IDENTIFIER:
            [[fallthrough]];
        case QueryTreeNodeType::TABLE:
            [[fallthrough]];
        case QueryTreeNodeType::QUERY:
            [[fallthrough]];
        case QueryTreeNodeType::UNION:
            [[fallthrough]];
        case QueryTreeNodeType::TABLE_FUNCTION:
        {
            auto table_expression_ast = convertIntoTableExpressionAST(table_expression, convert_to_ast_options);

            auto tables_in_select_query_element_ast = make_intrusive<ASTTablesInSelectQueryElement>();
            tables_in_select_query_element_ast->children.push_back(std::move(table_expression_ast));
            tables_in_select_query_element_ast->table_expression = tables_in_select_query_element_ast->children.back();

            tables_in_select_query_ast->children.push_back(std::move(tables_in_select_query_element_ast));
            break;
        }
        case QueryTreeNodeType::ARRAY_JOIN:
            [[fallthrough]];
        case QueryTreeNodeType::CROSS_JOIN:
            [[fallthrough]];
        case QueryTreeNodeType::JOIN:
        {
            auto table_expression_tables_in_select_query_ast = table_expression->toAST(convert_to_ast_options);
            tables_in_select_query_ast->children.reserve(table_expression_tables_in_select_query_ast->children.size());
            for (auto && table_element_ast : table_expression_tables_in_select_query_ast->children)
                tables_in_select_query_ast->children.push_back(std::move(table_element_ast));
            break;
        }
        default:
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Unexpected node type for table expression. "
                            "Expected identifier, table, table function, query, union, join or array join. Actual {}",
                            table_expression->getNodeTypeName());
        }
    }
}

QueryTreeNodes extractAllTableReferences(const QueryTreeNodePtr & tree)
{
    QueryTreeNodes result;

    QueryTreeNodes nodes_to_process;
    nodes_to_process.push_back(tree);

    while (!nodes_to_process.empty())
    {
        auto node_to_process = std::move(nodes_to_process.back());
        nodes_to_process.pop_back();

        auto node_type = node_to_process->getNodeType();

        switch (node_type)
        {
            case QueryTreeNodeType::TABLE:
            {
                result.push_back(std::move(node_to_process));
                break;
            }
            case QueryTreeNodeType::QUERY:
            {
                nodes_to_process.push_back(node_to_process->as<QueryNode>()->getJoinTreeNode());
                break;
            }
            case QueryTreeNodeType::UNION:
            {
                for (const auto & union_node : node_to_process->as<UnionNode>()->getQueries().getNodes())
                    nodes_to_process.push_back(union_node);
                break;
            }
            case QueryTreeNodeType::TABLE_FUNCTION:
            {
                // Arguments of table function can't contain TableNodes.
                break;
            }
            case QueryTreeNodeType::ARRAY_JOIN:
            {
                nodes_to_process.push_back(node_to_process->as<ArrayJoinNode>()->getTableExpressionNode());
                break;
            }
            case QueryTreeNodeType::CROSS_JOIN:
            {
                auto & cross_join_node = node_to_process->as<CrossJoinNode &>();
                for (const auto & expr : cross_join_node.getTableExpressions())
                     nodes_to_process.push_back(expr);
                break;
            }
            case QueryTreeNodeType::JOIN:
            {
                auto & join_node = node_to_process->as<JoinNode &>();
                nodes_to_process.push_back(join_node.getRightTableExpressionNode());
                nodes_to_process.push_back(join_node.getLeftTableExpressionNode());
                break;
            }
            default:
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "Unexpected node type for table expression. "
                                "Expected table, table function, query, union, join or array join. Actual {}",
                                node_to_process->getNodeTypeName());
            }
        }
    }

    return result;
}

TableExpressionNodes extractTableExpressions(const TableExpressionNodePtr & join_tree_node, bool add_array_join, bool recursive)
{
    TableExpressionNodes result;

    std::deque<TableExpressionNodePtr> nodes_to_process;
    nodes_to_process.push_back(join_tree_node);

    while (!nodes_to_process.empty())
    {
        auto node_to_process = std::move(nodes_to_process.front());
        nodes_to_process.pop_front();

        auto node_type = node_to_process->getNodeType();

        switch (node_type)
        {
            case QueryTreeNodeType::TABLE:
                [[fallthrough]];
            case QueryTreeNodeType::TABLE_FUNCTION:
            {
                result.push_back(std::move(node_to_process));
                break;
            }
            case QueryTreeNodeType::QUERY:
            {
                if (recursive)
                    nodes_to_process.push_back(node_to_process->as<QueryNode>()->getJoinTreeNodeTyped());
                result.push_back(std::move(node_to_process));
                break;
            }
            case QueryTreeNodeType::UNION:
            {
                if (recursive)
                {
                    for (const auto & union_node : node_to_process->as<UnionNode>()->getQueries().getNodes())
                        nodes_to_process.push_back(static_pointer_cast<ITableExpressionNode>(union_node));
                }
                result.push_back(std::move(node_to_process));
                break;
            }
            case QueryTreeNodeType::ARRAY_JOIN:
            {
                auto & array_join_node = node_to_process->as<ArrayJoinNode &>();
                nodes_to_process.push_front(array_join_node.getTableExpressionNodeTyped());
                if (add_array_join)
                    result.push_back(std::move(node_to_process));
                break;
            }
            case QueryTreeNodeType::CROSS_JOIN:
            {
                auto & join_node = node_to_process->as<CrossJoinNode &>();
                for (const auto & expr : std::ranges::reverse_view(join_node.getTableExpressions()))
                    nodes_to_process.push_front(static_pointer_cast<ITableExpressionNode>(expr));
                break;
            }
            case QueryTreeNodeType::JOIN:
            {
                auto & join_node = node_to_process->as<JoinNode &>();
                nodes_to_process.push_front(join_node.getRightTableExpressionNodeTyped());
                nodes_to_process.push_front(join_node.getLeftTableExpressionNodeTyped());
                break;
            }
            default:
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "Unexpected node type for table expression. "
                                "Expected table, table function, query, union, join or array join. Actual {}",
                                node_to_process->getNodeTypeName());
            }
        }
    }

    return result;
}

TableExpressionNodePtr extractLeftTableExpression(const TableExpressionNodePtr & join_tree_node)
{
    TableExpressionNodePtr result;

    std::deque<TableExpressionNodePtr> nodes_to_process;
    nodes_to_process.push_back(join_tree_node);

    while (!result)
    {
        auto node_to_process = std::move(nodes_to_process.front());
        nodes_to_process.pop_front();

        auto node_type = node_to_process->getNodeType();

        switch (node_type)
        {
            case QueryTreeNodeType::TABLE:
                [[fallthrough]];
            case QueryTreeNodeType::QUERY:
                [[fallthrough]];
            case QueryTreeNodeType::UNION:
                [[fallthrough]];
            case QueryTreeNodeType::TABLE_FUNCTION:
            {
                result = std::move(node_to_process);
                break;
            }
            case QueryTreeNodeType::ARRAY_JOIN:
            {
                auto & array_join_node = node_to_process->as<ArrayJoinNode &>();
                nodes_to_process.push_front(array_join_node.getTableExpressionNodeTyped());
                break;
            }
            case QueryTreeNodeType::CROSS_JOIN:
            {
                auto & cross_join_node = node_to_process->as<CrossJoinNode &>();
                nodes_to_process.push_front(cross_join_node.getTableExpressionTypedAt(0));
                break;
            }
            case QueryTreeNodeType::JOIN:
            {
                auto & join_node = node_to_process->as<JoinNode &>();
                nodes_to_process.push_front(join_node.getLeftTableExpressionNodeTyped());
                break;
            }
            default:
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "Unexpected node type for table expression. "
                                "Expected table, table function, query, union, join or array join. Actual {}",
                                node_to_process->getNodeTypeName());
            }
        }
    }

    return result;
}

namespace
{

void buildTableExpressionsStackImpl(const QueryTreeNodePtr & join_tree_node, TableExpressionNodes & result)
{
    auto node_type = join_tree_node->getNodeType();

    switch (node_type)
    {
        case QueryTreeNodeType::TABLE:
            [[fallthrough]];
        case QueryTreeNodeType::QUERY:
            [[fallthrough]];
        case QueryTreeNodeType::UNION:
            [[fallthrough]];
        case QueryTreeNodeType::TABLE_FUNCTION:
        {
            result.push_back(static_pointer_cast<ITableExpressionNode>(join_tree_node));
            break;
        }
        case QueryTreeNodeType::ARRAY_JOIN:
        {
            auto & array_join_node = join_tree_node->as<ArrayJoinNode &>();
            buildTableExpressionsStackImpl(array_join_node.getTableExpressionNode(), result);
            result.push_back(static_pointer_cast<ITableExpressionNode>(join_tree_node));
            break;
        }
        case QueryTreeNodeType::CROSS_JOIN:
        {
            auto & cross_join_node = join_tree_node->as<CrossJoinNode &>();

            for (const auto & expr : cross_join_node.getTableExpressions())
                buildTableExpressionsStackImpl(expr, result);

            result.push_back(static_pointer_cast<ITableExpressionNode>(join_tree_node));
            break;
        }
        case QueryTreeNodeType::JOIN:
        {
            auto & join_node = join_tree_node->as<JoinNode &>();
            buildTableExpressionsStackImpl(join_node.getLeftTableExpressionNode(), result);
            buildTableExpressionsStackImpl(join_node.getRightTableExpressionNode(), result);
            result.push_back(static_pointer_cast<ITableExpressionNode>(join_tree_node));
            break;
        }
        default:
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Unexpected node type for table expression. Expected table, table function, query, union, join or array join. Actual {}",
                join_tree_node->getNodeTypeName());
        }
    }
}

}

TableExpressionNodes buildTableExpressionsStack(const QueryTreeNodePtr & join_tree_node)
{
    TableExpressionNodes result;
    buildTableExpressionsStackImpl(join_tree_node, result);

    return result;
}

bool isGlobalJoin(const JoinNode & join_node, const Settings & settings)
{
    const auto distributed_product_mode = settings[Setting::distributed_product_mode];
    return join_node.getLocality() == JoinLocality::Global
        || distributed_product_mode == DistributedProductMode::GLOBAL
        || (distributed_product_mode != DistributedProductMode::LOCAL && settings[Setting::prefer_global_in_and_join]);
}

namespace
{

class CheckFunctionExistsVisitor : public ConstInDepthQueryTreeVisitor<CheckFunctionExistsVisitor>
{
public:
    explicit CheckFunctionExistsVisitor(std::string_view function_name_)
        : function_name(function_name_)
    {}

    void visitImpl(const QueryTreeNodePtr & node)
    {
        if (has_function)
            return;

        auto * function_node = node->as<FunctionNode>();
        if (!function_node)
            return;

        has_function = function_node->getFunctionName() == function_name;
    }

    [[nodiscard]] bool needChildVisit(const QueryTreeNodePtr &, const QueryTreeNodePtr & child_node) const
    {
        if (has_function)
            return false;

        auto child_node_type = child_node->getNodeType();
        return !(child_node_type == QueryTreeNodeType::QUERY || child_node_type == QueryTreeNodeType::UNION);
    }

    [[nodiscard]] bool hasFunction() const
    {
        return has_function;
    }

private:
    std::string_view function_name;
    bool has_function = false;
};

inline DataTypes getArgumentNodeTypes(const FunctionNode & function_node)
{
    return function_node.getArguments().getNodes()
        | std::views::transform([](const auto & argument) { return argument->getResultType(); })
        | std::ranges::to<DataTypes>();
}

inline Array getParameterValues(const FunctionNode & function_node)
{
    Array parameters;
    for (const auto & param : function_node.getParameters())
    {
        auto * constant = param->as<ConstantNode>();
        parameters.push_back(constant->getValue());
    }

    return parameters;
}

inline AggregateFunctionPtr resolveAggregateFunction(FunctionNode & function_node, const String & function_name)
{
    AggregateFunctionProperties properties;
    auto action = NullsAction::EMPTY;
    return AggregateFunctionFactory::instance().get(function_name, action, getArgumentNodeTypes(function_node), getParameterValues(function_node), properties);
}

inline GeneralWindowFunctionPtr resolveWindowFunctionImpl(FunctionNode & function_node, const String & function_name, const ContextPtr & context)
{
    const auto & window_function_factory = WindowFunctionFactory::instance();

    auto & arguments = function_node.getArguments().getNodes();
    auto argument_types = window_function_factory.bindArgumentTypes(function_name, getArgumentNodeTypes(function_node), context->getSettingsRef());
    for (size_t i = 0; i < arguments.size(); ++i)
        if (!arguments[i]->getResultType()->equals(*argument_types[i]))
            arguments[i] = createCastFunction(arguments[i], argument_types[i], context);

    return window_function_factory.get(function_name, NullsAction::EMPTY, argument_types, getParameterValues(function_node));
}

inline GeneralWindowFunctionPtr resolveWindowFunction(FunctionNode & function_node, const String & function_name, const ContextPtr & context)
{
    return resolveWindowFunctionImpl(function_node, function_name, context);
}

}

bool hasFunctionNode(const QueryTreeNodePtr & node, std::string_view function_name)
{
    CheckFunctionExistsVisitor visitor(function_name);
    visitor.visit(node);

    return visitor.hasFunction();
}

namespace
{

class ReplaceColumnsVisitor : public InDepthQueryTreeVisitor<ReplaceColumnsVisitor>
{
public:
    explicit ReplaceColumnsVisitor(const QueryTreeNodePtr & table_expression_node_,
        const std::unordered_map<std::string, QueryTreeNodePtr> & column_name_to_node_)
        : table_expression_node(table_expression_node_)
        , column_name_to_node(column_name_to_node_)
    {}

    void visitImpl(QueryTreeNodePtr & node)
    {
        auto * column_node = node->as<ColumnNode>();
        if (!column_node)
            return;

        auto column_source = column_node->getColumnSourceOrNull();
        if (column_source != table_expression_node)
            return;

        auto node_it = column_name_to_node.find(column_node->getColumnName());
        if (node_it == column_name_to_node.end())
            return;

        node = node_it->second;
    }

    static bool needChildVisit(const QueryTreeNodePtr &, const QueryTreeNodePtr & child_node)
    {
        auto child_node_type = child_node->getNodeType();
        return !(child_node_type == QueryTreeNodeType::QUERY || child_node_type == QueryTreeNodeType::UNION);
    }

private:
    QueryTreeNodePtr table_expression_node;
    const std::unordered_map<std::string, QueryTreeNodePtr> & column_name_to_node;
};

}

void replaceColumns(QueryTreeNodePtr & node,
    const QueryTreeNodePtr & table_expression_node,
    const std::unordered_map<std::string, QueryTreeNodePtr> & column_name_to_node)
{
    ReplaceColumnsVisitor visitor(table_expression_node, column_name_to_node);
    visitor.visit(node);
}

void rerunFunctionResolve(FunctionNode * function_node, ContextPtr context)
{
    if (!function_node->isResolved())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to rerun resolve of unresolved function '{}'", function_node->getFunctionName());

    const auto & name = function_node->getFunctionName();
    if (function_node->isOrdinaryCall())
    {
        // Special case, don't need to be resolved. It must be processed by GroupingFunctionsResolvePass.
        if (name == "grouping")
            return;
        /// 'exists' is resolved outside FunctionFactory (via FunctionExists, a special correlated-subquery
        /// function created by the rewrite_in_to_join path). Calling
        /// FunctionFactory::instance().get("exists", ...) would throw UNKNOWN_FUNCTION.
        /// The FunctionNode already carries the correct return type and implementation from the original
        /// resolution, so no re-resolution is needed — same rationale as 'grouping' above.
        if (name == "exists")
            return;

        /// A user defined function, executable or WebAssembly, is not in `FunctionFactory`.
        /// It cannot have the name of a function from there, so the order of the lookups does not matter.
        auto function = FunctionFactory::instance().tryGet(name, context);

        if (!function)
        {
            /// An executable user defined function can have parameters.
            Array parameters;
            const auto & parameter_nodes = function_node->getParameters().getNodes();
            parameters.reserve(parameter_nodes.size());
            for (const auto & parameter_node : parameter_nodes)
                parameters.push_back(parameter_node->as<ConstantNode &>().getValue());

            function = UserDefinedExecutableFunctionFactory::tryGet(name, context, std::move(parameters));
        }

        if (!function)
            function = UserDefinedWebAssemblyFunctionFactory::instance().tryGet(name, context);

        /// Throws the exception about an unknown function.
        if (!function)
            function = FunctionFactory::instance().get(name, context);

        function_node->resolveAsFunction(function->build(function_node->getArgumentColumns()));
    }
    else if (function_node->getFunctionKind() == FunctionKind::AGGREGATE)
    {
        if (name == "nothing" || name == "nothingUInt64" || name == "nothingNull")
            return;

        function_node->resolveAsAggregateFunction(resolveAggregateFunction(*function_node, name));
    }
    else if (function_node->getFunctionKind() == FunctionKind::WINDOW)
    {
        function_node->resolveAsWindowFunction(resolveWindowFunction(*function_node, name, context));
    }
}

namespace
{

class CollectIdentifiersFullNamesVisitor : public ConstInDepthQueryTreeVisitor<CollectIdentifiersFullNamesVisitor>
{
public:
    explicit CollectIdentifiersFullNamesVisitor(NameSet & used_identifiers_)
        : used_identifiers(used_identifiers_) { }

    static bool needChildVisit(const QueryTreeNodePtr &, const QueryTreeNodePtr &) { return true; }

    void visitImpl(const QueryTreeNodePtr & node)
    {
        auto * column_node = node->as<IdentifierNode>();
        if (!column_node)
            return;

        used_identifiers.insert(column_node->getIdentifier().getFullName());
    }

    NameSet & used_identifiers;
};

}

NameSet collectIdentifiersFullNames(const QueryTreeNodePtr & node)
{
    NameSet out;
    CollectIdentifiersFullNamesVisitor visitor(out);
    visitor.visit(node);
    return out;
}

QueryTreeNodePtr createResolvedFunction(const ContextPtr & context, const String & name, QueryTreeNodes arguments)
{
    auto function_node = std::make_shared<FunctionNode>(name);
    function_node->getArguments().getNodes() = std::move(arguments);
    resolveOrdinaryFunctionNodeByName(*function_node, name, context);
    return function_node;
}

QueryTreeNodePtr createTupleElementFunction(const ContextPtr & context, QueryTreeNodePtr argument, UInt64 index)
{
    return createResolvedFunction(context, "tupleElement", {std::move(argument), std::make_shared<ConstantNode>(index)});
}

QueryTreeNodePtr createCastFunction(QueryTreeNodePtr node, DataTypePtr result_type, ContextPtr context)
{
    auto type_name_node = std::make_shared<ConstantNode>(result_type->getName(), make_intrusive<DataTypeString>());
    return createResolvedFunction(context, "_CAST", {std::move(node), std::move(type_name_node)});
}

QueryTreeNodePtr foldConstantCast(const QueryTreeNodePtr & cast_node)
{
    const auto * cast_function = cast_node->as<FunctionNode>();
    if (!cast_function || !cast_function->isResolved())
        return cast_node;

    auto function_base = cast_function->getFunction();
    if (!function_base || !function_base->isSuitableForConstantFolding())
        return cast_node;

    auto argument_columns = cast_function->getArgumentColumns();
    if (!std::all_of(argument_columns.begin(), argument_columns.end(), [](const auto & arg) { return arg.column && isColumnConst(*arg.column); }))
        return cast_node;

    auto result_type = function_base->getResultType();
    auto executable_function = function_base->prepare(argument_columns);
    auto column = executable_function->execute(argument_columns, result_type, 1, /* dry_run = */ true);
    if (column && column->empty() && isColumnConst(*column))
        column = column->cloneResized(1);

    const auto * column_const = column ? typeid_cast<const ColumnConst *>(column.get()) : nullptr;
    if (!column_const || column_const->getDataColumn().isDummy())
        return cast_node;

    /// Sanity check mirrored from resolveFunction.
    if (!columnMatchesType(*column, *result_type))
        return cast_node;

    /// Match resolveFunction's `byteSize() < 1_MiB` guard. A large folded value is left as a `_CAST` function
    /// by the shard, so the initiator must not fold it either, otherwise the action-node names diverge again.
    if (column->byteSize() >= 1_MiB)
        return cast_node;

    /// Mirror resolveFunction's determinism propagation: a value folded from a non-deterministic source must
    /// stay non-deterministic, otherwise downstream hasNonDeterministic()/assertDeterministic() see a different
    /// contract than normal folding.
    bool all_arguments_are_deterministic = true;
    for (const auto & argument : cast_function->getArguments().getNodes())
    {
        if (const auto * argument_constant = argument->as<ConstantNode>())
            all_arguments_are_deterministic &= argument_constant->isDeterministic();
    }
    const bool is_deterministic = all_arguments_are_deterministic && function_base->isDeterministic();

    return std::make_shared<ConstantNode>(
        ConstantValue{column_const->getPtr(), std::move(result_type)}, cast_node, is_deterministic);
}

ColumnPtr tryGetScalarConstantColumn(const QueryTreeNodePtr & node, const ContextPtr & context)
{
    const auto * get_scalar_function_node = node->as<FunctionNode>();
    if (!get_scalar_function_node || get_scalar_function_node->getFunctionName() != "__getScalar")
        return nullptr;

    const auto * get_scalar_const_arg = get_scalar_function_node->getArguments().getNodes().at(0)->as<ConstantNode>();
    if (!get_scalar_const_arg || !context->hasQueryContext())
        return nullptr;

    auto query_context = context->getQueryContext();
    auto scalar_string = fieldToString(get_scalar_const_arg->getValue());
    if (!query_context->hasScalar(scalar_string))
        return nullptr;

    auto scalar = query_context->getScalar(scalar_string);
    const auto & scalar_column = scalar.getByPosition(0).column;
    /// The column comes from the scalars map while the type comes from the resolved node, and the
    /// two disagree when the overload resolver wrapped the node's result type (a Nullable name).
    if (scalar_column->size() != 1 || !columnMatchesType(*scalar_column, *get_scalar_function_node->getResultType()))
        return nullptr;

    return ColumnConst::create(scalar_column, 1);
}

void resolveOrdinaryFunctionNodeByName(FunctionNode & function_node, const String & function_name, const ContextPtr & context)
{
    auto function = FunctionFactory::instance().get(function_name, context);
    function_node.resolveAsFunction(function->build(function_node.getArgumentColumns()));
}

void resolveAggregateFunctionNodeByName(FunctionNode & function_node, const String & function_name)
{
    function_node.resolveAsAggregateFunction(resolveAggregateFunction(function_node, function_name));
}

std::pair<TableExpressionNodePtr, bool> getExpressionSource(const QueryTreeNodePtr & node)
{
    if (const auto * column = node->as<ColumnNode>())
    {
        auto source = column->getColumnSourceOrNull();
        if (!source)
            return {nullptr, false};
        return {source, true};
    }

    if (const auto * func = node->as<FunctionNode>())
    {
        TableExpressionNodePtr source = nullptr;
        const auto & args = func->getArguments().getNodes();
        for (const auto & arg : args)
        {
            auto [arg_source, is_ok] = getExpressionSource(arg);
            if (!is_ok)
                return {nullptr, false};

            if (!source)
                source = arg_source;
            else if (arg_source && !source->isEqual(*arg_source))
                return {nullptr, false};
        }
        return {source, true};

    }

    if (node->as<ConstantNode>())
        return {nullptr, true};

    return {nullptr, false};
}

namespace
{

class CollectPrewhereTableExpressionVisitor : public ConstInDepthQueryTreeVisitor<CollectPrewhereTableExpressionVisitor>
{
public:
    [[nodiscard]] const TableExpressionNodePtr & getTableExpression() const
    {
        return table_expression;
    }

    void visitImpl(const QueryTreeNodePtr & node)
    {
        const auto * column_node = node->as<ColumnNode>();
        if (!column_node)
            return;

        auto column_source = column_node->getColumnSourceOrNull();
        if (!column_source || (!column_source->as<TableNode>() && !column_source->as<TableFunctionNode>()))
            return;

        if (!table_expression)
            table_expression = std::static_pointer_cast<ITableExpressionNode>(std::move(column_source));
    }

    static bool needChildVisit(const QueryTreeNodePtr &, const QueryTreeNodePtr & child_node)
    {
        const auto child_type = child_node->getNodeType();
        return child_type != QueryTreeNodeType::QUERY
            && child_type != QueryTreeNodeType::UNION;
    }

private:
    TableExpressionNodePtr table_expression;
};

}

TableExpressionNodePtr getPrewhereTableExpression(const QueryTreeNodePtr & prewhere)
{
    if (!prewhere)
        return {};

    CollectPrewhereTableExpressionVisitor visitor;
    visitor.visit(prewhere);
    return visitor.getTableExpression();
}

/** There are no limits on the maximum size of the result for the subquery.
  * Since the result of the query is not the result of the entire query.
  */
void updateContextForSubqueryExecution(ContextMutablePtr & mutable_context)
{
    /** The subquery in the IN / JOIN section does not have any restrictions on the maximum size of the result.
      * Because the result of this query is not the result of the entire query.
      * Constraints work instead
      *  max_rows_in_set, max_bytes_in_set, set_overflow_mode,
      *  max_rows_in_join, max_bytes_in_join, join_overflow_mode,
      *  which are checked separately (in the Set, Join objects).
      */
    Settings subquery_settings = mutable_context->getSettingsCopy();
    subquery_settings[Setting::max_result_rows] = 0;
    subquery_settings[Setting::max_result_bytes] = 0;
    /// The calculation of extremes does not make sense and is not necessary (if you do it, then the extremes of the subquery can be taken for whole query).
    subquery_settings[Setting::extremes] = false;
    mutable_context->setSettings(subquery_settings);
}

TableExpressionNodePtr buildQueryToReadColumnsFromTableExpression(const NamesAndTypes & columns,
    const TableExpressionNodePtr & table_expression,
    ContextMutablePtr & context)
{
    auto projection_columns = columns;

    QueryTreeNodes subquery_projection_nodes;
    subquery_projection_nodes.reserve(projection_columns.size());

    for (const auto & column : projection_columns)
        subquery_projection_nodes.push_back(std::make_shared<ColumnNode>(column, table_expression));

    if (subquery_projection_nodes.empty())
    {
        auto constant_data_type = make_intrusive<DataTypeUInt64>();
        subquery_projection_nodes.push_back(std::make_shared<ConstantNode>(1UL, constant_data_type));
        projection_columns.push_back({"1", std::move(constant_data_type)});
    }

    updateContextForSubqueryExecution(context);

    auto query_node = std::make_shared<QueryNode>(std::move(context));

    query_node->getProjection().getNodes() = std::move(subquery_projection_nodes);
    query_node->resolveProjectionColumns(projection_columns);
    query_node->getJoinTreeNode() = table_expression;

    return query_node;
}

TableExpressionNodePtr buildSubqueryToReadColumnsFromTableExpression(const NamesAndTypes & columns,
    const TableExpressionNodePtr & table_expression,
    ContextMutablePtr & context)
{
    auto result = buildQueryToReadColumnsFromTableExpression(columns, table_expression, context);
    result->as<QueryNode &>().setIsSubquery(true);
    return result;
}

TableExpressionNodePtr buildQueryToReadColumnsFromTableExpression(const NamesAndTypes & columns,
    const TableExpressionNodePtr & table_expression,
    const ContextPtr & context)
{
    auto context_copy = Context::createCopy(context);
    return buildQueryToReadColumnsFromTableExpression(columns, table_expression, context_copy);
}

TableExpressionNodePtr buildSubqueryToReadColumnsFromTableExpression(const NamesAndTypes & columns,
    const TableExpressionNodePtr & table_expression,
    const ContextPtr & context)
{
    auto context_copy = Context::createCopy(context);
    return buildSubqueryToReadColumnsFromTableExpression(columns, table_expression, context_copy);
}

TableExpressionNodePtr buildSubqueryToReadColumnsFromTableExpression(const TableNodePtr & table_node, const ContextPtr & context)
{
    const auto & storage_snapshot = table_node->getStorageSnapshot();
    auto columns_to_select_list = storage_snapshot->getColumns(GetColumnsOptions(GetColumnsOptions::Ordinary));
    NamesAndTypes columns_to_select(columns_to_select_list.begin(), columns_to_select_list.end());
    return buildSubqueryToReadColumnsFromTableExpression(columns_to_select, table_node, context);
}

std::pair<String, String> extractDatabaseAndTableNameForParameterizedView(const String & table_function_name, bool is_compound_name, const ContextPtr & context)
{
    String database_name = context->getCurrentDatabase();
    String table_name;

    Identifier table_identifier{table_function_name};
    if (table_identifier.getPartsSize() == 1)
    {
        table_name = table_identifier[0];
    }
    else if (table_identifier.getPartsSize() == 2)
    {
        database_name = table_identifier[0];
        table_name = table_identifier[1];
    }

    if (is_compound_name || table_name == table_function_name)
        return {database_name, table_name};

    auto is_parameterized_view = [&](const String & database, const String & table)
    {
        StoragePtr storage = table.empty() ? nullptr : DatabaseCatalog::instance().tryGetTable({database, table}, context);
        const auto * view = storage ? storage->as<StorageView>() : nullptr;
        return view && view->isParameterizedView();
    };

    /// A view whose own name has a dot: `` `v.x`(...) ``.
    if (!is_parameterized_view(database_name, table_name) && is_parameterized_view(context->getCurrentDatabase(), table_function_name))
        return {context->getCurrentDatabase(), table_function_name};

    return {database_name, table_name};
}

bool hasUnknownColumn(const QueryTreeNodePtr & node, QueryTreeNodePtr table_expression)
{
    QueryTreeNodes stack = { node };
    while (!stack.empty())
    {
        auto current = stack.back();
        stack.pop_back();

        switch (current->getNodeType())
        {
            case QueryTreeNodeType::CONSTANT:
                break;
            case QueryTreeNodeType::COLUMN:
            {
                auto * column_node = current->as<ColumnNode>();
                auto source = column_node->getColumnSourceOrNull();
                /// Column source can be nullptr if JOIN node was replaced with a table expression.
                /// In that case column is not from the specified table expression.
                if (source != table_expression)
                    return true;
                break;
            }
            default:
            {
                for (const auto & child : current->getChildren())
                {
                    if (child)
                        stack.push_back(child);
                }
            }
        }
    }
    return false;
}

void removeExpressionsThatDoNotDependOnTableIdentifiers(
    QueryTreeNodePtr & expression,
    const QueryTreeNodePtr & table_expression,
    const ContextPtr & context)
{
    auto * function = expression->as<FunctionNode>();

    /// Anything that is not an `and` conjunction is kept or dropped as a whole, bare
    /// columns and constants included: a column whose source is not `table_expression`
    /// would be left with a dangling source.
    if (!function || function->getFunctionName() != "and")
    {
        if (hasUnknownColumn(expression, table_expression))
            expression = nullptr;
        return;
    }

    std::deque<QueryTreeNodePtr> conjunctions;
    std::deque<QueryTreeNodePtr> processing{ expression };

    while (!processing.empty())
    {
        auto node = std::move(processing.front());
        processing.pop_front();

        if (auto * function_node = node->as<FunctionNode>())
        {
            if (function_node->getFunctionName() == "and")
                std::ranges::copy(
                    function_node->getArguments(),
                    std::back_inserter(processing)
                );
            else
                conjunctions.push_back(node);
        }
        else
        {
            conjunctions.push_back(node);
        }
    }

    std::swap(processing, conjunctions);

    for (const auto & node : processing)
    {
        if (!hasUnknownColumn(node, table_expression))
            conjunctions.push_back(node);
    }

    if (conjunctions.empty())
    {
        expression = {};
        return;
    }
    if (conjunctions.size() == 1)
    {
        expression = conjunctions[0];
        return;
    }

    function->getArguments().getNodes().clear();
    std::ranges::move(conjunctions, std::back_inserter(function->getArguments().getNodes()));

    const auto function_impl = FunctionFactory::instance().get("and", context);
    function->resolveAsFunction(function_impl->build(function->getArgumentColumns()));
}

namespace
{

/// A typed `DateTime64` leaf of a `JSON` constant in a form the typed path of the shard parses back
/// identically under every `date_time_input_format`, every time zone, and every peer version, with no
/// `Float64` precision loss and no dependency on `compatibility = '26.7'` raw-ticks reading:
/// 1. Non-negative Unix timestamps with up to 10 whole-second digits are zero-padded to 10 digits (e.g.
///    `0.001` -> `"0000000000.001"`), so every `date_time_input_format` and peer version reads any value
///    from 1970-01-01 through 2286-11-20 identically and without consulting a time zone.
/// 2. Outside that range, if the column type carries an explicit time zone and its UTC offset is constant
///    around the instant (no DST overlap), local date-time text (`YYYY-MM-DD HH:MM:SS.fff`) is accepted
///    identically by every `date_time_input_format` and every peer version.
/// 3. Any remaining value that round-trips losslessly as a bare fractional JSON number (`ElementType::DOUBLE`,
///    always containing `.` so `compatibility = '26.7'` raw-ticks reading never triggers, e.g. `-2.000` or
///    `-0.001`) is emitted as a `NumberLiteral`: independent of time zone, `date_time_input_format`
///    (including `READONLY` remote profiles), and peer version (avoiding the pre-PR-#135130 `"-0.001"` bug).
/// 4. If none of 1-3 applies (implicit time zone or DST overlap outside `[1970, 2286]` with more precision
///    than `Float64` preserves, e.g. `2286-11-20 17:46:40.123456` or `1900-01-01 00:00:00.123456789`),
///    `*needs_utc_carrier` is set so `columnConstantToExactLiteralASTImpl` re-serializes the enclosing `JSON`
///    through a `UTC`-typed carrier `JSON` (where step 2 succeeds unambiguously) and casts back to the target type.
Field dateTime64AsExactField(
    DateTime64 value,
    const DataTypeDateTime64 & type,
    bool * needs_utc_carrier)
{
    const UInt32 scale = type.getScale();
    const auto & utc_time_zone = DateLUT::instance("UTC");

    auto reads_back = [&](const String & text, FormatSettings::DateTimeInputFormat format, const DateLUTImpl & time_zone)
    {
        DateTime64 parsed;
        ReadBufferFromMemory in(text);
        bool parsed_ok = false;
        switch (format)
        {
            case FormatSettings::DateTimeInputFormat::Basic:
                parsed_ok = tryReadDateTime64Text(parsed, scale, in, time_zone);
                break;
            case FormatSettings::DateTimeInputFormat::BestEffort:
                parsed_ok = tryParseDateTime64BestEffort(parsed, scale, in, time_zone, utc_time_zone);
                break;
            case FormatSettings::DateTimeInputFormat::BestEffortUS:
                parsed_ok = tryParseDateTime64BestEffortUS(parsed, scale, in, time_zone, utc_time_zone);
                break;
        }
        return parsed_ok && in.eof() && parsed == value;
    };

    WriteBufferFromOwnString timestamp_out;
    writeDateTimeUnixTimestamp(value, scale, timestamp_out);
    String timestamp = timestamp_out.str();

    String padded_timestamp = timestamp;
    if (!padded_timestamp.starts_with('-'))
    {
        size_t whole_digits = padded_timestamp.find('.');
        if (whole_digits == String::npos)
            whole_digits = padded_timestamp.size();
        if (whole_digits < 10)
            padded_timestamp.insert(0, 10 - whole_digits, '0');
    }

    if (reads_back(padded_timestamp, FormatSettings::DateTimeInputFormat::Basic, utc_time_zone)
        && reads_back(padded_timestamp, FormatSettings::DateTimeInputFormat::BestEffort, utc_time_zone)
        && reads_back(padded_timestamp, FormatSettings::DateTimeInputFormat::BestEffortUS, utc_time_zone))
        return Field(std::move(padded_timestamp));

    const auto components = DecimalUtils::split(value, scale);

    if (type.hasExplicitTimeZone())
    {
        Int64 floor_sec = components.whole;
        if (value.value < 0 && components.fractional != 0)
            --floor_sec;

        constexpr Int64 two_days = 2 * 86400;
        const auto & type_time_zone = type.getTimeZone();
        const bool near_int64_bounds = floor_sec < std::numeric_limits<Int64>::min() + two_days
            || floor_sec > std::numeric_limits<Int64>::max() - two_days;
        if (!near_int64_bounds)
        {
            const auto offset = type_time_zone.timezoneOffset(floor_sec);
            if (type_time_zone.timezoneOffset(floor_sec - two_days) == offset
                && type_time_zone.timezoneOffset(floor_sec + two_days) == offset)
            {
                WriteBufferFromOwnString local_out;
                writeDateTimeText(value, scale, local_out, type_time_zone);
                String local_text = local_out.str();
                if (reads_back(local_text, FormatSettings::DateTimeInputFormat::Basic, type_time_zone)
                    && reads_back(local_text, FormatSettings::DateTimeInputFormat::BestEffort, type_time_zone)
                    && reads_back(local_text, FormatSettings::DateTimeInputFormat::BestEffortUS, type_time_zone))
                    return Field(std::move(local_text));
            }
        }
    }

    String double_text = timestamp;
    if (!double_text.contains('.'))
        double_text += ".0";

    {
        Float64 parsed_double = 0;
        ReadBufferFromMemory float_in(double_text);
        if (tryReadFloatTextPrecise(parsed_double, float_in) && float_in.eof() && std::isfinite(parsed_double))
        {
            WriteBufferFromOwnString float_out;
            writeFloatText(parsed_double, float_out);
            String formatted_double = float_out.str();

            DateTime64 parsed;
            ReadBufferFromMemory num_in(formatted_double);
            if (tryReadDateTime64AsNumber(parsed, scale, num_in) && num_in.eof() && parsed == value)
                return Field(NumberLiteral(std::move(double_text)));
        }
    }

    if (needs_utc_carrier != nullptr)
        *needs_utc_carrier = true;
    return Field(std::move(timestamp));
}

DataTypePtr makeDateTime64UTCCarrierType(const DataTypePtr & type)
{
    checkStackSize();
    if (type->hasCustomName())
        return type;

    switch (type->getTypeId())
    {
        case TypeIndex::DateTime64:
        {
            const auto & dt64 = assert_cast<const DataTypeDateTime64 &>(*type);
            if (dt64.hasExplicitTimeZone() && dt64.getTimeZone().getTimeZone() == "UTC")
                return type;
            return make_intrusive<DataTypeDateTime64>(dt64.getScale(), "UTC");
        }
        case TypeIndex::Nullable:
        {
            const auto & nested = assert_cast<const DataTypeNullable &>(*type).getNestedType();
            auto carrier = makeDateTime64UTCCarrierType(nested);
            return carrier == nested ? type : makeNullable(carrier);
        }
        case TypeIndex::Array:
        {
            const auto & nested = assert_cast<const DataTypeArray &>(*type).getNestedType();
            auto carrier = makeDateTime64UTCCarrierType(nested);
            return carrier == nested ? type : make_intrusive<DataTypeArray>(std::move(carrier));
        }
        case TypeIndex::Map:
        {
            const auto & map_type = assert_cast<const DataTypeMap &>(*type);
            auto key_carrier = makeDateTime64UTCCarrierType(map_type.getKeyType());
            auto val_carrier = makeDateTime64UTCCarrierType(map_type.getValueType());
            if (key_carrier == map_type.getKeyType() && val_carrier == map_type.getValueType())
                return type;
            return make_intrusive<DataTypeMap>(std::move(key_carrier), std::move(val_carrier));
        }
        case TypeIndex::Tuple:
        {
            const auto & tuple_type = assert_cast<const DataTypeTuple &>(*type);
            const auto & elements = tuple_type.getElements();
            DataTypes new_elements;
            new_elements.reserve(elements.size());
            bool changed = false;
            for (const auto & elem : elements)
            {
                auto carrier = makeDateTime64UTCCarrierType(elem);
                if (carrier != elem)
                    changed = true;
                new_elements.push_back(std::move(carrier));
            }
            if (!changed)
                return type;
            if (tuple_type.hasExplicitNames())
                return make_intrusive<DataTypeTuple>(std::move(new_elements), tuple_type.getElementNames());
            return make_intrusive<DataTypeTuple>(std::move(new_elements));
        }
        case TypeIndex::Object:
        {
            const auto & obj_type = assert_cast<const DataTypeObject &>(*type);
            DataTypeObject::TypedPathsMap new_typed_paths;
            bool changed = false;
            for (const auto & [path, path_type] : obj_type.getTypedPaths())
            {
                auto carrier = makeDateTime64UTCCarrierType(path_type);
                if (carrier != path_type)
                    changed = true;
                new_typed_paths.emplace(path, std::move(carrier));
            }
            if (!changed)
                return type;
            return make_intrusive<DataTypeObject>(
                obj_type.getSchemaFormat(),
                std::move(new_typed_paths),
                obj_type.getPathsToSkip(),
                obj_type.getPathRegexpsToSkip(),
                obj_type.getMaxDynamicPaths(),
                obj_type.getMaxDynamicTypes(),
                obj_type.getSharedTypedPaths());
        }
        default:
            return type;
    }
}

/// `exact_datetime64` is only set while building the text of a JSON/Object constant for exact
/// serialization (columnConstantToExactLiteralAST). When set, typed DateTime64/Time64 leaves are rendered
/// in a form that does not depend on the time zone or `date_time_input_format` of the server that reads
/// it: the shard reads the leaf back through its declared type (`JSONExtractTree`'s `DateTime64Node` /
/// `Time64Node`). A Time64 path reads a bare integer as the raw scaled ticks, and a DateTime64 path is
/// rendered by `dateTime64AsExactField`. This must not leak into dynamic JSON paths or Variant/Dynamic,
/// where the value's type is inferred from the JSON token.
///
/// `date_time_as_numbers` is the same answer for a plain `DateTime` leaf, and it is set for every consumer
/// that re-applies the leaf's declared type. It is cleared wherever the value's type is inferred from the
/// literal instead: `Variant`, `Dynamic`, dynamic `JSON` paths, shared data and `JSON` object names.
Field getFieldFromColumnForASTLiteralImpl(
    const ColumnPtr & column,
    size_t row,
    const DataTypePtr & data_type,
    bool is_inside_object,
    bool exact_datetime64,
    bool date_time_as_numbers,
    bool * needs_utc_carrier = nullptr)
{
    /// Nesting is part of the value rather than of the query text, so no parser limit bounds it.
    checkStackSize();

    if (isColumnConst(*column))
        return getFieldFromColumnForASTLiteralImpl(assert_cast<const ColumnConst& >(*column).getDataColumnPtr(), 0, data_type, is_inside_object, exact_datetime64, date_time_as_numbers, needs_utc_carrier);

    switch (data_type->getTypeId())
    {
        case TypeIndex::Nullable:
        {
            const auto & nullable_data_type = assert_cast<const DataTypeNullable &>(*data_type);
            const auto & nullable_column = assert_cast<const ColumnNullable &>(*column);
            if (nullable_column.isNullAt(row))
                return Null();
            return getFieldFromColumnForASTLiteralImpl(nullable_column.getNestedColumnPtr(), row, nullable_data_type.getNestedType(), is_inside_object, exact_datetime64, date_time_as_numbers, needs_utc_carrier);
        }
        case TypeIndex::DateTime64: [[fallthrough]];
        case TypeIndex::Time64:
        {
            /// DateTime64/Time64 are backed by a scaled Int64. Inside a JSON object the exact path renders
            /// them in the form the typed path parses back exactly (see above): a typed Time64 path reads an
            /// integer as the raw ticks, and a typed DateTime64 path reads the field of `dateTime64AsExactField`.
            if (exact_datetime64)
            {
                if (data_type->getTypeId() == TypeIndex::Time64)
                    return Field(static_cast<Int64>((*column)[row].safeGet<DecimalField<Decimal64>>().getValue()));

                const DateTime64 value = assert_cast<const ColumnDateTime64 &>(*column).getElement(row);
                return dateTime64AsExactField(value, assert_cast<const DataTypeDateTime64 &>(*data_type), needs_utc_carrier);
            }
            if (data_type->getTypeId() == TypeIndex::Time64)
                return (*column)[row];
            WriteBufferFromOwnString buf;
            data_type->getDefaultSerialization()->serializeText(*column, row, buf, getDefaultFormatSettings());
            return Field(buf.str());
        }
        case TypeIndex::DateTime:
            /// A `DateTime` is backed by a Unix timestamp, which its declared type reads back exactly, while
            /// local date-time text is shared by two instants across a DST overlap.
            if (date_time_as_numbers)
                return (*column)[row];
            [[fallthrough]];
        case TypeIndex::Date: [[fallthrough]];
        case TypeIndex::Date32:
        {
            /// `Date`/`Date32` text is unambiguous, so it round-trips exactly within the range of the type.
            WriteBufferFromOwnString buf;
            data_type->getDefaultSerialization()->serializeText(*column, row, buf, getDefaultFormatSettings());
            return Field(buf.str());
        }
        case TypeIndex::UInt8:
        {
            auto field = (*column)[row];
            if (isBool(data_type))
                return bool(field.safeGet<bool>());
            return field;
        }

        case TypeIndex::Array:
        {
            const auto & nested_data_type = assert_cast<const DataTypeArray &>(*data_type).getNestedType();
            const auto & array_column = assert_cast<const ColumnArray &>(*column);
            const auto & offsets = array_column.getOffsets();
            const auto & nested_column = array_column.getDataPtr();
            size_t start = offsets[static_cast<ssize_t>(row) - 1];
            size_t end = offsets[row];
            Array array;
            array.reserve(end - start);
            for (size_t i = start; i != end; ++i)
                array.push_back(getFieldFromColumnForASTLiteralImpl(nested_column, i, nested_data_type, is_inside_object, exact_datetime64, date_time_as_numbers, needs_utc_carrier));
            return array;
        }
        case TypeIndex::Map:
        {
            /// If we are inside Object, return Map as Object value instead of Array(Tuple).
            if (is_inside_object)
            {
                const auto & map_type = assert_cast<const DataTypeMap &>(*data_type);
                const auto & map_column = assert_cast<const ColumnMap &>(*column);
                const auto & offsets = map_column.getNestedColumn().getOffsets();
                const auto & key_column = map_column.getNestedData().getColumnPtr(0);
                const auto & value_column = map_column.getNestedData().getColumnPtr(1);
                size_t start = offsets[static_cast<ssize_t>(row) - 1];
                size_t end = offsets[row];
                Object object;
                for (size_t i = start; i != end; ++i)
                {
                    /// Keys become JSON object path names (always strings), so they keep the text form.
                    auto key_field = convertFieldToString(getFieldFromColumnForASTLiteralImpl(key_column, i, map_type.getKeyType(), is_inside_object, false, false));
                    auto value_field = getFieldFromColumnForASTLiteralImpl(value_column, i, map_type.getValueType(), is_inside_object, exact_datetime64, date_time_as_numbers, needs_utc_carrier);
                    object[key_field] = value_field;
                }

                return object;
            }

            const auto & nested_type = assert_cast<const DataTypeMap &>(*data_type).getNestedType();
            const auto & nested_column = assert_cast<const ColumnMap &>(*column).getNestedColumnPtr();
            return getFieldFromColumnForASTLiteralImpl(nested_column, row, nested_type, is_inside_object, exact_datetime64, date_time_as_numbers, needs_utc_carrier);
        }
        case TypeIndex::Tuple:
        {
            const auto & element_types = assert_cast<const DataTypeTuple &>(*data_type).getElements();
            const auto & element_columns = assert_cast<const ColumnTuple &>(*column).getColumns();
            Tuple tuple;
            tuple.reserve(element_columns.size());
            for (size_t i = 0; i != element_types.size(); ++i)
                tuple.push_back(getFieldFromColumnForASTLiteralImpl(element_columns[i], row, element_types[i], is_inside_object, exact_datetime64, date_time_as_numbers, needs_utc_carrier));
            return tuple;
        }
        case TypeIndex::Variant:
        {
            const auto & variant_types = assert_cast<const DataTypeVariant &>(*data_type).getVariants();
            const auto & variant_column = assert_cast<const ColumnVariant &>(*column);
            auto global_discr = variant_column.globalDiscriminatorAt(row);
            if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
                return Null();
            const auto & variant = variant_column.getVariantPtrByGlobalDiscriminator(global_discr);
            size_t variant_offset = variant_column.offsetAt(row);
            /// The active type is not visible in the JSON token, and this walker emits no cast to the member
            /// type, so keep the text form for date-times.
            return getFieldFromColumnForASTLiteralImpl(variant, variant_offset, variant_types[global_discr], is_inside_object, false, false);
        }
        case TypeIndex::Dynamic:
        {
            const auto & dynamic_column = assert_cast<const ColumnDynamic &>(*column);
            const auto & variant_column = dynamic_column.getVariantColumn();
            auto global_discr = variant_column.globalDiscriminatorAt(row);
            if (global_discr != dynamic_column.getSharedVariantDiscriminator())
                return getFieldFromColumnForASTLiteralImpl(dynamic_column.getVariantColumnPtr(), row, dynamic_column.getVariantInfo().variant_type, is_inside_object, false, false);

            const auto & shared_variant = dynamic_column.getSharedVariant();
            auto value_data = shared_variant.getDataAt(variant_column.offsetAt(row));
            ReadBufferFromMemory buf(value_data);
            auto type = decodeDataType(buf);
            auto tmp_column = type->createColumn();
            tmp_column->reserve(1);
            type->getDefaultSerialization()->deserializeBinary(*tmp_column, buf, getDefaultFormatSettings());
            return getFieldFromColumnForASTLiteralImpl(std::move(tmp_column), 0, type, is_inside_object, false, false);
        }
        case TypeIndex::Object:
        {
            const auto & object_column = assert_cast<const ColumnObject &>(*column);
            const auto & typed_paths_types = assert_cast<const DataTypeObject &>(*data_type).getTypedPaths();
            Object object;
            /// Typed paths have an explicit declared type, so DateTime64/Time64 leaves can be rendered in
            /// their exact form. Dynamic and shared-data paths infer their type from the JSON token and must
            /// keep the text form (a bare number there would be read back as a number, not a date-time).
            for (const auto & [path, path_column] : object_column.getTypedPaths())
                object[path] = getFieldFromColumnForASTLiteralImpl(path_column, row, typed_paths_types.at(path), true, exact_datetime64, date_time_as_numbers, needs_utc_carrier);

            for (const auto & [path, path_column] : object_column.getDynamicPaths())
                object[path] = getFieldFromColumnForASTLiteralImpl(path_column, row, make_intrusive<DataTypeDynamic>(), true, false, false);

            const auto & shared_data_offsets = object_column.getSharedDataOffsets();
            const auto [shared_paths, shared_values] = object_column.getSharedDataPathsAndValues();
            size_t start = shared_data_offsets[static_cast<ssize_t>(row) - 1];
            size_t end = shared_data_offsets[row];
            auto dynamic_type = make_intrusive<DataTypeDynamic>();
            auto dynamic_serialization = dynamic_type->getDefaultSerialization();

            FormatSettings format_settings;
            for (size_t i = start; i != end; ++i)
            {
                String path{shared_paths->getDataAt(i)};
                auto value_data = shared_values->getDataAt(i);
                ReadBufferFromMemory buf(value_data);
                auto tmp_column = dynamic_type->createColumn();
                tmp_column->reserve(1);
                dynamic_serialization->deserializeBinary(*tmp_column, buf, format_settings);
                object[path] = getFieldFromColumnForASTLiteralImpl(std::move(tmp_column), 0, dynamic_type, true, false, false);
            }

            return is_inside_object ? Field(object) : Field(convertObjectToString(object));
        }
        default:
            return (*column)[row];
    }
}

}

Field getFieldFromColumnForASTLiteral(const ColumnPtr & column, size_t row, const DataTypePtr & data_type, bool date_time_as_numbers)
{
    return getFieldFromColumnForASTLiteralImpl(column, row, data_type, false, false, date_time_as_numbers);
}

namespace
{

bool isInexactLiteralType(const IDataType & type)
{
    WhichDataType which(type);
    return which.isDecimal() || which.isDateTime64() || which.isTime64() || which.isVariant() || which.isDynamic() || which.isQBit();
}

}

/// True if a value of this type cannot be printed as a plain literal and re-parsed into the same type:
/// a static `Decimal`/`DateTime64`/`Time64` anywhere (all scaled decimals), a `Variant` anywhere (a literal
/// does not keep the active member type), a `Dynamic` whose value's type is not visible in the type, or a
/// `QBit`, whose `Field` is its internal tuple of bit planes.
bool typeNeedsExactLiteralSerialization(const IDataType & type)
{
    return anyInTypeTree(type, isInexactLiteralType);
}

namespace
{

/// Arithmetic can take a `Date32` or `Time` past the range of its type, where its literal saturates.
bool isRangeLimitedLiteralType(const IDataType & type)
{
    WhichDataType which(type);
    return which.isDate32() || which.isTime();
}

bool isDateOrTimeValueOutOfRange(const IColumn & column, size_t row, const IDataType & type)
{
    switch (type.getTypeId())
    {
        case TypeIndex::Date32:
        {
            const Int32 day = assert_cast<const ColumnInt32 &>(column).getElement(row);
            return day < DATE_LUT_MIN_EXTEND_DAY_NUM || day > DATE_LUT_MAX_EXTEND_DAY_NUM;
        }
        case TypeIndex::Time:
        {
            const Int32 seconds = assert_cast<const ColumnInt32 &>(column).getElement(row);
            return seconds < -MAX_TIME_TIMESTAMP || seconds > MAX_TIME_TIMESTAMP;
        }
        case TypeIndex::Time64:
        {
            const Int64 ticks = assert_cast<const ColumnDecimal<Time64> &>(column).getElement(row).value;
            const Int64 max_ticks = maxTicksForTime64(assert_cast<const DataTypeTime64 &>(type).getScaleMultiplier().value);
            return ticks < -max_ticks || ticks > max_ticks;
        }
        default:
            return false;
    }
}

bool hasDateOrTimeOutOfRange(const IColumn & column, const IDataType & type)
{
    checkStackSize();

    if (const auto * const_column = typeid_cast<const ColumnConst *>(&column))
        return hasDateOrTimeOutOfRange(const_column->getDataColumn(), type);

    switch (type.getTypeId())
    {
        case TypeIndex::Date32:
        case TypeIndex::Time:
            for (size_t i = 0; i < column.size(); ++i)
                if (isDateOrTimeValueOutOfRange(column, i, type))
                    return true;
            return false;
        case TypeIndex::Nullable:
            return hasDateOrTimeOutOfRange(
                assert_cast<const ColumnNullable &>(column).getNestedColumn(), *assert_cast<const DataTypeNullable &>(type).getNestedType());
        case TypeIndex::LowCardinality:
            return hasDateOrTimeOutOfRange(
                *assert_cast<const ColumnLowCardinality &>(column).getDictionary().getNestedColumn(),
                *assert_cast<const DataTypeLowCardinality &>(type).getDictionaryType());
        case TypeIndex::Array:
            return hasDateOrTimeOutOfRange(
                assert_cast<const ColumnArray &>(column).getData(), *assert_cast<const DataTypeArray &>(type).getNestedType());
        case TypeIndex::Map:
            return hasDateOrTimeOutOfRange(
                assert_cast<const ColumnMap &>(column).getNestedColumn(), *assert_cast<const DataTypeMap &>(type).getNestedType());
        case TypeIndex::Tuple:
        {
            const auto & element_types = assert_cast<const DataTypeTuple &>(type).getElements();
            const auto & element_columns = assert_cast<const ColumnTuple &>(column).getColumns();
            for (size_t i = 0; i != element_types.size(); ++i)
                if (hasDateOrTimeOutOfRange(*element_columns[i], *element_types[i]))
                    return true;
            return false;
        }
        default:
            return false;
    }
}

UInt32 decimalFieldScale(const Field & field)
{
    switch (field.getType())
    {
        case Field::Types::Decimal32: return field.safeGet<DecimalField<Decimal32>>().getScale();
        case Field::Types::Decimal64: return field.safeGet<DecimalField<Decimal64>>().getScale();
        case Field::Types::Decimal128: return field.safeGet<DecimalField<Decimal128>>().getScale();
        case Field::Types::Decimal256: return field.safeGet<DecimalField<Decimal256>>().getScale();
        case Field::Types::Decimal512: return field.safeGet<DecimalField<Decimal512>>().getScale();
        default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected a decimal field");
    }
}

/// Bare textual form of a decimal value (digits and decimal point, no quotes), independent of how
/// FieldVisitorToString chooses to render decimals.
String decimalFieldToText(const Field & field)
{
    WriteBufferFromOwnString wb;
    switch (field.getType())
    {
        case Field::Types::Decimal32: { const auto & d = field.safeGet<DecimalField<Decimal32>>(); writeText(d.getValue(), d.getScale(), wb); break; }
        case Field::Types::Decimal64: { const auto & d = field.safeGet<DecimalField<Decimal64>>(); writeText(d.getValue(), d.getScale(), wb); break; }
        case Field::Types::Decimal128: { const auto & d = field.safeGet<DecimalField<Decimal128>>(); writeText(d.getValue(), d.getScale(), wb); break; }
        case Field::Types::Decimal256: { const auto & d = field.safeGet<DecimalField<Decimal256>>(); writeText(d.getValue(), d.getScale(), wb); break; }
        case Field::Types::Decimal512: { const auto & d = field.safeGet<DecimalField<Decimal512>>(); writeText(d.getValue(), d.getScale(), wb); break; }
        default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected a decimal field");
    }
    return wb.str();
}

template <typename T>
bool decimalFitsPrecision(const Field & field, const IDataType & type)
{
    using NativeType = typename T::NativeType;
    const NativeType raw = field.safeGet<DecimalField<T>>().getValue().value;
    const NativeType bound = DecimalUtils::scaleMultiplier<NativeType>(getDecimalPrecision(type));
    return raw > -bound && raw < bound;
}

bool decimalFieldFitsPrecision(const Field & field, const IDataType & type)
{
    switch (field.getType())
    {
        case Field::Types::Decimal32: return decimalFitsPrecision<Decimal32>(field, type);
        case Field::Types::Decimal64: return decimalFitsPrecision<Decimal64>(field, type);
        case Field::Types::Decimal128: return decimalFitsPrecision<Decimal128>(field, type);
        case Field::Types::Decimal256: return decimalFitsPrecision<Decimal256>(field, type);
        case Field::Types::Decimal512: return decimalFitsPrecision<Decimal512>(field, type);
        default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected a decimal field");
    }
}

/// `String -> Decimal` rejects more digits than the precision of the type, while the type holds every value of
/// its native integer, so a value beyond the precision is sent as that integer.
template <typename T>
ASTPtr makeDecimalLiteralASTImpl(const Field & field, const IDataType & type)
{
    using NativeType = typename T::NativeType;
    const NativeType raw = field.safeGet<DecimalField<T>>().getValue().value;
    if (decimalFitsPrecision<T>(field, type))
        return makeASTFunction("_CAST", make_intrusive<ASTLiteral>(decimalFieldToText(field)), make_intrusive<ASTLiteral>(type.getName()));

    auto native = makeASTFunction("_CAST", make_intrusive<ASTLiteral>(toString(raw)), make_intrusive<ASTLiteral>(String(TypeName<NativeType>)));
    return makeASTFunction("reinterpret", std::move(native), make_intrusive<ASTLiteral>(type.getName()));
}

ASTPtr makeDecimalLiteralAST(const Field & field, const IDataType & type)
{
    switch (field.getType())
    {
        case Field::Types::Decimal32: return makeDecimalLiteralASTImpl<Decimal32>(field, type);
        case Field::Types::Decimal64: return makeDecimalLiteralASTImpl<Decimal64>(field, type);
        case Field::Types::Decimal128: return makeDecimalLiteralASTImpl<Decimal128>(field, type);
        case Field::Types::Decimal256: return makeDecimalLiteralASTImpl<Decimal256>(field, type);
        case Field::Types::Decimal512: return makeDecimalLiteralASTImpl<Decimal512>(field, type);
        default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected a decimal field");
    }
}

ASTPtr makeASTFunctionFromList(std::string_view name, ASTs children)
{
    auto function = make_intrusive<ASTFunction>();
    function->name = name;
    function->arguments = make_intrusive<ASTExpressionList>();
    function->children.push_back(function->arguments);
    function->arguments->children = std::move(children);
    return function;
}

/// Serialize a decimal value as an exact `String -> Decimal` cast, with a carrier Decimal type wide
/// enough to hold every significant digit (e.g. a DateTime64(9)/Time64(9) value can need 19 digits,
/// overflowing Decimal64). String -> Decimal parses the digits exactly, avoiding Float64 rounding.
ASTPtr makeExactDecimalCarrierAST(const Field & field)
{
    const String text = decimalFieldToText(field);
    const UInt32 scale = decimalFieldScale(field);

    /// Required precision is the number of integer-part digits plus the scale. Counting all digit
    /// characters of the (trailing-zero-stripped) text would undercount when the fractional part is
    /// zero, e.g. "1698543000" with scale 9 needs precision 19, not 10.
    size_t integer_digits = 0;
    for (char c : text)
    {
        if (c == '.')
            break;
        if (c >= '0' && c <= '9')
            ++integer_digits;
    }
    const size_t needed_precision = (integer_digits != 0 ? integer_digits : 1) + scale;
    const char * decimal_type_name = "Decimal256";
    if (needed_precision <= 9)
        decimal_type_name = "Decimal32";
    else if (needed_precision <= 18)
        decimal_type_name = "Decimal64";
    else if (needed_precision <= 38)
        decimal_type_name = "Decimal128";

    const String carrier_type_name = String(decimal_type_name) + "(" + std::to_string(scale) + ")";
    return makeASTFunction("_CAST", make_intrusive<ASTLiteral>(text), make_intrusive<ASTLiteral>(carrier_type_name));
}

/// A conversion to `Date32`/`Time`/`Time64` does not keep a value past the range of the type, and `plus` does.
ASTPtr makeOffsetCastAST(ASTPtr base, Int64 offset, const String & type_name)
{
    return makeASTFunction(
        "_CAST", makeASTFunction("plus", std::move(base), make_intrusive<ASTLiteral>(offset)), make_intrusive<ASTLiteral>(type_name));
}

ASTPtr columnConstantToExactLiteralASTImpl(
    const ColumnPtr & column,
    size_t row,
    const DataTypePtr & type,
    bool date_time_as_numbers)
{
    /// Nesting is part of the value rather than of the query text, so no parser limit bounds it.
    checkStackSize();

    /// Subtrees the default literal path already serializes exactly are left unchanged.
    if (!typeMayNeedExactLiteralSerialization(*type))
        return make_intrusive<ASTLiteral>(getFieldFromColumnForASTLiteral(column, row, type, date_time_as_numbers));

    if (isColumnConst(*column))
        return columnConstantToExactLiteralASTImpl(assert_cast<const ColumnConst &>(*column).getDataColumnPtr(), 0, type, date_time_as_numbers);

    switch (type->getTypeId())
    {
        case TypeIndex::Nullable:
        {
            const auto & nullable_column = assert_cast<const ColumnNullable &>(*column);
            if (nullable_column.isNullAt(row))
                return make_intrusive<ASTLiteral>(Null());
            return columnConstantToExactLiteralASTImpl(
                nullable_column.getNestedColumnPtr(), row, assert_cast<const DataTypeNullable &>(*type).getNestedType(), date_time_as_numbers);
        }
        case TypeIndex::Decimal32:
        case TypeIndex::Decimal64:
        case TypeIndex::Decimal128:
        case TypeIndex::Decimal256:
        case TypeIndex::Decimal512:
            /// Reconstruct with the value's exact decimal type so it stays a valid Variant member.
            return makeDecimalLiteralAST((*column)[row], *type);
        case TypeIndex::QBit:
        {
            /// A QBit `Field` is its tuple of bit planes, which does not cast back to QBit. The bit patterns of its elements do,
            /// exactly (NaN sign and payload included) and whatever the byte order of either server.
            const auto & element_type = assert_cast<const DataTypeQBit &>(*type).getElementType();
            const auto elements = castColumn({column->cut(row, 1), type, ""}, make_intrusive<DataTypeArray>(element_type));
            const auto & values = assert_cast<const ColumnArray &>(*elements).getData();
            Array bit_patterns;
            bit_patterns.reserve(values.size());
            for (size_t i = 0; i < values.size(); ++i)
                bit_patterns.push_back(values.get64(i));
            auto patterns = makeASTFunction(
                "_CAST", make_intrusive<ASTLiteral>(std::move(bit_patterns)),
                make_intrusive<ASTLiteral>(fmt::format("Array(UInt{})", 8 * element_type->getSizeOfValueInMemory())));
            auto bytes = makeASTFunction("reinterpret", std::move(patterns), make_intrusive<ASTLiteral>("String"));
            auto array = makeASTFunction("reinterpret", std::move(bytes), make_intrusive<ASTLiteral>("Array(" + element_type->getName() + ")"));
            return makeASTFunction("_CAST", std::move(array), make_intrusive<ASTLiteral>(type->getName()));
        }
        case TypeIndex::DateTime64:
        {
            /// Reinterpreting the raw ticks round-trips every value; a cast from a number or text saturates out of range.
            /// The outer `_CAST` makes the receiver name the constant like the initiator.
            const Int64 ticks = (*column)[row].safeGet<DecimalField<DateTime64>>().getValue().value;
            auto ticks_ast
                = makeASTFunction("_CAST", make_intrusive<ASTLiteral>(std::to_string(ticks)), make_intrusive<ASTLiteral>("Int64"));
            auto value = makeASTFunction("reinterpret", std::move(ticks_ast), make_intrusive<ASTLiteral>(type->getName()));
            return makeASTFunction("_CAST", std::move(value), make_intrusive<ASTLiteral>(type->getName()));
        }
        case TypeIndex::Time64:
        {
            /// Exact decimal ticks via the carrier: a bare numeric literal would round through Float64.
            if (!isDateOrTimeValueOutOfRange(*column, row, *type))
                return makeASTFunction(
                    "_CAST", makeExactDecimalCarrierAST((*column)[row]), make_intrusive<ASTLiteral>(type->getName()));
            /// The part below one second is in range, and `plus` adds whole seconds.
            const auto & time64_type = assert_cast<const DataTypeTime64 &>(*type);
            const Int64 ticks = assert_cast<const ColumnDecimal<Time64> &>(*column).getElement(row).value;
            const Int64 multiplier = time64_type.getScaleMultiplier().value;
            auto fraction = makeASTFunction(
                "_CAST", makeExactDecimalCarrierAST(Field(DecimalField<Decimal64>(Decimal64(ticks % multiplier), time64_type.getScale()))),
                make_intrusive<ASTLiteral>(type->getName()));
            return makeOffsetCastAST(std::move(fraction), ticks / multiplier, type->getName());
        }
        case TypeIndex::Date32:
        case TypeIndex::Time:
        {
            /// Every leaf names its type, so an array of in-range and out-of-range values has one element type.
            if (!isDateOrTimeValueOutOfRange(*column, row, *type))
                return makeCastToTypeNameAST(
                    make_intrusive<ASTLiteral>(getFieldFromColumnForASTLiteral(column, row, type, date_time_as_numbers)), type->getName());
            auto zero = makeASTFunction("_CAST", make_intrusive<ASTLiteral>(UInt64(0)), make_intrusive<ASTLiteral>(type->getName()));
            return makeOffsetCastAST(std::move(zero), assert_cast<const ColumnInt32 &>(*column).getElement(row), type->getName());
        }
        case TypeIndex::LowCardinality:
        {
            const auto & low_cardinality_column = assert_cast<const ColumnLowCardinality &>(*column);
            return columnConstantToExactLiteralASTImpl(
                low_cardinality_column.getDictionary().getNestedColumn(), low_cardinality_column.getIndexes().getUInt(row),
                assert_cast<const DataTypeLowCardinality &>(*type).getDictionaryType(), date_time_as_numbers);
        }
        case TypeIndex::Array:
        {
            const auto & array_column = assert_cast<const ColumnArray &>(*column);
            const auto & nested_type = assert_cast<const DataTypeArray &>(*type).getNestedType();
            const auto & offsets = array_column.getOffsets();
            const auto & nested_column = array_column.getDataPtr();
            size_t start = offsets[static_cast<ssize_t>(row) - 1];
            size_t end = offsets[row];
            ASTs elements;
            for (size_t i = start; i < end; ++i)
                elements.push_back(columnConstantToExactLiteralASTImpl(nested_column, i, nested_type, date_time_as_numbers));
            return makeASTFunctionFromList("array", std::move(elements));
        }
        case TypeIndex::Tuple:
        {
            const auto & element_types = assert_cast<const DataTypeTuple &>(*type).getElements();
            const auto & element_columns = assert_cast<const ColumnTuple &>(*column).getColumns();
            ASTs elements;
            for (size_t i = 0; i != element_types.size(); ++i)
                elements.push_back(columnConstantToExactLiteralASTImpl(element_columns[i], row, element_types[i], date_time_as_numbers));
            return makeASTFunctionFromList("tuple", std::move(elements));
        }
        case TypeIndex::Map:
        {
            const auto & map_type = assert_cast<const DataTypeMap &>(*type);
            const auto & map_column = assert_cast<const ColumnMap &>(*column);
            const auto & offsets = map_column.getNestedColumn().getOffsets();
            const auto & keys = map_column.getNestedData().getColumnPtr(0);
            const auto & values = map_column.getNestedData().getColumnPtr(1);
            size_t start = offsets[static_cast<ssize_t>(row) - 1];
            size_t end = offsets[row];
            /// An empty map has no leaf to serialize, and an argumentless `map` is inferred as
            /// `Map(Nothing, Nothing)`, which cannot be converted to a map type carrying a `Variant`. The
            /// empty literal is inferred as `Array(Nothing)`, so name the map type on it as well, or a
            /// non-empty sibling in the same parent resolves against an array instead of a map.
            if (start == end)
                return makeCastToTypeNameAST(
                    make_intrusive<ASTLiteral>(getFieldFromColumnForASTLiteral(column, row, type, date_time_as_numbers)),
                    type->getName());
            ASTs elements;
            for (size_t i = start; i < end; ++i)
            {
                elements.push_back(columnConstantToExactLiteralASTImpl(keys, i, map_type.getKeyType(), date_time_as_numbers));
                elements.push_back(columnConstantToExactLiteralASTImpl(values, i, map_type.getValueType(), date_time_as_numbers));
            }
            return makeASTFunctionFromList("map", std::move(elements));
        }
        case TypeIndex::Variant:
        {
            const auto & variant_types = assert_cast<const DataTypeVariant &>(*type).getVariants();
            const auto & variant_column = assert_cast<const ColumnVariant &>(*column);
            auto global_discr = variant_column.globalDiscriminatorAt(row);
            /// Conversion to `Variant` is allowed only from a type equal by name to one of its members, and a
            /// literal does not keep that name (a `Point` is inferred back as `Tuple(Float64, Float64)`, an
            /// `Array(UInt64)` as `Array(UInt8)`), so name the member type. Name the whole `Variant` too:
            /// `array` and `map` resolve their result type from their arguments before an enclosing cast runs.
            if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
                return makeCastToTypeNameAST(make_intrusive<ASTLiteral>(Null()), type->getName());
            const auto & member_type = variant_types[global_discr];
            auto member_ast = makeCastToTypeNameAST(
                columnConstantToExactLiteralASTImpl(
                    variant_column.getVariantPtrByGlobalDiscriminator(global_discr), variant_column.offsetAt(row), member_type,
                    date_time_as_numbers),
                member_type->getName());
            /// A string-like member needs more: conversion of a string to a `Variant` with several members
            /// parses the text and picks whichever member it parses as, so `'42'` under
            /// `Variant(String, UInt64)` would arrive as a `UInt64`. A single-member `Variant` is not parsed.
            if (variant_types.size() > 1 && isStringOrFixedString(removeNullable(removeLowCardinality(member_type))))
                member_ast = makeCastToTypeNameAST(
                    std::move(member_ast), make_intrusive<DataTypeVariant>(DataTypes{member_type})->getName());
            return makeCastToTypeNameAST(std::move(member_ast), type->getName());
        }
        case TypeIndex::Dynamic:
        {
            const auto & dynamic_column = assert_cast<const ColumnDynamic &>(*column);
            const auto & variant_column = dynamic_column.getVariantColumn();
            auto global_discr = variant_column.globalDiscriminatorAt(row);
            if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
                return make_intrusive<ASTLiteral>(Null());

            /// A literal alone loses the member type (an `Enum8` is inferred back as its number): name it and the `Dynamic` type.
            /// A consumer that clears `date_time_as_numbers` has no `Dynamic` and gets the bare member literal.
            auto name_member = [&](ASTPtr member_ast, const DataTypePtr & member_type)
            {
                if (!date_time_as_numbers)
                    return member_ast;
                return makeCastToTypeNameAST(makeCastToTypeNameAST(std::move(member_ast), member_type->getName()), type->getName());
            };

            if (global_discr != dynamic_column.getSharedVariantDiscriminator())
            {
                const auto & variant_types
                    = assert_cast<const DataTypeVariant &>(*dynamic_column.getVariantInfo().variant_type).getVariants();
                return name_member(
                    columnConstantToExactLiteralASTImpl(
                        variant_column.getVariantPtrByGlobalDiscriminator(global_discr), variant_column.offsetAt(row),
                        variant_types[global_discr], date_time_as_numbers),
                    variant_types[global_discr]);
            }

            /// Value stored in the shared binary variant (e.g. Dynamic(max_types=0)): decode its type
            /// and value and recurse, so a decimal-backed shared value is still serialized exactly.
            const auto & shared_variant = dynamic_column.getSharedVariant();
            auto value_data = shared_variant.getDataAt(variant_column.offsetAt(row));
            ReadBufferFromMemory buf(value_data);
            auto decoded_type = decodeDataType(buf);
            auto tmp_column = decoded_type->createColumn();
            tmp_column->reserve(1);
            decoded_type->getDefaultSerialization()->deserializeBinary(*tmp_column, buf, getDefaultFormatSettings());
            return name_member(
                columnConstantToExactLiteralASTImpl(std::move(tmp_column), 0, decoded_type, date_time_as_numbers),
                decoded_type);
        }
        case TypeIndex::Object:
        {
            /// JSON has no per-leaf literal syntax, so it is serialized as a JSON-text String cast to the
            /// object type. Render typed DateTime64/Time64 leaves in a format- and timezone-independent form;
            /// if any typed DateTime64 leaf outside `[1970, 2286]` needs a `UTC`-typed carrier (implicit zone
            /// or DST overlap with more precision than `Float64` preserves), parse into the `UTC` carrier
            /// `JSON` first and cast back to `type`.
            bool needs_utc_carrier = false;
            Field json_field = getFieldFromColumnForASTLiteralImpl(
                column, row, type, /*is_inside_object=*/false, /*exact_datetime64=*/true, date_time_as_numbers, &needs_utc_carrier);
            if (!needs_utc_carrier)
                return make_intrusive<ASTLiteral>(std::move(json_field));

            auto carrier_type = makeDateTime64UTCCarrierType(type);
            if (carrier_type != type)
            {
                Field utc_json_field = getFieldFromColumnForASTLiteralImpl(
                    column, row, carrier_type, /*is_inside_object=*/false, /*exact_datetime64=*/true, date_time_as_numbers, nullptr);
                auto inner_cast = makeASTFunction(
                    "_CAST", make_intrusive<ASTLiteral>(std::move(utc_json_field)), make_intrusive<ASTLiteral>(carrier_type->getName()));
                return makeASTFunction("_CAST", std::move(inner_cast), make_intrusive<ASTLiteral>(type->getName()));
            }

            return make_intrusive<ASTLiteral>(std::move(json_field));
        }
        default:
            return make_intrusive<ASTLiteral>(getFieldFromColumnForASTLiteral(column, row, type, date_time_as_numbers));
    }
}

}

bool typeMayNeedExactLiteralSerialization(const IDataType & type)
{
    return anyInTypeTree(type, [](const IDataType & nested) { return isInexactLiteralType(nested) || isRangeLimitedLiteralType(nested); });
}

bool constantNeedsExactLiteralSerialization(const IColumn & column, const IDataType & type)
{
    return typeNeedsExactLiteralSerialization(type)
        || (anyInTypeTree(type, isRangeLimitedLiteralType) && hasDateOrTimeOutOfRange(column, type));
}

ASTPtr columnConstantToExactLiteralAST(
    const ColumnPtr & column,
    size_t row,
    const DataTypePtr & type,
    bool date_time_as_numbers)
{
    return columnConstantToExactLiteralASTImpl(column, row, type, date_time_as_numbers);
}

namespace
{

bool tryGetFieldWithDecimalsAsTextImpl(const ColumnPtr & column, size_t row, const DataTypePtr & type, bool date_time_as_numbers, Field & result)
{
    /// Nesting is part of the value rather than of the query text, so no parser limit bounds it.
    checkStackSize();

    if (!typeNeedsExactLiteralSerialization(*type))
    {
        result = getFieldFromColumnForASTLiteral(column, row, type, date_time_as_numbers);
        return true;
    }

    if (isColumnConst(*column))
        return tryGetFieldWithDecimalsAsTextImpl(
            assert_cast<const ColumnConst &>(*column).getDataColumnPtr(), 0, type, date_time_as_numbers, result);

    switch (type->getTypeId())
    {
        case TypeIndex::Nullable:
        {
            /// Older servers, such as 26.10, cannot cast a literal that mixes tuples with NULL to `Array(Nullable(Tuple(...)))`.
            const auto & nested_type = assert_cast<const DataTypeNullable &>(*type).getNestedType();
            if (!isDecimal(nested_type))
                return false;

            const auto & nullable_column = assert_cast<const ColumnNullable &>(*column);
            if (nullable_column.isNullAt(row))
            {
                result = Field();
                return true;
            }
            return tryGetFieldWithDecimalsAsTextImpl(nullable_column.getNestedColumnPtr(), row, nested_type, date_time_as_numbers, result);
        }
        case TypeIndex::Decimal32:
        case TypeIndex::Decimal64:
        case TypeIndex::Decimal128:
        case TypeIndex::Decimal256:
        case TypeIndex::Decimal512:
        {
            const Field value = (*column)[row];
            if (!decimalFieldFitsPrecision(value, *type))
                return false;
            result = Field(decimalFieldToText(value));
            return true;
        }
        case TypeIndex::Array:
        {
            const auto & array_column = assert_cast<const ColumnArray &>(*column);
            const auto & nested_type = assert_cast<const DataTypeArray &>(*type).getNestedType();
            const auto & offsets = array_column.getOffsets();
            const auto & nested_column = array_column.getDataPtr();
            size_t start = offsets[static_cast<ssize_t>(row) - 1];
            size_t end = offsets[row];
            Array array;
            array.reserve(end - start);
            for (size_t i = start; i != end; ++i)
            {
                if (!tryGetFieldWithDecimalsAsTextImpl(nested_column, i, nested_type, date_time_as_numbers, array.emplace_back()))
                    return false;
            }
            result = Field(std::move(array));
            return true;
        }
        case TypeIndex::Tuple:
        {
            const auto & element_types = assert_cast<const DataTypeTuple &>(*type).getElements();
            const auto & element_columns = assert_cast<const ColumnTuple &>(*column).getColumns();
            Tuple tuple;
            tuple.reserve(element_types.size());
            for (size_t i = 0; i != element_types.size(); ++i)
            {
                if (!tryGetFieldWithDecimalsAsTextImpl(element_columns[i], row, element_types[i], date_time_as_numbers, tuple.emplace_back()))
                    return false;
            }
            result = Field(std::move(tuple));
            return true;
        }
        case TypeIndex::Map:
            /// The literal of a `Map` is the array of its key-value tuples, as in `getFieldFromColumnForASTLiteral`.
            return tryGetFieldWithDecimalsAsTextImpl(
                assert_cast<const ColumnMap &>(*column).getNestedColumnPtr(), row, assert_cast<const DataTypeMap &>(*type).getNestedType(),
                date_time_as_numbers, result);
        default:
            return false;
    }
}

}

bool tryGetFieldWithDecimalsAsText(const ColumnPtr & column, size_t row, const DataTypePtr & type, bool date_time_as_numbers, Field & result)
{
    /// The literal of a `Date32` or `Time` past the range of its type saturates.
    if (hasDateOrTimeOutOfRange(*column, *type))
        return false;

    return tryGetFieldWithDecimalsAsTextImpl(column, row, type, date_time_as_numbers, result);
}

ASTPtr makeCastToTypeNameAST(ASTPtr value, const String & type_name)
{
    if (const auto * func = value->as<ASTFunction>();
        func && func->name == "_CAST" && func->arguments && func->arguments->children.size() == 2)
    {
        if (const auto * type_literal = func->arguments->children[1]->as<ASTLiteral>();
            type_literal && type_literal->value.getType() == Field::Types::String
            && type_literal->value.safeGet<String>() == type_name)
            return value;
    }
    return makeASTFunction("_CAST", std::move(value), make_intrusive<ASTLiteral>(type_name));
}

/// Verify that a subsequent reference to a MATERIALIZED CTE produced the same projection
/// types as the storage that was created from the first reference.
///
/// Each reference to a MATERIALIZED CTE clones the body subquery and re-resolves it in the
/// scope of that reference. Normally all clones must produce identical projection types
/// (otherwise the single shared storage cannot satisfy all readers). Type drift across
/// clones is possible when the body resolves identifiers from outer scope that take
/// different values per call site (for example, aliases from the calling subquery's
/// projection are inlined as different constants).
///
/// Without this check the planner would create the storage with one set of column types
/// but feed it data with another set, leading to a `Bad cast` `LOGICAL_ERROR` at read time
/// inside `MemorySource::fillPhysicalColumns`. Detecting the mismatch here turns the
/// silent corruption into a clear analysis-time error.
bool verifyMaterializedCTESubqueryMatchesStorage(
    const QueryTreeNodePtr & subquery,
    const StoragePtr & storage,
    const ContextPtr & context,
    const std::string & cte_name,
    const QueryTreeNodePtr & scope_node,
    bool throw_on_mismatch)
{
    const NamesAndTypes & projection_columns = subquery->as<QueryNode>()
        ? subquery->as<QueryNode>()->getProjectionColumns()
        : subquery->as<UnionNode>()->computeProjectionColumns();

    auto storage_metadata = storage->getInMemoryMetadataPtr(context, /*throw_on_invalid=*/false);
    const NamesAndTypesList storage_columns = storage_metadata->getColumns().getOrdinary();

    if (projection_columns.size() != storage_columns.size())
    {
        if (!throw_on_mismatch)
            return false;

        throw Exception(ErrorCodes::TYPE_MISMATCH,
            "Materialized CTE '{}' has inconsistent projection across references: storage has {} columns, "
            "but this reference resolved to {}. In scope {}",
            cte_name, storage_columns.size(), projection_columns.size(),
            scope_node->formatASTForErrorMessage());
    }

    auto storage_it = storage_columns.begin();
    for (size_t i = 0; i < projection_columns.size(); ++i, ++storage_it)
    {
        if (!projection_columns[i].type->equals(*storage_it->type))
        {
            if (!throw_on_mismatch)
                return false;

            throw Exception(ErrorCodes::TYPE_MISMATCH,
                "Materialized CTE '{}' has inconsistent column types across references: column '{}' has type {} in storage "
                "but this reference resolved to type {}. This usually means the CTE body references identifiers "
                "from outer scope (e.g. aliases from the calling subquery) that take different values per call site. "
                "Materialized CTEs cannot have such dependencies. In scope {}",
                cte_name,
                storage_it->name,
                storage_it->type->getName(),
                projection_columns[i].type->getName(),
                scope_node->formatASTForErrorMessage());
        }
    }

    return true;
}

bool isInsertedDataOfTableFunction(const StoragePtr & storage, const StorageID & storage_id, const ContextPtr & context)
{
    auto view_source = context->getViewSource();
    return view_source && storage == view_source && !context->isViewInnerQuery()
        && storage_id.database_name == ITableFunction::getDatabaseName()
        && !DatabaseCatalog::instance().isDatabaseExist(storage_id.database_name);
}


namespace
{

bool findPathInAST(const IAST & node, const IAST * target, std::vector<size_t> & path)
{
    if (&node == target)
        return true;
    for (size_t i = 0; i < node.children.size(); ++i)
    {
        path.push_back(i);
        if (findPathInAST(*node.children[i], target, path))
            return true;
        path.pop_back();
    }
    return false;
}

/// The `SELECT` a query node was built from, if there is one with a `FROM`.
const ASTSelectQuery * getScopeSelect(const IAST * scope_ast)
{
    /// A subquery's node keeps the union around its `SELECT`, which is the scope when it is the only one.
    if (const auto * select_with_union = scope_ast ? scope_ast->as<ASTSelectWithUnionQuery>() : nullptr;
        select_with_union && select_with_union->list_of_selects && select_with_union->list_of_selects->children.size() == 1)
        scope_ast = select_with_union->list_of_selects->children.front().get();

    const auto * select = scope_ast ? scope_ast->as<ASTSelectQuery>() : nullptr;
    if (!select || !select->tables())
        return nullptr;
    return select;
}

/// The whole `SELECT` is hashed, with the role of each clause and its flags, so `WHERE` and `PREWHERE` over the
/// same condition differ. A shallow copy without the `SETTINGS` clause leaves the query itself untouched.
SipHash hashScopeSelect(const ASTSelectQuery & select)
{
    SipHash hash;
    ASTSelectQuery scope_without_settings(select);
    scope_without_settings.setExpression(ASTSelectQuery::Expression::SETTINGS, {});
    scope_without_settings.updateTreeHash(hash, /*ignore_aliases=*/false);
    return hash;
}

}

TableOccurrences collectTableOccurrences(const QueryTreeNodePtr & tree)
{
    TableOccurrences result;
    std::unordered_map<UInt128, size_t> counts;
    std::vector<const IQueryTreeNode *> stack{tree.get()};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        if (!node)
            continue;

        /// Walked by hand rather than with `extractTableExpressions`: an unresolved query, such as the argument
        /// of a `view` table function, has an identifier for its join tree, and that is not an error here.
        /// A scope without a `SELECT` to identify its tables by records none of them, and its subqueries are its children.
        const auto * query_node = node->as<QueryNode>();
        if (const auto * scope_select = query_node ? getScopeSelect(query_node->getOriginalAST().get()) : nullptr)
        {
            /// Taken at the first table found in this scope, and then for all of them.
            std::optional<SipHash> scope_hash;
            std::vector<const IQueryTreeNode *> join_tree{query_node->getJoinTreeNode().get()};
            while (!join_tree.empty())
            {
                const auto * table_expression = join_tree.back();
                join_tree.pop_back();
                if (!table_expression)
                    continue;

                if (const auto * join_node = table_expression->as<JoinNode>())
                {
                    join_tree.push_back(join_node->getLeftTableExpressionNode().get());
                    join_tree.push_back(join_node->getRightTableExpressionNode().get());
                }
                else if (const auto * cross_join_node = table_expression->as<CrossJoinNode>())
                {
                    for (const auto & cross_joined : cross_join_node->getTableExpressions())
                        join_tree.push_back(cross_joined.get());
                }
                else if (const auto * array_join_node = table_expression->as<ArrayJoinNode>())
                {
                    join_tree.push_back(array_join_node->getTableExpressionNode().get());
                }
                else if (table_expression->getNodeType() == QueryTreeNodeType::TABLE)
                {
                    const auto & table_expression_ast = table_expression->getOriginalAST();
                    std::vector<size_t> path;
                    if (!table_expression_ast || !findPathInAST(*scope_select->tables(), table_expression_ast.get(), path))
                        continue;

                    if (!scope_hash)
                        scope_hash = hashScopeSelect(*scope_select);
                    /// Every table of one scope shares its hash: in `FROM d, t AS a, t AS b` both reads of `t` would get one
                    /// identity, be counted twice and never be paired. The path to the table under `FROM` tells them
                    /// apart, and it is the same in both builds: it is taken in the AST, which passes reordering the
                    /// join tree do not touch.
                    SipHash hash = *scope_hash;
                    hash.update(path.size());
                    for (size_t index : path)
                        hash.update(index);
                    const auto identity = hash.get128();

                    ++counts[identity];
                    result.identity_by_ast.emplace(table_expression_ast, identity);
                }
            }
        }

        for (const auto & child : node->getChildren())
            stack.push_back(child.get());
    }

    std::erase_if(result.identity_by_ast, [&](const auto & table) { return counts.at(table.second) != 1; });
    return result;
}

void removeAliasesRecursive(QueryTreeNodePtr & node)
{
    if (!node)
        return;

    node->removeAlias();

    auto node_type = node->getNodeType();
    if (node_type == QueryTreeNodeType::QUERY
        || node_type == QueryTreeNodeType::UNION
        || node_type == QueryTreeNodeType::LAMBDA)
        return;

    for (auto & child : node->getChildren())
        removeAliasesRecursive(child);
}

}
