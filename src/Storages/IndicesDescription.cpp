#include <Common/DateLUT.h>
#include <Common/SipHash.h>
#include <Interpreters/Context.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Functions/IFunction.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/misc.h>
#include <Planner/AnalyzeExpression.h>
#include <Storages/IndicesDescription.h>

#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTWithAlias.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Storages/extractKeyExpressionList.h>

#include <Storages/ReplaceAliasByExpressionVisitor.h>

#include <Core/Defines.h>
#include <unordered_set>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <Common/Exception.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int INCORRECT_QUERY;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

/// True if the expression calls only comparisons and logical functions, whose captured state `updateHash` records.
bool callsOnlyStatelessFunctions(const IAST & ast)
{
    static const std::unordered_set<std::string_view> functions = {
        "and", "or", "not", "xor", "equals", "notEquals", "less", "greater", "lessOrEquals", "greaterOrEquals", "isNull", "isNotNull"};
    if (const auto * function = ast.as<ASTFunction>(); function && !functions.contains(function->name))
        return false;
    for (const auto & child : ast.children)
        if (!callsOnlyStatelessFunctions(*child))
            return false;
    return true;
}

/// True for types whose values and comparisons do not depend on a time zone.
bool isTimeZoneFreeType(const DataTypePtr & type)
{
    const WhichDataType which(removeNullable(removeLowCardinality(type)));
    return which.isNativeUInt() || which.isNativeInt() || which.isFloat() || which.isDecimal() || which.isStringOrFixedString()
        || which.isEnum() || which.isUUID() || which.isIPv4() || which.isIPv6() || which.isNothing();
}

/// Calls `fn` with the value of each `preprocessor` / `postprocessor` argument of a text index.
template <typename F>
void forEachTransformArgument(const ASTPtr & arguments, F && fn)
{
    for (const auto & child : arguments->children)
    {
        auto * func = child->as<ASTFunction>();
        if (!func || func->name != "equals" || !func->arguments || func->arguments->children.size() != 2)
            continue;

        const auto * key = func->arguments->children[0]->as<ASTIdentifier>();
        if (key && (key->name() == "preprocessor" || key->name() == "postprocessor"))
            fn(func->arguments->children[1]);
    }
}

void expandTextIndexTransformAliases(const ASTPtr & arguments, const ColumnsDescription & columns)
{
    using ReplaceAliasToExprVisitor = InDepthNodeVisitor<ReplaceAliasByExpressionMatcher, true>;
    forEachTransformArgument(arguments, [&](ASTPtr & expression)
    {
        ReplaceAliasToExprVisitor::Data data{columns, {}, /*reject_lambda_capture=*/ true};
        ReplaceAliasToExprVisitor{data}.visit(expression);
    });
}

/// Resolving a name gives the function's resolver, and `checkAccessOnBuild` checks its privileges with no
/// arguments. Names only: building the expression would report its type errors from here, not from the validator.
///
/// A transform is analysed under the global context, so reading a table or a dictionary during analysis
/// would happen with full access. Such access depends on the arguments, not the function name, so
/// authorizing names cannot cover it, and these constructs are refused. Only here, where a user declares
/// the index: metadata stored by an older version must still load and stay alterable.
void checkFunctionsAsUser(const ASTPtr & ast, const ContextPtr & context)
{
    if (ast->as<ASTSubquery>() || ast->as<ASTSelectWithUnionQuery>() || ast->as<ASTSelectQuery>() || ast->as<ASTTableIdentifier>())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "A text index transform expression must not contain subqueries or table references");

    if (const auto * function = ast->as<ASTFunction>())
    {
        if (functionIsInOrGlobalInOperator(function->name) && function->arguments && function->arguments->children.size() == 2)
        {
            const auto & set = function->arguments->children[1];
            if (set->as<ASTIdentifier>() || set->as<ASTTableIdentifier>())
                throw Exception(ErrorCodes::INCORRECT_QUERY,
                    "A text index transform expression must not use a table or a set as the right side of `{}`", function->name);
        }

        /// Only the name, which for `dictGet` and the like does not touch the dictionary; analysis would.
        if (auto resolver = FunctionFactory::instance().tryGet(function->name, context))
        {
            resolver->checkAccessOnBuild();

            if (!resolver->isDeterministic())
                throw Exception(ErrorCodes::INCORRECT_QUERY,
                    "A text index transform expression must not contain non-deterministic functions. Got `{}`", function->name);
        }
    }

    for (const auto & child : ast->children)
        checkFunctionsAsUser(child, context);
}

void checkTransformPermissions(const ASTPtr & arguments, const ContextPtr & context)
{
    forEachTransformArgument(arguments, [&](ASTPtr & argument)
    {
        auto expression = argument->clone();
        /// Inlines SQL UDF bodies, as `TreeRewriter` does, so a function used only inside one is seen.
        if (!UserDefinedSQLFunctionFactory::instance().empty())
            UserDefinedSQLFunctionVisitor::visit(expression, context);

        checkFunctionsAsUser(expression, context);
    });
}

/// The global context resolves `currentDatabase`, `hasColumnInTable`, `dictGet` and the like to other objects than the user's
/// context does. All of them are non-deterministic. Refused by name: analysis evaluates some arguments apart, e.g. the set of `IN`.
void rejectNonDeterministicFunctions(const IAST & ast, const ContextPtr & context, const String & index_name)
{
    /// `arrayJoin` depends on no context, and `MergeTreeIndexFactory::validate` refuses it as an array join.
    if (const auto * function = ast.as<ASTFunction>(); function && function->name != "arrayJoin")
        if (auto resolver = FunctionFactory::instance().tryGet(function->name, context); resolver && !resolver->isDeterministic())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Secondary index '{}' with WHERE cannot contain non-deterministic function `{}`", index_name, function->name);

    for (const auto & child : ast.children)
        rejectNonDeterministicFunctions(*child, context, index_name);
}

/// On the definition as the analysis expands it: a later `MODIFY COLUMN` of an alias changes what a stored definition calls.
/// Refuses a subquery or a table operand of `IN` there too, which the global context would resolve in its own database.
void rejectNonDeterministicFunctions(const ASTIndexDeclaration & declaration, const ColumnsDescription & columns, const ContextPtr & context)
{
    using ReplaceAliasToExprVisitor = InDepthNodeVisitor<ReplaceAliasByExpressionMatcher, true>;
    for (const auto & ast : {declaration.getExpression(), declaration.getWhere()})
    {
        ASTPtr expanded = ast->clone();
        ReplaceAliasToExprVisitor::Data data{columns, {}};
        ReplaceAliasToExprVisitor{data}.visit(expanded);
        /// Inlines SQL UDF bodies, as `TreeRewriter` does, so a function used only inside one is seen.
        if (!UserDefinedSQLFunctionFactory::instance().empty())
            UserDefinedSQLFunctionVisitor::visit(expanded, context);
        checkExpressionDoesntContainSubqueries(*expanded);
        rejectNonDeterministicFunctions(*expanded, context, declaration.name);
    }
}

}

void checkPartialIndexConditionAsUser(const ASTPtr & definition_ast, const ColumnsDescription & columns, const ContextPtr & context)
{
    const auto * index_definition = definition_ast->as<ASTIndexDeclaration>();
    if (!index_definition || !index_definition->getWhere())
        return;

    /// `getIndexFromAST` analyses the indexed expression of a partial index with the global context too.
    IndexDescription().initExpressionInfo(index_definition->getExpression()->clone(), columns, context, /* validate_expressions = */ false);

    ASTPtr where_ast = index_definition->getWhere()->clone();
    if (auto * where_with_alias = dynamic_cast<ASTWithAlias *>(where_ast.get()))
        where_with_alias->setAlias("");
    using ReplaceAliasToExprVisitor = InDepthNodeVisitor<ReplaceAliasByExpressionMatcher, true>;
    ReplaceAliasToExprVisitor::Data data{columns, {}};
    ReplaceAliasToExprVisitor{data}.visit(where_ast);

    auto syntax = TreeRewriter(context).analyze(where_ast, columns.get(GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns()));
    ExpressionAnalyzer(where_ast, syntax, context).getActions(true);

    /// After the analysis as the user, which reports what they may not access, before the one with the global context.
    rejectNonDeterministicFunctions(*index_definition, columns, context);
}

void checkTextIndexPreAndPostProcessorPermissions(const IndexDescription & index, const ContextPtr & context)
{
    if (index.type == TEXT_INDEX_NAME && index.arguments)
        checkTransformPermissions(index.arguments, context);
}

bool hasTextIndexPreOrPostProcessor(const IndexDescription & index)
{
    if (index.type != TEXT_INDEX_NAME || !index.arguments)
        return false;

    bool found = false;
    forEachTransformArgument(index.arguments, [&](ASTPtr &) { found = true; });
    return found;
}

[[noreturn]] static void throwTransformNeedsInitiatorUser()
{
    throw Exception(
        ErrorCodes::INCORRECT_QUERY,
        "A text index preprocessor or postprocessor is authorized on the host the query is submitted to, and the "
        "other hosts resolve it against their own schema without that user. Let every host run the query as the "
        "initiating user instead: enable the server setting distributed_ddl_use_initial_user_and_roles on every "
        "host, and set distributed_ddl_entry_format_version to at least {}",
        DDLLogEntry::INITIATOR_USER_VERSION);
}

void rejectTextIndexTransformWithoutInitiatorUser(const ASTIndexDeclaration & declaration)
{
    if (hasTextIndexPreOrPostProcessor(declaration))
        throwTransformNeedsInitiatorUser();
}

void rejectTextIndexTransformWithoutInitiatorUser(const IndexDescription & index)
{
    if (hasTextIndexPreOrPostProcessor(index))
        throwTransformNeedsInitiatorUser();
}

void rejectPartialIndexConditionWithoutInitiatorUser(const ASTPtr & definition_ast)
{
    const auto * declaration = definition_ast ? definition_ast->as<ASTIndexDeclaration>() : nullptr;
    if (declaration && declaration->getWhere())
        throw Exception(
            ErrorCodes::INCORRECT_QUERY,
            "The WHERE condition of a skip index would be resolved by each host against its own schema without the "
            "user who submitted the query. Let every host run the query as the initiating user instead: enable the "
            "server setting distributed_ddl_use_initial_user_and_roles on every host, and set "
            "distributed_ddl_entry_format_version to at least {}",
            DDLLogEntry::INITIATOR_USER_VERSION);
}

bool hasTextIndexPreOrPostProcessor(const ASTIndexDeclaration & declaration)
{
    const auto * type = declaration.getType() ? declaration.getType()->as<ASTFunction>() : nullptr;
    if (!type || Poco::toLower(type->name) != TEXT_INDEX_NAME || !type->arguments)
        return false;

    bool found = false;
    forEachTransformArgument(type->arguments, [&](ASTPtr &) { found = true; });
    return found;
}

IndexDescription::IndexDescription(const IndexDescription & other)
    : definition_ast(other.definition_ast ? other.definition_ast->clone() : nullptr)
    , expression_list_ast(other.expression_list_ast ? other.expression_list_ast->clone() : nullptr)
    , name(other.name)
    , type(other.type)
    , arguments(other.arguments ? other.arguments->clone() : nullptr)
    , column_names(other.column_names)
    , data_types(other.data_types)
    , sample_block(other.sample_block)
    , granularity(other.granularity)
    , where_ast(other.where_ast ? other.where_ast->clone() : nullptr)
    , where_column_name(other.where_column_name)
    , where_settings_salt(other.where_settings_salt)
    , where_identity(other.where_identity)
    , where_timezone(other.where_timezone)
    , where_is_session_independent(other.where_is_session_independent)
    , is_implicitly_created(other.is_implicitly_created)
    , escape_filenames(other.escape_filenames)
{
    if (other.expression)
        expression = other.expression->clone();
    if (other.where_expression)
        where_expression = other.where_expression->clone();
    if (other.selected_rows_expression)
        selected_rows_expression = other.selected_rows_expression->clone();
}


IndexDescription & IndexDescription::operator=(const IndexDescription & other)
{
    if (&other == this)
        return *this;

    if (other.definition_ast)
        definition_ast = other.definition_ast->clone();
    else
        definition_ast.reset();

    if (other.expression_list_ast)
        expression_list_ast = other.expression_list_ast->clone();
    else
        expression_list_ast.reset();

    name = other.name;
    type = other.type;

    if (other.expression)
        expression = other.expression->clone();
    else
        expression.reset();

    if (other.arguments)
        arguments = other.arguments->clone();
    else
        arguments.reset();

    column_names = other.column_names;
    data_types = other.data_types;
    sample_block = other.sample_block;
    granularity = other.granularity;

    if (other.where_ast)
        where_ast = other.where_ast->clone();
    else
        where_ast.reset();

    if (other.where_expression)
        where_expression = other.where_expression->clone();
    else
        where_expression.reset();

    if (other.selected_rows_expression)
        selected_rows_expression = other.selected_rows_expression->clone();
    else
        selected_rows_expression.reset();

    where_column_name = other.where_column_name;
    where_settings_salt = other.where_settings_salt;
    where_identity = other.where_identity;
    where_timezone = other.where_timezone;
    where_is_session_independent = other.where_is_session_independent;
    is_implicitly_created = other.is_implicitly_created;
    escape_filenames = other.escape_filenames;
    return *this;
}

namespace
{

/// Clone an index declaration with the SQL user-defined functions of its expression inlined. Only the
/// expression is visited: the `TYPE` of the index is an `ASTFunction` too, and a function named like the
/// index type (e.g. `minmax`) must not be expanded there.
ASTPtr cloneWithExpandedUserDefinedFunctions(const ASTPtr & definition_ast, ContextPtr context)
{
    ASTPtr result = definition_ast->clone();
    auto * index_definition = result->as<ASTIndexDeclaration>();
    if (!index_definition || index_definition->children.empty())
        return result;

    /// The expression is the first child, see `ASTIndexDeclaration::getExpression`.
    ASTPtr & expression = index_definition->children.front();
    auto * old_ptr = expression.get();
    UserDefinedSQLFunctionVisitor::visit(expression, context);
    if (expression.get() != old_ptr)
        index_definition->updatePointerToChild(old_ptr, expression.get());

    return result;
}

}

IndexDescription IndexDescription::getIndexFromAST(
    const ASTPtr & definition_ast,
    const ColumnsDescription & columns,
    bool is_implicitly_created,
    bool escape_filenames,
    ContextPtr context,
    bool validate_expressions)
{
    ASTPtr expanded_definition_ast = cloneWithExpandedUserDefinedFunctions(definition_ast, context);

    const auto * index_definition = expanded_definition_ast->as<ASTIndexDeclaration>();
    if (!index_definition)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create skip index from non ASTIndexDeclaration AST");

    if (index_definition->name.empty())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Skip index must have name in definition.");

    /// Without escaping the name becomes a part of the index file name as is, see `getIndexFileName`.
    if (!escape_filenames && index_definition->name.contains('/'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Skip index name ({}) cannot contain '/' with `escape_index_filenames` disabled", index_definition->name);

    auto index_type = index_definition->getType();
    if (!index_type)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "TYPE is required for index");

    if (index_type->parameters && !index_type->parameters->children.empty())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Index type cannot have parameters");

    if (index_definition->granularity == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Index GRANULARITY must be a positive integer");

    IndexDescription result;
    result.definition_ast = expanded_definition_ast;
    result.name = index_definition->name;
    result.type = Poco::toLower(index_type->name);
    result.granularity = index_definition->granularity;
    result.is_implicitly_created = is_implicitly_created;
    result.escape_filenames = escape_filenames;

    checkExpressionDoesntContainSubqueries(*index_definition->getExpression());
    /// Before every analysis with the global context, see `rejectNonDeterministicFunctions`: `ALTER` also rebuilds a stored
    /// partial index with it, after a `MODIFY COLUMN` changed an alias that the index expands.
    if (index_definition->getWhere())
        rejectNonDeterministicFunctions(*index_definition, columns, context->getGlobalContext());
    /// The part writer of a partial index runs the indexed expression analysed with the global context,
    /// see `selected_rows_expression` below, so the types of the index are taken from the same analysis.
    result.initExpressionInfo(
        index_definition->getExpression(), columns, index_definition->getWhere() ? context->getGlobalContext() : context, validate_expressions);

    for (auto & elem : result.sample_block)
    {
        if (!elem.column)
            elem.column = elem.type->createColumn();

        result.column_names.push_back(elem.name);
        result.data_types.push_back(elem.type);
    }

    if (result.column_names.empty())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Skip index '{}' must have at least one column in its expression", result.name);

    if (auto where = index_definition->getWhere())
    {
        /// Text and vector similarity indexes address rows by their position in the index granule.
        static const std::unordered_set<String> types_with_where = {"minmax", "set", "bloom_filter", "tokenbf_v1", "ngrambf_v1", "sparse_grams"};
        if (!types_with_where.contains(result.type))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Skip index of type '{}' does not support WHERE", result.type);

        checkExpressionDoesntContainSubqueries(*where);

        using ReplaceAliasToExprVisitor = InDepthNodeVisitor<ReplaceAliasByExpressionMatcher, true>;
        result.where_ast = where->clone();
        /// Without its own alias the condition column is named the same in the combined index expressions.
        if (auto * where_with_alias = dynamic_cast<ASTWithAlias *>(result.where_ast.get()))
            where_with_alias->setAlias("");
        ReplaceAliasToExprVisitor::Data data{columns, {}};
        ReplaceAliasToExprVisitor{data}.visit(result.where_ast);

        /// The part writer runs the condition analysed here, with the settings of the server (global) context.
        /// Its constants are folded in the current time zone, which is recorded.
        const ContextPtr analysis_context = context->getGlobalContext();
        result.where_timezone = DateLUT::instance().getTimeZone();

        ASTPtr where_ast = result.where_ast->clone();
        auto syntax = TreeRewriter(analysis_context).analyze(
            where_ast, columns.get(GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns()));
        result.where_expression = ExpressionAnalyzer(where_ast, syntax, analysis_context).getActions(true);

        const auto & where_column = result.where_expression->getSampleBlock().getByPosition(0);
        if (!isUInt8(removeNullable(removeLowCardinality(where_column.type))))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER,
                "WHERE condition of skip index '{}' must be of type UInt8 or Bool, got {}", result.name, where_column.type->getName());
        result.where_column_name = where_column.name;

        ASTPtr expression_ast = result.expression_list_ast->clone();
        auto expression_syntax = TreeRewriter(analysis_context).analyze(
            expression_ast, columns.get(GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns()));
        result.selected_rows_expression = ExpressionAnalyzer(expression_ast, expression_syntax, analysis_context).getActions(true);

        /// The functions of the condition capture the global settings, not the ones of the session that defines the index.
        result.where_settings_salt = queryConditionCacheSettingsSalt(context->getGlobalContext()->getSettingsRef());

        result.where_is_session_independent = callsOnlyStatelessFunctions(*result.where_ast)
            && callsOnlyStatelessFunctions(*result.expression_list_ast);
        for (const auto * actions : {&result.where_expression->getActionsDAG(), &result.selected_rows_expression->getActionsDAG()})
            for (const auto & node : actions->getNodes())
                result.where_is_session_independent = result.where_is_session_independent && isTimeZoneFreeType(node.result_type);
    }

    if (index_type && index_type->arguments)
    {
        result.arguments = index_type->arguments->clone();

        if (result.type == TEXT_INDEX_NAME)
            expandTextIndexTransformAliases(result.arguments, columns);
    }

    if (result.where_expression)
    {
        /// What the granules of a partial index mean: the condition, the settings it was built with, and how they
        /// are encoded. A partial index of every type is written to the same kind of file, so a part written for
        /// another type, parameters, indexed expression or granularity must not pass for this index.
        SipHash identity;
        const auto where_hash = result.where_ast->getTreeHash(/*ignore_aliases=*/ true);
        identity.update(where_hash.low64);
        identity.update(where_hash.high64);
        identity.update(result.where_settings_salt);
        /// The analysed condition the writer runs: each step with its result type and the state its function captured.
        result.where_expression->getActionsDAG().updateHash(identity);
        identity.update(result.type);
        if (result.arguments)
        {
            const auto arguments_hash = result.arguments->getTreeHash(/*ignore_aliases=*/ true);
            identity.update(arguments_hash.low64);
            identity.update(arguments_hash.high64);
        }
        const auto expression_hash = result.expression_list_ast->getTreeHash(/*ignore_aliases=*/ true);
        identity.update(expression_hash.low64);
        identity.update(expression_hash.high64);
        result.selected_rows_expression->getActionsDAG().updateHash(identity);
        identity.update(result.granularity);
        result.where_identity = identity.get128();
    }

    return result;
}

namespace
{

ASTPtr replaceAliasesInExpressionList(ASTPtr index_expression, const ColumnsDescription & columns)
{
    using ReplaceAliasToExprVisitor = InDepthNodeVisitor<ReplaceAliasByExpressionMatcher, true>;

    ASTPtr expr_list = extractKeyExpressionList(index_expression);
    if (expr_list == nullptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expression is not set");

    ReplaceAliasToExprVisitor::Data data{columns, {}};
    ReplaceAliasToExprVisitor{data}.visit(expr_list);
    return expr_list;
}

}

ASTPtr IndexDescription::getExpandedExpressionList(const ASTPtr & definition_ast, const ColumnsDescription & columns, ContextPtr context)
{
    ASTPtr expanded_definition_ast = cloneWithExpandedUserDefinedFunctions(definition_ast, context);

    const auto * index_definition = expanded_definition_ast->as<ASTIndexDeclaration>();
    if (!index_definition || !index_definition->getExpression())
        return nullptr;

    return replaceAliasesInExpressionList(index_definition->getExpression(), columns);
}

void IndexDescription::recalculateWithNewColumns(const ColumnsDescription & new_columns, ContextPtr context)
{
    /// Rebuilding stored metadata, not fresh user input: the definition was already validated when it
    /// was accepted, and a definition grandfathered in before a check existed must keep working.
    *this = getIndexFromAST(definition_ast, new_columns, is_implicitly_created, escape_filenames, context, /* validate_expressions = */ false);
}

void IndexDescription::initExpressionInfo(ASTPtr index_expression, const ColumnsDescription & columns, ContextPtr context, bool validate_expressions)
{
    chassert(index_expression != nullptr);

    ASTPtr expr_list = replaceAliasesInExpressionList(index_expression, columns);

    /// The stored `definition_ast` keeps the matcher text, and `recalculateWithNewColumns`
    /// rebuilds the index from it after a column-layout change, so a wildcard or a column
    /// matcher would silently resolve to a different column set on `ALTER TABLE ... ADD COLUMN`
    /// while existing parts keep index files built with the previous schema. Checked after
    /// alias replacement, so a matcher hidden in an `ALIAS` column is rejected too.
    /// Only for fresh definitions: an index over an `ALIAS` column whose expression hides a matcher
    /// or a subquery could be persisted by older servers (they only checked the raw index expression),
    /// and such a table has to keep loading and keep surviving unrelated `ALTER`s.
    if (validate_expressions)
    {
        checkExpressionDoesntContainMatchers(*expr_list);
        checkExpressionDoesntContainSubqueries(*expr_list);
        /// Analyzer validation (master code path): an unknown identifier must be rejected with the
        /// "Unknown expression identifier / maybe you meant" hint, not a bare "Missing columns".
        analyzeExpressionToActions(
            expr_list->clone(),
            columns.get(GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns()),
            context,
            /* add_aliases = */ true);
    }

    expression_list_ast = expr_list->clone();

    /// Analyse with the same `TreeRewriter` + `ExpressionAnalyzer` pipeline that the
    /// partial-index `selected_rows_expression` (and the part writer) uses below, so the
    /// index types and the analysed expression names stay consistent. User defined
    /// functions are already expanded in the definition AST, and invalid expressions are
    /// rejected via `validate_expressions` before this call.
    auto syntax = TreeRewriter(context).analyze(
        expr_list,
        columns.get(GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns()));
    expression = ExpressionAnalyzer(expr_list, syntax, context).getActions(true);

    sample_block = expression->getSampleBlock();
}

Field getFieldFromIndexArgumentAST(const ASTPtr & ast)
{
    /// E.g. INDEX index_name column_name TYPE vector_similarity('hnsw', 'f32')
    if (const auto * ast_literal = ast->as<ASTLiteral>())
        return ast_literal->value;
    /// E.g. INDEX index_name column_name TYPE vector_similarity(index_name, column_name)
    if (const auto * ast_identifier = ast->as<ASTIdentifier>())
        return Field(ast_identifier->name());
    throw Exception(ErrorCodes::INCORRECT_QUERY, "Only literals and identifiers can be skip index arguments");
}

FieldVector getFieldsFromIndexArgumentsAST(const ASTPtr & arguments)
{
    FieldVector result;
    if (!arguments)
        return result;

    result.reserve(arguments->children.size());
    for (const auto & child : arguments->children)
        result.emplace_back(getFieldFromIndexArgumentAST(child));
    return result;
}

bool IndexDescription::isSimpleSingleColumnIndex() const
{
    return expression_list_ast && expression_list_ast->children.size() == 1 && expression_list_ast->children[0]->as<ASTIdentifier>();
}

Names IndexDescription::getRequiredColumns() const
{
    Names result = expression->getRequiredColumns();
    if (where_expression)
    {
        for (const auto & actions : {where_expression, selected_rows_expression})
            for (const auto & column : actions->getRequiredColumns())
                if (std::find(result.begin(), result.end(), column) == result.end())
                    result.push_back(column);
    }
    return result;
}


bool IndicesDescription::has(const String & name) const
{
    for (const auto & index : *this)
        if (index.name == name)
            return true;
    return false;
}

const IndexDescription & IndicesDescription::getByName(const String & name) const
{
    for (const auto & index : *this)
        if (index.name == name)
            return index;
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "There is no index with name '{}'", name);
}

bool IndicesDescription::hasType(const String & type) const
{
    for (const auto & index : *this)
        if (index.type == type)
            return true;
    return false;
}

String IndicesDescription::explicitToString() const
{
    if (empty())
        return {};

    ASTExpressionList list;
    for (const auto & index : *this)
    {
        if (!index.isImplicitlyCreated())
            list.children.push_back(index.definition_ast);
    }

    return list.formatIgnoringRedundantParentheses();
}

String IndicesDescription::allToString() const
{
    if (empty())
        return {};

    ASTExpressionList list;
    for (const auto & index : *this)
        list.children.push_back(index.definition_ast);

    return list.formatIgnoringRedundantParentheses();
}


IndicesDescription
IndicesDescription::parse(const String & str, const ColumnsDescription & columns, bool escape_index_filenames, ContextPtr context)
{
    IndicesDescription result;
    if (str.empty())
        return result;

    ParserIndexDeclarationList parser;
    ASTPtr list = parseQuery(parser, str, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

    /// Parsing the index definitions stored in the table metadata: they were validated when they were
    /// accepted, so the fresh-definition-only checks must not be applied again here.
    for (const auto & index : list->children)
        result.emplace_back(IndexDescription::getIndexFromAST(
            index, columns, /* is_implicitly_created */ false, escape_index_filenames, context, /* validate_expressions = */ false));

    return result;
}


ExpressionActionsPtr IndicesDescription::getSingleExpressionForIndices(const ColumnsDescription & columns, ContextPtr context) const
{
    ASTPtr combined_expr_list = make_intrusive<ASTExpressionList>();
    for (const auto & index : *this)
    {
        /// The writer calculates a partial index from its columns, for the rows its condition selects only.
        if (index.where_expression)
        {
            for (const auto & column : index.getRequiredColumns())
                combined_expr_list->children.push_back(make_intrusive<ASTIdentifier>(column));
            continue;
        }
        for (const auto & index_expr : index.expression_list_ast->children)
            combined_expr_list->children.push_back(index_expr->clone());
    }

    return analyzeExpressionToActions(combined_expr_list, columns.get(GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns()), context);
}

VectorWithMemoryTracking<String> IndicesDescription::getAllRegisteredNames() const
{
    VectorWithMemoryTracking<String> result;
    for (const auto & index : *this)
    {
        result.emplace_back(index.name);
    }
    return result;
}

ASTPtr createImplicitMinMaxIndexAST(const String & column_name)
{
    auto index_type = makeASTFunction("minmax");
    auto index_ast = make_intrusive<ASTIndexDeclaration>(
        make_intrusive<ASTIdentifier>(column_name), index_type,
        IMPLICITLY_ADDED_MINMAX_INDEX_PREFIX + column_name);

    index_ast->granularity = ASTIndexDeclaration::DEFAULT_INDEX_GRANULARITY;
    return index_ast;
}

IndexDescription createImplicitMinMaxIndexDescription(
    const String & column_name, const ColumnsDescription & columns, bool escape_index_filenames, ContextPtr context)
{
    auto index_ast = createImplicitMinMaxIndexAST(column_name);
    /// Built by the server itself over a single plain column, so there is nothing to validate.
    return IndexDescription::getIndexFromAST(
        index_ast, columns, /* is_implicitly_created */ true, escape_index_filenames, context, /* validate_expressions = */ false);
}

}
