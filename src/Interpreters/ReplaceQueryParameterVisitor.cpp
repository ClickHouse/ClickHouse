#include <Columns/IColumn.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/TypeTree.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromString.h>
#include <Interpreters/IdentifierSemantic.h>
#include <Interpreters/ReplaceQueryParameterVisitor.h>
#include <Interpreters/addTypeConversionToAST.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTCreateHandlerQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTDictionaryAttributeDeclaration.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTQueryParameter.h>
#include <Parsers/ASTQueryWithOutput.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTViewTargets.h>
#include <Parsers/FieldFromAST.h>
#include <Parsers/forEachNonChildSemanticAST.h>
#include <Parsers/TablePropertiesQueriesASTs.h>
#include <Parsers/Access/ASTCreateRoleQuery.h>
#include <Parsers/Access/ASTCreateUserQuery.h>
#include <Parsers/Access/ASTDropAccessEntityQuery.h>
#include <Parsers/Access/ASTGrantQuery.h>
#include <Parsers/Access/ASTRolesOrUsersSet.h>
#include <Parsers/Access/ASTUserNameWithHost.h>
#include <Analyzer/Utils.h>
#include <Common/SettingsChanges.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_QUERY_PARAMETER;
    extern const int BAD_QUERY_PARAMETER;
}

namespace
{

/// The parsers of access-entity statements keep a name list in `children` only when it contains a name
/// written as a query parameter (see e.g. `ParserCreateUserQuery`). After the substitution drop it from
/// `children`, so the statement has the same shape and tree hash as the one written with the concrete
/// names: the query rewrite rules match on the substituted query. The `usernameWasQueryParameter` flag
/// is kept, because the formatting relies on it (e.g. to check `enforce_strict_identifier_format`).
bool hasUnsubstitutedNames(const ASTUserNamesWithHost * names)
{
    if (!names)
        return false;
    for (const auto & name : *names)
        if (name->as<const ASTUserNameWithHost &>().usernameIsQueryParameter())
            return true;
    return false;
}

void normalizeAccessEntityNames(IAST & ast)
{
    if (!ast.as<ASTCreateUserQuery>() && !ast.as<ASTCreateRoleQuery>() && !ast.as<ASTDropAccessEntityQuery>()
        && !ast.as<ASTGrantQuery>() && !ast.as<ASTRolesOrUsersSet>())
        return;

    auto & children = ast.children;
    children.erase(std::remove_if(children.begin(), children.end(), [](const ASTPtr & child)
    {
        if (const auto * names = child->as<ASTUserNamesWithHost>())
            return !hasUnsubstitutedNames(names);
        if (const auto * name = child->as<ASTUserNameWithHost>())
            return !name->usernameIsQueryParameter();
        if (const auto * roles_or_users = child->as<ASTRolesOrUsersSet>())
            return !hasUnsubstitutedNames(roles_or_users->names.get()) && !hasUnsubstitutedNames(roles_or_users->except_names.get());
        return false;
    }), children.end());
}

}

/// It is important to keep in mind that in the case of ASTIdentifier, we are changing the shared object itself,
/// and all shared_ptr's that pointed to the original object will now point to the new replaced value.
/// However, with ASTQueryParameter, we are only assigning a new value to the passed shared_ptr, while
/// all other shared_ptr's still point to the old ASTQueryParameter.

void ReplaceQueryParameterVisitor::visit(ASTPtr & ast)
{
    checkStackSize();
    resolveParameterizedAlias(ast);

    if (ast->as<ASTQueryParameter>())
        visitQueryParameter(ast);
    else if (ast->as<ASTIdentifier>() || ast->as<ASTTableIdentifier>())
        visitIdentifier(ast);
    else if (auto * set_query = ast->as<ASTSetQuery>())
        visitSetQuery(*set_query);
    else if (const auto settings_clauses = [&]
             {
                 /// The query-level `SETTINGS` clauses of this node, in the order they are applied.
                 std::vector<const ASTSetQuery *> clauses;
                 auto add_clause = [&](const ASTPtr & settings_ast)
                 {
                     if (const auto * clause = settings_ast ? settings_ast->as<ASTSetQuery>() : nullptr;
                         clause && !clause->query_parameters.empty())
                         clauses.push_back(clause);
                 };

                 if (const auto * select_query = ast->as<ASTSelectQuery>())
                 {
                     add_clause(select_query->settings());
                     return clauses;
                 }

                 /// `INSERT ... SETTINGS param_x = ...` binds `x` for the whole statement, also for `PARTITION BY`.
                 if (const auto * insert_query = ast->as<ASTInsertQuery>())
                 {
                     add_clause(insert_query->settings_ast);
                     return clauses;
                 }

                 if (const auto * query_with_output = dynamic_cast<const ASTQueryWithOutput *>(ast.get()))
                     add_clause(query_with_output->settings_ast);

                 /// A trailing `SETTINGS` clause of a set operation is query-level - it applies to every
                 /// operand - but the grammar leaves it on the LAST operand, possibly nested into
                 /// `INTERSECT` / `EXCEPT` nodes (`ASTQueryWithOutput::settings_ast` is filled only for the
                 /// top-level query, after `FORMAT`). Scope its `param_*` bindings over every operand, after
                 /// the ones of `settings_ast`, in the same order as `QueryTreeBuilder` applies both clauses
                 /// to the whole union; otherwise a placeholder in another operand would be substituted
                 /// with a different value or reported as an unknown query parameter.
                 if (const auto * select_with_union = ast->as<ASTSelectWithUnionQuery>();
                     select_with_union && select_with_union->list_of_selects && !select_with_union->list_of_selects->children.empty())
                     add_clause(ASTSelectIntersectExceptQuery::getTrailingSettings(select_with_union->list_of_selects->children.back()));
                 else if (const auto * intersect_except = ast->as<ASTSelectIntersectExceptQuery>(); intersect_except && !intersect_except->children.empty())
                     add_clause(ASTSelectIntersectExceptQuery::getTrailingSettings(intersect_except->children.back()));

                 return clauses;
             }();
             !settings_clauses.empty())
    {
        NameToNameMap scoped_parameters = query_parameters;
        for (const auto * settings : settings_clauses)
            for (const auto & [name, value] : settings->query_parameters)
                scoped_parameters.insert_or_assign(name, value);

        ReplaceQueryParameterVisitor scoped_visitor(scoped_parameters);
        /// The query-level `param_*` bindings scope over the non-`children` carriers too (e.g.
        /// `SHOW TABLES LIMIT {n:UInt64} SETTINGS param_n = 42`), see the branch below.
        forEachMutableNonChildSemanticAST(*ast, [&](ASTPtr & member) { scoped_visitor.visit(member); });
        scoped_visitor.visitChildren(ast);
        num_replaced_parameters += scoped_visitor.getNumberOfReplacedParameters();
    }
    else
    {
        /// Some AST classes keep semantic subtrees outside `children` — e.g. `SHOW TABLES LIMIT
        /// {n:UInt64}` keeps the limit in `ASTShowTablesQuery::limit_length`, and `CREATE USER
        /// {u:Identifier}` keeps the names in `ASTCreateUserQuery::names`. Substitute there too:
        /// a placeholder left in such a member would be invisible to the interpreters and to the
        /// query rewrite rules, which match the substituted query (a literal `REJECT` rule must
        /// not be bypassable by parameterizing the matched value). The walk shares the carrier
        /// list with the rewrite-rule matcher — see `forEachNonChildSemanticAST`.
        forEachMutableNonChildSemanticAST(*ast, [&](ASTPtr & member) { visit(member); });

        if (auto * describe_query = dynamic_cast<ASTDescribeQuery *>(ast.get()); describe_query && describe_query->table_expression)
            visitChildren(describe_query->table_expression);
        else if (dynamic_cast<ASTCreateHandlerQuery *>(ast.get()))
        {
            /// The handler's query (the AS clause) is the parameterizable interface of the handler;
            /// its placeholders are substituted at handler-invocation time and must be preserved at
            /// create/alter time. There is nothing else in the statement that needs substitution.
        }
        else if (auto * create_query = dynamic_cast<ASTCreateQuery *>(ast.get()))
        {
            if (create_query->isParameterizedView())
            {
                /// For a parameterized view the SELECT body contains query parameters that
                /// form the view's parameterizable interface; they are substituted at
                /// view-call time and must be preserved here. Other parts of the query
                /// (database name, table name, columns list, storage, view targets) are
                /// still subject to parameter substitution at create time.
                const IAST * select_node = create_query->select;
                for (auto & child : create_query->children)
                {
                    if (child.get() == select_node)
                        continue;
                    IAST * old_ptr = child.get();
                    visit(child);
                    if (child.get() != old_ptr)
                        create_query->updatePointerToChild(old_ptr, child);
                }
            }
            else if (create_query->targets && create_query->targets->hasTableASTWithQueryParams(ViewTarget::To))
            {
                auto to_table_ast = create_query->targets->getTableASTWithQueryParams(ViewTarget::To);

                visit(to_table_ast);

                create_query->targets->setTableID(ViewTarget::To, to_table_ast->as<ASTTableIdentifier>()->getTableId());
                create_query->targets->setTableASTWithQueryParams(ViewTarget::To, nullptr);

                visitChildren(ast);
            }
            else
                visitChildren(ast);
        }
        else if (auto * attribute = ast->as<ASTDictionaryAttributeDeclaration>();
                 attribute && attribute->expression && attribute->expression->as<ASTQueryParameter>())
        {
            const String type_name = attribute->expression->as<ASTQueryParameter &>().type;
            visitChildren(ast);
            /// A string literal at the root of `EXPRESSION` is the text of the expression, so a parameter there stays a value.
            if (attribute->expression->as<ASTLiteral>())
                attribute->replace(attribute->expression, addTypeConversionToAST(ASTPtr(attribute->expression), type_name));
        }
        else
            visitChildren(ast);
    }

    normalizeAccessEntityNames(*ast);
}


void ReplaceQueryParameterVisitor::visitChildren(ASTPtr & ast)
{
    for (auto & child : ast->children)
    {
        IAST * old_ptr = child.get();
        visit(child);

        /// Some AST classes have naked pointers to children elements as members.
        /// We have to replace them if the child was replaced.
        if (child.get() != old_ptr)
            ast->updatePointerToChild(old_ptr, child);
    }
}

const String & ReplaceQueryParameterVisitor::getParamValue(const String & name)
{
    auto search = query_parameters.find(name);
    if (search == query_parameters.end())
        throw Exception(ErrorCodes::UNKNOWN_QUERY_PARAMETER, "Substitution {} is not set", backQuote(name));

    ++num_replaced_parameters;
    return search->second;
}

namespace
{

/// Return true if we cannot use cast from Field for this type and need to use cast from String
bool needCastFromString(const DataTypePtr & type)
{
    if (type->getCustomSerialization())
        return true;

    return anyInTypeTree(*type, [](const IDataType & t) { return isVariant(t) || isDynamic(t) || isObject(t); });
}

/// Return true if the text of a `Field` of this type is not cast back from `String` to the same value:
/// a `DateTime64` / `Time64` value is printed as a decimal, which a cast from `String` parses as date-time text.
bool needExactLiteral(const DataTypePtr & type)
{
    return !needCastFromString(type) && anyInTypeTree(*type, [](const IDataType & t) { return isDateTime64(t) || isTime64(t); });
}

/// Build an AST literal for a query parameter, optionally wrapping it in a CAST.
/// String literals don't need CAST to support substitutions in simple queries
/// that don't support expressions (such as CREATE USER).
ASTPtr makeASTForQueryParameter(const Field & literal, const String & type_name, const DataTypePtr & data_type)
{
    if (typeid_cast<const DataTypeString *>(data_type.get()))
        return make_intrusive<ASTLiteral>(literal);
    if (needExactLiteral(data_type))
    {
        /// The printed decimal of each `DateTime64` / `Time64` is cast back exactly through `Decimal128` of the same scale.
        auto carrier_type = rewriteTypeTree(
            data_type,
            [](const DataTypePtr & type) -> DataTypePtr
            {
                if (isDateTime64(type) || isTime64(type))
                    return make_intrusive<DataTypeDecimal<Decimal128>>(static_cast<UInt32>(DecimalUtils::max_precision<Decimal128>), getDecimalScale(*type));
                /// Parsing the name checks the aggregate function's argument types, which may reject the decimals,
                /// e.g. `SimpleAggregateFunction(timeSeriesGroupArray, ...)`.
                if (typeid_cast<const DataTypeCustomSimpleAggregateFunction *>(type->getCustomName()))
                    return type->cloneWithChildren(type->getChildren());
                return type;
            },
            CustomizationPolicy::Refuse);
        if (carrier_type)
        {
            /// Mark both wrappers, like the ordinary cast below, so the rewrite-rule matcher sees
            /// through the whole chain to the literal.
            auto carrier_cast = addTypeConversionToAST(make_intrusive<ASTLiteral>(literal), carrier_type->getName());
            carrier_cast->as<ASTFunction &>().setIsQueryParameterSubstitution(true);
            auto cast = addTypeConversionToAST(std::move(carrier_cast), type_name);
            cast->as<ASTFunction &>().setIsQueryParameterSubstitution(true);
            return cast;
        }
    }
    auto cast = addTypeConversionToAST(make_intrusive<ASTLiteral>(literal), type_name);
    /// Mark the wrapper as parameter substitution so consumers that need to see through it
    /// (the rewrite-rule matcher) can distinguish it from a user-written `_CAST(...)` call.
    cast->as<ASTFunction &>().setIsQueryParameterSubstitution(true);
    return cast;
}

}

Field ReplaceQueryParameterVisitor::resolveParameterValueAsField(const String & name, const String & type_name)
{
    const auto data_type = DataTypeFactory::instance().get(type_name);

    auto it = query_parameters.find(name);
    if (it == query_parameters.end())
    {
        /// If a parameter has Nullable type and is not specified, assume its value is NULL.
        if (!isNullableOrLowCardinalityNullable(data_type))
            throw Exception(ErrorCodes::UNKNOWN_QUERY_PARAMETER, "Substitution {} is not set", backQuote(name));

        ++num_replaced_parameters;
        return Field();
    }

    const String & value = it->second;

    auto temp_column_ptr = data_type->createColumn();
    IColumn & temp_column = *temp_column_ptr;
    ReadBufferFromString read_buffer{value};
    FormatSettings format_settings;

    const SerializationPtr & serialization = data_type->getDefaultSerialization();
    try
    {
        /// The messages of the parser, recorded in `system.errors`, may contain the value.
        Exception::SuppressErrorCodesScope suppress_error_codes;
        if (name == "_request_body")
            serialization->deserializeWholeText(temp_column, read_buffer, format_settings);
        else
            serialization->deserializeTextEscaped(temp_column, read_buffer, format_settings);
    }
    catch (const Exception & e)
    {
        /// The parser's message may contain the value, which may be secret (e.g. a key of `encrypt`).
        throw Exception(e.code(), "Cannot parse query parameter {{{}:{}}}", name, type_name);
    }

    if (!read_buffer.eof())
        throw Exception(ErrorCodes::BAD_QUERY_PARAMETER,
            "Cannot parse query parameter {{{}:{}}} completely: only {} of {} bytes were parsed",
            name, type_name, read_buffer.count(), value.size());

    Field literal;

    /// For some data types we should use CAST from String,
    /// because CAST from field may not work correctly (for example for type IPv6, JSON, Dynamic, etc).
    if (needCastFromString(data_type))
    {
        WriteBufferFromOwnString value_buf;
        serialization->serializeText(temp_column, 0, value_buf, format_settings);
        literal = value_buf.str();
    }
    else
    {
        literal = temp_column[0];
    }

    ++num_replaced_parameters;
    return literal;
}

void ReplaceQueryParameterVisitor::visitQueryParameter(ASTPtr & ast)
{
    const auto & ast_param = ast->as<ASTQueryParameter &>();
    const String & type_name = ast_param.type;
    String alias = ast_param.alias;

    const auto data_type = DataTypeFactory::instance().get(type_name);
    Field literal = resolveParameterValueAsField(ast_param.name, type_name);

    ast = makeASTForQueryParameter(literal, type_name, data_type);

    /// Keep the original alias.
    ast->setAlias(alias);
}

void ReplaceQueryParameterVisitor::visitSettingsChanges(SettingsChanges & changes)
{
    /// A setting value can be a query parameter, e.g. `SET max_threads = {threads:UInt64}`
    /// or `SELECT ... SETTINGS max_threads = {threads:UInt64}`. The parser stores such a value
    /// as an ASTQueryParameter wrapped into a Field (see ParserSetQuery); resolve it into the
    /// concrete value here, before the settings are applied.
    for (auto & change : changes)
    {
        CustomType custom;
        if (!change.value.tryGet<CustomType>(custom) || std::string_view(custom.getTypeName()) != FieldFromASTImpl::name)
            continue;

        const auto & ast = dynamic_cast<const FieldFromASTImpl &>(custom.getImpl()).ast;
        const auto * param = ast->as<ASTQueryParameter>();
        if (!param)
            continue; /// Some other AST-valued setting, e.g. `disk = disk(...)`; leave it untouched.

        change.value = resolveParameterValueAsField(param->name, param->type);
    }
}

void ReplaceQueryParameterVisitor::visitSetQuery(ASTSetQuery & set_query)
{
    visitSettingsChanges(set_query.changes);
}

void replaceQueryParametersInSettingsChanges(SettingsChanges & changes, const NameToNameMap & parameters)
{
    ReplaceQueryParameterVisitor(parameters).visitSettingsChanges(changes);
}

void ReplaceQueryParameterVisitor::visitIdentifier(ASTPtr & ast)
{
    auto ast_identifier = dynamic_pointer_cast<ASTIdentifier>(ast);
    if (ast_identifier->children.empty())
        return;

    bool replaced_parameter = false;
    auto & name_parts = ast_identifier->name_parts;
    for (size_t i = 0, j = 0, size = name_parts.size(); i < size; ++i)
    {
        if (name_parts[i].empty())
        {
            const auto & ast_param = ast_identifier->children[j]->as<ASTQueryParameter &>();
            ++j;
            name_parts[i] = getParamValue(ast_param.name);
            if (name_parts[i].empty())
                throw Exception(ErrorCodes::BAD_QUERY_PARAMETER, "Empty Identifier part after parameter {} substitution",
                    backQuote(ast_param.name));
            replaced_parameter = true;
        }
    }

    /// Do not touch AST if there are no parameters
    if (!replaced_parameter)
        return;

    /// FIXME: what should this mean?
    if (!ast_identifier->semantic->special && name_parts.size() >= 2)
        ast_identifier->semantic->table = ast_identifier->name_parts.end()[-2];

    ast_identifier->resetFullName();
    ast_identifier->children.clear();
}

void ReplaceQueryParameterVisitor::resolveParameterizedAlias(ASTPtr & ast)
{
    auto ast_with_alias = boost::dynamic_pointer_cast<ASTWithAlias>(ast);
    if (!ast_with_alias)
        return;

    if (ast_with_alias->parametrised_alias)
        setAlias(ast, getParamValue(ast_with_alias->parametrised_alias->name));
}
}
