#pragma once

#include <base/scope_guard.h>
#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTQueryWithTableAndOutput.h>
#include <Parsers/ASTRenameQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTRefreshStrategy.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTSystemQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/DumpASTNode.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/Access/ASTCreateMaskingPolicyQuery.h>
#include <Parsers/Access/ASTCreateRowPolicyQuery.h>
#include <Interpreters/ApplyWithSubqueryVisitor.h>
#include <Interpreters/DatabaseAndTableWithAlias.h>
#include <Interpreters/IdentifierSemantic.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExternalDictionariesLoader.h>
#include <Interpreters/misc.h>
#include <Poco/String.h>
#include <algorithm>
#include <set>
#include <unordered_map>
#include <utility>
#include <vector>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

/// Visitors consist of functions with unified interface 'void visit(Cast & x, ASTPtr & y)', there x is y, successfully cast to Cast.
/// Both types and function could have const specifiers. The second argument is used by visitor to replaces AST node (y) if needed.

/// Visits AST nodes, add default database to tables if not set. There's different logic for DDLs and selects.
class AddDefaultDatabaseVisitor
{
public:
    explicit AddDefaultDatabaseVisitor(
        ContextPtr context_,
        const String & database_name_,
        bool only_replace_current_database_function_ = false,
        bool only_replace_in_join_ = false)
        : context(context_)
        , database_name(database_name_)
        , only_replace_current_database_function(only_replace_current_database_function_)
        , only_replace_in_join(only_replace_in_join_)
    {
        if (!context->isGlobalContext())
        {
            for (const auto & [table_name, _ /* storage */] : context->getExternalTables())
            {
                external_tables.insert(table_name);
            }
        }
    }

    static void visitTableTTL(ASTPtr & ast, const ContextPtr & context, const String & database_name, ExpandedASTBudget & budget);

    void visitDDL(ASTPtr & ast) const
    {
        visitDDLWithParent(nullptr, ast);
    }

    /// TODO: Add `parent` to the IAST
    void visitDDLWithParent(ASTPtr parent, ASTPtr & ast) const
    {
        /// The expressions of a row policy or of a masking policy are stored, and are evaluated later
        /// in the context of the query reading the table: `currentDatabase` is the database of that query.
        if (ast->as<ASTCreateRowPolicyQuery>() || ast->as<ASTCreateMaskingPolicyQuery>())
            return;

        visitDDLChildren(ast);

        if (!tryVisitDynamicCast<ASTAlterQuery>(parent, ast) &&
            !tryVisitDynamicCast<ASTQueryWithTableAndOutput>(parent, ast) &&
            !tryVisitDynamicCast<ASTRenameQuery>(parent, ast) &&
            !tryVisitDynamicCast<ASTSystemQuery>(parent, ast) &&
            !tryVisitDynamicCast<ASTFunction>(parent, ast))
        {}
    }

    void visit(ASTPtr & ast) const
    {
        /// The alias being defined cannot resolve a reference inside its own expression.
        /// For example, in `WITH (SELECT x IN vals) AS vals`, `vals` can still be a table.
        if (unexpanded_with && expression_aliases && !expression_aliases->names.empty())
        {
            if (auto alias = ast->tryGetAlias(); !alias.empty())
            {
                auto hidden = expression_aliases->names.extract(alias);
                visitNode(ast);
                expression_aliases->names.insert(std::move(hidden));
                return;
            }
        }
        visitNode(ast);
    }

    void visit(ASTSelectQuery & select) const
    {
        ASTPtr unused;
        visit(select, unused);
    }

    void visit(ASTSelectWithUnionQuery & select) const
    {
        ASTPtr unused;
        visit(select, unused);
    }

    void visit(ASTColumns & columns) const
    {
        for (auto & child : columns.children)
            visit(child);
    }

    void visit(ASTRefreshStrategy & refresh) const
    {
        ASTPtr unused;
        visit(refresh, unused);
    }

    /// Substitute the database only into table functions that use the current database implicitly,
    /// e.g. `merge('tables_regexp')`, without qualifying table identifiers.
    /// It is used for `ALTER ... ON CLUSTER`: the identifiers are qualified when the query
    /// is interpreted on each host, but the table functions have to be canonicalized before
    /// `executeDDLQueryOnCluster` replaces `currentDatabase()` with the database of the session.
    void substituteDatabaseInTableFunctions(IAST & ast) const
    {
        if (const auto * table_expression = ast.as<ASTTableExpression>(); table_expression && table_expression->table_function)
            visitTableFunction(*table_expression->table_function);

        for (auto & child : ast.children)
            substituteDatabaseInTableFunctions(*child);
    }

    /// A definition replayed from metadata may keep a bare dependency that was stored before such a dependency was rejected.
    void allowTemporaryTableRefreshDependencies() { reject_temporary_table_refresh_dependencies = false; }

private:

    ContextPtr context;

    const String database_name;
    std::set<String> external_tables;
    bool reject_temporary_table_refresh_dependencies = true;
    struct TTLScopes : ApplyWithSubqueryVisitor::UnexpandedWith
    {
        struct Inputs;
        explicit TTLScopes(Inputs & inputs_) : inputs(inputs_) {}

        Inputs & inputs;
        bool collecting_tables = true;
        UnorderedMapWithMemoryTracking<const ASTTableExpression *, const ASTWithElement *> cte_sources;
        UnorderedSetWithMemoryTracking<const IAST *> active_subqueries;
    };
    TTLScopes * unexpanded_with = nullptr;

    struct WithDeclaration
    {
        /// Whether a bare name that refers to the declaration is left unqualified.
        bool hides_table = false;
        bool is_recursive = false;
        /// A recursive common table expression with `USING KEY`: its recursive members may also read
        /// the accumulated state as the table `<name>_settled`, which must not be qualified either.
        bool is_keyed = false;
        const ASTWithElement * element = nullptr;
    };

    /// The declarations of the common table expressions of the enclosing select queries by name,
    /// the nearest last.
    mutable std::unordered_map<String, std::vector<WithDeclaration>> with_aliases;

    struct ExpressionAliasScope
    {
        struct Alias
        {
            /// Declared in `WITH` with `enable_scopes_for_with_statement` disabled.
            bool exported;
            ASTPtr expression;
        };

        UnorderedMapWithMemoryTracking<String, Alias> names;
        const ASTSelectQuery * select = nullptr;
        const ExpressionAliasScope * parent = nullptr;
        bool isolated = false;
        bool copy_with_aliases = false;

        [[nodiscard]] const Alias * find(const String & name) const
        {
            bool visible = true;
            bool use_copies = false;
            for (const auto * scope = this; scope && (visible || use_copies); scope = scope->parent)
            {
                auto it = scope->names.find(name);
                if (it != scope->names.end() && (visible || it->second.exported))
                    return &it->second;

                /// A query with scopes disabled reads the copied aliases even when it cannot
                /// look into its parent scope, including through an intervening isolated query.
                if (visible && scope->copy_with_aliases)
                    use_copies = true;
                if (scope->isolated)
                    visible = false;
            }
            return nullptr;
        }
    };
    mutable ExpressionAliasScope * expression_aliases = nullptr;

    bool hasSourceColumn(const String & name) const;

    /// The tables that the analyzer puts into the scopes of the recursive members being visited: the
    /// working table `<name>` and the accumulated state `<name>_settled` of each enclosing recursive
    /// common table expression with `USING KEY`. In the scope of a recursive member they have
    /// priority over the common table expressions that the member declares itself, and a subquery
    /// that declares such a name gets its references expanded by `ApplyWithSubqueryVisitor`. So
    /// a bare name which is left inside a recursive member is this table, whatever is declared there.
    mutable VectorWithMemoryTracking<String> keyed_recursive_member_tables;

    bool only_replace_current_database_function = false;
    bool only_replace_in_join = false;

    void visitNode(ASTPtr & ast) const
    {
        if (auto * subquery = ast->as<ASTSubquery>(); subquery && isCopyOfWithElementBody(*subquery))
        {
            visitCopyOfWithElementBody(*subquery, [&](ASTPtr & node) { visit(node); });
            return;
        }

        if (unexpanded_with && !unexpanded_with->collecting_tables && ast->as<ASTSubquery>())
        {
            unexpanded_with->active_subqueries.insert(ast.get());
            visitChildren(*ast);
            unexpanded_with->active_subqueries.erase(ast.get());
            return;
        }

        if (!tryVisit<ASTSelectQuery>(ast) &&
            !tryVisit<ASTSelectWithUnionQuery>(ast) &&
            !tryVisit<ASTFunction>(ast) &&
            !tryVisit<ASTRefreshStrategy>(ast))
            visitChildren(*ast);
    }

    void visit(ASTSelectWithUnionQuery & select, ASTPtr &) const
    {
        for (auto & child : select.list_of_selects->children)
        {
            if (child->as<ASTSelectQuery>())
                tryVisit<ASTSelectQuery>(child);
            else if (child->as<ASTSelectIntersectExceptQuery>())
                tryVisit<ASTSelectIntersectExceptQuery>(child);
            /// A parenthesized operand with its own `SETTINGS` clause stays wrapped into a union of its own
            /// (see `ParserUnionQueryElement`), as does a parenthesized union that is not lifted into this one.
            else if (child->as<ASTSelectWithUnionQuery>())
                tryVisit<ASTSelectWithUnionQuery>(child);
        }
    }

    void visit(ASTSelectQuery & select, ASTPtr &) const
    {
        /// A subquery with `enable_global_with_statement` disabled sees only its own CTEs.
        /// A sibling subquery can still see those of the enclosing query.
        auto enclosing_with_aliases = with_aliases;
        const auto * settings = unexpanded_with ? &unexpanded_with->scopes.at(&select) : nullptr;
        if (settings && settings->isolated)
            with_aliases.clear();
        addWithAliases(select);

        /// The right argument of IN may refer to an alias of an expression defined elsewhere
        /// in the query, possibly after the point of use - then it is not a table name.
        /// Collect the aliases before descending into the children.
        /// In an unexpanded table `TTL`, a scalar subquery can use any visible expression alias
        /// of an enclosing query, including one declared later in the same `WITH` list.
        ExpressionAliasScope scope;
        if (settings)
        {
            scope.select = &select;
            scope.parent = expression_aliases;
            scope.isolated = settings->isolated;
            scope.copy_with_aliases = settings->copy_with_aliases;
        }
        auto * enclosing_query_aliases = std::exchange(expression_aliases, &scope);
        SCOPE_EXIT({ expression_aliases = enclosing_query_aliases; });
        if (!unexpanded_with || !unexpanded_with->collecting_tables)
        {
            for (const auto & child : select.children)
                collectAliases(child, scope.copy_with_aliases && child == select.with());
        }

        if (select.tables() && (!unexpanded_with || unexpanded_with->collecting_tables))
            tryVisit<ASTTablesInSelectQuery>(select.refTables());

        for (auto & child : select.children)
        {
            if (child.get() == select.with().get())
                visitWithList(select, [&](ASTPtr & node) { visit(node); });
            else
                visit(child);
        }

        with_aliases = std::move(enclosing_with_aliases);
    }

    /// Add the names of the common table expressions declared by the `WITH` clause of the select query.
    void addWithAliases(const ASTSelectQuery & select) const
    {
        if (!select.with())
            return;

        for (const auto & child : select.with()->children)
        {
            if (const auto * with_element = typeid_cast<const ASTWithElement *>(child.get()))
            {
                const bool is_recursive = select.recursive_with && getRecursiveBodyBranches(with_element->subquery);
                with_aliases[with_element->name].push_back(
                {
                    /// After expansion only recursive CTEs can still have bare references.
                    .hides_table = unexpanded_with || select.recursive_with,
                    .is_recursive = is_recursive,
                    .is_keyed = is_recursive && with_element->key_columns,
                    .element = with_element,
                });
            }
        }
    }

    bool isWithAlias(const String & name) const
    {
        if (std::ranges::find(keyed_recursive_member_tables, name) != keyed_recursive_member_tables.end())
            return true;

        auto it = with_aliases.find(name);
        return it != with_aliases.end() && !it->second.empty() && it->second.back().hides_table;
    }

    /// Walk the `WITH` list of the select query with `visit_child`, each element as a body of the
    /// common table expression it declares.
    template <typename Visit>
    void visitWithList(ASTSelectQuery & select, Visit && visit_child) const
    {
        const auto with = select.with();
        for (auto & child : with->children)
        {
            if (auto * with_element = typeid_cast<ASTWithElement *>(child.get()))
                visitWithElementBody(with_element->name, with_element->subquery, child, visit_child);
            else
                visit_child(child);
        }
    }

    /// `ApplyWithSubqueryVisitor` replaces a reference to a common table expression with a copy of
    /// its body, which keeps the name in `cte_name`. The copy is a body of the nearest declaration
    /// of that name, like the element in the `WITH` list.
    bool isCopyOfWithElementBody(const ASTSubquery & subquery) const
    {
        if (subquery.cte_name.empty())
            return false;
        auto it = with_aliases.find(subquery.cte_name);
        return it != with_aliases.end() && !it->second.empty();
    }

    template <typename Visit>
    void visitCopyOfWithElementBody(ASTSubquery & subquery, Visit && visit_child) const
    {
        String name = subquery.cte_name;
        ASTPtr subquery_ptr = subquery.ptr();
        for (auto & child : subquery.children)
            visitWithElementBody(name, subquery_ptr, child, visit_child);
    }

    /// Walk the body of the nearest declaration of the common table expression `name`: `subquery`
    /// is the body, and `node` is what contains it (the `WITH` element) or what it contains. Only
    /// the recursive members of a recursive common table expression reference it, i.e. the branches
    /// of its body after the first one. Inside the body of an ordinary one, and inside the seed of
    /// a recursive one, its name is a table, unless an enclosing select query defines the same name.
    template <typename Visit>
    void visitWithElementBody(const String & name, const ASTPtr & subquery, ASTPtr & node, Visit && visit_child) const
    {
        auto & declarations = with_aliases[name];
        const WithDeclaration declaration = declarations.back();
        ASTs * branches = declaration.is_recursive ? getRecursiveBodyBranches(subquery) : nullptr;

        declarations.pop_back();
        visit_child(branches ? branches->front() : node);
        with_aliases[name].push_back(declaration);

        if (branches)
        {
            /// The recursive members of a common table expression with `USING KEY` read its working
            /// table as `name` and the accumulated state as `<name>_settled`. Unlike `name`, which the
            /// whole select query can read, `<name>_settled` exists only inside the recursive members:
            /// everywhere else in the select query, including its other common table expressions, the
            /// same name is an ordinary table and has to be qualified.
            if (declaration.is_keyed)
            {
                keyed_recursive_member_tables.push_back(name);
                keyed_recursive_member_tables.push_back(name + "_settled");
            }

            for (size_t i = 1; i < branches->size(); ++i)
                visit_child((*branches)[i]);

            if (declaration.is_keyed)
            {
                keyed_recursive_member_tables.pop_back();
                keyed_recursive_member_tables.pop_back();
            }
        }
    }

    /// The rule of `QueryTreeBuilder`: an element of a `WITH RECURSIVE` list is a recursive common
    /// table expression when its body is a `UNION`, an `INTERSECT` or an `EXCEPT` of several queries,
    /// possibly in parentheses. Returns the branches of such a body, the seed first, and null for
    /// a body of a single select query, which is an ordinary common table expression.
    static ASTs * getRecursiveBodyBranches(const ASTPtr & subquery)
    {
        if (!subquery || subquery->children.empty())
            return nullptr;

        IAST * body = subquery->children.front().get();
        while (auto * union_query = body->as<ASTSelectWithUnionQuery>())
        {
            auto & selects = union_query->list_of_selects->children;
            if (selects.size() != 1)
                return &selects;
            body = selects.front().get();
        }

        if (auto * intersect_except = body->as<ASTSelectIntersectExceptQuery>())
            return &intersect_except->children;
        return nullptr;
    }

    /// Collect aliases of expressions in the subtree, skipping nested select queries:
    /// their aliases are collected when the visitor descends into them.
    void collectAliases(const ASTPtr & ast, bool exported) const
    {
        if (ast->as<ASTSelectQuery>() || ast->as<ASTSelectWithUnionQuery>() || ast->as<ASTTableExpression>())
            return;

        String alias = ast->tryGetAlias();
        if (!alias.empty())
            expression_aliases->names.emplace(std::move(alias), ExpressionAliasScope::Alias{exported, ast});

        /// The lambda itself can have an alias, but its body has a separate scope.
        if (unexpanded_with)
        {
            if (const auto * function = ast->as<ASTFunction>(); function && isASTLambdaFunction(*function))
                return;
        }

        for (const auto & child : ast->children)
            collectAliases(child, exported);
    }

    void visit(ASTSelectIntersectExceptQuery & select, ASTPtr &) const
    {
        for (auto & child : select.getListOfSelects())
        {
            if (child->as<ASTSelectQuery>())
                tryVisit<ASTSelectQuery>(child);
            else if (child->as<ASTSelectIntersectExceptQuery>())
                tryVisit<ASTSelectIntersectExceptQuery>(child);
            else if (child->as<ASTSelectWithUnionQuery>())
                tryVisit<ASTSelectWithUnionQuery>(child);
        }
    }

    void visit(ASTTablesInSelectQuery & tables, ASTPtr &) const
    {
        for (auto & child : tables.children)
            tryVisit<ASTTablesInSelectQueryElement>(child);
    }

    void visit(ASTTablesInSelectQueryElement & tables_element, ASTPtr &) const
    {
        if (only_replace_in_join && !tables_element.table_join)
            return;

        if (tables_element.table_expression)
            tryVisit<ASTTableExpression>(tables_element.table_expression);
    }

    void visit(ASTTableExpression & table_expression, ASTPtr &) const
    {
        if (table_expression.database_and_table_name)
            tryVisit<ASTTableIdentifier>(table_expression.database_and_table_name);
        else if (table_expression.table_function)
            visitTableFunction(*table_expression.table_function);

        if (unexpanded_with && table_expression.database_and_table_name)
        {
            const auto & identifier = table_expression.database_and_table_name->as<ASTTableIdentifier &>();
            if (identifier.isShort())
            {
                auto it = with_aliases.find(identifier.name());
                if (it != with_aliases.end() && !it->second.empty())
                    unexpanded_with->cte_sources.emplace(&table_expression, it->second.back().element);
            }
        }
    }

    /// Some table functions use the current database when it is not specified explicitly, e.g. `merge('regexp')`.
    /// The query can be interpreted later in a context where the current database is not set
    /// (for example, a mutation is interpreted in a background thread), so the database has to be
    /// substituted here, in the same way as it is done for table names.
    void visitTableFunction(IAST & table_function) const
    {
        if (database_name.empty())
            return;

        auto * function = table_function.as<ASTFunction>();
        if (!function || !function->arguments)
            return;

        auto & arguments = function->arguments->children;

        if (function->name == "merge")
        {
            /// merge('tables_regexp') -> merge('database_name', 'tables_regexp')
            if (arguments.size() == 1)
            {
                arguments.insert(arguments.begin(), make_intrusive<ASTLiteral>(database_name));
            }
            /// merge(currentDatabase(), 'tables_regexp') -> merge('database_name', 'tables_regexp'),
            /// because `currentDatabase` would be evaluated too late, in a context where the current database can be different.
            /// The database argument can be an arbitrary constant expression, e.g. `merge(concat(currentDatabase(), ''), 'tables_regexp')`,
            /// so `currentDatabase()` is substituted everywhere in the first argument, not only when it is the whole argument.
            else if (arguments.size() == 2)
            {
                substituteCurrentDatabase(arguments[0], *function->arguments);
            }
        }

        /// A table function can be an argument of another table function, e.g. `remote('127.0.0.1', merge('tables_regexp'))`.
        for (auto & argument : arguments)
            visitTableFunction(*argument);
    }

    /// Whether the function is `currentDatabase` or one of its aliases (`DATABASE`, `SCHEMA`, `current_database`),
    /// which are registered in `FunctionFactory` as case-insensitive.
    static bool isCurrentDatabaseFunction(const ASTFunction & function)
    {
        if (function.arguments && !function.arguments->children.empty())
            return false;

        if (function.name == "currentDatabase")
            return true;

        const String lowered_name = Poco::toLower(function.name);
        return lowered_name == "database" || lowered_name == "schema" || lowered_name == "current_database";
    }

    /// Replace `currentDatabase()` with a literal everywhere in the subtree.
    void substituteCurrentDatabase(ASTPtr & ast, IAST & parent) const
    {
        if (const auto * function = ast->as<ASTFunction>(); function && isCurrentDatabaseFunction(*function))
        {
            /// The `updatePointerToChild` function replaces the old address with the new one without access, so it is safe to invalidate it in place.
            /// However, just for safety, let's store the old node for a little longer.
            ASTPtr old_ast = ast;
            ast = make_intrusive<ASTLiteral>(database_name);
            parent.updatePointerToChild(old_ast.get(), ast);
            return;
        }

        for (auto & child : ast->children)
            substituteCurrentDatabase(child, *ast);
    }

    void visit(const ASTTableIdentifier & identifier, ASTPtr & ast) const
    {
        /// Already has database.
        if (identifier.compound())
            return;
        /// A parameterized name is only known when the view is called, and it has no
        /// resolvable name to qualify here.
        if (identifier.isParam())
            return;
        /// There is temporary table with such name, should not be rewritten.
        if (external_tables.contains(identifier.shortName()))
            return;
        /// This is a common table expression of an enclosing select query.
        if (isWithAlias(identifier.name()))
            return;

        auto qualified_identifier = make_intrusive<ASTTableIdentifier>(database_name, identifier.name());
        if (!identifier.alias.empty())
            qualified_identifier->setAlias(identifier.alias);
        /// Qualifying only adds the database, so an explicit `UUID '...'` clause still applies.
        qualified_identifier->uuid = identifier.uuid;
        qualified_identifier->has_uuid = identifier.has_uuid;
        ast = qualified_identifier;
    }

    void visitDictionaryName(ASTPtr & argument) const
    {
        if (const auto * identifier = argument->as<ASTIdentifier>())
        {
            if (identifier->compound() || identifier->isParam())
                return;

            const auto * alias = unexpanded_with && expression_aliases ? expression_aliases->find(identifier->name()) : nullptr;
            if (!alias)
            {
                if (unexpanded_with && hasSourceColumn(identifier->name()))
                    return;
                auto qualified = context->getExternalDictionariesLoader().qualifyDictionaryNameWithDatabase(identifier->name(), context);
                argument = make_intrusive<ASTIdentifier>(qualified.getParts());
                return;
            }

            /// Only the use in `dictGet` denotes a dictionary. Preserve the original value
            /// of the alias for other expressions, even if it is declared later in `WITH`.
            const auto * literal = alias->expression ? alias->expression->as<ASTLiteral>() : nullptr;
            if (!literal || literal->value.getType() != Field::Types::String)
                return;

            auto replacement = make_intrusive<ASTLiteral>(literal->value);
            replacement->setAlias(identifier->tryGetAlias());
            argument = std::move(replacement);
        }

        if (auto * literal = argument->as<ASTLiteral>())
        {
            if (literal->value.getType() == Field::Types::String)
            {
                auto dictionary_name = literal->value.safeGet<String>();
                auto qualified = context->getExternalDictionariesLoader().qualifyDictionaryNameWithDatabase(dictionary_name, context);
                literal->value = qualified.getFullName();
            }
        }
        else if (unexpanded_with)
            visit(argument);
    }

    void visit(ASTFunction & function, ASTPtr &) const
    {
        if (unexpanded_with && unexpanded_with->collecting_tables)
        {
            visitChildren(function);
            return;
        }

        if (unexpanded_with && isASTLambdaFunction(function))
        {
            /// As in `QueryAnalyzer`, parameters and aliases in the body are local to this lambda.
            ExpressionAliasScope scope;
            scope.parent = expression_aliases;
            auto * enclosing_aliases = std::exchange(expression_aliases, &scope);
            SCOPE_EXIT({ expression_aliases = enclosing_aliases; });

            auto & arguments = function.arguments->children;
            for (const auto & parameter : arguments.front()->as<ASTFunction &>().arguments->children)
                if (const auto * identifier = parameter->as<ASTIdentifier>())
                    scope.names.emplace(identifier->name(), ExpressionAliasScope::Alias{false, {}});

            auto & body = arguments.at(1);
            collectAliases(body, false);
            visit(body);
            return;
        }

        bool is_operator_in = functionIsInOrGlobalInOperator(function.name);
        bool is_dict_get = functionIsDictGet(function.name);

        for (auto & child : function.children)
        {
            if (child.get() == function.arguments.get())
            {
                for (size_t i = 0; i < child->children.size(); ++i)
                {
                    if (is_dict_get && i == 0)
                        visitDictionaryName(child->children[i]);
                    else if (is_operator_in && i == 1)
                    {
                        if (auto * identifier = child->children[i]->as<ASTIdentifier>())
                        {
                            /// The argument may be an alias of an expression defined elsewhere in the query,
                            /// e.g. `SELECT 'foo' AS object WHERE (object IN (('foo', 'bar') AS objects)) AND object IN objects`.
                            /// Then it is not a table name and must not be qualified with the database
                            /// (the similar code in `MarkTableIdentifiersVisitor` also checks the aliases).
                            if (!identifier->as<ASTTableIdentifier>() && expression_aliases
                                && expression_aliases->find(identifier->name()))
                                continue;

                            /// Keep visible `WITH` references and columns intact, including their aliases.
                            if (unexpanded_with && identifier->isShort()
                                && (isWithAlias(identifier->name()) || hasSourceColumn(identifier->name())))
                                continue;

                            /// If identifier is broken then we can do nothing and get an exception
                            auto maybe_table_identifier = identifier->createTable();
                            if (maybe_table_identifier)
                                child->children[i] = maybe_table_identifier;
                        }

                        /// Second argument of the "in" function (or similar) may be a table name or a subselect.
                        /// Rewrite the table name or descend into subselect.
                        if (!tryVisit<ASTTableIdentifier>(child->children[i]))
                            visit(child->children[i]);
                    }
                    else
                    {
                        visit(child->children[i]);
                    }
                }
            }
            else
            {
                visit(child);
            }
        }
    }

    void visit(ASTRefreshStrategy & refresh, ASTPtr &) const
    {
        if (!refresh.dependencies)
            return;

        for (auto & table : refresh.dependencies->children)
        {
            /// The refresh task resolves the dependencies against the database of the view, and a temporary table
            /// goes away with the session.
            const auto * identifier = table->as<ASTTableIdentifier>();
            if (reject_temporary_table_refresh_dependencies && identifier && !identifier->compound()
                && external_tables.contains(identifier->shortName()))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "A refreshable materialized view cannot depend on the temporary table {}", backQuoteIfNeed(identifier->shortName()));

            tryVisit<ASTTableIdentifier>(table);
        }
    }

    void visitChildren(IAST & ast) const
    {
        for (auto & child : ast.children)
            visit(child);
    }

    template <typename T>
    bool tryVisit(ASTPtr & ast) const
    {
        if (T * t = typeid_cast<T *>(ast.get()))
        {
            visit(*t, ast);
            return true;
        }
        return false;
    }


    void visitDDL(ASTPtr & /* parent */, ASTQueryWithTableAndOutput & node, ASTPtr &) const
    {
        if (only_replace_current_database_function)
            return;

        if (!node.database)
            node.setDatabase(database_name);
    }

    void visitDDL(ASTPtr & /* parent */, ASTRenameQuery & node, ASTPtr &) const
    {
        if (only_replace_current_database_function)
            return;

        node.setDatabaseIfNotExists(database_name);
    }

    void visitDDL(ASTPtr & /* parent */, ASTAlterQuery & node, ASTPtr &) const
    {
        if (only_replace_current_database_function)
            return;

        if (!node.database)
            node.setDatabase(database_name);

        for (const auto & child : node.command_list->children)
        {
            auto * command_ast = child->as<ASTAlterCommand>();
            if (command_ast->from_database.empty())
                command_ast->from_database = database_name;
            if (command_ast->to_database.empty())
                command_ast->to_database = database_name;
        }
    }

    void visitDDL(ASTPtr & /* parent */, ASTSystemQuery & query, ASTPtr &) const
    {
        /// The `tables` of `FLUSH LOGS` are names of system logs.
        if (query.type == ASTSystemQuery::Type::FLUSH_ASYNC_INSERT_QUEUE && !only_replace_current_database_function)
            for (auto & table : query.tables)
                if (table.first.empty())
                    table.first = database_name;

        if (!query.table || query.database || only_replace_current_database_function)
            return;

        query.setDatabase(database_name);
    }

    void visitDDL(ASTPtr & parent, ASTFunction & function, ASTPtr & node) const
    {
        if (function.name == "currentDatabase")
        {
            /// The `updatePointerToChild` function replaces the old address with the new one without access, so it is safe to invalidate it in place.
            /// However, just for safety, let's store the old node for a little longer.
            ASTPtr old_node = node;
            node = make_intrusive<ASTLiteral>(database_name);

            if (parent)
            {
                parent->updatePointerToChild(old_node.get(), node.get());
            }
        }
    }

    void visitDDLChildren(ASTPtr & ast) const
    {
        for (auto & child : ast->children)
            visitDDLWithParent(ast, child);
    }

    template <typename T>
    bool tryVisitDynamicCast(ASTPtr & parent, ASTPtr & ast) const
    {
        if (T * t = dynamic_cast<T *>(ast.get()))
        {
            visitDDL(parent, *t, ast);
            return true;
        }
        return false;
    }
};

}
