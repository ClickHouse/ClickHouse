#pragma once

#include <Common/VectorWithMemoryTracking.h>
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
#include <unordered_set>
#include <vector>

namespace DB
{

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
        if (auto * subquery = ast->as<ASTSubquery>(); subquery && isCopyOfWithElementBody(*subquery))
        {
            visitCopyOfWithElementBody(*subquery, [&](ASTPtr & node) { visit(node); });
            return;
        }

        if (!tryVisit<ASTSelectQuery>(ast) &&
            !tryVisit<ASTSelectWithUnionQuery>(ast) &&
            !tryVisit<ASTFunction>(ast) &&
            !tryVisit<ASTRefreshStrategy>(ast))
            visitChildren(*ast);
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

    struct TemporaryTablesOfQuery
    {
        std::set<String> names;
        bool join_get_with_computed_table = false;
        bool eval = false;
    };

    /// The temporary tables of the session that the select query, the column list and the table function of a `CREATE` read. Qualifies the other
    /// names in them, so pass copies. The names of common table expressions are tables only in the column list: `CREATE` qualifies them there.
    TemporaryTablesOfQuery collectTemporaryTables(ASTPtr & select, ASTPtr & columns, ASTPtr & table_function)
    {
        collect_temporary_tables = true;
        scope_context = context;
        with_names_hide_tables = true;
        if (select)
            visit(select);
        if (table_function)
            visit(table_function);
        with_names_hide_tables = false;
        if (columns)
            visit(columns);
        return {std::move(temporary_tables), join_get_with_computed_table, eval};
    }

private:

    ContextPtr context;

    const String database_name;
    std::set<String> external_tables;
    struct WithDeclaration
    {
        /// Whether a bare name that refers to the declaration is left unqualified.
        bool hides_table = false;
        bool is_recursive = false;
        /// A recursive common table expression with `USING KEY`: its recursive members may also read
        /// the accumulated state as the table `<name>_settled`, which must not be qualified either.
        bool is_keyed = false;
    };

    /// The declarations of the common table expressions of the enclosing select queries by name,
    /// the nearest last.
    mutable std::unordered_map<String, std::vector<WithDeclaration>> with_aliases;
    /// The aliases of the expressions of the current select query.
    mutable std::unordered_set<String> expression_aliases;
    /// The tables that the analyzer puts into the scopes of the recursive members being visited: the
    /// working table `<name>` and the accumulated state `<name>_settled` of each enclosing recursive
    /// common table expression with `USING KEY`. In the scope of a recursive member they have
    /// priority over the common table expressions that the member declares itself, and a subquery
    /// that declares such a name gets its references expanded by `ApplyWithSubqueryVisitor`. So
    /// a bare name which is left inside a recursive member is this table, whatever is declared there.
    mutable VectorWithMemoryTracking<String> keyed_recursive_member_tables;

    bool only_replace_current_database_function = false;
    bool only_replace_in_join = false;

    /// The temporary tables left unqualified go to `temporary_tables`; with `with_names_hide_tables`, each name of a `WITH` clause hides a table.
    bool collect_temporary_tables = false;
    bool with_names_hide_tables = false;
    mutable std::set<String> temporary_tables;
    mutable bool join_get_with_computed_table = false;
    mutable bool eval = false;
    /// The context of the query being collected, with the `SETTINGS` clauses of it and of the enclosing queries applied.
    mutable ContextPtr scope_context;

    void visit(ASTSelectWithUnionQuery & select, ASTPtr &) const
    {
        auto enclosing_scope_context = scope_context;
        if (collect_temporary_tables)
            scope_context = ApplyWithSubqueryVisitor::getScopeContext(select, scope_context);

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

        scope_context = enclosing_scope_context;
    }

    void visit(ASTSelectQuery & select, ASTPtr &) const
    {
        /// The callers of the full traversal expand the common table expressions with
        /// `ApplyWithSubqueryVisitor` first, so a name it left in place is a table, except for a
        /// reference of a recursive common table expression to itself: the names of a `WITH RECURSIVE`
        /// list must not be qualified. They are visible in this select query and in its subqueries,
        /// and are forgotten when the walk leaves it: another select query of the same `UNION`, or
        /// a sibling subquery, may use the same name for a table, which has to be qualified.
        auto enclosing_with_aliases = with_aliases;
        auto enclosing_scope_context = scope_context;
        if (collect_temporary_tables)
        {
            scope_context = ApplyWithSubqueryVisitor::getScopeContext(select, scope_context);
            /// The analyzer resolves the names of the common table expressions of the enclosing queries as tables here.
            if (!ApplyWithSubqueryVisitor::seesEnclosingWithStatement(scope_context))
                with_aliases.clear();
        }
        addWithAliases(select);

        /// The right argument of IN may refer to an alias of an expression defined elsewhere
        /// in the query, possibly after the point of use - then it is not a table name.
        /// Collect the aliases before descending into the children.
        /// Like in `MarkTableIdentifiersVisitor`, only the aliases of the current select query
        /// are considered: an alias is not visible inside a nested select query and vice versa.
        auto enclosing_query_aliases = std::move(expression_aliases);
        expression_aliases.clear();
        for (const auto & child : select.children)
            collectAliases(child);

        if (select.tables())
            tryVisit<ASTTablesInSelectQuery>(select.refTables());

        for (auto & child : select.children)
        {
            if (child.get() == select.with().get())
                visitWithList(select, [&](ASTPtr & node) { visit(node); });
            else
                visit(child);
        }

        expression_aliases = std::move(enclosing_query_aliases);
        with_aliases = std::move(enclosing_with_aliases);
        scope_context = enclosing_scope_context;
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
                    .hides_table = select.recursive_with || with_names_hide_tables,
                    .is_recursive = is_recursive,
                    .is_keyed = is_recursive && with_element->key_columns,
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
        for (auto & child : select.with()->children)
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
    void collectAliases(const ASTPtr & ast) const
    {
        if (ast->as<ASTSelectQuery>() || ast->as<ASTSelectWithUnionQuery>() || ast->as<ASTTableExpression>())
            return;

        String alias = ast->tryGetAlias();
        if (!alias.empty())
            expression_aliases.insert(alias);

        for (const auto & child : ast->children)
            collectAliases(child);
    }

    void visit(ASTSelectIntersectExceptQuery & select, ASTPtr &) const
    {
        auto enclosing_scope_context = scope_context;
        if (collect_temporary_tables)
            scope_context = ApplyWithSubqueryVisitor::getScopeContext(select, scope_context);

        for (auto & child : select.getListOfSelects())
        {
            if (child->as<ASTSelectQuery>())
                tryVisit<ASTSelectQuery>(child);
            else if (child->as<ASTSelectIntersectExceptQuery>())
                tryVisit<ASTSelectIntersectExceptQuery>(child);
            else if (child->as<ASTSelectWithUnionQuery>())
                tryVisit<ASTSelectWithUnionQuery>(child);
        }

        scope_context = enclosing_scope_context;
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

        /// The query of `eval` is known only when it runs, so it may read any temporary table.
        if (collect_temporary_tables && function->name == "eval")
            eval = true;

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
        {
            /// The common table expressions of the enclosing queries are not visible in the query of `view(...)`, unlike in a scalar subquery.
            if (collect_temporary_tables && argument->as<ASTSelectWithUnionQuery>())
            {
                auto enclosing_with_aliases = std::move(with_aliases);
                with_aliases.clear();
                visit(argument);
                with_aliases = std::move(enclosing_with_aliases);
            }
            visitTableFunction(*argument);
        }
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
        /// This is a common table expression of an enclosing select query.
        if (isWithAlias(identifier.name()))
            return;
        /// There is temporary table with such name, should not be rewritten.
        if (external_tables.contains(identifier.shortName()))
        {
            if (collect_temporary_tables)
                temporary_tables.insert(identifier.shortName());
            return;
        }

        auto qualified_identifier = make_intrusive<ASTTableIdentifier>(database_name, identifier.name());
        if (!identifier.alias.empty())
            qualified_identifier->setAlias(identifier.alias);
        ast = qualified_identifier;
    }

    void visit(ASTFunction & function, ASTPtr &) const
    {
        bool is_operator_in = functionIsInOrGlobalInOperator(function.name);
        bool is_dict_get = functionIsDictGet(function.name);
        bool is_join_get = functionIsJoinGet(function.name);

        for (auto & child : function.children)
        {
            if (child.get() == function.arguments.get())
            {
                for (size_t i = 0; i < child->children.size(); ++i)
                {
                    if (is_dict_get && i == 0)
                    {
                        if (auto * identifier = child->children[i]->as<ASTIdentifier>())
                        {
                            /// Identifier already qualified
                            if (identifier->compound())
                                continue;

                            /// A parameterized name is only known when the view is called, and it
                            /// has no resolvable name to qualify here.
                            if (identifier->isParam())
                                continue;

                            auto qualified_dictionary_name = context->getExternalDictionariesLoader().qualifyDictionaryNameWithDatabase(identifier->name(), context);
                            child->children[i] = make_intrusive<ASTIdentifier>(qualified_dictionary_name.getParts());
                        }
                        else if (auto * literal = child->children[i]->as<ASTLiteral>())
                        {
                            auto & literal_value = literal->value;

                            if (literal_value.getType() != Field::Types::String)
                                continue;

                            auto dictionary_name = literal_value.safeGet<String>();
                            auto qualified_dictionary_name = context->getExternalDictionariesLoader().qualifyDictionaryNameWithDatabase(dictionary_name, context);
                            literal_value = qualified_dictionary_name.getFullName();
                        }
                    }
                    else if (is_operator_in && i == 1)
                    {
                        if (auto * identifier = child->children[i]->as<ASTIdentifier>())
                        {
                            /// The argument may be an alias of an expression defined elsewhere in the query,
                            /// e.g. `SELECT 'foo' AS object WHERE (object IN (('foo', 'bar') AS objects)) AND object IN objects`.
                            /// Then it is not a table name and must not be qualified with the database
                            /// (the similar code in `MarkTableIdentifiersVisitor` also checks the aliases).
                            if (!identifier->as<ASTTableIdentifier>() && expression_aliases.contains(identifier->name()))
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
                    else if (collect_temporary_tables && is_join_get && i == 0)
                    {
                        /// The table of `joinGet` is resolved like a table name, a temporary table first.
                        String join_name;
                        /// Anything but a literal is first resolved as an expression (an alias, a tuple element), so it may name any temporary `Join` table.
                        bool computed_name = true;
                        if (const auto * literal = child->children[i]->as<ASTLiteral>())
                        {
                            computed_name = false;
                            if (literal->value.getType() == Field::Types::String)
                            {
                                auto qualified_name = QualifiedTableName::parseFromString(literal->value.safeGet<String>());
                                if (qualified_name.database.empty())
                                    join_name = qualified_name.table;
                            }
                        }
                        else if (const auto * identifier = child->children[i]->as<ASTIdentifier>();
                                 identifier && !identifier->compound() && !expression_aliases.contains(identifier->name()))
                            join_name = identifier->name();
                        if (external_tables.contains(join_name))
                            temporary_tables.insert(join_name);
                        else if (computed_name)
                            join_get_with_computed_table = true;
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
        if (refresh.dependencies)
            for (auto & table : refresh.dependencies->children)
                tryVisit<ASTTableIdentifier>(table);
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
