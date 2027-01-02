#include <Storages/ConstraintsDescription.h>
#include <Storages/ColumnsDescription.h>

#include <Common/quoteString.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/Utils.h>
#include <Interpreters/ComparisonGraph.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/TreeCNFConverter.h>
#include <Interpreters/createSubcolumnsExtractionActions.h>
#include <Interpreters/misc.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>
#include <Planner/AnalyzeExpression.h>

#include <Parsers/ASTConstraintDeclaration.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Interpreters/ExpressionContainsArrayJoin.h>

#include <Core/Defines.h>

#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/Passes/CNF.h>
#include <Analyzer/Passes/QueryAnalysisPass.h>

#include <Access/Common/AccessFlags.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageSet.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_QUERY;
}

namespace
{

/// Recursively detect a subquery that would be executed during `CHECK` constraint
/// validation on every insert.  Such subqueries are dangerous because they run
/// arbitrary work for each inserted block, so both bare subqueries (`CHECK (SELECT 1)`)
/// and scalar subqueries nested under functions (`CHECK equals((SELECT 1), 1)`) are
/// rejected.  The single allowed exception is a direct subquery on the set side of an
/// `IN`-family operator (`x IN (SELECT ...)`): it becomes a "not-ready set" built lazily
/// at insert time (see `getExpressions`), which matches the legacy behaviour. A table name
/// on the set side (`x IN table`) is forbidden because it also produces a not-ready set,
/// but without a SELECT pipeline to materialize it - unless it is a `Set` table, see `isSetTable`. A subquery hidden inside the set side
/// (`x IN (1, (SELECT 1))`) is not a not-ready set and is rejected like any other nested
/// scalar subquery.
///
/// Every bare identifier on the set side is a table name, even when a column of the table has
/// the same name: the DDL interpreters run `AddDefaultDatabaseVisitor` over the constraint before
/// it reaches this check, and that visitor turns the set-side identifier of an `IN` operator into
/// a table identifier qualified with the current database (`x IN arr` becomes `x IN default.arr`)
/// and stores it in that form in the table metadata. Use `has(arr, x)` to test membership in an
/// array column.
///
/// The one table allowed on the set side is a `Set` table (`x IN set_table`): its set is already
/// built, so checking the constraint neither runs a query nor needs a pipeline to materialize it,
/// and released versions accepted such constraints.
bool isSetTable(const ASTPtr & set_side, const ContextPtr & context)
{
    boost::intrusive_ptr<ASTTableIdentifier> table_identifier;
    if (const auto * table = set_side->as<ASTTableIdentifier>())
        table_identifier = make_intrusive<ASTTableIdentifier>(table->getTableId());
    else if (const auto * identifier = set_side->as<ASTIdentifier>())
        table_identifier = identifier->createTable();

    if (!table_identifier)
        return false;

    auto table_id = context->tryResolveStorageID(table_identifier->getTableId());
    if (!table_id)
        return false;

    /// Whether the table exists and which engine it has decides whether the constraint is accepted, so check
    /// that the user may see the table before looking it up: otherwise the outcome of the DDL would reveal the
    /// existence and the engine of a table the user has no access to. The check does not depend on whether the
    /// table exists.
    context->checkAccess(AccessType::SHOW_TABLES, table_id.getDatabaseName(), table_id.getTableName());

    auto storage = DatabaseCatalog::instance().tryGetTable(table_id, context);
    return storage && castStorage<StorageSet>(storage, DeferredTable::Load);
}

bool containsForbiddenSubquery(const ASTPtr & ast, const ContextPtr & context)
{
    if (ast->as<ASTSubquery>() || ast->as<ASTSelectQuery>() || ast->as<ASTSelectWithUnionQuery>())
        return true;

    if (const auto * func = ast->as<ASTFunction>(); func && functionIsInOrGlobalInOperator(func->name) && func->arguments)
    {
        const auto & arguments = func->arguments->children;
        if (!arguments.empty())
        {
            /// Validate every argument except the set side (the last one).
            for (size_t i = 0; i + 1 < arguments.size(); ++i)
                if (containsForbiddenSubquery(arguments[i], context))
                    return true;

            /// The set side is allowed to be a direct subquery (`x IN (SELECT ...)`),
            /// which becomes a not-ready set built lazily at insert time.  Any other
            /// shape must still be validated: a scalar subquery nested in a tuple or
            /// list (`x IN (1, (SELECT 1))`) would otherwise run on every insert.
            const auto & set_side = arguments.back();
            if (set_side->as<ASTIdentifier>() || set_side->as<ASTTableIdentifier>())
                return !isSetTable(set_side, context);
            if (!set_side->as<ASTSubquery>() && containsForbiddenSubquery(set_side, context))
                return true;
        }
        return false;
    }

    for (const auto & child : ast->children)
        if (containsForbiddenSubquery(child, context))
            return true;

    return false;
}

/// Throw if the `CHECK` constraint expression contains a forbidden subquery.
/// SQL user-defined functions are inlined by the Analyzer during `analyzeExpressionToActionsDAG`,
/// so a subquery hidden inside a UDF body would bypass an AST-level check of the expression itself.
/// Run the check on a copy with SQL UDFs expanded the same way the Analyzer would inline them
/// (the expansion rejects recursive UDFs, so it always terminates).
void checkExpressionDoesntContainSubqueries(const ASTPtr & expr, const ContextPtr & context)
{
    ASTPtr expanded_expr = expr->clone();
    UserDefinedSQLFunctionVisitor::visit(expanded_expr, context);
    if (containsForbiddenSubquery(expanded_expr, context))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Subqueries and table names are not allowed in CHECK constraints, except a direct subquery or a Set table on the right-hand side of an IN operator. "
            "A bare identifier on the right-hand side of IN is a table name, even if a column with that name exists; "
            "use has(arr, x) to test membership in an array column");
}

}


String ConstraintsDescription::toString() const
{
    if (constraints.empty())
        return {};

    ASTExpressionList list;
    for (const auto & constraint : constraints)
        list.children.push_back(constraint);

    return list.formatIgnoringRedundantParentheses();
}

ConstraintsDescription ConstraintsDescription::parse(const String & str)
{
    if (str.empty())
        return {};

    ConstraintsDescription res;
    ParserConstraintDeclarationList parser;
    ASTPtr list = parseQuery(parser, str, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

    for (const auto & constraint : list->children)
        res.constraints.push_back(constraint);

    return res;
}

ASTs ConstraintsDescription::filterConstraints(ConstraintType selection) const
{
    const auto ast_to_decr_constraint_type = [](ASTConstraintDeclaration::Type constraint_type) -> UInt8
    {
        switch (constraint_type)
        {
            case ASTConstraintDeclaration::Type::CHECK:
                return static_cast<UInt8>(ConstraintType::CHECK);
            case ASTConstraintDeclaration::Type::ASSUME:
                return static_cast<UInt8>(ConstraintType::ASSUME);
        }
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown constraint type.");
    };

    ASTs res;
    res.reserve(constraints.size());
    for (const auto & constraint : constraints)
    {
        if ((ast_to_decr_constraint_type(constraint->as<ASTConstraintDeclaration>()->type) & static_cast<UInt8>(selection)) != 0)
        {
            res.push_back(constraint);
        }
    }
    return res;
}

ASTs ConstraintsDescription::filterConstraintsForOptimization() const
{
    ASTs res;
    for (const auto & constraint : filterConstraints(ConstraintsDescription::ConstraintType::ALWAYS_TRUE))
    {
        const auto & declaration = constraint->as<const ASTConstraintDeclaration &>();
        if (declaration.expr && expressionContainsArrayJoin(*declaration.expr))
            continue;
        res.push_back(constraint);
    }
    return res;
}

std::vector<std::vector<CNFQueryAtomicFormula>> ConstraintsDescription::buildConstraintData() const
{
    std::vector<std::vector<CNFQueryAtomicFormula>> constraint_data;
    for (const auto & constraint : filterConstraintsForOptimization())
    {
        const auto cnf = TreeCNFConverter::toCNF(constraint->as<ASTConstraintDeclaration>()->expr)
            .pullNotOutFunctions(); /// TODO: move prepare stage to ConstraintsDescription
        for (const auto & group : cnf.getStatements())
            constraint_data.emplace_back(std::begin(group), std::end(group));
    }

    return constraint_data;
}

std::vector<CNFQueryAtomicFormula> ConstraintsDescription::getAtomicConstraintData() const
{
    std::vector<CNFQueryAtomicFormula> constraint_data;
    for (const auto & constraint : filterConstraintsForOptimization())
    {
        const auto cnf = TreeCNFConverter::toCNF(constraint->as<ASTConstraintDeclaration>()->expr)
             .pullNotOutFunctions();
        for (const auto & group : cnf.getStatements())
        {
            if (group.size() == 1)
                constraint_data.push_back(*group.begin());
        }
    }

    return constraint_data;
}

std::unique_ptr<ComparisonGraph<ASTPtr>> ConstraintsDescription::buildGraph() const
{
    static const NameSet relations = { "equals", "less", "lessOrEquals", "greaterOrEquals", "greater" };

    ASTs constraints_for_graph;
    auto atomic_formulas = getAtomicConstraintData();
    for (const auto & atomic_formula : atomic_formulas)
    {
        CNFQueryAtomicFormula atom{atomic_formula.negative, atomic_formula.ast->clone()};
        pushNotIn(atom);

        /// `pushNotIn` does not always manage to remove the negation: `NOT (x < c)` is not `x >= c` when
        /// `x` can be a `NaN`, so an ordered comparison keeps its `NOT`. The comparison graph stores plain
        /// relations and has nowhere to put the negation, so such an atom is left out of it - taking it in
        /// as if it were positive would state the opposite of what the constraint says.
        if (atom.negative)
            continue;

        auto * func = atom.ast->as<ASTFunction>();
        if (func && relations.contains(func->name))
            constraints_for_graph.push_back(atom.ast);
    }

    return std::make_unique<ComparisonGraph<ASTPtr>>(constraints_for_graph);
}

ConstraintsExpressions ConstraintsDescription::getExpressions(const DB::ContextPtr & context,
                                                              const DB::NamesAndTypesList & source_columns_) const
{
    /// The columns that are physically available when the constraint is checked (the top-level table columns).
    /// A constraint expression may reference subcolumns (e.g. `x.null` of a `Nullable` column, `arr.size0` of an
    /// `Array`) that are not present in this block; they have to be extracted from their parent columns first.
    Block available_columns;
    for (const auto & column : source_columns_)
        available_columns.insert({column.type->createColumn(), column.type, column.name});

    /// A subcolumn is taken from the column that the table gives the name, as a read from the table does:
    /// next to a `JSON` column `a` and a `Tuple` column `a.x`, the subcolumn `a.x.y` is the element of `a.x`,
    /// not the path `x.y` of `a`.
    ColumnsDescription columns_description(source_columns_);

    ConstraintsExpressions res;
    res.reserve(constraints.size());
    for (const auto & constraint : constraints)
    {
        auto * constraint_ptr = constraint->as<ASTConstraintDeclaration>();
        if (constraint_ptr->type == ASTConstraintDeclaration::Type::CHECK)
        {
            ASTPtr expr = constraint_ptr->expr->clone();
            /// The DDL paths reject such constraints already (see `validateNoSubqueries`); this covers
            /// metadata that was created before that validation existed.
            checkExpressionDoesntContainSubqueries(expr, context);
            /// Do not build `IN (subquery)` sets eagerly here: the constraint actions are
            /// compiled while the INSERT pipeline is being constructed (in the
            /// `CheckConstraintsTransform` constructor), before the sample-block handshake.
            /// Executing the subquery now would emit a stray `Progress` packet to the client.
            /// `CheckConstraintsTransform::onConsume` builds the sets at the right time via
            /// `VirtualColumnUtils::buildSetsForDAG`, matching the legacy behavior.
            auto constraint_dag = analyzeExpressionToActionsDAG(
                expr, source_columns_, context, /* add_aliases */ false, /* project_result */ true, /* build_subquery_sets */ false);

            /// Prepend actions that extract the required subcolumns from their parent columns, so the expression
            /// can be evaluated on a block that contains only the top-level columns.
            auto extract_subcolumns_dag = createSubcolumnsExtractionActions(
                available_columns, constraint_dag.getRequiredColumnsNames(), context, &columns_description);
            res.push_back(std::make_shared<ExpressionActions>(
                ActionsDAG::merge(std::move(extract_subcolumns_dag), std::move(constraint_dag)),
                ExpressionActionsSettings(context, CompileExpressions::yes)));
        }
    }
    return res;
}

bool ConstraintsDescription::hasForbiddenSubquery(const ASTPtr & constraint, const ContextPtr & context)
{
    const auto * constraint_ptr = constraint ? constraint->as<ASTConstraintDeclaration>() : nullptr;
    if (!constraint_ptr || constraint_ptr->type != ASTConstraintDeclaration::Type::CHECK)
        return false;

    ASTPtr expanded_expr = constraint_ptr->expr->clone();
    UserDefinedSQLFunctionVisitor::visit(expanded_expr, context);
    return containsForbiddenSubquery(expanded_expr, context);
}

void ConstraintsDescription::validateNoSubqueries(const ASTs & constraints_, const ContextPtr & context)
{
    for (const auto & constraint : constraints_)
    {
        if (!constraint)
            continue;

        const auto * constraint_ptr = constraint->as<ASTConstraintDeclaration>();
        if (constraint_ptr && constraint_ptr->type == ASTConstraintDeclaration::Type::CHECK)
            checkExpressionDoesntContainSubqueries(constraint_ptr->expr, context);
    }
}

void ConstraintsDescription::checkExpressionsPreserveRowCount() const
{
    for (const auto & constraint : constraints)
    {
        const auto & declaration = constraint->as<const ASTConstraintDeclaration &>();
        if (declaration.expr && expressionContainsArrayJoin(*declaration.expr))
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                "Constraint {} cannot contain arrayJoin, because it changes the number of rows",
                backQuote(declaration.name));
    }
}

void ConstraintsDescription::checkNamesAreUnique() const
{
    NameSet names;
    for (const auto & constraint : constraints)
    {
        const auto & declaration = constraint->as<const ASTConstraintDeclaration &>();
        if (!names.insert(declaration.name).second)
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                "Constraint {} is declared more than once", backQuote(declaration.name));
    }
}

const ComparisonGraph<ASTPtr> & ConstraintsDescription::getGraph() const
{
    return *graph;
}

const std::vector<std::vector<CNFQueryAtomicFormula>> & ConstraintsDescription::getConstraintData() const
{
    return cnf_constraints;
}

const ASTs & ConstraintsDescription::getConstraints() const
{
    return constraints;
}

std::optional<ConstraintsDescription::AtomIds> ConstraintsDescription::getAtomIds(const ASTPtr & ast) const
{
    const auto hash = ast->getTreeHash(/*ignore_aliases=*/ true);
    auto it = ast_to_atom_ids.find(hash);
    if (it != ast_to_atom_ids.end())
        return it->second;
    return std::nullopt;
}

std::vector<CNFQueryAtomicFormula> ConstraintsDescription::getAtomsById(const ConstraintsDescription::AtomIds & ids) const
{
    std::vector<CNFQueryAtomicFormula> result;
    for (const auto & id : ids)
        result.push_back(cnf_constraints[id.group_id][id.atom_id]);
    return result;
}

ConstraintsDescription::QueryTreeData ConstraintsDescription::getQueryTreeData(const ContextPtr & context, const TableExpressionNodePtr & table_node) const
{
    QueryTreeData data;
    std::vector<Analyzer::CNFAtomicFormula> atomic_constraints_data;

    /// Constraints are stored SQL: read table names in them as written.
    QueryAnalysisPass pass(
        table_node,
        /*only_analyze_=*/ false,
        /*replaced_storage_=*/ nullptr,
        /*view_source_in_subqueries_=*/ false,
        /*allow_compound_table_identifier_qualification_=*/ false);

    const auto constraints_for_optimization = filterConstraintsForOptimization();

    for (const auto & constraint : constraints_for_optimization)
    {
        auto expr = constraint->as<ASTConstraintDeclaration>()->expr->ptr();
        // Wrap the scalar expression with a function call "equals(SELECT..., 1)".
        if (dynamic_cast<ASTSubquery *>(expr.get()))
        {
            auto func = make_intrusive<ASTFunction>();
            func ->name = "equals";
            func->children.push_back(make_intrusive<ASTExpressionList>());
            auto args = make_intrusive<ASTExpressionList>();
            args->children.push_back(expr);
            args->children.push_back(make_intrusive<ASTLiteral>(Field{static_cast<UInt8>(1)}));
            func->arguments = args;
            expr = func;
        }
        auto query_tree = buildQueryTree(expr, context);
        pass.run(query_tree, context);

        const auto cnf = Analyzer::CNF::toCNF(query_tree, context)
            .pullNotOutFunctions(context);
        for (const auto & group : cnf.getStatements())
        {
            data.cnf_constraints.emplace_back(group.begin(), group.end());

            if (group.size() == 1)
                atomic_constraints_data.emplace_back(*group.begin());
        }

        data.constraints.push_back(std::move(query_tree));
    }

    for (size_t i = 0; i < data.cnf_constraints.size(); ++i)
        for (size_t j = 0; j < data.cnf_constraints[i].size(); ++j)
            data.query_node_to_atom_ids[data.cnf_constraints[i][j].node_with_hash].push_back({i, j});

    /// build graph
    if (constraints.empty())
    {
        data.graph = std::make_unique<ComparisonGraph<QueryTreeNodePtr>>(QueryTreeNodes(), context);
    }
    else
    {
        static const NameSet relations = { "equals", "less", "lessOrEquals", "greaterOrEquals", "greater" };

        QueryTreeNodes constraints_for_graph;
        for (const auto & atomic_formula : atomic_constraints_data)
        {
            Analyzer::CNFAtomicFormula atom{atomic_formula.negative, atomic_formula.node_with_hash.node->clone()};
            atom = Analyzer::CNF::pushNotIntoFunction(atom, context);

            /// See the same check in `buildGraph`: an ordered comparison over an argument that can be a
            /// `NaN` keeps its negation, which the comparison graph cannot represent.
            if (atom.negative)
                continue;

            auto * function_node = atom.node_with_hash.node->as<FunctionNode>();
            if (!function_node || !relations.contains(function_node->getFunctionName()))
                continue;

            /// An `Enum` compared with a string orders by the `Enum` value, or by the name in an array, two `Enum`s by the value.
            /// The graph chains its relations and treats a constant by its `Field`, so such an atom is left out.
            const auto & arguments = function_node->getArguments().getNodes();
            if (arguments.size() == 2 && mixesEnumAndString(arguments[0]->getResultType(), arguments[1]->getResultType()))
                continue;

            /// The graph orders constants by their `Field`s, which order the elements of arrays, maps and tuples by the `Field` type first.
            auto is_composite = [](const QueryTreeNodePtr & node)
            {
                const auto type = removeLowCardinalityAndNullable(node->getResultType());
                return isArray(type) || isTuple(type) || isMap(type);
            };
            if (arguments.size() == 2 && (arguments[0]->as<ConstantNode>() || arguments[1]->as<ConstantNode>())
                && (is_composite(arguments[0]) || is_composite(arguments[1])))
                continue;

            /// `CHECK n = '9'` makes `n` the number 9, but the graph orders the bound '9' as a string.
            if (arguments.size() == 2 && comparesStringConstantWithOtherType(arguments[0], arguments[1]))
                continue;

            /// `CHECK s = f` holds for the `String` 'a\0' and the `FixedString(2)` 'a', but `CAST(f, 'String')` is 'a'.
            /// `CHECK toIntervalMinute(n) = n AND n = toIntervalSecond(n)` holds for 1, but 1 minute is not 1 second.
            if (arguments.size() == 2 && comparesDifferentTypes(arguments[0], arguments[1]))
                continue;

            /// `CHECK v = 1` does not give a `Dynamic` `v` the type of 1.
            if (arguments.size() == 2 && hasDynamicArgument(arguments[0], arguments[1]))
                continue;

            /// `CHECK d = dt` holds for 2020-01-02 and 2020-01-02 00:00:00, but the graph would compare 18263 days with 1577923200 seconds.
            if (arguments.size() == 2 && comparesDateWithDateTime(arguments[0], arguments[1]))
                continue;

            /// `CHECK d = toFloat64(1)` holds for the decimal 1.000000000000000001, which rounds to 1.
            if (arguments.size() == 2 && comparesDecimalWithFloat(arguments[0], arguments[1]))
                continue;

            constraints_for_graph.push_back(atom.node_with_hash.node);
        }
        data.graph = std::make_unique<ComparisonGraph<QueryTreeNodePtr>>(constraints_for_graph, context);
    }

    return data;
}

const QueryTreeNodes & ConstraintsDescription::QueryTreeData::getConstraints() const
{
    return constraints;
}

const std::vector<std::vector<Analyzer::CNFAtomicFormula>> & ConstraintsDescription::QueryTreeData::getConstraintData() const
{
    return cnf_constraints;
}

const ComparisonGraph<QueryTreeNodePtr> & ConstraintsDescription::QueryTreeData::getGraph() const
{
    return *graph;
}

std::optional<ConstraintsDescription::AtomIds> ConstraintsDescription::QueryTreeData::getAtomIds(const QueryTreeNodePtrWithHash & node_with_hash) const
{
    auto it = query_node_to_atom_ids.find(node_with_hash);
    if (it != query_node_to_atom_ids.end())
        return it->second;
    return std::nullopt;
}

std::vector<Analyzer::CNFAtomicFormula> ConstraintsDescription::QueryTreeData::getAtomsById(const AtomIds & ids) const
{
    std::vector<Analyzer::CNFAtomicFormula> result;
    for (const auto & id : ids)
        result.push_back(cnf_constraints[id.group_id][id.atom_id]);
    return result;
}

ConstraintsDescription::ConstraintsDescription(const ASTs & constraints_)
    : constraints(constraints_)
{
    update();
}

ConstraintsDescription::ConstraintsDescription(const ConstraintsDescription & other)
{
    constraints.reserve(other.constraints.size());
    for (const auto & constraint : other.constraints)
        constraints.emplace_back(constraint->clone());
    update();
}

ConstraintsDescription & ConstraintsDescription::operator=(const ConstraintsDescription & other)
{
    if (&other == this)
        return *this;
    constraints.resize(other.constraints.size());
    for (size_t i = 0; i < constraints.size(); ++i)
        constraints[i] = other.constraints[i]->clone();
    update();
    return *this;
}

ConstraintsDescription::ConstraintsDescription(ConstraintsDescription && other) /// NOLINT(hicpp-noexcept-move,performance-noexcept-move-constructor)
    : constraints(std::move(other.constraints))
{
    update();
}

ConstraintsDescription & ConstraintsDescription::operator=(ConstraintsDescription && other) /// NOLINT(hicpp-noexcept-move,performance-noexcept-move-constructor)
{
    constraints = std::move(other.constraints);
    update();

    return *this;
}

void ConstraintsDescription::update()
{
    if (constraints.empty())
    {
        cnf_constraints.clear();
        ast_to_atom_ids.clear();
        graph = std::make_unique<ComparisonGraph<ASTPtr>>(ASTs());
        return;
    }

    cnf_constraints = buildConstraintData();
    ast_to_atom_ids.clear();
    for (size_t i = 0; i < cnf_constraints.size(); ++i)
        for (size_t j = 0; j < cnf_constraints[i].size(); ++j)
            ast_to_atom_ids[cnf_constraints[i][j].ast->getTreeHash(/*ignore_aliases=*/ true)].push_back({i, j});

    graph = buildGraph();
}

}
