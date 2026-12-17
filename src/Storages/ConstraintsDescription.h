#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Analyzer/Passes/CNFAtomicFormula.h>
#include <Interpreters/CNFQueryAtomicFormula.h>
#include <Interpreters/ComparisonGraph.h>
#include <Parsers/IASTHash.h>

#include <map>
#include <memory>
#include <optional>
#include <vector>


namespace DB
{

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

using ConstraintsExpressions = VectorWithMemoryTracking<ExpressionActionsPtr>;

class NamesAndTypesList;

struct ConstraintsDescription
{
public:
    ConstraintsDescription() { update(); }
    explicit ConstraintsDescription(const ASTs & constraints_);
    ConstraintsDescription(const ConstraintsDescription & other);
    ConstraintsDescription & operator=(const ConstraintsDescription & other);

    /// Not noexcept: the move operations rebuild the derived data via update(), which allocates
    /// (make_unique, CNF construction) and can throw, e.g. MEMORY_LIMIT_EXCEEDED.
    ConstraintsDescription(ConstraintsDescription && other); /// NOLINT(hicpp-noexcept-move,performance-noexcept-move-constructor)
    ConstraintsDescription & operator=(ConstraintsDescription && other); /// NOLINT(hicpp-noexcept-move,performance-noexcept-move-constructor)

    [[nodiscard]] bool empty() const { return constraints.empty(); }
    [[nodiscard]] String toString() const;

    static ConstraintsDescription parse(const String & str);

    enum class ConstraintType : UInt8
    {
        CHECK = 1,
        ASSUME = 2,
        ALL = CHECK | ASSUME,
    };

    [[nodiscard]] ASTs filterConstraints(ConstraintType selection) const;

    [[nodiscard]] const ASTs & getConstraints() const;

    [[nodiscard]] const std::vector<std::vector<CNFQueryAtomicFormula>> & getConstraintData() const;
    [[nodiscard]] std::vector<CNFQueryAtomicFormula> getAtomicConstraintData() const;

    [[nodiscard]] const ComparisonGraph<ASTPtr> & getGraph() const;

    [[nodiscard]] ConstraintsExpressions getExpressions(ContextPtr context, const NamesAndTypesList & source_columns_) const;

    /// Reject `CHECK` constraint declarations whose expression contains a subquery (a direct subquery on the
    /// set side of an `IN`-family operator is allowed, it becomes a lazily built set).  Such a constraint can
    /// never be evaluated, so it must not be persisted into table metadata in the first place.  Called from the
    /// DDL paths (`CREATE TABLE`, `ALTER TABLE ADD CONSTRAINT`, `ALTER TABLE MODIFY CONSTRAINT`) only, so that
    /// tables whose metadata already contains such a constraint keep loading; for them the same check runs when
    /// the constraint actions are compiled, see `getExpressions`.
    static void validateNoSubqueries(const ASTs & constraints_, const ContextPtr & context);

    /// Whether `constraint` is a `CHECK` constraint that `validateNoSubqueries` would reject.
    static bool hasForbiddenSubquery(const ASTPtr & constraint, const ContextPtr & context);

    /// Rejects a constraint expression that changes the number of rows. `CheckConstraintsTransform` reads
    /// the constraint's result column by block row, so an `arrayJoin` inside it makes a row be checked
    /// against another row's value, or - when the column ends up shorter than the block - past the end of
    /// it. The declaration's AST is read rather than the built expression, because a constraint that
    /// cannot be built at all (a bare subquery as in `03594_constraint_subqery_logical_error`, a wrong
    /// arity as in `04489_constraint_comparison_wrong_arity`) is only reported when a row is inserted, and
    /// building it here would move that report to the DDL.
    /// Called from DDL only, so metadata stored before this check still loads.
    void checkExpressionsPreserveRowCount() const;

    /// Rejects a constraint name that is declared more than once. `DROP CONSTRAINT` erases and
    /// `MODIFY CONSTRAINT` replaces the first declaration of a name, so a second declaration of it is
    /// reachable only once the first one has been dropped.
    /// Called from DDL only, so metadata stored before this check still loads.
    void checkNamesAreUnique() const;

    struct AtomId
    {
        size_t group_id;
        size_t atom_id;
    };

    using AtomIds = std::vector<AtomId>;

    [[nodiscard]] std::optional<AtomIds> getAtomIds(const ASTPtr & ast) const;
    [[nodiscard]] std::vector<CNFQueryAtomicFormula> getAtomsById(const AtomIds & ids) const;

    class QueryTreeData
    {
    public:
        [[nodiscard]] const QueryTreeNodes & getConstraints() const;
        [[nodiscard]] const std::vector<std::vector<Analyzer::CNFAtomicFormula>> & getConstraintData() const;
        [[nodiscard]] std::optional<AtomIds> getAtomIds(const QueryTreeNodePtrWithHash & node_with_hash) const;
        [[nodiscard]] std::vector<Analyzer::CNFAtomicFormula> getAtomsById(const AtomIds & ids) const;
        [[nodiscard]] const ComparisonGraph<QueryTreeNodePtr> & getGraph() const;
    private:
        QueryTreeNodes constraints;
        std::vector<std::vector<Analyzer::CNFAtomicFormula>> cnf_constraints;
        QueryTreeNodePtrWithHashMap<AtomIds> query_node_to_atom_ids;
        std::unique_ptr<ComparisonGraph<QueryTreeNodePtr>> graph;

        friend ConstraintsDescription;
    };

    [[nodiscard]] QueryTreeData getQueryTreeData(const ContextPtr & context, const TableExpressionNodePtr & table_node) const;

private:
    /// The constraints that the query-time constraint optimizer may rely on: the `ASSUME` constraints.
    /// A `CHECK` is verified only for inserted rows, so it does not hold for rows stored before
    /// `ALTER TABLE ... ADD CONSTRAINT` or changed by `ALTER TABLE ... UPDATE`. An `ASSUME` whose
    /// expression changes the number of rows (contains `arrayJoin`) is left out too.
    ///
    /// Such a constraint is rejected at DDL time by `checkExpressionsPreserveRowCount`, but metadata
    /// stored before that check still loads, so it has to be distrusted here as well. Otherwise
    /// `WhereConstraintsOptimizer` and `ConvertQueryToCNFPass::optimizeWithConstraints` would match a
    /// stored `ASSUME arrayJoin(arr) > 0` against `WHERE arrayJoin(arr) > 0` and remove the
    /// filter, turning a query over the exploded rows into a query over the base rows. The optimization
    /// is skipped rather than the query being refused, so that reading such a table keeps working.
    [[nodiscard]] ASTs filterConstraintsForOptimization() const;

    [[nodiscard]] std::vector<std::vector<CNFQueryAtomicFormula>> buildConstraintData() const;
    [[nodiscard]] std::unique_ptr<ComparisonGraph<ASTPtr>> buildGraph() const;
    void update();

    ASTs constraints;

    std::vector<std::vector<CNFQueryAtomicFormula>> cnf_constraints;
    std::map<IASTHash, AtomIds> ast_to_atom_ids;

    std::unique_ptr<ComparisonGraph<ASTPtr>> graph;
};

}
