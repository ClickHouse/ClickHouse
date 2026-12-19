#pragma once

#include <Parsers/ASTQueryWithOnCluster.h>
#include <Parsers/Access/ASTRolesOrUsersSet.h>
#include <Parsers/IAST.h>

#include <optional>

namespace DB
{

/** CREATE MASKING POLICY [IF NOT EXISTS | OR REPLACE] name ON [database.]table
  *      UPDATE expression
  *      [WHERE condition]
  *      TO {role/user [,...] | ALL | ALL EXCEPT role/user [,...]}
  *      [PRIORITY x]
  *
  * ALTER MASKING POLICY [IF EXISTS] name ON [database.]table
  *      [RENAME TO new_name]
  *      [UPDATE expression]
  *      [WHERE condition]
  *      [TO {role/user [,...] | ALL | ALL EXCEPT role/user [,...]}]
  *      [PRIORITY x]
  */
class ASTCreateMaskingPolicyQuery : public IAST, public ASTQueryWithOnCluster
{
public:
    bool alter = false;
    bool attach = false;

    bool if_exists = false;
    bool if_not_exists = false;
    bool or_replace = false;
    String storage_name;

    String name;
    String database;
    String table_name;

    String new_name;

    boost::intrusive_ptr<ASTRolesOrUsersSet> roles;

    /// The expressions are among `children` as well, so set them with `IAST::set`.
    /// They are stored, and are evaluated later in the context of the query reading the table.
    /// The settings of the query that creates the policy fix the meaning of the expressions, as they do for
    /// every stored expression (the division of integers, the mode of `UNION`). But a pass that replaces
    /// something with its value in the session of that query has to skip them: `currentDatabase`
    /// in an expression is the database of the reader. See `AddDefaultDatabaseVisitor::visitDDLWithParent`.
    ASTPtr update_assignments;  // ASTExpressionList of ASTAssignment objects
    ASTPtr where_condition;

    /// Not set if the `PRIORITY` clause is omitted (so `ALTER` can tell "keep the current priority" from an explicit `PRIORITY 0`).
    std::optional<Int64> priority;

    String getID(char) const override;
    ASTPtr clone() const override;

    /// `getID` returns a constant string, and most semantic fields — the policy name, the target
    /// table, the `TO` roles, the priority — are plain members, not part of `children` (only the
    /// `UPDATE` assignments and the `WHERE` condition are children). Without folding them into the
    /// hash, `CREATE MASKING POLICY p1 ON t UPDATE a = 1 TO ALL` and an unrelated masking policy
    /// DDL would share one tree hash. The rewrite-rule matcher treats an equal tree hash as
    /// semantic equality, so a rule template for one masking-policy DDL would over-match another.
    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

    ASTPtr getRewrittenASTWithoutOnCluster(const WithoutOnClusterASTRewriteParams &) const override { return removeOnCluster<ASTCreateMaskingPolicyQuery>(clone()); }

    void replaceCurrentUserTag(const String & current_user_name) const;
    void replaceEmptyDatabase(const String & current_database) const;

    QueryKind getQueryKind() const override { return QueryKind::Create; }

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const override;

    void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f) override
    {
        f(nullptr, &update_assignments);
        f(nullptr, &where_condition);
    }
};

}
