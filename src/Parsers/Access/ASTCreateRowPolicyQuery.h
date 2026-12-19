#pragma once

#include <Parsers/IAST.h>
#include <Parsers/ASTQueryWithOnCluster.h>
#include <Access/Common/RowPolicyDefs.h>
#include <optional>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{
class ASTRowPolicyNames;
class ASTRolesOrUsersSet;

/** CREATE [ROW] POLICY [IF NOT EXISTS | OR REPLACE] name ON [database.]table
  *      [AS {permissive | restrictive}]
  *      [FOR {SELECT | INSERT | UPDATE | DELETE | ALL}]
  *      [USING condition]
  *      [WITH CHECK condition] [,...]
  *      [TO {role [,...] | ALL | ALL EXCEPT role [,...]}]
  *
  * ALTER [ROW] POLICY [IF EXISTS] name ON [database.]table
  *      [RENAME TO new_name]
  *      [AS {permissive | restrictive}]
  *      [FOR {SELECT | INSERT | UPDATE | DELETE | ALL}]
  *      [USING {condition | NONE}]
  *      [WITH CHECK {condition | NONE}] [,...]
  *      [TO {role [,...] | ALL | ALL EXCEPT role [,...]}]
  */
class ASTCreateRowPolicyQuery : public IAST, public ASTQueryWithOnCluster
{
public:
    bool alter = false;
    bool attach = false;

    bool if_exists = false;
    bool if_not_exists = false;
    bool or_replace = false;
    String storage_name;

    boost::intrusive_ptr<ASTRowPolicyNames> names;
    String new_short_name;

    std::optional<bool> is_restrictive;
    /// `nullptr` means set to NONE. The expressions are among `children` as well, so add a filter with `addFilter`.
    /// A filter is stored, and is evaluated later in the context of the query reading the table.
    /// The settings of the query that creates the policy fix the meaning of the expression, as they do for
    /// every stored expression (the division of integers, the mode of `UNION`). But a pass that replaces
    /// something with its value in the session of that query has to skip the filters: `currentDatabase`
    /// in a filter is the database of the reader. See `AddDefaultDatabaseVisitor::visitDDLWithParent`.
    VectorWithMemoryTracking<std::pair<RowPolicyFilterType, ASTPtr>> filters;

    /// A query can set the filter of one type more than once (`USING a, USING b`). The last one is in effect:
    /// `InterpreterCreateRowPolicyQuery` applies them in order. Every one of them is kept and is formatted,
    /// in this order: a filter that is replaced is still a part of the text of the query, and what has to be
    /// hidden in the logs is searched for in the tree.
    void addFilter(RowPolicyFilterType filter_type, ASTPtr expression);

    boost::intrusive_ptr<ASTRolesOrUsersSet> roles;

    String getID(char) const override;
    ASTPtr clone() const override;
    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;
    ASTPtr getRewrittenASTWithoutOnCluster(const WithoutOnClusterASTRewriteParams &) const override { return removeOnCluster<ASTCreateRowPolicyQuery>(clone()); }

    void replaceCurrentUserTag(const String & current_user_name) const;
    void replaceEmptyDatabase(const String & current_database) const;

    QueryKind getQueryKind() const override { return QueryKind::Create; }

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const override;

    void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f) override
    {
        for (auto & [_, filter] : filters)
            f(nullptr, &filter);
    }
};

}
