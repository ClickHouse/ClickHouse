#pragma once

#include <Parsers/IAST.h>
#include <Parsers/ASTQueryWithOnCluster.h>
#include <Parsers/Access/ASTUserNameWithHost.h>
#include <Access/Common/AccessEntityType.h>


namespace DB
{
class ASTRowPolicyNames;
struct MaskingPolicyName;

/** DROP USER [IF EXISTS] name [,...]
  * DROP ROLE [IF EXISTS] name [,...]
  * DROP QUOTA [IF EXISTS] name [,...]
  * DROP [ROW] POLICY [IF EXISTS] name [,...] ON [database.]table [,...]
  * DROP MASKING POLICY [IF EXISTS] name ON [database.]table
  * DROP [SETTINGS] PROFILE [IF EXISTS] name [,...]
  */
class ASTDropAccessEntityQuery final : public IAST, public ASTQueryWithOnCluster
{
public:
    AccessEntityType type{};
    bool if_exists = false;
    boost::intrusive_ptr<const ASTUserNamesWithHost> names;
    String storage_name;
    boost::intrusive_ptr<const ASTRowPolicyNames> row_policy_names;
    std::shared_ptr<MaskingPolicyName> masking_policy_name;

    String getID(char) const override;
    MutableASTPtr clone() const override;
    ASTPtr getRewrittenASTWithoutOnCluster(const WithoutOnClusterASTRewriteParams &) const override { return removeOnCluster<ASTDropAccessEntityQuery>(clone()); }

    void replaceEmptyDatabase(const String & current_database);

    QueryKind getQueryKind() const override { return QueryKind::Drop; }
    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const override;
};

}
