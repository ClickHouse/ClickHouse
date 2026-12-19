#pragma once

#include <Core/Types.h>
#include <Parsers/IAST.h>
#include <Parsers/ASTQueryWithOnCluster.h>


namespace DB
{
class ASTUserNameWithHost;
class ASTUserNamesWithHost;
class ASTSettingsProfileElements;
class ASTAlterSettingsProfileElements;


/** CREATE ROLE [IF NOT EXISTS | OR REPLACE] name
  *     [SETTINGS variable [= value] [MIN [=] min_value] [MAX [=] max_value] [CONST|READONLY|WRITABLE|CHANGEABLE_IN_READONLY] | PROFILE 'profile_name'] [,...]
  *
  * ALTER ROLE [IF EXISTS] name
  *     [RENAME TO new_name]
  *     [ADD|MODIFY SETTINGS variable [=value] [MIN [=] min_value] [MAX [=] max_value] [CONST|READONLY|WRITABLE|CHANGEABLE_IN_READONLY] [,...] ]
  *     [DROP SETTINGS variable [,...] ]
  *     [ADD PROFILES 'profile_name' [,...] ]
  *     [DROP PROFILES 'profile_name' [,...] ]
  *     [DROP ALL PROFILES]
  *     [DROP ALL SETTINGS]
  */
class ASTCreateRoleQuery : public IAST, public ASTQueryWithOnCluster
{
public:
    bool alter = false;
    bool attach = false;

    bool if_exists = false;
    bool if_not_exists = false;
    bool or_replace = false;

    boost::intrusive_ptr<const ASTUserNamesWithHost> names;
    boost::intrusive_ptr<const ASTUserNameWithHost> new_name;
    String storage_name;

    boost::intrusive_ptr<const ASTSettingsProfileElements> settings;
    boost::intrusive_ptr<const ASTAlterSettingsProfileElements> alter_settings;

    String getID(char) const override;
    MutableASTPtr clone() const override;
    bool hasSecretParts() const override;
    ASTPtr getRewrittenASTWithoutOnCluster(const WithoutOnClusterASTRewriteParams &) const override { return removeOnCluster<ASTCreateRoleQuery>(clone()); }

    QueryKind getQueryKind() const override { return QueryKind::Create; }
    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & format, FormatState &, FormatStateStacked) const override;
};

}
