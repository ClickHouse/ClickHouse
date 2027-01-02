#pragma once

#include <Parsers/ASTQueryWithOnCluster.h>
#include <Parsers/ASTQueryWithTableAndOutput.h>
#include <Parsers/IAST.h>


namespace DB
{

/** CREATE INDEX [IF NOT EXISTS] name ON [db].name (expression) TYPE type GRANULARITY value
 */

class ASTCreateIndexQuery : public ASTQueryWithTableAndOutput, public ASTQueryWithOnCluster
{
public:
    ASTPtr index_name;

    /// Stores the ASTIndexDeclaration here.
    ASTPtr index_decl;

    bool if_not_exists{false};
    bool unique{false};

    String getID(char delim) const override;

    MutableASTPtr clone() const override;

    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    ASTPtr getRewrittenASTWithoutOnCluster(const WithoutOnClusterASTRewriteParams & params) const override
    {
        return removeOnCluster<ASTCreateIndexQuery>(clone(), params.default_database);
    }

    QueryKind getQueryKind() const override { return QueryKind::Create; }

    /// Convert ASTCreateIndexQuery to ASTAlterCommand
    MutableASTPtr convertToASTAlterCommand() const;

protected:
    void formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;

    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(nullptr, &index_name);
        f(nullptr, &index_decl);
        ASTQueryWithTableAndOutput::forEachPointerToChild(f);
    }
};

}
