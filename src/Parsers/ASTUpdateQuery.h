#pragma once

#include <Parsers/IAST_fwd.h>
#include <Parsers/IAST.h>
#include <Parsers/ASTQueryWithTableAndOutput.h>
#include <Parsers/ASTQueryWithOnCluster.h>

namespace Poco::JSON { class Object; }

namespace DB
{

/// UPDATE [db.]name SET column1 = value1, column2 = value2, ... WHERE ...
class ASTUpdateQuery : public ASTQueryWithTableAndOutput, public ASTQueryWithOnCluster
{
public:
    String getID(char delim) const final;
    MutableASTPtr clone() const final;
    QueryKind getQueryKind() const override { return QueryKind::Update; }
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    ASTPtr getRewrittenASTWithoutOnCluster(const WithoutOnClusterASTRewriteParams & params) const override
    {
        return removeOnCluster<ASTUpdateQuery>(clone(), params.default_database);
    }

    ASTPtr predicate;
    ASTPtr assignments;
    ASTPtr partition;

    /// Multiple partitions specified via IN PARTITION p1, p2, ...
    ASTPtr partitions;

protected:
    void formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;

    /// These members are separate pointers to nodes that `children` holds too, so a visitor that
    /// replaces a child has to be able to repair them.
    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(nullptr, &partition);
        f(nullptr, &partitions);
        f(nullptr, &predicate);
        f(nullptr, &assignments);
        ASTQueryWithTableAndOutput::forEachPointerToChild(f);
    }
};

}
