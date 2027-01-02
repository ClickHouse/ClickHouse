#pragma once
#include <Parsers/IAST.h>
#include <Parsers/ASTQueryWithOutput.h>
#include <Parsers/ASTQueryWithOnCluster.h>

namespace Poco::JSON { class Object; }

namespace DB
{

class ASTKillQueryQuery : public ASTQueryWithOutput, public ASTQueryWithOnCluster
{
public:
    enum class Type : uint8_t
    {
        Query,      /// KILL QUERY
        Mutation,   /// KILL MUTATION
        PartMoveToShard, /// KILL PART_MOVE_TO_SHARD
        Transaction,     /// KILL TRANSACTION
    };

    Type type = Type::Query;
    ASTPtr where_expression;    // expression to filter processes from system.processes table
    bool sync = false;          // SYNC or ASYNC mode
    bool test = false;          // does it TEST mode? (doesn't cancel queries just checks and shows them)

    MutableASTPtr clone() const override
    {
        auto clone = make_intrusive<ASTKillQueryQuery>(*this);
        clone->children.clear();

        if (where_expression)
            clone->set(clone->where_expression, where_expression->clone());

        cloneOutputOptions(*clone);

        return clone;
    }

    String getID(char) const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    void formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;

    ASTPtr getRewrittenASTWithoutOnCluster(const WithoutOnClusterASTRewriteParams &) const override
    {
        return removeOnCluster<ASTKillQueryQuery>(clone());
    }

    QueryKind getQueryKind() const override { return QueryKind::KillQuery; }

protected:
    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(nullptr, &where_expression);
        ASTQueryWithOutput::forEachPointerToChild(f);
    }
};

}
