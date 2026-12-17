#pragma once

#include <Parsers/ASTQueryWithTableAndOutput.h>
#include <Parsers/ASTQueryWithOnCluster.h>

namespace Poco::JSON { class Object; }

namespace DB
{

/** DROP query
  */
class ASTDropQuery : public ASTQueryWithTableAndOutput, public ASTQueryWithOnCluster
{
public:
    enum Kind
    {
        Drop,
        Detach,
        Truncate,
    };

    Kind kind{};
    bool if_exists{false};
    bool if_empty{false};

    /// Useful if we already have a DDL lock
    bool no_ddl_lock{false};

    /// Skip the check of the grant on the table itself. Set only for internal queries which the caller has already
    /// authorized: cleanup drops, authorized against the dropped object's user-visible name, and the `DROP` or
    /// `TRUNCATE` of a table owned by another table (e.g. the inner table of a materialized view), authorized against
    /// the owner. The rest of the query is still checked for the user of the context. Never parsed nor serialized.
    bool no_access_check{false};

    /// Drop a database only if it has no tables, attached or detached, else throw `DATABASE_NOT_EMPTY`.
    /// Set only by the server, for the cleanup of the AST fuzzer's copies. Never parsed nor serialized.
    bool if_no_tables{false};

    /// For `TRUNCATE ALL TABLES` query
    bool has_all{false};

    /// For `TRUNCATE TABLES` query (basically the same as above)
    bool has_tables{false};

    /// For specifying table name patterns for `TRUNCATE ALL TABLES` query
    String like;

    /// `LIKE ''` is distinct from omitting the filter altogether.
    bool has_like{false};

    bool not_like = false;
    bool case_insensitive_like = false;

    /// We dropping dictionary, so print correct word
    bool is_dictionary{false};

    /// Same as above
    bool is_view{false};

    bool sync{false};

    /// We detach the object permanently, so it will not be reattached back during server restart.
    bool permanently{false};

    /// Used to drop multiple tables only, example: DROP TABLE t1, t2, t3...
    ASTPtr database_and_tables;

    /// Get the text that identifies this element.
    String getID(char) const override;
    ASTPtr clone() const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    ASTPtr getRewrittenASTWithoutOnCluster(const WithoutOnClusterASTRewriteParams & params) const override
    {
        return removeOnCluster<ASTDropQuery>(clone(), params.default_database);
    }

    /// Convert an AST that deletes multiple tables into multiple ASTs that delete a single table.
    ASTs getRewrittenASTsOfSingleTable(ASTPtr self) const;

    QueryKind getQueryKind() const override { return QueryKind::Drop; }

protected:
    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

    void formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState &, FormatStateStacked) const override;
};

}
