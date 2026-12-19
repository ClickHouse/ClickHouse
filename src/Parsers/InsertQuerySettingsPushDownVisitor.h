#pragma once

#include <Interpreters/InDepthNodeVisitor.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

class ASTSelectQuery;
struct SettingChange;
class SettingsChanges;

/// Pushdown SETTINGS clause to the INSERT from the SELECT query:
/// (since SETTINGS after SELECT will be parsed by the SELECT parser.)
///
/// NOTE: INSERT ... SELECT ... FORMAT Null SETTINGS max_insert_threads=10 works even without push down,
/// since ParserInsertQuery does not use ParserQueryWithOutput.
class InsertQuerySettingsPushDownMatcher
{
public:
    using Visitor = ConstInDepthNodeVisitor<InsertQuerySettingsPushDownMatcher, true>;

    struct Data
    {
        ASTPtr & insert_settings_ast;
    };

    static bool needChildVisit(const ASTPtr & node, const ASTPtr & child);
    static void visit(const ASTPtr & ast, Data & data);

private:
    static void visit(const ASTSelectQuery &, const ASTPtr &, Data &);
};

using InsertQuerySettingsPushDownVisitor = InsertQuerySettingsPushDownMatcher::Visitor;

}
