#pragma once

#include <Interpreters/InDepthNodeVisitor.h>
#include <Parsers/IAST_fwd.h>
#include <memory>


namespace DB
{
class Context;
using ContextPtr = std::shared_ptr<const Context>;

/// Changes a create query to a form which is appropriate or suitable for saving in a backup.
/// The query is modified in place, so the caller has to own it (see `IAST::mutate`).
void adjustCreateQueryForBackup(IAST & ast, const ContextPtr & global_context);

/// Visits ASTCreateQuery and changes it to a form which is appropriate or suitable for saving in a backup.
class DDLAdjustingForBackupVisitor
{
public:
    struct Data
    {
        ASTPtr create_query;
        ContextPtr global_context;
    };

    using Visitor = InDepthNodeVisitor<DDLAdjustingForBackupVisitor, false>;

    static bool needChildVisit(const ASTPtr & ast, const ASTPtr & child);
    static void visit(ASTPtr ast, const Data & data);
};

}
