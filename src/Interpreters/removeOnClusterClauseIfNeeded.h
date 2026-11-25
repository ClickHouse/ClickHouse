#pragma once

#include <Interpreters/Context_fwd.h>
#include <Parsers/ASTQueryWithOnCluster.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

ASTPtr removeOnClusterClauseIfNeeded(const ASTPtr & query_ptr, ContextPtr context, const WithoutOnClusterASTRewriteParams & params = {});

}
