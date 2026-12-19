#pragma once

#include <Core/QualifiedTableName.h>
#include <Parsers/IAST_fwd.h>
#include <Interpreters/InDepthNodeVisitor.h>
#include <Databases/DDLLoadingDependencyVisitor.h>
#include <Interpreters/Context_fwd.h>


namespace DB
{

/// Evaluates constants in DDL query.
/// The query is modified in place, so whoever runs the visitor has to own it as a whole.
class NormalizeAndEvaluateConstants : public DDLMatcherBase
{
public:
    struct Data
    {
        ContextPtr create_query_context;
    };

    using Visitor = ConstInDepthNodeVisitor<NormalizeAndEvaluateConstants, true>;

    static void visit(const ASTPtr & ast, Data & data);

private:
    static void visit(ASTFunction & function, Data & data);
    static void visit(ASTFunctionWithKeyValueArguments & dict_source, Data & data);
};

using NormalizeAndEvaluateConstantsVisitor = NormalizeAndEvaluateConstants::Visitor;

}
