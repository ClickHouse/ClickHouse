#pragma once

#include <Common/SQLDefinedHandlers/SQLDefinedHandler.h>
#include <Parsers/IAST_fwd.h>

#include <vector>


namespace DB
{

class ASTCreateHandlerQuery;

/// Build a ready-to-match handler from a CREATE HANDLER AST.
/// Fills in defaults (METHODS -> GET, TYPE -> query), validates the type and the URL regexp,
/// and computes the canonical CREATE HANDLER statement (stored in create_statement).
SQLDefinedHandlerPtr makeSQLDefinedHandler(const ASTCreateHandlerQuery & create);

/// Apply the clauses present in an ALTER HANDLER AST onto a CREATE HANDLER AST (in place).
/// Clauses that are not specified in the ALTER keep their previous values.
void mergeAlterIntoCreateHandler(ASTCreateHandlerQuery & create, const ASTCreateHandlerQuery & alter);

/// The statements a request to the handler executes, looking through `PARALLEL WITH` and `EXECUTE AS <user> <statement>`
/// (the `EXECUTE AS` itself is listed too). The pointers refer into the query of `handler`, so a statement can be replaced:
/// the nodes that hold these pointers are not shared with other trees (they are copied if they were).
std::vector<ASTPtr *> getExecutedStatements(ASTCreateHandlerQuery & handler);

bool isSelectShapedStatement(const IAST & statement);

bool isInsertIntoTableStatement(const IAST & statement);

/// Whether the HTTP request body is the data of `query`: a plain `INSERT`, or an `INSERT ... SELECT` reading from
/// the `input` table function.
bool queryConsumesRequestBody(const IAST & query);

}
