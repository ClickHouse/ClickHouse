#pragma once

#include <Parsers/IAST_fwd.h>

namespace DB
{

class NamesAndTypesList;

}


namespace DB
{

/// Replace subcolumns to getSubcolumn() function.
void replaceSubcolumnsToGetSubcolumnFunctionInQuery(ASTPtr & ast, const NamesAndTypesList & columns);

}

