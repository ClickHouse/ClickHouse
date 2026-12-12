#pragma once

#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>

namespace DB
{

class ASTSelectQuery;

/// Exactly one physical table in FROM (no JOIN / ARRAY JOIN / subquery / table function),
/// resolved through DatabaseCatalog. nullptr on any failure or ambiguity.
StoragePtr resolveSingleTableStorage(const ASTSelectQuery & select, const ContextPtr & context);

}
