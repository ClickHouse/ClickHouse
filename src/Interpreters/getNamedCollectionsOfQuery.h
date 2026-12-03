#pragma once

#include <Core/Names.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

class ASTCreateQuery;

/// What `RESTORE` replaces by `Null`: such an object uses no collection.
struct ReplacedToNullOnRestore
{
    bool external_engines = false;
    bool external_dictionary_source = false;
    bool external_table_function = false;
};

/// The named collections that a definition names: the first argument of an engine with `named_collection_argument`,
/// `cache_name` of a `disk(...)` in its settings, `collection_name` of a `Replicated` database, the source of a dictionary
/// and those of its `SELECT` and of `AS table_function(...)` (see `getNamedCollectionsOfQuery`).
NameSet getNamedCollectionsOfDefinition(
    const ASTCreateQuery & create, const ContextPtr & context, const ReplacedToNullOnRestore & replaced = {});

/// The named collections that a query names: those of the definitions in it (see `getNamedCollectionsOfDefinition`), of its
/// table functions (see `TableFunctionProperties::named_collection_argument`), of the views with `SQL SECURITY INVOKER`
/// it reads (resolved in `context`), of `disk(...)` in its settings and of its backup destinations. The initiator of a
/// replay (`ON CLUSTER`, a `Replicated` database) requires `NAMED COLLECTION` on them, and the replay may read no other
/// collection (see `Context::getNamedCollectionsAuthorizedByInitiator`). A view with `SQL SECURITY DEFINER` or `NONE`
/// runs with the access of its definer or without checks, as locally.
NameSet getNamedCollectionsOfQuery(const ASTPtr & query, const ContextPtr & context);

}
