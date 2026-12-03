#pragma once

#include <Core/Names.h>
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

/// The named collections that a definition names: the first argument of an engine with `named_collection_argument`, of the
/// table function of `AS table_function(...)`, `cache_name` of a `disk(...)` in its settings, `collection_name` of a
/// `Replicated` database and the source of a dictionary.
NameSet getNamedCollectionsOfDefinition(const ASTCreateQuery & create, const ReplacedToNullOnRestore & replaced = {});

/// The named collections that a query names: those of the definitions in it (see `getNamedCollectionsOfDefinition`), of its
/// table functions (see `TableFunctionProperties::named_collection_argument`), of `disk(...)` in its settings and of its
/// backup destinations. The initiator of a replay (`ON CLUSTER`, a `Replicated` database) requires `NAMED COLLECTION` on
/// them, and the replay may read no other collection (see `Context::getNamedCollectionsAuthorizedByInitiator`).
NameSet getNamedCollectionsOfQuery(const ASTPtr & query);

}
