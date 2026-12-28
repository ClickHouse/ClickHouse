#pragma once

#include <Core/Names.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

class ASTCreateQuery;
class AccessRightsElements;
struct BackupInfo;

/// The named collections that a query names, derived from its text only, so that the initiator of a replay and the hosts
/// that replay it (`ON CLUSTER`, a `Replicated` database) always agree. The initiator requires `getRights`, and a host
/// has full access except for the rights to use and to see named collections, of which it has only `getRights`
/// (see `Context::setReplayNamedCollectionRights`). A collection read through a view is not named by the query, so a
/// host refuses it.
struct NamedCollectionsOfQuery
{
    /// Named by: the first argument of an engine with `named_collection_argument`, the argument of a table function at
    /// `TableFunctionProperties::named_collection_argument`, `cache_name` of a `disk(...)`, `collection_name` of a
    /// `Replicated` database, the second argument of `DataLakeCatalog(url, collection)`, the source of a dictionary
    /// and the destination of a backup.
    NameSet used;
    /// Those of `used` whose keys the query may replace: arguments after the collection, the other keys of a dictionary
    /// source, SQL added to it, the `SETTINGS` of an engine that takes the collection, the arguments of a backup destination. The hosts
    /// cannot know which keys the collection stores, so this requires `SHOW NAMED COLLECTIONS SECRETS` also where a local
    /// query does not. This also includes `DataLakeCatalog`, which can send the credentials to a different endpoint.
    NameSet overridden;
    /// A `BACKUP` that exports `system.named_collections` reads the values of all collections.
    bool all_values = false;

    void merge(NamedCollectionsOfQuery other)
    {
        used.merge(other.used);
        overridden.merge(other.overridden);
        all_values |= other.all_values;
    }

    /// `NAMED COLLECTION` on `used`.
    [[nodiscard]] AccessRightsElements getUseRights() const;
    /// `getUseRights`, `SHOW NAMED COLLECTIONS SECRETS` on `overridden`, and both `SHOW` rights on all with `all_values`.
    [[nodiscard]] AccessRightsElements getRights() const;
};

/// What `RESTORE` replaces by `Null`: such an object uses no collection.
struct ReplacedToNullOnRestore
{
    bool external_engines = false;
    bool external_dictionary_source = false;
    bool external_table_function = false;
};

NamedCollectionsOfQuery getNamedCollectionsOfDefinition(const ASTCreateQuery & create, const ReplacedToNullOnRestore & replaced = {});

/// The collection of a backup destination, also of a base backup that the metadata of a backup names.
NamedCollectionsOfQuery getNamedCollectionsOfBackupDestination(const BackupInfo & info);

NamedCollectionsOfQuery getNamedCollectionsOfQuery(const ASTPtr & query);

}
