#pragma once

#include <filesystem>
#include <functional>

#include <Common/SharedMutex.h>
#include <Core/Names.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>


namespace DB
{

class ASTCreateTypeQuery;

/// Server-wide definitions expanded to built-in types by `CREATE TABLE`.
class UserDefinedTypeCatalog
{
public:
    explicit UserDefinedTypeCatalog(const String & data_path);
    static void validateLocalTypes(const ASTs & definitions, const ContextPtr & context);

    void create(const ASTCreateTypeQuery & query, const ContextPtr & context, bool fsync_metadata);
    void drop(const String & name, bool if_exists, bool fsync_metadata);

    /// Returns a freshly parsed `ASTCreateTypeQuery` or null if the name is absent.
    [[nodiscard]] ASTPtr tryGetDefinition(const String & name) const;

    /// Visit one snapshot of the requested names, or the whole catalog for a null filter.
    /// The visitor gets the total SQL size as a reservation hint, or zero when it is unknown.
    /// Legacy files require a live directory check. The visitor must not re-enter the catalog.
    void forEachDefinition(
        const NameSet * names,
        const ContextPtr & context,
        const std::function<void(const ASTCreateTypeQuery &, size_t)> & visit) const;

private:
    const std::filesystem::path directory;
    mutable SharedMutex mutex;
    bool directory_entry_synced = false;
};

}
