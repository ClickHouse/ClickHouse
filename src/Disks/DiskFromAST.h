#pragma once
#include <memory>
#include <string>
#include <Disks/DiskType.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

class Field;
class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;

namespace DiskFromAST

{
    void ensureDiskIsNotCustom(const std::string & name, ContextPtr context);
    /// Rejects an inline `disk(...)` definition, for the settings that take only a disk name.
    void ensureDiskIsNotInline(const Field & value);
    /// Refuse, for a session without `s3_allow_server_credentials_in_user_queries`, a custom disk that uses the server's own
    /// credentials, or a storage policy with one. With `check_remote_hosts`, also refuse a custom disk with an endpoint that
    /// `remote_url_allow_hosts` does not allow. For a table definition selecting a disk or a policy by name.
    void ensureDiskIsAllowed(const DiskPtr & disk, ContextPtr context, bool check_remote_hosts);
    void ensureStoragePolicyIsAllowed(const std::string & storage_policy_name, ContextPtr context, bool check_remote_hosts);
    /// The grant on the source each backend of a custom disk stores data in. A disk from the server config needs none.
    void checkDiskSourceAccess(const DiskPtr & disk, ContextPtr context);
    void checkObjectStorageSourceAccess(ObjectStorageType type, const ContextPtr & context);
    /// Whether the subtree defines a disk in a `disk` setting, or names a custom disk or its policy in a `disk` or
    /// `storage_policy` setting or as the policy of `Distributed`.
    bool usesCustomDisk(const ASTPtr & ast, const ContextPtr & context);
    /// Whether the subtree defines a disk in a `disk` setting that connects to a network address given in its definition,
    /// see `ContextAccess::checkRemoteSourcesAllowed`. For a definition that is not resolved yet, so it may count a disk
    /// as a remote one when it is not, but not the other way round.
    bool definesRemoteDisk(const ASTPtr & ast);
    /// `stored_definition`: the definition was read from the metadata the server stored for the table (short `ATTACH`),
    /// so its credentials markers are kept as they are: they keep the identity of the disk, and are not honored unless `attach`.
    std::string createCustomDisk(
        const ASTPtr & disk_function, ContextPtr context, bool attach, bool for_system_database = false, bool stored_definition = false);
}

}
