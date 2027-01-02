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
    /// Requires `READ` and `WRITE` on the source of an object storage, unless the object storage is created inside
    /// `createTransientDisk`, whose caller has already checked what the query reads (see `createTransientDisk`).
    void checkObjectStorageSourceAccess(ObjectStorageType type, const ContextPtr & context);
    /// Whether the subtree defines a disk in a `disk` setting, or names a custom disk or its policy in a `disk` or
    /// `storage_policy` setting or as the policy of `Distributed`.
    bool usesCustomDisk(const ASTPtr & ast, const ContextPtr & context);
    /// `stored_definition`: the definition was read from the metadata the server stored for the table (short `ATTACH`),
    /// so its credentials markers are kept as they are: they keep the identity of the disk, and are not honored unless `attach`.
    std::string createCustomDisk(
        const ASTPtr & disk_function, ContextPtr context, bool attach, bool for_system_database = false, bool stored_definition = false);

    /// Create the disk described by a disk function without registering it in the context: the disk
    /// lives only as long as the returned pointer, so it does not grow the global disk map. The same
    /// validation as `createCustomDisk` is applied. Used by queries that need a disk only for their
    /// own lifetime, such as the `mergeTreeParts` table function.
    /// An object storage disk with `local` metadata is not accepted: the disk reads what is in a storage,
    /// without the state that the server keeps for a disk.
    /// The disk must be read-only, and the caller must have checked the `READ` grant on the source the disk
    /// reads from before calling this: the object storages of the disk do not check `READ` and `WRITE` on
    /// their source as for a custom disk, so a filtered `READ` grant checked by the caller is enough.
    DiskPtr createTransientDisk(const ASTPtr & disk_function, ContextPtr context);

    /// Whether the calling thread is inside `createTransientDisk`, that is, whether the object storage being created
    /// belongs to a query-local disk. Such a disk is read-only and its caller has only checked `READ` on its source,
    /// so creating its object storage must not write to the source, for example create a missing container.
    bool isCreatingTransientDisk();

    /// Run the validation of `createTransientDisk` without creating the disk, for queries that only
    /// need to know that the disk could be created, such as `DESCRIBE`.
    void validateTransientDisk(const ASTPtr & disk_function, ContextPtr context);
}

}
