#pragma once
#include <memory>
#include <string>
#include <Disks/CustomDiskRegistration.h>
#include <Disks/DiskType.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

class Field;
class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;

struct CustomDiskFromAST
{
    /// Name of the disk described by the outermost `disk(...)` function.
    std::string disk_name;
    /// Registration for that disk, which owns the registrations of every disk nested in its
    /// definition. It has to be kept for as long as the table or database being created uses the
    /// disk. It is `nullptr` when the disk is not a custom one, that is, when the name belongs to a
    /// disk from the configuration.
    CustomDiskRegistrationPtr registration;
};

namespace DiskFromAST

{
    void ensureDiskIsNotCustom(const std::string & name, ContextPtr context);
    /// The name of a disk described by a `disk(...)` function without a `name` argument. `serialization` is the
    /// function formatted with `formatWithSecretsOneLine`, after its nested `disk(...)` functions were replaced
    /// with the names of the disks they describe.
    std::string getGeneratedDiskName(const std::string & serialization);

    struct CustomDiskNames
    {
        /// The name of the disk described by the `disk(...)` function, generated if it has no `name` argument.
        std::string name;
        /// The value of its `disk` argument: the name of the disk it wraps, or empty.
        std::string wrapped_disk_name;
    };
    /// Resolves the names of a `disk(...)` function by the same rules as `createCustomDisk` for a definition loaded from
    /// existing metadata (including numeric values, `from_env` and `from_zk`), without creating the disk. The nested
    /// `disk(...)` functions must already be replaced with the names of the disks they describe.
    CustomDiskNames resolveCustomDiskNames(const ASTPtr & disk_function, ContextPtr context);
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
    /// `stored_definition`: the definition was read from the metadata the server stored for the table (short `ATTACH`),
    /// so its credentials markers are kept as they are: they keep the identity of the disk, and are not honored unless `attach`.
    CustomDiskFromAST createCustomDisk(
        const ASTPtr & disk_function, ContextPtr context, bool attach, bool for_system_database = false, bool stored_definition = false);
}

}
