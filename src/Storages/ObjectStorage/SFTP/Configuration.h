#pragma once

#include "config.h"

#if USE_SSH

#include <Disks/DiskObjectStorage/ObjectStorages/SFTP/SFTPSession.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/ObjectStorage/Common.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>

namespace DB
{

struct SFTPStorageParsedArguments : private StorageParsedArguments
{
    friend class StorageSFTPConfiguration;

    /// The password is always the third argument, so it can be hidden in the logs regardless of the number of arguments.
    static constexpr auto max_number_of_arguments_with_structure = 6;
    static constexpr auto signatures_with_structure =
        " - url, user, password\n"
        " - url, user, password, format\n"
        " - url, user, password, format, structure\n"
        " - url, user, password, format, structure, compression_method\n";

    /// All possible signatures for the SFTP engine, which does not have the structure argument.
    static constexpr auto max_number_of_arguments_without_structure = 5;
    static constexpr auto signatures_without_structure =
        " - url, user, password\n"
        " - url, user, password, format\n"
        " - url, user, password, format, compression_method\n";

    static constexpr size_t min_number_of_arguments = 3;

    static constexpr std::string getSignatures(bool with_structure = true)
    {
        return with_structure ? signatures_with_structure : signatures_without_structure;
    }
    static constexpr size_t getMaxNumberOfArguments(bool with_structure = true)
    {
        return with_structure ? max_number_of_arguments_with_structure : max_number_of_arguments_without_structure;
    }

    void fromNamedCollection(const NamedCollection & collection, ContextPtr context);
    void fromAST(ASTs & args, ContextPtr context, bool with_structure);

    String url;
    String user;
    String password;
};

/// Configuration of the `SFTP` table engine and the `sftp` table function.
/// The URL has the form `sftp://[user@]host[:port]/absolute/path`, and the path can contain globs.
class StorageSFTPConfiguration : public StorageObjectStorageConfiguration
{
public:
    static constexpr auto type = ObjectStorageType::SFTP;
    static constexpr auto type_name = "sftp";
    static constexpr auto engine_name = "SFTP";

    StorageSFTPConfiguration() = default;

    [[nodiscard]] ObjectStorageType getType() const override { return type; }
    [[nodiscard]] std::string getTypeName() const override { return type_name; }
    [[nodiscard]] std::string getEngineName() const override { return engine_name; }

    /// SFTP is a filesystem, so it can list files only by directory, not by a partial prefix.
    [[nodiscard]] bool supportsPartialPathPrefix() const override { return false; }

    [[nodiscard]] bool supportsWrites() const override { return false; }

    [[nodiscard]] Path getRawPath() const override { return path; }
    void setRawPath(const Path & p) override { path = p; }
    [[nodiscard]] std::string_view getRawURI() const override { return url; }
    [[nodiscard]] String getURIForAccessCheck(const String & /* write_path */) const override { return url; }

    [[nodiscard]] String getNamespace() const override { return ""; }
    [[nodiscard]] String getDataSourceDescription() const override { return "sftp://" + connection_parameters.getDescription(); }

    [[nodiscard]] StorageObjectStorageQuerySettings getQuerySettings(const ContextPtr & context) const override;

    void check(ContextPtr context) override;

    ObjectStoragePtr createObjectStorage(ContextPtr context, bool is_readonly, CredentialsConfigurationCallback refresh_credentials_callback) override;

    void addStructureAndFormatToArgsIfNeeded(
        ASTs & args, const String & structure_, const String & format_, ContextPtr context, bool with_structure) override;

protected:
    const Paths & getPathsImpl() const override TSA_REQUIRES_SHARED(paths_mutex) { return paths; }
    void setPathsImpl(const Paths & paths_) override TSA_REQUIRES(paths_mutex) { paths = paths_; }

private:
    void initializeFromParsedArguments(const SFTPStorageParsedArguments & parsed_arguments);
    void fromAST(ASTs & args, ContextPtr context, bool with_structure) override;
    void fromNamedCollection(const NamedCollection & collection, ContextPtr context) override;

    /// The URL as it was given, without the password.
    String url;
    SFTPConnectionParameters connection_parameters;
    Path path;
    Paths paths TSA_GUARDED_BY(paths_mutex);
};

}

#endif
