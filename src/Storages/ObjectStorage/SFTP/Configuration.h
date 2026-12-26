#pragma once

#include "config.h"

#if USE_SSH

#include <Common/SecretString.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/SecretArgumentsSpec.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/ObjectStorage/Common.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>


namespace DB
{

/// The parts of `sftp://[user[:password]@]host[:port]/path`.
struct SFTPURL
{
    String host;
    UInt16 port = 22;
    /// Whether the URL has the port.
    bool port_is_explicit = false;
    String user;
    SecretString password;
    /// It starts with `/`. A path that starts with `/~/` is relative to the home directory of the user.
    /// Repeated separators are replaced with one, so `//~/` is the home directory as well.
    String path;
    /// The URL without the password and the path, the way the server is named in messages and system tables.
    String endpoint;

    static SFTPURL parse(const String & url);
};

/// What to hide in the arguments of the `sftp` table function and of the `SFTP` table engine when they are shown or logged:
/// the password in the URL, which is the argument number `url_offset`, and the values of the named arguments with secrets.
SecretArgumentsSpec sftpSecretArguments(size_t url_offset);

struct SFTPStorageParsedArguments : private StorageParsedArguments
{
    friend class StorageSFTPConfiguration;

    /// The signatures with the `structure` argument, for the `sftp` table function.
    static constexpr auto max_number_of_arguments_with_structure = 4;
    static constexpr auto signatures_with_structure =
        " - url\n"
        " - url, format\n"
        " - url, format, structure\n"
        " - url, format, structure, compression_method\n"
        "All signatures can be followed by the named arguments `user`, `password`, `private_key`, `private_key_passphrase`, `host_key`\n";

    /// The signatures without the `structure` argument, for the `SFTP` table engine.
    static constexpr auto max_number_of_arguments_without_structure = 3;
    static constexpr auto signatures_without_structure =
        " - url\n"
        " - url, format\n"
        " - url, format, compression_method\n"
        "All signatures can be followed by the named arguments `user`, `password`, `private_key`, `private_key_passphrase`, `host_key`\n";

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
    std::optional<String> user;
    std::optional<SecretString> password;
    SecretString private_key;
    SecretString private_key_passphrase;
    String host_key;
};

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
    [[nodiscard]] SecretArgumentsSpec getSecretArgumentsSpec() const override;

    /// SFTP is a file system: files are listed by directory, not by a prefix of the path.
    [[nodiscard]] bool supportsPartialPathPrefix() const override { return false; }

    [[nodiscard]] bool supportsWrites() const override { return false; }

    [[nodiscard]] Path getRawPath() const override { return path; }
    void setRawPath(const Path & path_) override { path = path_; }
    [[nodiscard]] String getRawURI() const override { return endpoint; }
    /// The raw URI is only the server, so grants do not filter paths, and any path is checked as the server.
    [[nodiscard]] String getURIForAccessCheck(const String & /* write_path */) const override { return endpoint; }

    [[nodiscard]] String getNamespace() const override { return ""; }
    /// It identifies the files for the caches of schemas, numbers of rows and contents. A path relative to the home directory
    /// is not enough for that: a server can choose a different directory for each key of the same user. So the description
    /// of such a path has the identity of the credentials, see `credentials_identity`.
    [[nodiscard]] String getDataSourceDescription() const override;

    [[nodiscard]] StorageObjectStorageQuerySettings getQuerySettings(const ContextPtr &) const override;
    [[nodiscard]] SettingsChanges getSettingsToForceOnClusterNodes() const override;

    void check(ContextPtr context) override;

    ObjectStoragePtr createObjectStorage(ContextPtr context, bool is_readonly, CredentialsConfigurationCallback refresh_credentials_callback) override;

    void addStructureAndFormatToArgsIfNeeded(
        ASTs & args,
        const String & structure_,
        const String & format_,
        ContextPtr context,
        bool with_structure,
        bool replace_not_overridable) override;

protected:
    const Paths & getPathsImpl() const override TSA_REQUIRES_SHARED(paths_mutex) { return paths; }
    void setPathsImpl(const Paths & paths_) override TSA_REQUIRES(paths_mutex) { paths = paths_; }

private:
    void initializeFromParsedArguments(const SFTPStorageParsedArguments & parsed_arguments);
    void fromAST(ASTs & args, ContextPtr context, bool with_structure) override;
    void fromNamedCollection(const NamedCollection & collection, ContextPtr context) override;

    /// `sftp://[user@]host[:port]`, without the password and the path.
    String endpoint;
    Path path;
    Paths paths TSA_GUARDED_BY(paths_mutex);

    String host;
    UInt16 port = 22;
    bool port_is_explicit = false;
    String user;
    /// The credentials are kept in memory that is excluded from core dumps.
    SecretString password;
    SecretString private_key;
    SecretString private_key_passphrase;
    String host_key;
    /// A keyed hash of the credentials, with a key that is random for every process, so it tells nothing about them.
    String credentials_identity;
};

}

#endif
