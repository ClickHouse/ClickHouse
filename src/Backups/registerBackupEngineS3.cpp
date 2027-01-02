#include "config.h"

#include <Backups/BackupFactory.h>
#include <Common/Exception.h>
#include <Storages/ObjectStorage/S3/S3SecretArguments.h>

#if USE_AWS_S3
#include <Backups/BackupIO_S3.h>
#include <Backups/BackupImpl.h>
#include <Backups/BackupInfo.h>
#include <Backups/BackupLocatorArchive.h>
#include <Backups/BackupSourceAccess.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <IO/Archives/ArchiveUtils.h>
#include <IO/Archives/hasRegisteredArchiveFileExtension.h>
#include <Interpreters/Context.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/ObjectStorage/S3/Configuration.h>
#include <filesystem>

namespace DB::S3AuthSetting
{
    extern const S3AuthSettingsString access_key_id;
    extern const S3AuthSettingsSecretString secret_access_key;
    extern const S3AuthSettingsString role_arn;
    extern const S3AuthSettingsString role_session_name;
    extern const S3AuthSettingsString external_id;
    extern const S3AuthSettingsSecretString session_token;
    extern const S3AuthSettingsBool use_environment_credentials;
    extern const S3AuthSettingsBool no_sign_request;
    extern const S3AuthSettingsString http_client;
    extern const S3AuthSettingsString service_account;
    extern const S3AuthSettingsString metadata_service;
    extern const S3AuthSettingsString request_token_path;
    extern const S3AuthSettingsString google_adc_client_id;
    extern const S3AuthSettingsSecretString google_adc_client_secret;
    extern const S3AuthSettingsSecretString google_adc_refresh_token;
    extern const S3AuthSettingsSecretString google_service_account_key;
}

#endif


namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int SUPPORT_IS_DISABLED;
}

#if USE_AWS_S3
namespace
{
    struct ResolvedS3BackupLocation
    {
        String uri;
        NamedCollectionPtr collection;
    };

    String stripTrailingSlashes(String str)
    {
        /// `S3::URI` rejects repeated slashes, and path joining consumes the only valid trailing slash.
        while (str.size() > 1 && str.back() == '/')
            str.pop_back();
        return str;
    }

    String removeURLUserInfo(const String & uri)
    {
        try
        {
            Poco::URI sanitized_uri(uri);
            sanitized_uri.setUserInfo("");
            return sanitized_uri.toString();
        }
        catch (const Poco::Exception &)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Failed to parse S3 backup destination");
        }
    }

    /// The location as the locator gives it, also with the user information in the URL.
    ResolvedS3BackupLocation resolveS3BackupLocationAsWritten(const BackupInfo & backup_info, ContextPtr context)
    {
        ResolvedS3BackupLocation location;
        location.collection = backup_info.getNamedCollection(context);
        const auto & args = backup_info.args;

        if (location.collection)
        {
            location.uri = location.collection->get<String>("url");
            if (location.collection->has("filename"))
                location.uri = appendFilenameToNamedCollectionURL(location.uri, location.collection->get<String>("filename"));

            if (args.size() > 1)
                throw Exception(
                    ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                    "Backup S3 requires 1 or 2 arguments: named_collection, [filename]");
            if (args.size() == 1)
                location.uri = appendFilenameToNamedCollectionURL(location.uri, args[0].safeGet<String>());
        }
        else
        {
            if (args.size() != 1 && args.size() != 3)
                throw Exception(
                    ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                    "Backup S3 requires 1 or 3 arguments: url, [access_key_id, secret_access_key]");
            location.uri = args[0].safeGet<String>();
        }

        return location;
    }

    ResolvedS3BackupLocation resolveS3BackupLocation(const BackupInfo & backup_info, ContextPtr context)
    {
        auto location = resolveS3BackupLocationAsWritten(backup_info, context);
        location.uri = removeURLUserInfo(location.uri);
        return location;
    }

    String extractArchiveName(String & uri)
    {
        /// A query string that `S3::URI` does not recognize is a part of the key.
        if (!hasRegisteredArchiveFileExtension(S3::URI(uri).key))
            return {};
        return removeFileNameFromURL(uri);
    }

    void validateS3CredentialsForIdentity(const BackupInfo & backup_info, const ResolvedS3BackupLocation & location, ContextPtr context)
    {
        if (location.collection)
            return;

        if (backup_info.args.size() == 3)
        {
            (void)backup_info.args[1].safeGet<String>();
            (void)backup_info.args[2].safeGet<String>();
        }

        if (backup_info.function_arg)
        {
            S3::S3AuthSettings auth_settings;
            try
            {
                if (!StorageS3Configuration::collectCredentials(backup_info.function_arg->clone(), auth_settings, context))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid S3 extra credentials");
            }
            catch (const Exception &)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid S3 extra credentials for backup destination identity");
            }
        }
    }

    std::optional<BackupFactory::SourceAccessTarget>
    getS3SourceAccess(const BackupInfo & backup_info, ContextPtr context, IBackup::OpenMode open_mode)
    {
        BackupFactory::SourceAccessTarget target{
            AccessTypeObjects::Source::S3, "", backupSourceAccessFlagsForReaderUnlock(open_mode)};

        /// A collection can be re-pointed after this check, so it is authorized whole-source rather
        /// than on the URL it currently resolves to. Resolving it is still required: that is where
        /// `NAMED_COLLECTION` is enforced.
        if (!backup_info.id_arg.empty())
        {
            (void)backup_info.getNamedCollection(context);
            return target;
        }

        /// The URL with the archive file name is the form the `s3` table function authorizes.
        target.uri = resolveS3BackupLocation(backup_info, context).uri;
        return target;
    }

    Strings getS3DestinationIdentity(const BackupInfo & backup_info, ContextPtr context)
    {
        auto location = resolveS3BackupLocation(backup_info, context);
        validateS3CredentialsForIdentity(backup_info, location, context);
        try
        {
            const String archive_name = extractArchiveName(location.uri);
            S3::URI uri(location.uri);
            return {
                "endpoint=" + uri.endpoint,
                "bucket=" + uri.bucket,
                "key=" + stripTrailingSlashes(uri.key),
                "version_id=" + uri.version_id,
                "archive=" + archive_name,
            };
        }
        catch (const Poco::Exception &)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Failed to parse S3 backup destination for identity");
        }
    }
}
#endif


void registerBackupEngineS3(BackupFactory &);

void registerBackupEngineS3(BackupFactory & factory)
{
    auto creator_fn = [](const BackupFactory::CreateParams & params) -> std::unique_ptr<IBackup>
    {
#if USE_AWS_S3
        const auto & args = params.backup_info.args;
        auto location = resolveS3BackupLocation(params.backup_info, params.context);
        String & s3_uri = location.uri;
        String access_key_id;
        SecretString secret_access_key;
        String role_arn;
        String role_session_name;
        String external_id;
        /// Set for named collections (a full override of the server-managed credential mechanisms,
        /// mirroring `S3StorageParsedArguments::fromNamedCollection`); nullopt for explicit url/key args,
        /// which keep the server `<s3>` config values.
        std::optional<S3::S3AuthSettings> named_collection_auth;

        if (const auto & collection = location.collection)
        {
            access_key_id = collection->getOrDefault<String>("access_key_id", "");
            secret_access_key = collection->getOrDefault<SecretString>("secret_access_key");
            role_arn = collection->getOrDefault<String>("role_arn", "");
            role_session_name = collection->getOrDefault<String>("role_session_name", "");
            external_id = collection->getOrDefault<String>("external_id", "");

            /// A query-overridden `role_arn` (`S3(collection, role_arn = ...)`) is honored even under the
            /// restriction, but it must not be assumed using the collection's operator-provisioned keys as the
            /// STS base. When the same query did not also override the base key pair, drop the collection keys
            /// so the assume-role call is signed by the server's ambient identity instead (mirrors
            /// `S3StorageParsedArguments::fromNamedCollection`). A `role_arn` from the stored collection
            /// definition is left untouched and keeps the collection's own keys as its base.
            bool drop_collection_keys_for_query_role = false;
            if (params.context->shouldRestrictUserQueryS3Credentials() && collection->isQueryOverridden("role_arn")
                && !(collection->isQueryOverridden("access_key_id") && collection->isQueryOverridden("secret_access_key")))
            {
                access_key_id.clear();
                secret_access_key.clear();
                drop_collection_keys_for_query_role = true;
            }

            /// A query that supplies its own key pair but no `session_token` must not inherit the collection's
            /// token: it was issued for the collection's keys and would be sent with the query's keys instead
            /// (and would break the STS base when a query-supplied `role_arn` is also present).
            const bool drop_inherited_token = collection->isQueryOverridden("access_key_id")
                && collection->isQueryOverridden("secret_access_key") && !collection->isQueryOverridden("session_token");

            /// A query-overridden `role_arn` must not silently inherit the collection's `external_id` (the
            /// secret half of the STS triple, tied to the collection's own role); drop it unless the query
            /// supplied its own. Mirrors `S3StorageParsedArguments::fromNamedCollection`.
            if (params.context->shouldRestrictUserQueryS3Credentials() && collection->isQueryOverridden("role_arn")
                && !collection->isQueryOverridden("external_id"))
                external_id.clear();

            /// Take every credential field (mechanisms and the static key pair) from the collection, defaulting
            /// to empty/0, so none is inherited from the server `<s3>` config: a URL-only backup collection
            /// stays anonymous and a role-only collection has no base keys to assume the role with (matches
            /// the s3 table function).
            named_collection_auth.emplace();
            auto & auth = *named_collection_auth;
            auth[S3AuthSetting::access_key_id] = access_key_id;
            auth[S3AuthSetting::secret_access_key] = secret_access_key;
            auth[S3AuthSetting::use_environment_credentials]
                = collection->getOrDefault<bool>("use_environment_credentials", false);
            auth[S3AuthSetting::no_sign_request] = collection->getOrDefault<bool>("no_sign_request", false);
            /// Carry the collection's own `session_token` so temporary credentials are signed with it, unless
            /// the collection keys were dropped above (the token belongs to those keys) or the query supplied
            /// its own key pair without a token.
            auth[S3AuthSetting::session_token]
                = (drop_collection_keys_for_query_role || drop_inherited_token)
                ? SecretString{} : collection->getOrDefault<SecretString>("session_token");
            auth[S3AuthSetting::role_arn] = role_arn;
            auth[S3AuthSetting::role_session_name] = role_session_name;
            auth[S3AuthSetting::external_id] = external_id;
            auth[S3AuthSetting::http_client] = collection->getOrDefault<String>("http_client", "");
            auth[S3AuthSetting::service_account] = collection->getOrDefault<String>("service_account", "");
            auth[S3AuthSetting::metadata_service] = collection->getOrDefault<String>("metadata_service", "");
            auth[S3AuthSetting::request_token_path] = collection->getOrDefault<String>("request_token_path", "");
            auth[S3AuthSetting::google_adc_client_id] = collection->getOrDefault<String>("google_adc_client_id", "");
            auth[S3AuthSetting::google_adc_client_secret] = collection->getOrDefault<SecretString>("google_adc_client_secret");
            auth[S3AuthSetting::google_adc_refresh_token] = collection->getOrDefault<SecretString>("google_adc_refresh_token");
            auth[S3AuthSetting::google_service_account_key] = collection->getOrDefault<SecretString>("google_service_account_key");

        }
        else
        {
            if (args.size() >= 3)
            {
                access_key_id = args[1].safeGet<String>();
                secret_access_key = args[2].safeGet<String>();
            }

            if (params.backup_info.function_arg)
            {
                S3::S3AuthSettings auth_settings;

                /// `collectCredentials` resolves each value into the node it was given, so it is handed a
                /// copy: `BackupImpl::writeBackupMetadata` decides whether the base backup may take this
                /// backup's credentials by comparing the two locators as text, and a locator resolved on
                /// one side alone no longer matches the other written the same way.
                /// The rejected argument is never echoed, so both failure modes report the same way:
                /// a nested map like `headers(..)` is masked only by its enclosing formatter, so
                /// formatting one alone prints its values, and evaluating one can throw quoting it.
                try
                {
                    if (!StorageS3Configuration::collectCredentials(
                            params.backup_info.function_arg->clone(), auth_settings, params.context))
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid S3 extra credentials");
                }
                catch (const Exception &)
                {
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid S3 extra credentials");
                }

                role_arn = std::move(auth_settings[S3AuthSetting::role_arn]);
                role_session_name = std::move(auth_settings[S3AuthSetting::role_session_name]);
                external_id = std::move(auth_settings[S3AuthSetting::external_id]);
            }
        }

        const String archive_name = extractArchiveName(s3_uri);
        if (hasSupportedZipExtension(archive_name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Zip archive format is not supported for S3 backups because zip requires seeking which S3 does not support efficiently. "
                "Use tar.gz or other tar-based formats instead");

        auto archive_params = makeBackupArchiveParams(params, archive_name);

        /// Everything is captured by value: `snapshot_reader_creator` takes this lambda into `BackupImpl`, which keeps it
        /// after this function returns.
        auto make_reader = [access_key_id,
                            secret_access_key,
                            role_arn,
                            role_session_name,
                            external_id,
                            named_collection_auth,
                            allow_s3_native_copy = params.allow_s3_native_copy,
                            read_settings = params.read_settings,
                            write_settings = params.write_settings,
                            context = params.context,
                            is_internal_backup = params.is_internal_backup](const S3::URI & uri)
        {
            return std::make_shared<BackupReaderS3>(
                uri,
                access_key_id,
                secret_access_key,
                role_arn,
                role_session_name,
                external_id,
                named_collection_auth,
                allow_s3_native_copy,
                read_settings,
                write_settings,
                context,
                is_internal_backup);
        };

        if (params.open_mode == IBackup::OpenMode::UNLOCK)
        {
            auto reader = make_reader(S3::URI{s3_uri});

            return std::make_unique<BackupImpl>(
                params.backup_info,
                archive_params,
                reader);
        }
        else if (params.open_mode == IBackup::OpenMode::READ)
        {
            auto reader = make_reader(S3::URI{s3_uri});

            auto snapshot_reader_creator = [make = std::move(make_reader),
                                            collection = location.collection,
                                            context = params.context](
                                               const String & s3_uri_, const String & s3_bucket_)
            {
                BackupFactory::checkSourceAccessForMetadataLocation(
                    context, AccessTypeObjects::Source::S3, collection, {"url"}, s3BackupSecretArguments());
                String full_uri = std::filesystem::path(s3_uri_) / s3_bucket_;
                auto uri_for_lightweight = S3::URI{full_uri};
                /// We set the prefix to "" because in meta file, object key is absolute path.
                uri_for_lightweight.key = "";
                return make(uri_for_lightweight);
            };

            return std::make_unique<BackupImpl>(params, archive_params, reader, std::move(snapshot_reader_creator));
        }
        else
        {
            S3::URI uri{s3_uri};
            /// The lock file has its own version, so the backup could neither check nor remove it through this URL.
            if (!archive_name.empty() && !uri.version_id.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Cannot write a backup to a version of an archive in S3: a version can only be read. "
                    "Remove `versionId` from the URL");

            auto writer = std::make_shared<BackupWriterS3>(
                uri,
                access_key_id,
                secret_access_key,
                std::move(role_arn),
                std::move(role_session_name),
                std::move(external_id),
                named_collection_auth,
                params.allow_s3_native_copy,
                params.s3_storage_class,
                params.s3_backup_lock_file_use_conditional_write,
                params.read_settings,
                params.write_settings,
                params.context,
                params.is_internal_backup);

            return std::make_unique<BackupImpl>(params, archive_params, writer);
        }
#else
        UNUSED(params);
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "S3 support is disabled");
#endif
    };

    auto destination_identity_fn = [](const BackupInfo & backup_info, ContextPtr context) -> Strings
    {
#if USE_AWS_S3
        return getS3DestinationIdentity(backup_info, context);
#else
        UNUSED(backup_info, context);
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "S3 support is disabled");
#endif
    };

    auto source_access_fn = [](const BackupInfo & backup_info,
                               ContextPtr context,
                               IBackup::OpenMode open_mode) -> std::optional<BackupFactory::SourceAccessTarget>
    {
#if USE_AWS_S3
        return getS3SourceAccess(backup_info, context, open_mode);
#else
        UNUSED(backup_info, context, open_mode);
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "S3 support is disabled");
#endif
    };

    /// A new query may not have user information in the URL. `S3::URI` ignores it, so a stored locator still opens.
    auto new_locator_check_fn = [](const BackupInfo & backup_info, ContextPtr context)
    {
#if USE_AWS_S3
        /// Only the user information is checked here: other problems are reported in their usual order when the backup is opened.
        std::optional<S3::URI> uri;
        try
        {
            uri.emplace(resolveS3BackupLocationAsWritten(backup_info, context).uri);
        }
        catch (const Poco::Exception &)
        {
            return;
        }
        uri->checkNoUserInfo();
#else
        UNUSED(backup_info, context);
#endif
    };

    factory.registerBackupEngine(
        "S3", creator_fn, destination_identity_fn, source_access_fn, s3BackupSecretArguments(), new_locator_check_fn);
}

}
