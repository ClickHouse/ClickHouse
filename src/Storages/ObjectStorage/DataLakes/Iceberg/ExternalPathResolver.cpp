#include <Storages/ObjectStorage/DataLakes/Iceberg/ExternalPathResolver.h>

#include <Access/Common/AccessType.h>
#include <Access/ContextAccess.h>
#include <Core/Settings.h>
#include <Common/RemoteHostFilter.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/filesystemHelpers.h>
#include <Common/logger_useful.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageFactory.h>
#include <IO/S3/URI.h>
#include <Interpreters/Context.h>
#include <Storages/ObjectStorage/Utils.h>
#include <TableFunctions/ITableFunction.h>
#include <Poco/String.h>
#include <Poco/URI.h>
#include <Poco/Util/MapConfiguration.h>
#include <boost/algorithm/string/replace.hpp>
#include <fmt/format.h>
#include <filesystem>
#include <functional>
#if USE_AWS_S3
#include <Common/ObjectStorageKeyGenerator.h>
#include <Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/S3/diskSettings.h>
#include <IO/S3/S3Capabilities.h>
#include <IO/S3Settings.h>
#endif
#if USE_AVRO
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergDataObjectInfo.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>
#endif
#if USE_AZURE_BLOB_STORAGE
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureObjectStorage.h>
#endif
#if USE_HDFS
#include <Disks/DiskObjectStorage/ObjectStorages/HDFS/HDFSObjectStorage.h>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int PATH_ACCESS_DENIED;
}

#if USE_AWS_S3
namespace S3AuthSetting
{
    extern const S3AuthSettingsString access_key_id;
    extern const S3AuthSettingsSecretString secret_access_key;
    extern const S3AuthSettingsSecretString session_token;
    extern const S3AuthSettingsString region;
    extern const S3AuthSettingsS3UriStyle uri_style;
}
#endif

namespace Setting
{
extern const SettingsUInt64 hdfs_replication;
extern const SettingsUInt64 remote_read_min_bytes_for_seek;
extern const SettingsBool object_storage_propagate_credentials_to_other_storages;
}

namespace
{

#if USE_AVRO
std::string normalizeScheme(const std::string & scheme)
{
    auto scheme_lowercase = Poco::toLower(scheme);

    if (scheme_lowercase == "s3a" || scheme_lowercase == "s3n" || scheme_lowercase == "gs" || scheme_lowercase == "gcs" || scheme_lowercase == "oss")
        scheme_lowercase = "s3";
    else if (scheme_lowercase == "wasb" || scheme_lowercase == "wasbs" || scheme_lowercase == "abfss")
        scheme_lowercase = "abfs";

    return scheme_lowercase;
}

/// Local and HDFS storages are rooted at the table directory; paths outside it need a separate storage.
bool isPrefixScopedScheme(const std::string & normalized_scheme)
{
    return normalized_scheme == "file" || normalized_scheme == "hdfs";
}

/// The part of `target_key` below the directory `base_key`, compared literally.
std::optional<std::string> keySuffixBelow(const std::string & base_key, const std::string & target_key)
{
    if (base_key.empty())
        return target_key;
    const size_t prefix_size = base_key.ends_with('/') ? base_key.size() : base_key.size() + 1;
    if (target_key.size() < prefix_size || !target_key.starts_with(base_key) || target_key[prefix_size - 1] != '/')
        return std::nullopt;
    return target_key.substr(prefix_size);
}

/// Object keys are compared literally: `.` and `..` are ordinary key segments there, not directory traversal.
/// A filesystem path is compared in its lexically normal form, but its suffix keeps its spelling when it spells `base_key`
/// literally, so that its `..` segments and symlinks resolve below a new root as they are spelled.
std::optional<std::string> keySuffixInsidePrefix(const std::string & base_key, const std::string & target_key, bool is_filesystem_path)
{
    if (!is_filesystem_path)
        return keySuffixBelow(base_key, target_key);

    auto normal_suffix = keySuffixBelow(
        std::filesystem::path(base_key).lexically_normal().string(), std::filesystem::path(target_key).lexically_normal().string());
    if (!normal_suffix)
        return std::nullopt;
    if (auto spelled_suffix = keySuffixBelow(base_key, target_key))
        return spelled_suffix;
    return normal_suffix;
}

bool keyIsInsidePrefix(const std::string & base_key, const std::string & target_key, bool is_filesystem_path)
{
    return keySuffixInsidePrefix(base_key, target_key, is_filesystem_path).has_value();
}

/// A trailing slash is kept by URI normalization, so only the last segment may be empty.
bool keyHasDotOrEmptySegments(std::string_view key)
{
    size_t begin = 0;
    while (begin < key.size())
    {
        size_t end = key.find('/', begin);
        if (end == std::string_view::npos)
            end = key.size();
        const auto segment = key.substr(begin, end - begin);
        if (segment == "." || segment == ".." || (segment.empty() && end < key.size()))
            return true;
        begin = end + 1;
    }
    return false;
}

/// Whether `path` is spelled below `dir` without `.`, `..` or empty segments and none of its components below `dir` is a symlink.
/// Such a path stays below `dir` after canonicalization, which is costly per file, so this is checked with one `lstat` per component,
/// except for the directories in `verified_directories`.
bool isBelowDirectoryWithoutSymlinks(const std::string & dir, const std::string & path, VerifiedLocalDirectories * verified_directories)
{
    if (dir.empty() || !path.starts_with(dir))
        return false;

    size_t segment_begin = dir.size();
    if (!dir.ends_with('/'))
    {
        if (path.size() <= segment_begin || path[segment_begin] != '/')
            return false;
        ++segment_begin;
    }

    const std::string_view relative_path = std::string_view(path).substr(segment_begin);
    if (relative_path.empty() || keyHasDotOrEmptySegments(relative_path))
        return false;

    while (segment_begin < path.size())
    {
        size_t segment_end = path.find('/', segment_begin);
        const bool is_leaf = segment_end == std::string::npos;
        if (is_leaf)
            segment_end = path.size();

        auto component = path.substr(0, segment_end);
        if (!is_leaf && verified_directories)
        {
            std::lock_guard lock(verified_directories->mutex);
            if (verified_directories->paths.contains(component))
            {
                segment_begin = segment_end + 1;
                continue;
            }
        }

        std::error_code ec;
        const auto status = std::filesystem::symlink_status(component, ec);
        /// Canonicalization appends the missing rest of the path as spelled.
        if (status.type() == std::filesystem::file_type::not_found)
            return true;
        if (ec || status.type() == std::filesystem::file_type::symlink)
            return false;

        if (!is_leaf && verified_directories && status.type() == std::filesystem::file_type::directory)
        {
            std::lock_guard lock(verified_directories->mutex);
            verified_directories->paths.insert(std::move(component));
        }

        segment_begin = segment_end + 1;
    }
    return true;
}

std::string factoryTypeForScheme(const std::string & normalized_scheme)
{
    if (normalized_scheme == "s3") return "s3";
    if (normalized_scheme == "abfs") return "azure";
    if (normalized_scheme == "hdfs") return "hdfs";
    if (normalized_scheme == "file") return "local";
    return "";
}

std::optional<AccessTypeObjects::Source> sourceForScheme(const std::string & normalized_scheme)
{
    if (normalized_scheme == "s3" || normalized_scheme == "http" || normalized_scheme == "https")
        return AccessTypeObjects::Source::S3;
    if (normalized_scheme == "abfs")
        return AccessTypeObjects::Source::AZURE;
    if (normalized_scheme == "hdfs")
        return AccessTypeObjects::Source::HDFS;
    if (normalized_scheme == "file")
        return AccessTypeObjects::Source::FILE;
    return std::nullopt;
}

#if USE_AWS_S3
/// `s3a` and `s3n` inherit the endpoint; `gs`, `gcs` and `oss` select a provider.
std::string s3ProviderFamily(const std::string & scheme)
{
    const auto scheme_lowercase = Poco::toLower(scheme);
    if (scheme_lowercase == "s3" || scheme_lowercase == "s3a" || scheme_lowercase == "s3n")
        return "s3";
    if (scheme_lowercase == "gs" || scheme_lowercase == "gcs")
        return "gcs";
    if (scheme_lowercase == "oss")
        return "oss";
    return "";
}

S3::URI parseMetadataS3URI(const std::string & path, const SchemeAuthorityKey & decomposed)
{
    const auto normalized_path = decomposed.scheme == "s3a" || decomposed.scheme == "s3n"
        ? "s3://" + decomposed.authority + "/" + decomposed.key : path;
    const bool is_gcs = s3ProviderFamily(decomposed.scheme) == "gcs";
    /// Metadata keys are already encoded; percent-decoding would change keys such as `col=12%3A00%3A00`.
    S3::URI uri(normalized_path, /*allow_archive_path_syntax*/ false,
                /*keep_presigned_query_parameters*/ true, /*uri_style*/ S3UriStyle::AUTO,
                /*validate_bucket_name*/ !is_gcs, /*enable_url_encoding*/ false);
    if (is_gcs)
        S3::URI::validateGCSBucket(uri.bucket, uri.uri);
    return uri;
}

/// The URL of the bucket, in the addressing style of `uri`.
std::string s3BucketURL(const S3::URI & uri)
{
    if (!uri.is_virtual_hosted_style)
        return uri.endpoint + "/" + uri.bucket;
    const auto host_begin = uri.endpoint.find("://") + 3;
    return uri.endpoint.substr(0, host_begin) + uri.bucket + "." + uri.endpoint.substr(host_begin);
}

std::string s3BaseProviderFamily(const std::string & base_scheme, const std::string & base_endpoint)
{
    if (auto family = s3ProviderFamily(base_scheme); !family.empty())
        return family;
    if (base_endpoint.empty())
        return "";
    const auto endpoint_lowercase = Poco::toLower(base_endpoint);
    if (endpoint_lowercase.contains("storage.googleapis.com"))
        return "gcs";
    if (endpoint_lowercase.contains(".aliyuncs.com"))
        return "oss";
    return "s3";
}

bool s3ProviderFamiliesCompatible(const std::string & base_family, const std::string & target_family)
{
    if (base_family.empty() || target_family.empty())
        return true;
    return base_family == target_family;
}

bool s3URIMatches(
    const S3::URI & target_uri,
    const std::string & base_bucket,
    const std::string & base_endpoint,
    const std::string & target_scheme_normalized,
    bool provider_families_compatible)
{
    bool bucket_matches = (target_uri.bucket == base_bucket);
    bool endpoint_matches = (target_uri.endpoint == base_endpoint);
    bool is_generic_s3_uri = (target_scheme_normalized == "s3") && provider_families_compatible;
    return bucket_matches && (endpoint_matches || is_generic_s3_uri);
}

bool sameEndpoint(const std::string & a, const std::string & b)
{
    SchemeAuthorityKey pa(a);
    SchemeAuthorityKey pb(b);
    if (pa.authority.empty() || pb.authority.empty())
        return false;
    return pa.scheme == pb.scheme && pa.authority == pb.authority;
}
#endif

#if USE_AZURE_BLOB_STORAGE
/// Cloud endpoints encode the account in the host; Azurite encodes it in the first path segment.
std::string azureAccountFromServiceUrl(const std::string & url)
{
    auto scheme_end = url.find("://");
    if (scheme_end == std::string::npos)
        return "";
    auto host_begin = scheme_end + 3;
    auto path_begin = url.find('/', host_begin);
    std::string host = url.substr(host_begin, path_begin == std::string::npos ? std::string::npos : path_begin - host_begin);

    if (host.contains(".core."))
        return Poco::toLower(host.substr(0, host.find('.')));

    if (path_begin == std::string::npos)
        return "";
    auto seg_end = url.find('/', path_begin + 1);
    return Poco::toLower(url.substr(path_begin + 1, seg_end == std::string::npos ? std::string::npos : seg_end - path_begin - 1));
}
#endif

std::pair<std::string, std::string> splitAbfsAuthority(const std::string & authority)
{
    auto at_pos = authority.find('@');
    if (at_pos == std::string::npos)
        return {authority, ""};

    std::string account_name = authority.substr(at_pos + 1);
    if (auto suffix_pos = account_name.find('.'); suffix_pos != std::string::npos)
        account_name = account_name.substr(0, suffix_pos);
    return {authority.substr(0, at_pos), account_name};
}

/// ABFS authorities name the DFS endpoint or only the account; the client needs the Blob endpoint of the same account.
std::string azureServiceUrlFromAbfsAuthority(const std::string & authority)
{
    auto at_pos = authority.find('@');
    if (at_pos == std::string::npos || at_pos + 1 == authority.size())
        return "";

    auto host = Poco::toLower(authority.substr(at_pos + 1));
    if (!host.contains('.'))
        host += ".blob.core.windows.net";
    else if (auto dfs_pos = host.find(".dfs."); dfs_pos != std::string::npos)
        host.replace(dfs_pos, 5, ".blob.");
    return "https://" + host;
}

std::pair<ObjectStoragePtr, std::string> getOrCreateStorage(
    const std::string & cache_key,
    const std::string & key_to_use,
    ExternalStorageCache & external_storages,
    const std::function<ObjectStoragePtr(const std::string &)> & create_fn,
    const std::string & supersedes_prefix = {})
{
    std::lock_guard lock(external_storages.mutex);
    if (auto it = external_storages.storages.find(cache_key); it != external_storages.storages.end())
        return {it->second, key_to_use};

    /// The cache key may contain credentials of the metadata path, e.g. URI userinfo, while the storage name is logged.
    ObjectStoragePtr storage = create_fn("iceberg_external_" + std::to_string(sipHash64(cache_key.data(), cache_key.size())));

    /// Evict older credential generations; in-flight readers retain their own `shared_ptr`.
    if (!supersedes_prefix.empty())
        std::erase_if(external_storages.storages, [&](const auto & entry) { return entry.first.starts_with(supersedes_prefix); });

    external_storages.storages.emplace(cache_key, storage);
    return {storage, key_to_use};
}

std::pair<ObjectStoragePtr, std::string> getOrCreateStorageAndKey(
    const std::string & cache_key,
    const std::string & key_to_use,
    const std::string & storage_type,
    ExternalStorageCache & external_storages,
    const ContextPtr & context,
    std::function<void(Poco::Util::MapConfiguration &, const std::string &)> configure_fn)
{
    return getOrCreateStorage(
        cache_key,
        key_to_use,
        external_storages,
        [&](const std::string & storage_name) -> ObjectStoragePtr
        {
            Poco::AutoPtr<Poco::Util::MapConfiguration> cfg(new Poco::Util::MapConfiguration);
            const std::string config_prefix = "object_storages." + storage_name;

            cfg->setString(config_prefix + ".object_storage_type", storage_type);

            configure_fn(*cfg, config_prefix);

            return ObjectStorageFactory::instance().create(
                storage_name,
                *cfg,
                config_prefix,
                context,
                /*run_access_check*/ false,
                /*run_local_paths_check*/ false,
                RemoteHostFilterCheck::None);
        });
}

#endif // USE_AVRO

/// Validate RFC 3986 schemes: object keys can contain colons without being URIs.
bool isUriScheme(std::string_view candidate)
{
    if (candidate.empty() || !isAlphaASCII(candidate.front()))
        return false;

    for (char c : candidate.substr(1))
        if (!isAlphaNumericASCII(c) && c != '+' && c != '-' && c != '.')
            return false;

    return true;
}

}

SchemeAuthorityKey::SchemeAuthorityKey(const std::string & uri)
{
    if (uri.empty())
        return;

    if (auto scheme_sep = uri.find("://");
        scheme_sep != std::string_view::npos && isUriScheme(std::string_view(uri).substr(0, scheme_sep)))
    {
        scheme = Poco::toLower(uri.substr(0, scheme_sep));
        auto rest = uri.substr(scheme_sep + 3);

        auto slash = rest.find('/');
        if (slash == std::string_view::npos)
        {
            authority = std::string(rest);
            key = "/";
            return;
        }
        authority = std::string(rest.substr(0, slash));
        if (scheme == "file")
            key = std::string(rest.substr(slash));
        else
            key = std::string(rest.substr(++slash));
        return;
    }

    if (auto colon = uri.find(':');
        colon != std::string_view::npos && colon > 0 && isUriScheme(std::string_view(uri).substr(0, colon)))
    {
        auto after_colon = uri.substr(colon + 1);

        if (!after_colon.empty() && after_colon[0] == '/')
        {
            scheme = Poco::toLower(uri.substr(0, colon));
            authority = "";
            key = std::string(after_colon);
            return;
        }
    }

    key = std::string(uri);
}
#if USE_AVRO
namespace
{
/// Probe mode of `tryResolveObjectStorageForPathImpl`: only the grant is evaluated and no storage is created.
/// Path restrictions are skipped, because they do not affect grants and are enforced when the storage is resolved.
struct PathAccessCheck
{
    bool granted = true;
};
}

/// With `for_storage_identity`, the storage and key are resolved as for a read, but nothing is read, so neither grants nor
/// restrictions of the session are checked; std::nullopt for a path that a read refuses to resolve.
static std::optional<std::pair<DB::ObjectStoragePtr, std::string>> tryResolveObjectStorageForPathImpl(
    const std::string & table_location,
    const std::string & path,
    const DB::ObjectStoragePtr & base_storage,
    ExternalStorageCache & external_storages,
    const DB::ContextPtr & context,
    DB::AccessType access_type,
    PathAccessCheck * access_check,
    const Iceberg::IcebergPathResolver * path_resolver,
    std::optional<bool> * in_table_directory = nullptr,
    VerifiedLocalDirectories * verified_directories = nullptr,
    bool for_storage_identity = false)
{
    if (path.empty())
        return std::nullopt;

    auto check_local_path_inside_user_files = [&](const std::string & local_path)
    {
        /// `clickhouse-local` intentionally leaves `user_files_path` unrestricted.
        if (context->getApplicationType() != Context::ApplicationType::SERVER || for_storage_identity)
            return;

        const auto user_files_path = std::filesystem::path(context->getUserFilesPath()).lexically_normal();

        /// Opening the path resolves a `..` against the target of a preceding symlink, so neither check folds it lexically.
        /// The first check permits a symlink at the leaf; the canonical check prevents escapes through any symlink.
        std::error_code ec;
        if (user_files_path.empty()
            || !fileOrSymlinkPathStartsWithResolvingDotDot(local_path, user_files_path.string(), ec)
            || !pathStartsWith(local_path, user_files_path.string()))
            throw DB::Exception(
                DB::ErrorCodes::PATH_ACCESS_DENIED,
                "File URI '{}' is outside of allowed `user_files` path '{}'{}",
                local_path,
                user_files_path.string(),
                ec ? ": " + ec.message() : "");
    };

    /// Grants must match the file that is actually opened, so symlinks are resolved; `user_files` keeps its configured spelling.
    auto local_path_for_grant_check = [&](const std::string & local_path)
    {
        const auto user_files_path = std::filesystem::path(context->getUserFilesPath()).lexically_normal();
        if (context->getApplicationType() != Context::ApplicationType::SERVER || user_files_path.empty())
            return std::filesystem::weakly_canonical(local_path).string();
        return (user_files_path / std::filesystem::relative(local_path, user_files_path)).lexically_normal().string();
    };

    /// A background operation has no user whose grants could allow the path. Returns whether the grant is to be checked.
    auto check_not_background = [&]
    {
        if (for_storage_identity)
            return false;
        if (!context->isBackgroundContext())
            return true;
        if (access_check)
        {
            access_check->granted = false;
            return false;
        }
        throw DB::Exception(
            DB::ErrorCodes::ACCESS_DENIED,
            "Iceberg path '{}' outside the table location is not read by background operations",
            path);
    };

    /// Local paths are already normal and Azure subjects hold the blob name literally; other URIs are normalized as source
    /// grant filters are matched against.
    auto check_grant = [&](AccessTypeObjects::Source source, const std::string & uri_to_check)
    {
        const auto subject = source == AccessTypeObjects::Source::FILE || source == AccessTypeObjects::Source::AZURE
            ? uri_to_check
            : DB::ITableFunction::normalizeURIForAccessCheck(uri_to_check);
        if (access_check)
            access_check->granted = context->getAccess()->isGrantedWithFilter(
                access_type, AccessTypeObjects::toStringSource(source), subject);
        else
            context->getAccess()->checkAccessWithFilter(access_type, AccessTypeObjects::toStringSource(source), subject);
    };

    /// Object keys are used verbatim, while the grant check percent-decodes URIs, so escape `%` to keep the checked key exact.
    /// The grant check also drops empty, `.` and `..` segments, so keys with them can only match an unfiltered grant.
    auto object_uri_for_grant_check = [](const std::string & uri, const std::string & key) -> std::string
    {
        if (keyHasDotOrEmptySegments(key))
            return "";
        return boost::replace_all_copy(uri, "%", "%25");
    };

#if USE_AWS_S3
    /// Whether the grant covers the object `key` of the base storage by its URL at the endpoint that it is read from.
    auto is_base_s3_url_granted = [&](const std::string & key)
    {
        auto s3_storage = std::dynamic_pointer_cast<S3ObjectStorage>(base_storage);
        if (!s3_storage)
            return false;
        const auto subject = object_uri_for_grant_check(s3BucketURL(s3_storage->getURI()) + "/" + key, key);
        return context->getAccess()->isGrantedWithFilter(
            access_type,
            AccessTypeObjects::toStringSource(AccessTypeObjects::Source::S3),
            DB::ITableFunction::normalizeURIForAccessCheck(subject));
    };
#endif

    SchemeAuthorityKey table_location_decomposed{table_location};
    SchemeAuthorityKey target_decomposed{path};

    const std::string base_scheme_normalized = normalizeScheme(table_location_decomposed.scheme);
    const std::string target_scheme_normalized = normalizeScheme(target_decomposed.scheme);

    /// Runs before any diagnostic that names the external path, host or object version.
    auto check_access = [&]
    {
        if (!check_not_background())
            return;

        const auto source = sourceForScheme(target_scheme_normalized);
        if (!source)
        {
            if (access_check)
                return;
            throw DB::Exception(
                DB::ErrorCodes::BAD_ARGUMENTS,
                "Unsupported storage scheme '{}' in path '{}'",
                target_scheme_normalized,
                path);
        }

        if (target_scheme_normalized == "file")
        {
            check_grant(*source, local_path_for_grant_check(target_decomposed.key));
        }
        else if (target_scheme_normalized == "abfs")
        {
            /// A filtered `AZURE` grant names the URL of the blob, as for the `azureBlobStorage` table function.
            const auto service_url = azureServiceUrlFromAbfsAuthority(target_decomposed.authority);
            const auto container_name = splitAbfsAuthority(target_decomposed.authority).first;
            check_grant(
                *source,
                service_url.empty() ? "" : DB::ITableFunction::getAzureURIForAccessCheck(service_url + "/" + container_name, target_decomposed.key));
        }
        else
        {
            check_grant(*source, object_uri_for_grant_check(path, target_decomposed.key));
        }
    };

    /// Whether `path` names the object `key` of the base storage, so that the grant is checked on the path as it is spelled.
    auto path_names_base_object = [&]([[maybe_unused]] const std::string & key)
    {
        const auto base_type = base_storage->getType();
#if USE_AWS_S3
        if (base_type == ObjectStorageType::S3
            && (target_scheme_normalized == "s3" || target_scheme_normalized == "https" || target_scheme_normalized == "http"))
        {
            const auto s3_uri = parseMetadataS3URI(path, target_decomposed);
            return s3_uri.bucket == base_storage->getObjectsNamespace() && s3_uri.key == key;
        }
#endif
#if USE_AZURE_BLOB_STORAGE
        if (base_type == ObjectStorageType::Azure && target_scheme_normalized == "abfs")
        {
            auto azure_storage = std::dynamic_pointer_cast<AzureObjectStorage>(base_storage);
            const auto [container_name, account_name] = splitAbfsAuthority(target_decomposed.authority);
            return azure_storage && container_name == base_storage->getObjectsNamespace()
                && Poco::toLower(account_name) == azureAccountFromServiceUrl(azure_storage->getConnectionParameters().getConnectionURL())
                && target_decomposed.key == key;
        }
#endif
        /// `HDFSObjectStorage` resolves a relative key against the user's home directory, so only an absolute key names the path.
        if (base_type == ObjectStorageType::HDFS && target_scheme_normalized == "hdfs")
        {
            const std::string base_url = base_storage->getDescription();
            std::string base_endpoint = base_url;
            if (auto pos = base_url.find('/', base_url.find("//") + 2); pos != std::string::npos)
                base_endpoint = base_url.substr(0, pos);
            return base_endpoint == "hdfs://" + target_decomposed.authority && key == "/" + target_decomposed.key;
        }
        return false;
    };

    /// The base storage may resolve a path to a key outside the table directory.
    auto check_base_storage_access = [&](const std::string & key)
    {
        if (for_storage_identity)
            return;
        const bool is_in_table_directory = isObjectInTableDirectory(
            base_storage, key, base_storage, path_resolver->getTableRoot(), verified_directories);
        if (in_table_directory)
            *in_table_directory = is_in_table_directory;
        if (is_in_table_directory || !check_not_background())
            return;

#if USE_AWS_S3
        if (is_base_s3_url_granted(key))
            return;
#endif

        if (path_names_base_object(key))
        {
            check_access();
            return;
        }

        switch (base_storage->getType())
        {
            case ObjectStorageType::S3:
                check_grant(
                    AccessTypeObjects::Source::S3,
                    object_uri_for_grant_check("s3://" + base_storage->getObjectsNamespace() + "/" + key, key));
                return;
            /// A relative key is opened below the key prefix, not the working directory.
            case ObjectStorageType::Local:
            {
                const auto local_path = (std::filesystem::path(base_storage->getCommonKeyPrefix()) / key).string();
                check_grant(AccessTypeObjects::Source::FILE, local_path_for_grant_check(local_path));
                if (!access_check)
                    check_local_path_inside_user_files(local_path);
                return;
            }
            /// A filtered `AZURE` grant names the URL of the blob, as for the `azureBlobStorage` table function.
            case ObjectStorageType::Azure:
            {
                String subject;
#if USE_AZURE_BLOB_STORAGE
                if (auto azure_storage = std::dynamic_pointer_cast<AzureObjectStorage>(base_storage))
                    subject = DB::ITableFunction::getAzureURIForAccessCheck(
                        azure_storage->getConnectionParameters().getContainerURLWithoutSAS(), key);
#endif
                check_grant(AccessTypeObjects::Source::AZURE, subject);
                return;
            }
            /// These keys have no URI spelling that grants are written for, so only an unfiltered grant allows them.
            case ObjectStorageType::HDFS:
                check_grant(AccessTypeObjects::Source::HDFS, "");
                return;
            /// Native GCS is granted through the `S3` source.
            case ObjectStorageType::GCS:
                check_grant(AccessTypeObjects::Source::S3, "");
                return;
            case ObjectStorageType::None:
            case ObjectStorageType::Web:
            case ObjectStorageType::SFTP:
            case ObjectStorageType::Max:
                break;
        }

        if (access_check)
        {
            access_check->granted = false;
            return;
        }
        throw DB::Exception(
            DB::ErrorCodes::NOT_IMPLEMENTED,
            "Iceberg path '{}' outside the table directory is not supported for storage '{}'",
            path,
            base_storage->getName());
    };

    /// A path inside `location` that the path resolver does not find in the parsed path, because it spells `location`
    /// otherwise, is re-rooted at the queried table directory by its part below `location`.
    auto re_root_in_base_storage = [&](const std::string & suffix) -> std::optional<std::pair<DB::ObjectStoragePtr, std::string>>
    {
        if (!path_resolver)
            return std::nullopt;

        const auto & table_root = path_resolver->getTableRoot();
        auto key = table_root.empty() ? suffix : table_root + "/" + suffix;
        check_base_storage_access(key);
        if (access_check != nullptr)
            return std::nullopt;
        return std::make_pair(base_storage, std::move(key));
    };

    if (target_scheme_normalized == "file")
    {
        std::string remote_authority;
        if (!target_decomposed.authority.empty() && Poco::toLower(target_decomposed.authority) != "localhost")
            remote_authority = target_decomposed.authority;
        target_decomposed.authority.clear();

        if (!remote_authority.empty())
        {
            if (for_storage_identity)
                return std::nullopt;
            check_access();
            if (access_check != nullptr)
                return std::nullopt;
            throw DB::Exception(
                DB::ErrorCodes::BAD_ARGUMENTS,
                "File URI '{}' refers to host '{}', but `file://` paths are always read from the local "
                "filesystem. Only an empty authority (`file:///path`) or `localhost` is supported",
                path,
                remote_authority);
        }
    }

#if USE_AWS_S3
    /// Storages are shared per bucket and read the latest object version, so a pinned version cannot be honored.
    /// A version is given in the query of a URI, so a path without `?` is not parsed, which is costly per file.
    if ((target_scheme_normalized == "s3" || target_scheme_normalized == "https" || target_scheme_normalized == "http")
        && path.contains('?') && !access_check)
    {
        if (!parseMetadataS3URI(path, target_decomposed).version_id.empty())
        {
            if (for_storage_identity)
                return std::nullopt;
            check_access();
            throw DB::Exception(
                DB::ErrorCodes::NOT_IMPLEMENTED,
                "Iceberg metadata references a specific version of S3 object '{}', reading S3 object versions is not supported",
                path);
        }
    }
#endif

    /// A path in the space of `location` names the file of the base storage at the same place relative to the table directory,
    /// see `IcebergPathResolver::resolve`. This keeps the files of a table copied without rewriting its metadata in the copy.
    if (Iceberg::IcebergPathResolver::mapsIntoStorage(table_location, path))
    {
        /// The caller resolves such a path in the base storage.
        if (!path_resolver)
            return std::nullopt;

        const auto metadata_path = Iceberg::IcebergPathFromMetadata::deserialize(path);
        if (for_storage_identity)
        {
            auto key = path_resolver->tryResolve(metadata_path);
            if (!key)
                return std::nullopt;
            return std::make_pair(base_storage, std::move(*key));
        }

        auto key = path_resolver->resolve(metadata_path);
        check_base_storage_access(key);
        if (access_check != nullptr)
            return std::nullopt;
        return std::make_pair(base_storage, std::move(key));
    }

    auto check_remote_host = [&](const std::string & url)
    {
        if (for_storage_identity)
            return;
        context->getGlobalContext()->getRemoteHostFilter().checkURL(Poco::URI(url));
    };

    #if USE_AWS_S3
    if (target_scheme_normalized == "s3" || target_scheme_normalized == "https" || target_scheme_normalized == "http")
    {
        auto s3_uri = parseMetadataS3URI(path, target_decomposed);

        std::string key_to_use = s3_uri.key;

        std::string base_storage_endpoint;
        if (base_storage->getType() == ObjectStorageType::S3)
            base_storage_endpoint = base_storage->getDescription();

        const std::string target_provider_family = s3ProviderFamily(target_decomposed.scheme);
        /// `parseMetadataS3URI` already checked the bucket by the rules of its provider.
        const bool validate_s3_bucket_name = target_provider_family != "gcs";

        /// The declared `location` may name another provider than the base client, e.g. for a copied table.
        const bool provider_families_compatible = s3ProviderFamiliesCompatible(
            s3BaseProviderFamily("", base_storage_endpoint), target_provider_family);

        /// A table copied without rewriting metadata still uses its old `location`; re-root paths inside it.
        if (base_scheme_normalized == "s3" || base_scheme_normalized == "https" || base_scheme_normalized == "http")
        {
            auto base_s3_uri = parseMetadataS3URI(table_location, table_location_decomposed);
            const bool location_families_compatible = s3ProviderFamiliesCompatible(
                s3BaseProviderFamily(table_location_decomposed.scheme, base_s3_uri.endpoint), target_provider_family);

            if (s3URIMatches(s3_uri, base_s3_uri.bucket, base_s3_uri.endpoint, target_scheme_normalized, location_families_compatible))
            {
                if (auto suffix = keySuffixInsidePrefix(base_s3_uri.key, key_to_use, /*is_filesystem_path*/ false))
                    return re_root_in_base_storage(*suffix);
            }
        }

        if (base_storage->getType() == ObjectStorageType::S3)
        {
            if (auto s3_storage = std::dynamic_pointer_cast<S3ObjectStorage>(base_storage))
            {
                const std::string base_bucket = s3_storage->getObjectsNamespace();
                const std::string base_endpoint = s3_storage->getDescription();

                if (s3URIMatches(s3_uri, base_bucket, base_endpoint, target_scheme_normalized, provider_families_compatible))
                {
                    if (check_not_background() && !is_base_s3_url_granted(key_to_use))
                        check_access();
                    if (access_check != nullptr)
                        return std::nullopt;
                    return std::make_pair(base_storage, key_to_use);
                }
            }
        }

        const bool endpoint_explicit = (target_decomposed.scheme == "http" || target_decomposed.scheme == "https");

        std::string endpoint_to_use;

        S3UriStyle endpoint_uri_style = S3UriStyle::AUTO;

        auto make_endpoint_with_bucket = [&]() -> std::string
        {
            if (s3_uri.endpoint.empty())
                return "https://" + s3_uri.bucket + ".s3.amazonaws.com";

            const auto scheme_end = s3_uri.endpoint.find("://");
            if (s3_uri.is_virtual_hosted_style && scheme_end != std::string::npos)
            {
                return s3_uri.endpoint.substr(0, scheme_end + 3) + s3_uri.bucket + "." + s3_uri.endpoint.substr(scheme_end + 3);
            }

            endpoint_uri_style = S3UriStyle::PATH;
            return s3_uri.endpoint + "/" + s3_uri.bucket;
        };

        if (endpoint_explicit || !provider_families_compatible)
        {
            endpoint_to_use = make_endpoint_with_bucket();
        }
        else
        {
            std::string base_endpoint;
            if (base_storage->getType() == ObjectStorageType::S3)
                base_endpoint = base_storage->getDescription();

            if (!base_endpoint.empty())
            {
                if (base_endpoint.contains(".s3.") && base_endpoint.contains(".amazonaws.com"))
                {
                    size_t s3_pos = base_endpoint.find(".s3.");
                    size_t scheme_end = base_endpoint.find("://");
                    if (scheme_end != std::string::npos)
                    {
                        std::string scheme = base_endpoint.substr(0, scheme_end + 3);
                        std::string suffix = base_endpoint.substr(s3_pos);

                        size_t slash_pos = suffix.find('/', 1);
                        if (slash_pos != std::string::npos)
                            suffix = suffix.substr(0, slash_pos);
                        endpoint_to_use = scheme + s3_uri.bucket + suffix;
                    }
                }
                else
                {
                    size_t scheme_end = base_endpoint.find("://");
                    if (scheme_end != std::string::npos)
                    {
                        size_t path_start = base_endpoint.find('/', scheme_end + 3);
                        if (path_start != std::string::npos)
                            base_endpoint = base_endpoint.substr(0, path_start);
                    }
                    if (!base_endpoint.empty() && base_endpoint.back() == '/')
                        base_endpoint.pop_back();
                    endpoint_to_use = base_endpoint + "/" + s3_uri.bucket;
                    endpoint_uri_style = S3UriStyle::PATH;
                }
            }

            if (endpoint_to_use.empty())
                endpoint_to_use = make_endpoint_with_bucket();
        }

        check_access();
        if (access_check != nullptr)
            return std::nullopt;
        if (!for_storage_identity)
            S3::URI(endpoint_to_use, /*allow_archive_path_syntax*/ false, /*keep_presigned_query_parameters*/ true, endpoint_uri_style,
                    validate_s3_bucket_name)
                .checkRemoteHostFilter(context->getGlobalContext()->getRemoteHostFilter());

        /// Include session restrictions in the cache identity to prevent reuse of a privileged client.
        const bool restricts_server_credentials = context->shouldRestrictUserQueryS3Credentials();

        /// Propagating credentials must not bypass the session restriction on server-managed credentials.
        const bool propagate_creds = !restricts_server_credentials
            && context->getSettingsRef()[Setting::object_storage_propagate_credentials_to_other_storages];

        bool reuse_base_credentials = false;
        if (base_storage->getType() == ObjectStorageType::S3)
            reuse_base_credentials = propagate_creds
                || (provider_families_compatible
                    && (!endpoint_explicit || sameEndpoint(base_storage->getDescription(), s3_uri.endpoint)));

        String access_key_id;
        String secret_access_key;
        String session_token;
        String region;
        /// Bearer token of catalog-vended GCS credentials; the base client is rebuilt with a new one on refresh.
        String authorization_header;
        std::optional<S3Settings> base_s3_settings;
        if (reuse_base_credentials)
        {
            if (auto s3_storage = std::dynamic_pointer_cast<S3ObjectStorage>(base_storage))
            {
                base_s3_settings.emplace(s3_storage->getS3Settings());

                if (auto s3_client = s3_storage->tryGetS3StorageClient())
                {
                    const auto credentials = s3_client->getCredentials();
                    access_key_id = credentials.GetAWSAccessKeyId();
                    secret_access_key = credentials.GetAWSSecretKey();
                    session_token = credentials.GetSessionToken();
                    region = s3_client->getRegion();

                    for (const auto & header : s3_client->getClientConfiguration().extra_headers)
                        if (header.name == "authorization")
                            authorization_header = header.value;
                }
            }
        }

        std::string storage_cache_key = "s3://" + s3_uri.bucket + "@" + endpoint_to_use
            + "#propagate=" + (propagate_creds ? "1" : "0")
            + "#restrict=" + (restricts_server_credentials ? "1" : "0");

        /// Credential rotation makes older cache entries unreachable; evict them by their common prefix.
        std::string supersedes_prefix;
        if (!access_key_id.empty() || !session_token.empty() || !authorization_header.empty())
        {
            supersedes_prefix = storage_cache_key + "#cred=";

            SipHash creds_hash;
            creds_hash.update(access_key_id);
            creds_hash.update(secret_access_key);
            creds_hash.update(session_token);
            creds_hash.update(authorization_header);
            storage_cache_key = supersedes_prefix + std::to_string(creds_hash.get64());
        }

        return getOrCreateStorage(
            storage_cache_key,
            key_to_use,
            external_storages,
            [&](const std::string & storage_name) -> ObjectStoragePtr
            {
                S3Settings s3_settings;
                if (base_s3_settings)
                    s3_settings = S3Settings(*base_s3_settings);
                else
                {
                    Poco::AutoPtr<Poco::Util::MapConfiguration> cfg(new Poco::Util::MapConfiguration);
                    const std::string config_prefix = "object_storages." + storage_name;
                    cfg->setString(config_prefix + ".endpoint", endpoint_to_use);

                    s3_settings.loadFromConfigForObjectStorage(
                        *cfg, config_prefix, context->getSettingsRef(), Poco::URI(endpoint_to_use).getScheme(),
                        /*validate_settings*/ true);
                }

                /// Use the credential generation captured in the cache key.
                /// These are the base client's final credentials, already of the assumed role, so do not assume it again.
                if (!access_key_id.empty())
                {
                    s3_settings.auth_settings.clearRoleArn();
                    s3_settings.auth_settings[S3AuthSetting::access_key_id] = access_key_id;
                }
                if (!secret_access_key.empty())
                    s3_settings.auth_settings[S3AuthSetting::secret_access_key] = secret_access_key;
                if (!session_token.empty())
                    s3_settings.auth_settings[S3AuthSetting::session_token] = session_token;
                if (!region.empty())
                    s3_settings.auth_settings[S3AuthSetting::region] = region;
                if (!authorization_header.empty())
                {
                    s3_settings.auth_settings.headers.eraseByName("Authorization");
                    s3_settings.auth_settings.headers.push_back({"Authorization", authorization_header});
                }

                s3_settings.auth_settings[S3AuthSetting::uri_style] = endpoint_uri_style;

                S3::URI storage_uri(
                    endpoint_to_use, /*allow_archive_path_syntax*/ false, /*keep_presigned_query_parameters*/ true,
                    s3_settings.auth_settings[S3AuthSetting::uri_style], validate_s3_bucket_name);

                if (!storage_uri.key.empty() && !storage_uri.key.ends_with('/'))
                    storage_uri.key.push_back('/');

                /// `for_disk_s3 = false` enforces session restrictions on server credentials.
                auto client = getClient(storage_uri, s3_settings, context, /*for_disk_s3*/ false, storage_name);

                return std::make_shared<S3ObjectStorage>(
                    std::move(client),
                    std::make_unique<S3Settings>(std::move(s3_settings)),
                    storage_uri,
                    S3Capabilities{},
                    createObjectStorageKeyGeneratorByPrefix(storage_uri.key),
                    storage_name);
            },
            supersedes_prefix);
    }
    #endif

    #if USE_HDFS
    /// `HDFSObjectStorage` resolves a relative key against the user's home directory, so the key keeps the leading `/`.
    const std::string hdfs_key = "/" + target_decomposed.key;

    if (target_scheme_normalized == "hdfs")
    {
        bool use_base_storage = false;

        if (base_storage->getType() == ObjectStorageType::HDFS)
        {
            if (auto hdfs_storage = std::dynamic_pointer_cast<HDFSObjectStorage>(base_storage))
            {
                const std::string base_url = hdfs_storage->getDescription();
                std::string base_endpoint;
                if (auto pos = base_url.find('/', base_url.find("//") + 2); pos != std::string::npos)
                    base_endpoint = base_url.substr(0, pos);
                else
                    base_endpoint = base_url;

                std::string target_endpoint = target_scheme_normalized + "://" + target_decomposed.authority;

                if (base_endpoint == target_endpoint
                    && keyIsInsidePrefix(table_location_decomposed.key, target_decomposed.key, /*is_filesystem_path*/ true))
                    use_base_storage = true;
            }
        }

        if (use_base_storage)
        {
            check_access();
            if (access_check != nullptr)
                return std::nullopt;
            return std::make_pair(base_storage, hdfs_key);
        }
    }
    #endif

    /// A path inside `location` that spells its scheme otherwise, e.g. `wasb` for `abfss`, is re-rooted at the queried table directory.
    /// A path outside it gets the storage of its own backend below.
    if (base_scheme_normalized == target_scheme_normalized && table_location_decomposed.authority == target_decomposed.authority)
    {
        if (auto suffix = keySuffixInsidePrefix(
                table_location_decomposed.key, target_decomposed.key, /*is_filesystem_path*/ isPrefixScopedScheme(target_scheme_normalized)))
            return re_root_in_base_storage(*suffix);
    }

    const std::string type_for_factory = factoryTypeForScheme(target_scheme_normalized);
    if (type_for_factory.empty())
    {
        if (access_check || for_storage_identity)
            return std::nullopt;
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "Unsupported storage scheme '{}' in path '{}'",
            target_scheme_normalized,
            path);
    }

    /// The container of an Azure path is the user information of its authority, so `user:password@` there names no container,
    /// and would be reported in the errors about the container name. A second `@` puts user information into the account,
    /// which would be reported in the errors about the account and the endpoint.
    if (target_scheme_normalized == "abfs"
        && (splitAbfsAuthority(target_decomposed.authority).first.contains(':')
            || std::ranges::count(target_decomposed.authority, '@') > 1))
    {
        if (access_check || for_storage_identity)
            return std::nullopt;
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "Azure path '{}' has credentials in its authority, which names only a container and an account",
            path);
    }

    /// Each local storage is rooted at one parent directory, so the directory must be part of its cache key.
    std::string file_dir_path;
    std::string cache_key;
    if (target_scheme_normalized == "file")
    {
        std::filesystem::path dir_path = std::filesystem::path(target_decomposed.key).parent_path();
        /// The local storage creates its root directory, which a read must not do. A missing directory holds no files,
        /// so the storage is rooted at the nearest existing ancestor; keys are absolute paths, so they do not change.
        if (!access_check && access_type == DB::AccessType::READ)
            while (dir_path.has_relative_path() && !std::filesystem::is_directory(dir_path))
                dir_path = dir_path.parent_path();
        file_dir_path = dir_path.string();
        if (file_dir_path.empty() || file_dir_path == "/")
            file_dir_path = "/";
        else if (file_dir_path.back() != '/')
            file_dir_path += '/';
        cache_key = "file://" + file_dir_path;
    }
    else
    {
        cache_key = target_scheme_normalized + "://" + target_decomposed.authority;
    }

#if USE_AZURE_BLOB_STORAGE
    if (target_scheme_normalized == "abfs" && base_storage->getType() == ObjectStorageType::Azure)
    {
        if (auto azure_storage = std::dynamic_pointer_cast<AzureObjectStorage>(base_storage))
        {
            const auto [container_name, account_name] = splitAbfsAuthority(target_decomposed.authority);
            const auto & conn_params = azure_storage->getConnectionParameters();

            check_access();
            if (access_check != nullptr)
                return std::nullopt;

            const std::string target_account = Poco::toLower(account_name);
            const std::string base_account = azureAccountFromServiceUrl(conn_params.getConnectionURL());

            if (!target_account.empty() && !base_account.empty() && target_account != base_account)
            {
                if (for_storage_identity)
                    return std::nullopt;
                throw DB::Exception(
                    DB::ErrorCodes::BAD_ARGUMENTS,
                    "Iceberg metadata references Azure storage account '{}', which differs from the table's "
                    "base account '{}'. Reading across Azure accounts is not supported; configure access to "
                    "account '{}'.",
                    account_name, base_account, account_name);
            }

            /// An authority with a host names the endpoint as well, e.g. of another cloud, which the cloned client would not reach.
            const auto at_pos = target_decomposed.authority.find('@');
            const bool authority_names_host = at_pos != std::string::npos && target_decomposed.authority.find('.', at_pos) != std::string::npos;
            if (authority_names_host)
            {
                const auto target_endpoint
                    = Poco::toLower(Poco::URI(azureServiceUrlFromAbfsAuthority(target_decomposed.authority)).getAuthority());
                const auto base_endpoint = Poco::toLower(Poco::URI(conn_params.getConnectionURL()).getAuthority());
                if (target_endpoint != base_endpoint)
                {
                    if (for_storage_identity)
                        return std::nullopt;
                    throw DB::Exception(
                        DB::ErrorCodes::BAD_ARGUMENTS,
                        "Iceberg metadata references Azure endpoint '{}', which differs from the table's base endpoint '{}'. "
                        "Reading across Azure endpoints is not supported.",
                        target_endpoint, base_endpoint);
                }
            }

            check_remote_host(conn_params.getConnectionURL());

            /// A credential rotation publishes new connection parameters of the base storage; evict clients built from older ones.
            /// The cached clone keeps the credential object alive, so its address cannot be reused by a newer credential.
            SipHash auth_hash;
            auth_hash.update(conn_params.endpoint.storage_account_url);
            auth_hash.update(conn_params.endpoint.account_name);
            auth_hash.update(conn_params.endpoint.account_key);
            auth_hash.update(conn_params.endpoint.sas_auth);
            auth_hash.update(conn_params.endpoint.additional_params);
            auth_hash.update(conn_params.auth_method.index());
            std::visit([&]<typename T>(const T & auth)
            {
                if constexpr (!std::is_same_v<T, AzureBlobStorage::ConnectionString>)
                    auth_hash.update(reinterpret_cast<uintptr_t>(auth.get()));
            }, conn_params.auth_method);
            const std::string supersedes_prefix = cache_key + "#auth=";

            /// Clone connection parameters to preserve SAS and workload identity authentication, which config cannot express.
            auto storage_and_key = getOrCreateStorage(
                supersedes_prefix + std::to_string(auth_hash.get64()),
                target_decomposed.key,
                external_storages,
                [&](const std::string & storage_name) -> ObjectStoragePtr
                {
                    auto params = conn_params;
                    params.endpoint.container_name = container_name;
                    params.endpoint.prefix.clear();

                    auto client = AzureBlobStorage::getContainerClient(params, /*readonly*/ true);

                    return std::make_shared<AzureObjectStorage>(
                        storage_name,
                        std::move(client),
                        AzureBlobStorage::getRequestSettings(context->getSettingsRef()),
                        params,
                        params.getContainer(),
                        /// `getServiceEndpoint` would expose the SAS token in the storage description.
                        params.getConnectionURL(),
                        /*common_key_prefix*/ "");
                },
                supersedes_prefix);

            /// The cached clone may have been built for a session that allows the server's own identity.
            if (!for_storage_identity)
                checkSessionMayUseServerIdentity(*storage_and_key.first, context);
            return storage_and_key;
        }
    }
#endif

    check_access();
    if (access_check != nullptr)
        return std::nullopt;

    if (target_scheme_normalized == "file")
        check_local_path_inside_user_files(target_decomposed.key);

    std::string azure_service_url;
    if (target_scheme_normalized == "abfs")
    {
        azure_service_url = azureServiceUrlFromAbfsAuthority(target_decomposed.authority);
        if (azure_service_url.empty())
        {
            if (for_storage_identity)
                return std::nullopt;
            throw DB::Exception(
                DB::ErrorCodes::BAD_ARGUMENTS, "Azure path '{}' does not specify a storage account", path);
        }
    }

    /// The client built below has no credentials, so it would use the server's own identity. Checked before the cache
    /// lookup, because a cached client may have been built for a session that allows it.
    if (target_scheme_normalized == "abfs" && context->shouldRestrictUserQueryS3Credentials() && !for_storage_identity)
        throw DB::Exception(
            DB::ErrorCodes::ACCESS_DENIED,
            "Iceberg metadata references Azure path '{}' outside the table's storage, which can only be read with the server's own "
            "identity. User queries are not allowed to use it (`s3_allow_server_credentials_in_user_queries` = 0)",
            path);

    if (!azure_service_url.empty())
        check_remote_host(azure_service_url);
    else if (!target_decomposed.authority.empty())
        check_remote_host(target_scheme_normalized + "://" + target_decomposed.authority + "/");

#if USE_HDFS
    /// `HDFSObjectStorage` keeps a reference to its configuration, so it gets the server configuration rather than a temporary one.
    /// Its root URL is spelled as `StorageHDFSConfiguration` spells it, without a trailing `/`, because
    /// `IcebergPathFromMetadata::makeStorageIdentity` names a file by the storage description.
    if (target_scheme_normalized == "hdfs")
    {
        return getOrCreateStorage(
            cache_key,
            hdfs_key,
            external_storages,
            [&](const std::string & storage_name) -> ObjectStoragePtr
            {
                const auto & settings = context->getSettingsRef();
                auto hdfs_settings = std::make_unique<HDFSObjectStorageSettings>(
                    settings[Setting::remote_read_min_bytes_for_seek], settings[Setting::hdfs_replication]);
                return std::make_shared<HDFSObjectStorage>(
                    cache_key, std::move(hdfs_settings), context->getConfigRefSlow(), /*lazy_initialize*/ false, storage_name);
            });
    }
#endif

    return getOrCreateStorageAndKey(
        cache_key,
        target_decomposed.key,
        type_for_factory,
        external_storages,
        context,
        [&](Poco::Util::MapConfiguration & cfg, const std::string & config_prefix)
        {
            if (target_scheme_normalized == "file")
            {
                cfg.setString(config_prefix + ".path", file_dir_path);
            }
            else if (target_scheme_normalized == "abfs")
            {
                const auto [container_name, account_name] = splitAbfsAuthority(target_decomposed.authority);

                cfg.setString(config_prefix + ".storage_account_url", azure_service_url);
                cfg.setString(config_prefix + ".container_name", container_name);
                /// Reads must not create a missing container.
                cfg.setBool(config_prefix + ".container_already_exists", true);
                if (!account_name.empty())
                    cfg.setString(config_prefix + ".account_name", account_name);
            }
        });
}

static std::optional<std::pair<DB::ObjectStoragePtr, std::string>> tryResolveObjectStorageForPath(
    const std::string & table_location,
    const std::string & path,
    const DB::ObjectStoragePtr & base_storage,
    ExternalStorageCache & external_storages,
    const DB::ContextPtr & context,
    const Iceberg::IcebergPathResolver * path_resolver,
    std::optional<bool> * in_table_directory = nullptr,
    VerifiedLocalDirectories * verified_directories = nullptr)
{
    return tryResolveObjectStorageForPathImpl(
        table_location, path, base_storage, external_storages, context, DB::AccessType::READ, /*access_check*/ nullptr, path_resolver,
        in_table_directory, verified_directories);
}

static PathAccessCheck checkPathAccess(
    const std::string & table_location,
    const std::string & path,
    const DB::ObjectStoragePtr & base_storage,
    const DB::ContextPtr & context,
    DB::AccessType access_type,
    const Iceberg::IcebergPathResolver & path_resolver,
    VerifiedLocalDirectories * verified_directories = nullptr)
{
    ExternalStorageCache unused_storages;
    PathAccessCheck access_check;
    tryResolveObjectStorageForPathImpl(
        table_location, path, base_storage, unused_storages, context, access_type, &access_check, &path_resolver,
        /*in_table_directory*/ nullptr, verified_directories);
    return access_check;
}

bool isPathReadGranted(
    const std::string & table_location,
    const std::string & path,
    const DB::ObjectStoragePtr & base_storage,
    const DB::ContextPtr & context,
    const Iceberg::IcebergPathResolver & path_resolver,
    VerifiedLocalDirectories * verified_directories)
{
    return checkPathAccess(table_location, path, base_storage, context, DB::AccessType::READ, path_resolver, verified_directories).granted;
}

bool isPathWriteGranted(
    const std::string & table_location,
    const std::string & path,
    const DB::ObjectStoragePtr & base_storage,
    const DB::ContextPtr & context,
    const Iceberg::IcebergPathResolver & path_resolver)
{
    return checkPathAccess(table_location, path, base_storage, context, DB::AccessType::WRITE, path_resolver).granted;
}

void checkPathReadable(
    const std::string & table_location,
    const std::string & path,
    const DB::ObjectStoragePtr & base_storage,
    ExternalStorageCache & external_storages,
    const DB::ContextPtr & context,
    const Iceberg::IcebergPathResolver & path_resolver,
    VerifiedLocalDirectories * verified_directories)
{
    tryResolveObjectStorageForPath(
        table_location, path, base_storage, external_storages, context, &path_resolver, /*in_table_directory*/ nullptr,
        verified_directories);
}

std::pair<DB::ObjectStoragePtr, std::string> resolveObjectStorageForPath(
    const std::string & table_location,
    const std::string & path,
    const DB::ObjectStoragePtr & base_storage,
    ExternalStorageCache & external_storages,
    const DB::ContextPtr & context,
    const Iceberg::IcebergPathResolver & path_resolver,
    std::optional<bool> * in_table_directory,
    VerifiedLocalDirectories * verified_directories)
{
    if (auto resolved = tryResolveObjectStorageForPath(
            table_location, path, base_storage, external_storages, context, &path_resolver, in_table_directory,
            verified_directories))
        return *resolved;
    return {base_storage, path_resolver.resolve(Iceberg::IcebergPathFromMetadata::deserialize(path))};
}

std::optional<std::string> tryResolveStorageIdentity(
    const std::string & table_location,
    const Iceberg::IcebergPathFromMetadata & path,
    const DB::ObjectStoragePtr & base_storage,
    ExternalStorageCache & external_storages,
    const DB::ContextPtr & context,
    const Iceberg::IcebergPathResolver & path_resolver)
{
    auto resolved = tryResolveObjectStorageForPathImpl(
        table_location, path.serialize(), base_storage, external_storages, context, DB::AccessType::READ, /*access_check*/ nullptr,
        &path_resolver, /*in_table_directory*/ nullptr, /*verified_directories*/ nullptr, /*for_storage_identity*/ true);
    if (!resolved)
        return std::nullopt;
    return Iceberg::IcebergPathFromMetadata::makeStorageIdentity(resolved->first, resolved->second).serialize();
}

std::pair<DB::ObjectStoragePtr, std::string> resolveObjectStorageForWrite(
    const std::string & table_location,
    const std::string & path,
    const DB::ObjectStoragePtr & base_storage,
    ExternalStorageCache & external_storages,
    const DB::ContextPtr & context,
    const Iceberg::IcebergPathResolver & path_resolver)
{
    if (auto resolved = tryResolveObjectStorageForPathImpl(
            table_location, path, base_storage, external_storages, context, DB::AccessType::WRITE, /*access_check*/ nullptr,
            &path_resolver))
        return *resolved;
    return {base_storage, path_resolver.resolve(Iceberg::IcebergPathFromMetadata::deserialize(path))};
}

bool isObjectInTableDirectory(
    const ObjectStoragePtr & storage,
    const std::string & key,
    const ObjectStoragePtr & table_storage,
    const std::string & table_path,
    VerifiedLocalDirectories * verified_directories)
{
    if (storage != table_storage)
        return false;
    /// A local key is compared by the file it opens, which may be reached through symlinks; relative keys are below the key prefix.
    if (storage->getType() == ObjectStorageType::Local)
    {
        const std::filesystem::path key_prefix = storage->getCommonKeyPrefix();
        if (isBelowDirectoryWithoutSymlinks((key_prefix / table_path).string(), (key_prefix / key).string(), verified_directories))
            return true;
        auto canonical = [&](const std::string & path) { return std::filesystem::weakly_canonical(key_prefix / path).string(); };
        return keyIsInsidePrefix(canonical(table_path), canonical(key), /*is_filesystem_path*/ true);
    }
    /// The filesystem resolves `.` and `..` segments.
    if (storage->getType() == ObjectStorageType::HDFS)
        return keyIsInsidePrefix(table_path, key, /*is_filesystem_path*/ true);
    if (!key.starts_with(table_path))
        return false;
    return table_path.empty() || table_path.ends_with('/')
        || (key.size() > table_path.size() && key[table_path.size()] == '/');
}

void resolveObjectStorageFromDataLakeMetadata(
    const ObjectInfoPtr & object,
    const std::string & table_location,
    const ObjectStoragePtr & base_storage,
    ExternalStorageCache & external_storages,
    const ContextPtr & context)
{
    auto iceberg_info = std::dynamic_pointer_cast<IcebergDataObjectInfo>(object);
    if (!iceberg_info || iceberg_info->tryGetResolvedStorage())
        return;

    auto metadata_path = iceberg_info->getPathInDataLakeMetadata();
    if (!metadata_path)
        return;

    /// Base-storage tasks already carry the key resolved, and its grant checked, by the coordinator.
    if (auto resolved = tryResolveObjectStorageForPath(
            table_location, *metadata_path, base_storage, external_storages, context, /*path_resolver*/ nullptr);
        resolved && resolved->first != base_storage)
    {
        iceberg_info->setResolvedStorage(resolved->first);
        iceberg_info->relative_path_with_metadata.relative_path = resolved->second;
    }
}

#endif

}
