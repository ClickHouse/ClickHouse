#pragma once

#include "config.h"

#if USE_AWS_S3 && USE_GOOGLE_CLOUD

#include <Storages/ObjectStorage/S3/Configuration.h>
#include <Disks/DiskObjectStorage/ObjectStorages/GCS/gcsSettings.h>

#include <array>
#include <string_view>

namespace DB
{

/// Native Google Cloud Storage configuration for the `gcs` table function and the `GCS` table engine,
/// selected when the `use_native_gcs` setting is enabled.
///
/// It reuses all of StorageS3Configuration's argument parsing (the argument grammar is identical to
/// `s3()`), but reports the GCS object-storage type and builds a native GCSObjectStorage over
/// google-cloud-cpp instead of an S3-compatible S3ObjectStorage.
class StorageGCSConfiguration : public StorageS3Configuration
{
public:
    static constexpr auto type = ObjectStorageType::GCS;
    static constexpr auto type_name = "gcs";

    /// The inherited `S3::URI` parser does not know the virtual-hosted form of the GCS host: with the default
    /// `s3_uri_style = AUTO` it splits `https://bucket-a.storage.googleapis.com/bucket-b/file` as path-style,
    /// taking `bucket-b` as the bucket. The native client always talks to `storage.googleapis.com`, so the
    /// bucket is taken from the host and the key from the whole path, as `parseGCSEndpoint` does for a disk.
    /// This happens before the shared parser validates the bucket, so that a short or long first path
    /// component is not rejected as a bucket name.
    StorageGCSConfiguration()
    {
        recognize_gcs_virtual_hosted_urls = true;
        extra_key_value_argument_names = native_key_value_argument_names;
    }

    ObjectStorageType getType() const override { return type; }
    std::string getTypeName() const override { return type_name; }

    /// The native object storage reads every key from the bucket it was created for, so a fully
    /// qualified path cannot name another bucket. Iceberg paths in another bucket are rejected by
    /// `IcebergPathResolver` instead.
    bool supportsFullyQualifiedPaths() const override { return false; }

    /// GCS bucket names follow other rules than S3 ones: a dotted name may have up to 222 characters.
    void validateNamespace(const String & name) const override { S3::URI::validateGCSBucket(name, {}); }

    ObjectStoragePtr createObjectStorage(
        ContextPtr context, bool is_readonly, CredentialsConfigurationCallback refresh_credentials_callback) override;

    /// A `disk = '...'` setting takes the whole backend from a native GCS disk. The inherited
    /// implementation reads the disk's `S3ObjectStorage`, which a GCS disk is not, so it is replaced
    /// rather than reused.
    void fromDisk(const String & disk_name, ASTs & args, ContextPtr context, bool with_structure) override;

    /// The identity of the data source in the caches keyed without the object generation (the query condition cache, the
    /// row-count cache): it includes the path of the disk's `endpoint_override`, which the URI of this configuration does
    /// not have (see `fromDisk`), because two gateways under the same host can serve different contents for the same
    /// bucket and key.
    [[nodiscard]] String getDataSourceDescriptionForNamespace(const String & object_namespace) const override;

protected:
    /// The inherited parser silently ignores the key-value arguments that only matter to the native
    /// backend (`google_adc_*`, including `google_adc_token_uri`, and `use_environment_credentials`),
    /// most of which named collections do carry.
    /// Read them on top of it, so that the bare-URL form authenticates the same way.
    void fromAST(ASTs & args, ContextPtr context, bool with_structure) override;

private:
    /// The key-value arguments `fromAST` reads, or refuses with its own error, on top of the `s3` ones.
    static constexpr auto native_key_value_argument_names = std::to_array<std::string_view>({
        "access_token", "google_adc_client_id", "google_adc_client_secret", "google_adc_refresh_token", "google_adc_token_uri",
        "google_service_account_key", "service_account_key", "service_account_key_file", "use_environment_credentials"});

    /// Set only by `fromDisk`: the settings of the disk that backs this configuration. They already
    /// carry the endpoint and the credentials, so `createObjectStorage` uses them as they are instead
    /// of translating the `s3(...)` argument grammar.
    std::shared_ptr<const GCSObjectStorageSettings> disk_settings;
    String backing_disk_name;
    /// The `google_adc_token_uri` key-value argument, which has no counterpart in `S3AuthSettings`.
    String google_adc_token_uri;
};

}

#endif
