#pragma once

#include <Core/Types.h>

#include <Poco/JSON/Object.h>

#include <optional>

namespace Poco::Util
{
class AbstractConfiguration;
}

namespace DB::Iceberg
{

/// Reading of Iceberg tables with envelope encryption, compatible with `StandardEncryptionManager` of iceberg-java.
///
/// The table master key `encryption.key-id` is in a KMS. Key encryption keys (KEKs) are wrapped by the master key and
/// stored in `encryption-keys` of the table metadata. The key metadata of the manifest list of a snapshot (its `key-id`)
/// is also there, encrypted by a KEK. The manifest list and the manifests are AES GCM streams (AGS1), and the manifest
/// list holds the key metadata of each manifest.
///
/// The KMS is the server configuration: the master keys are the base64 values of
/// `<iceberg_encryption_master_keys><key id="...">...</key></iceberg_encryption_master_keys>`.
/// A KEK must be wrapped with AES GCM under the master key, without AAD, as the in-memory KMS of iceberg-java does.
/// Tables whose KEKs are wrapped by an external KMS (e.g. AWS KMS) are not supported.
///
/// Only reading is supported, and of the metadata only: encrypted data and delete files cannot be read, and the
/// operations that write (e.g. compaction, mutations, expiring snapshots) reject encrypted tables.

/// The serialized `StandardKeyMetadata` of the manifest list of `snapshot`, or nullopt if the manifest list is not encrypted.
std::optional<String> getManifestListKeyMetadata(
    const Poco::JSON::Object::Ptr & metadata, const Poco::JSON::Object::Ptr & snapshot, const Poco::Util::AbstractConfiguration & config);

/// Decrypts the contents of an AES GCM stream file with its serialized `StandardKeyMetadata`.
String decryptAesGcmStream(const String & encrypted, const String & key_metadata, const String & file_path);

}
