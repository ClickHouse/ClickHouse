#include "config.h"

#if USE_SSL

#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromMemory.h>
#include <Storages/ObjectStorage/DataLakes/Common/AvroForIcebergDeserializer.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Encryption.h>

#include <Poco/AutoPtr.h>
#include <Poco/JSON/Parser.h>
#include <Poco/Util/XMLConfiguration.h>

#include <sstream>

using namespace DB;
using namespace DB::Iceberg;

/// A table written by iceberg-java with `StandardEncryptionManager`, from the fixture of
/// https://github.com/apache/iceberg-cpp/pull/1071 (`src/iceberg/test/resources/encryption/table`).
/// The master key `keyA` is `0123456789012345`.

namespace
{

const char * metadata_json = R"({
    "properties": {
        "encryption.key-id": "keyA"
    },
    "encryption-keys": [
        {
            "key-id": "6kMyWaTMFqk5FVecTafB8w==",
            "encrypted-key-metadata": "BA3fkOhBo//37HfxBA1lUEbSrgrv3k06ovUGyi70AINLvvCU9iCUdhwR9lM=",
            "encrypted-by-id": "keyA",
            "properties": {
                "KEY_TIMESTAMP": "1791460593549"
            }
        },
        {
            "key-id": "9Dpe+fdlQ+4lMH5jW0q1YQ==",
            "encrypted-key-metadata": "UTlv697ZHJpwrMe7rfBpOBNsbrSKKZuHLJm2i/V0DiJmtTR3RxxBhYlxxBaDH6K9kpFRZ1YrkRCYLhgrY5pAyvj9KA==",
            "encrypted-by-id": "6kMyWaTMFqk5FVecTafB8w=="
        },
        {
            "key-id": "LU90Mju0jbgvcsbifDCF0A==",
            "encrypted-key-metadata": "2VLA6waTLBagemORlfjUdPRjmo3M3fPei7WkwX/q4S8aEM8CnAW8gllBDpEPXa/70jzMCvlVXkdg5x0CCmzoBKaSkA==",
            "encrypted-by-id": "6kMyWaTMFqk5FVecTafB8w=="
        },
        {
            "key-id": "ZkXVnuHz4Qlemc4wNaI8Eg==",
            "encrypted-key-metadata": "qz9eUQScTKPymZ8tV+csNKXRhBF2hDHU7s0d7+AbbG10T6Zgqc/BVKXfL5FjYJ2KNQdCxpp4CAm3HlXpFbxR5HA+Kw==",
            "encrypted-by-id": "6kMyWaTMFqk5FVecTafB8w=="
        },
        {
            "key-id": "VTWjHxdPbZFKJheX7XsR/Q==",
            "encrypted-key-metadata": "EgZwxa5QZHjIWGAyrWOZiTfZEzOuQ1elzfuKke1DqxTQmGSHUTSNSxE0piZMRisSN/Ijp1EF7jbohWPi9OEr0BuBjQ==",
            "encrypted-by-id": "6kMyWaTMFqk5FVecTafB8w=="
        }
    ]
})";

const char * snapshot_json = R"({"snapshot-id": 564307663132197943, "key-id": "9Dpe+fdlQ+4lMH5jW0q1YQ=="})";

/// An encrypted manifest list.
const unsigned char manifest_list_data[] = {
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wc23-extensions"
#embed "data/encryption/snap-564307663132197943-1-511c33d0-d9b9-4c80-bce0-b6fe4679785b.avro"
#pragma clang diagnostic pop
};

String manifestList()
{
    return String(reinterpret_cast<const char *>(manifest_list_data), sizeof(manifest_list_data));
}

Poco::JSON::Object::Ptr parseObject(const std::string & json)
{
    Poco::JSON::Parser parser;
    return parser.parse(json).extract<Poco::JSON::Object::Ptr>();
}

Poco::AutoPtr<Poco::Util::XMLConfiguration> makeConfig(const std::string & master_key_base64)
{
    std::istringstream xml( // STYLE_CHECK_ALLOW_STD_STRING_STREAM
        "<clickhouse><iceberg_encryption_master_keys><key id=\"keyA\">" + master_key_base64
        + "</key></iceberg_encryption_master_keys></clickhouse>");
    return new Poco::Util::XMLConfiguration(xml);
}

}

TEST(IcebergEncryption, DecryptsJavaManifestList)
{
    auto config = makeConfig("MDEyMzQ1Njc4OTAxMjM0NQ==");
    auto key_metadata = getManifestListKeyMetadata(parseObject(metadata_json), parseObject(snapshot_json), *config);
    ASSERT_TRUE(key_metadata.has_value());

    const String decrypted = decryptAesGcmStream(manifestList(), *key_metadata, "manifest_list.avro");
    EXPECT_EQ(decrypted.substr(0, 4), std::string("Obj\x01", 4));
}

#if USE_AVRO
TEST(IcebergEncryption, ContentRedactsManifestKeys)
{
    /// The rows of a manifest list go to `system.iceberg_metadata_log`, but the manifest keys in `key_metadata` must not.
    auto config = makeConfig("MDEyMzQ1Njc4OTAxMjM0NQ==");
    auto key_metadata = getManifestListKeyMetadata(parseObject(metadata_json), parseObject(snapshot_json), *config);
    ASSERT_TRUE(key_metadata.has_value());

    const auto path = IcebergPathFromMetadata::deserialize("manifest_list.avro");
    AvroForIcebergDeserializer deserializer(
        std::make_unique<ReadBufferFromOwnMemoryFile>(path.serialize(), decryptAesGcmStream(manifestList(), *key_metadata, path.serialize())),
        path,
        FormatSettings{});
    ASSERT_GT(deserializer.rows(), 0);
    ASSERT_TRUE(deserializer.hasPath("key_metadata"));

    for (size_t row = 0; row < deserializer.rows(); ++row)
    {
        const auto manifest_key = deserializer.getValueFromRowByName(row, "key_metadata");
        ASSERT_FALSE(manifest_key.isNull());
        const String content = deserializer.getContent(row);
        EXPECT_NE(content.find(R"("key_metadata":"<redacted>")"), String::npos) << content;
        EXPECT_EQ(content.find(manifest_key.safeGet<String>()), String::npos) << content;
    }
}
#endif

TEST(IcebergEncryption, UnencryptedSnapshot)
{
    auto config = makeConfig("MDEyMzQ1Njc4OTAxMjM0NQ==");
    EXPECT_FALSE(getManifestListKeyMetadata(parseObject(metadata_json), parseObject(R"({"snapshot-id": 1})"), *config).has_value());
}

TEST(IcebergEncryption, WrongMasterKey)
{
    auto config = makeConfig("MTExMTExMTExMTExMTExMQ==");
    EXPECT_THROW(getManifestListKeyMetadata(parseObject(metadata_json), parseObject(snapshot_json), *config), Exception);
}

TEST(IcebergEncryption, TruncatedStream)
{
    auto config = makeConfig("MDEyMzQ1Njc4OTAxMjM0NQ==");
    auto key_metadata = getManifestListKeyMetadata(parseObject(metadata_json), parseObject(snapshot_json), *config);
    ASSERT_TRUE(key_metadata.has_value());

    String truncated = manifestList();
    truncated.pop_back();
    EXPECT_THROW(decryptAesGcmStream(truncated, *key_metadata, "manifest_list.avro"), Exception);
}

#endif
