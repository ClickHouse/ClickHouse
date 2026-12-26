#include "config.h"

#if USE_AVRO && USE_PARQUET

#include <Databases/DataLake/S3CredentialsFromNamedCollection.h>
#include <Parsers/ASTAlterNamedCollectionQuery.h>
#include <Parsers/ASTCreateNamedCollectionQuery.h>
#include <Parsers/ASTDropNamedCollectionQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/ObjectStorage/S3/Configuration.h>
#include <base/scope_guard.h>
#include <Common/Exception.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/tests/gtest_global_context.h>

#include <gmock/gmock-matchers.h>
#include <gtest/gtest.h>

namespace DB
{

namespace ErrorCodes
{
extern const int NAMED_COLLECTION_IS_USED;
}

#if USE_AWS_S3
namespace S3AuthSetting
{
extern const S3AuthSettingsString access_key_id;
extern const S3AuthSettingsBool no_sign_request;
extern const S3AuthSettingsSecretString secret_access_key;
extern const S3AuthSettingsSecretString session_token;
}

TEST(DatabaseDataLake, NamedCollectionCredentialsDoNotSelectAnS3Signature)
{
    const auto check = [](const String & access_key_id, const String & secret_access_key, const String & session_token)
    {
        auto create = make_intrusive<ASTCreateNamedCollectionQuery>();
        create->collection_name = "test_datalake_s3_signature";
        create->changes.emplace_back("access_key_id", Field(access_key_id));
        create->changes.emplace_back("secret_access_key", Field(secret_access_key));
        if (!session_token.empty())
            create->changes.emplace_back("session_token", Field(session_token));
        const auto collection = NamedCollectionFromSQL::create(*create);
        ASTs args{make_intrusive<ASTLiteral>("http://localhost:9000/bucket/table/")};
        DataLake::getS3CredentialsFromNamedCollection(*collection, "http://localhost:9000").addCredentialsToEngineArgs(args);

        StorageS3Configuration configuration;
        StorageObjectStorageConfiguration::initialize(configuration, args, getContext().context, /*with_table_structure=*/false);
        const auto & auth = configuration.getAuthSettings();
        EXPECT_FALSE(auth[S3AuthSetting::no_sign_request].value);
        EXPECT_EQ(auth[S3AuthSetting::access_key_id].value, access_key_id);
        EXPECT_EQ(auth[S3AuthSetting::secret_access_key].value, std::string_view(secret_access_key));
        EXPECT_EQ(auth[S3AuthSetting::session_token].value, session_token);
    };

    check("NOSIGN", "Parquet", "");
    check("auto", "test_secret", "");
    check("key", "test_secret", "auto");
}
#endif

TEST(DatabaseDataLake, NamedCollectionSnapshotAfterSessionTokenRotation)
{
    const auto context = getContext().context;
    auto & collections = NamedCollectionFactory::instance();
    const String name = "test_datalake_session_token";
    auto create = make_intrusive<ASTCreateNamedCollectionQuery>();
    create->collection_name = name;
    create->changes.emplace_back("access_key_id", Field("key"));
    create->changes.emplace_back("secret_access_key", Field("secret"));
    create->changes.emplace_back("session_token", Field("old"));
    collections.createFromSQL(*create);
    SCOPE_EXIT({
        auto drop = make_intrusive<ASTDropNamedCollectionQuery>();
        drop->collection_name = name;
        drop->if_exists = true;
        collections.removeFromSQL(*drop, /*check_dependencies=*/false);
    });

    const auto previous = collections.get(name, context);
    ASSERT_TRUE(collections.isCurrent(*previous));
    auto alter = make_intrusive<ASTAlterNamedCollectionQuery>();
    alter->collection_name = name;
    alter->changes.emplace_back("session_token", Field("new"));
    collections.updateFromSQL(*alter);

    const auto current = DataLake::getStorageCredentialsCollection(name);
    EXPECT_FALSE(collections.isCurrent(*previous));
    EXPECT_TRUE(collections.isCurrent(*current));
    const auto credentials = DataLake::getS3CredentialsFromNamedCollection(*current, "s3://bucket");
    EXPECT_EQ(credentials.getSessionToken(), "new");
}

TEST(NamedCollectionFactory, RemoveDatabaseDependencyWithLiveSnapshot)
{
    auto & collections = NamedCollectionFactory::instance();
    const String database_name = "test_datalake_dependency_db";
    const String collection_name = "test_datalake_dependency_keys";

    auto create = make_intrusive<ASTCreateNamedCollectionQuery>();
    create->collection_name = collection_name;
    create->changes.emplace_back("access_key_id", Field("key"));
    create->changes.emplace_back("secret_access_key", Field("secret"));
    auto drop = make_intrusive<ASTDropNamedCollectionQuery>();
    drop->collection_name = collection_name;
    collections.createFromSQL(*create);
    SCOPE_EXIT({
        drop->if_exists = true;
        collections.removeFromSQL(*drop, /*check_dependencies=*/false);
    });
    const auto drop_collection = [&] { collections.removeFromSQL(*drop, /*check_dependencies=*/true); };
    const auto in_use = ::testing::Throws<Exception>(::testing::Property(&Exception::code, ErrorCodes::NAMED_COLLECTION_IS_USED));

    const auto original = collections.addDatabaseDependency(collection_name, database_name);
    EXPECT_THAT(drop_collection, in_use);

    /// A snapshot of `system.databases` can keep the original registration alive after `DETACH`.
    collections.removeDatabaseDependency(original);
    ASSERT_NO_THROW(drop_collection());

    /// Shutting down the old object again must not remove a new registration under the same name.
    collections.createFromSQL(*create);
    auto replacement = collections.addDatabaseDependency(collection_name, database_name);
    collections.removeDatabaseDependency(original);
    EXPECT_THAT(drop_collection, in_use);
    replacement.reset();
    EXPECT_NO_THROW(drop_collection());
}

}

#endif
