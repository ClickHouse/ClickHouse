#include <gtest/gtest.h>
#include <config.h>

#if USE_AZURE_BLOB_STORAGE

#include <azure/core/http/raw_response.hpp>
#include <azure/core/http/transport.hpp>
#include <azure/core/io/body_stream.hpp>
#include <azure/identity/managed_identity_credential.hpp>
#include <azure/identity/workload_identity_credential.hpp>
#include <azure/storage/blobs/blob_container_client.hpp>
#include <azure/storage/common/storage_exception.hpp>

#define ASSERT_THROW_ERROR_CODE(statement, expected_exception, expected_code, expected_msg)     \
    ASSERT_THROW(                                                                               \
        try                                                                                     \
        {                                                                                       \
            (void)(statement);                                                                  \
        }                                                                                       \
        catch (const expected_exception & e)                                                    \
        {                                                                                       \
            EXPECT_EQ(expected_code, e.code());                                                 \
            EXPECT_NE(e.message().find(expected_msg), std::string::npos);                      \
            throw;                                                                              \
        }                                                                                       \
    , expected_exception)

#include <Storages/ObjectStorage/Azure/Configuration.h>
#include <Interpreters/Context.h>
#include <Parsers/parseQuery.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/TablePropertiesQueriesASTs.h>
#include <Parsers/ASTTablesInSelectQuery.h>

#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Poco/Util/XMLConfiguration.h>
#include <Poco/DOM/DOMParser.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

/// A class which allows to test private methods of NamedCollectionFactory.
class NamedCollectionFactoryFriend : public NamedCollectionFactory
{
public:
    using NamedCollectionFactory::get;
    using NamedCollectionFactory::tryGet;
    using NamedCollectionFactory::exists;
    using NamedCollectionFactory::getAll;

    static NamedCollectionFactoryFriend & instance()
    {
        static NamedCollectionFactoryFriend instance;
        return instance;
    }

    void loadFromConfig(const Poco::Util::AbstractConfiguration & config)
    {
        std::lock_guard lock(mutex);
        NamedCollectionFactory::loadFromConfig(config, lock);
    }
};

class StorageAzureConfigurationFriend : private StorageAzureConfiguration
{
public:
    using StorageAzureConfiguration::getBlobVersionId;
    using StorageAzureConfiguration::setInitializationAsOneLake;

    void fromNamedCollection(const NamedCollection & collection, ContextPtr context) override
    {
        StorageAzureConfiguration::fromNamedCollection(collection, context);
    }

    void fromAST(ASTs & args, ContextPtr context, bool with_structure) override
    {
        StorageAzureConfiguration::fromAST(args, context, with_structure);
    }

    const AzureBlobStorage::ConnectionParams & getConnectionParams()
    {
        return connection_params;
    }

    void addStructureAndFormatToArgsIfNeeded(ASTs & args, const String & structure_, const String & format_, ContextPtr context, bool with_structure) override
    {
        StorageAzureConfiguration::addStructureAndFormatToArgsIfNeeded(args, structure_, format_, context, with_structure);
    }
};

static void loadNamedCollectionConfig(const String & xml)
{
    Poco::XML::DOMParser dom_parser;
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(xml);
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);

    NamedCollectionFactoryFriend::instance().loadFromConfig(*config);
}

TEST(StorageAzureConfiguration, FromNamedCollectionWithExtraCredentials)
{
    std::string xml(R"CONFIG(<clickhouse>
    <named_collections>
        <FromNamedCollectionWithExtraCredentials>
            <container>test_container</container>
            <blob_path>test_blob.csv</blob_path>
            <client_id>test_client_id</client_id>
            <tenant_id>test_tenant_id</tenant_id>
        </FromNamedCollectionWithExtraCredentials>
    </named_collections>
    </clickhouse>)CONFIG");

    loadNamedCollectionConfig(xml);

    StorageAzureConfigurationFriend conf;
    auto collection = NamedCollectionFactoryFriend::instance().get("FromNamedCollectionWithExtraCredentials");
    conf.fromNamedCollection(*collection, Context::getGlobalContextInstance());

    ASSERT_TRUE(std::holds_alternative<std::shared_ptr<Azure::Identity::WorkloadIdentityCredential>>(conf.getConnectionParams().auth_method));
}

TEST(StorageAzureConfiguration, FromNamedCollectionWithAccount)
{
    std::string xml(R"CONFIG(<clickhouse>
    <named_collections>
        <FromNamedCollectionWithAccount>
            <container>test_container</container>
            <blob_path>test_blob.csv</blob_path>
            <account_name>test_account</account_name>
            <account_key>test_key</account_key>
        </FromNamedCollectionWithAccount>
    </named_collections>
    </clickhouse>)CONFIG");

    loadNamedCollectionConfig(xml);

    StorageAzureConfigurationFriend conf;
    auto collection = NamedCollectionFactoryFriend::instance().get("FromNamedCollectionWithAccount");
    conf.fromNamedCollection(*collection, Context::getGlobalContextInstance());

    ASSERT_TRUE(std::holds_alternative<std::shared_ptr<Azure::Storage::StorageSharedKeyCredential>>(conf.getConnectionParams().auth_method));
}

TEST(StorageAzureConfiguration, FromNamedCollectionWithURL)
{
    std::string xml(R"CONFIG(<clickhouse>
    <named_collections>
        <FromNamedCollectionWithURL>
            <container>test_container</container>
            <blob_path>test_blob.csv</blob_path>
            <connection_string>https://azurite1:10000/devstoreaccount1?foo=bar</connection_string>
        </FromNamedCollectionWithURL>
    </named_collections>
    </clickhouse>)CONFIG");

    loadNamedCollectionConfig(xml);

    StorageAzureConfigurationFriend conf;
    auto collection = NamedCollectionFactoryFriend::instance().get("FromNamedCollectionWithURL");
    conf.fromNamedCollection(*collection, Context::getGlobalContextInstance());

    ASSERT_TRUE(std::holds_alternative<std::shared_ptr<Azure::Identity::ManagedIdentityCredential>>(conf.getConnectionParams().auth_method));
}

TEST(StorageAzureConfiguration, FromNamedCollectionWithExtraCredentialsAndAccount)
{
    std::string xml(R"CONFIG(<clickhouse>
    <named_collections>
        <FromNamedCollectionWithExtraCredentialsAndAccount>
            <container>test_container</container>
            <blob_path>test_blob.csv</blob_path>
            <account_name>test_account</account_name>
            <account_key>test_key</account_key>
            <client_id>test_client_id</client_id>
            <tenant_id>test_tenant_id</tenant_id>
        </FromNamedCollectionWithExtraCredentialsAndAccount>
    </named_collections>
    </clickhouse>)CONFIG");

    loadNamedCollectionConfig(xml);

    StorageAzureConfigurationFriend conf;
    auto collection = NamedCollectionFactoryFriend::instance().get("FromNamedCollectionWithExtraCredentialsAndAccount");

    ASSERT_THROW_ERROR_CODE(conf.fromNamedCollection(*collection, Context::getGlobalContextInstance()), Exception, ErrorCodes::BAD_ARGUMENTS, "Choose only one");
}

TEST(StorageAzureConfiguration, FromNamedCollectionWithConnectionStringAndExtraCredentials)
{
    std::string xml(R"CONFIG(<clickhouse>
    <named_collections>
        <FromNamedCollectionWithConnectionStringAndExtraCredentials>
            <container>test_container</container>
            <blob_path>test_blob.csv</blob_path>
            <connection_string>DefaultEndpointsProtocol=https;AccountName=testaccount;AccountKey=dGVzdGtleQ==;EndpointSuffix=core.windows.net</connection_string>
            <client_id>test_client_id</client_id>
            <tenant_id>test_tenant_id</tenant_id>
        </FromNamedCollectionWithConnectionStringAndExtraCredentials>
    </named_collections>
    </clickhouse>)CONFIG");

    loadNamedCollectionConfig(xml);

    StorageAzureConfigurationFriend conf;
    auto collection = NamedCollectionFactoryFriend::instance().get("FromNamedCollectionWithConnectionStringAndExtraCredentials");

    ASSERT_THROW_ERROR_CODE(
        conf.fromNamedCollection(*collection, Context::getGlobalContextInstance()),
        Exception,
        ErrorCodes::BAD_ARGUMENTS,
        "connection_string");
}

TEST(StorageAzureConfiguration, FromNamedCollectionWithPartialExtraCredentials)
{
    std::string xml(R"CONFIG(<clickhouse>
    <named_collections>
        <FromNamedCollectionWithPartialExtraCredentials>
            <container>test_container</container>
            <blob_path>test_blob.csv</blob_path>
            <account_name>test_account</account_name>
            <account_key>test_key</account_key>
            <client_id>test_client_id</client_id>
        </FromNamedCollectionWithPartialExtraCredentials>
    </named_collections>
    </clickhouse>)CONFIG");

    loadNamedCollectionConfig(xml);

    StorageAzureConfigurationFriend conf;
    auto collection = NamedCollectionFactoryFriend::instance().get("FromNamedCollectionWithPartialExtraCredentials");

    ASSERT_THROW_ERROR_CODE(conf.fromNamedCollection(*collection, Context::getGlobalContextInstance()), Exception, ErrorCodes::BAD_ARGUMENTS, "'tenant_id' is missing");
}

// Helper to get engine args from a query string
static ASTs getEngineArgs(const std::string & query)
{
    ParserQuery parser(query.data() + query.size());
    ASTPtr ast = parseQuery(parser, query, 0, 0, 0);
    return ast->as<ASTDescribeQuery>()->table_expression->as<ASTTableExpression>()->table_function->as<ASTFunction>()->arguments->children;
}

TEST(StorageAzureConfiguration, FromASTWithExtraCredentials)
{
    std::string query = "DESCRIBE TABLE azureBlobStorage('https://azurite1:10000/devstoreaccount1', 'test_container', 'test_blob.csv', extra_credentials(client_id='test_client_id', tenant_id='test_tenant_id'))";

    ASTs engine_args = getEngineArgs(query);
    StorageAzureConfigurationFriend conf;
    conf.fromAST(engine_args, Context::getGlobalContextInstance(), false);

    ASSERT_TRUE(std::holds_alternative<std::shared_ptr<Azure::Identity::WorkloadIdentityCredential>>(conf.getConnectionParams().auth_method));
}

/// The engine args are what gets persisted, so explicit IDs must survive parsing (detach/attach, restart).
TEST(StorageAzureConfiguration, FromASTKeepsExtraCredentialsInEngineArgs)
{
    std::string query = "DESCRIBE TABLE azureBlobStorage('https://azurite1:10000/devstoreaccount1', 'test_container', 'test_blob.csv', extra_credentials(client_id='test_client_id', tenant_id='test_tenant_id'))";

    ASTs engine_args = getEngineArgs(query);
    StorageAzureConfigurationFriend conf;
    conf.fromAST(engine_args, Context::getGlobalContextInstance(), false);

    ASSERT_EQ(engine_args.size(), 4u);
    const auto * credentials = engine_args.back()->as<ASTFunction>();
    ASSERT_TRUE(credentials);
    EXPECT_EQ(credentials->name, "extra_credentials");

    /// Parsing the persisted args again still sees the explicit credentials.
    StorageAzureConfigurationFriend reattached;
    reattached.fromAST(engine_args, Context::getGlobalContextInstance(), false);
    const auto & params = reattached.getConnectionParams();
    ASSERT_TRUE(std::holds_alternative<std::shared_ptr<Azure::Identity::WorkloadIdentityCredential>>(params.auth_method));
}

class UnauthorizedStorageTransport : public Azure::Core::Http::HttpTransport
{
public:
    std::unique_ptr<Azure::Core::Http::RawResponse> Send(Azure::Core::Http::Request &, const Azure::Core::Context &) override
    {
        static constexpr uint8_t empty_body[1] = {};
        auto response = std::make_unique<Azure::Core::Http::RawResponse>(
            1, 1, Azure::Core::Http::HttpStatusCode::Unauthorized, "InvalidAuthenticationInfo");
        response->SetHeader("Content-Length", "0");
        response->SetHeader("x-ms-error-code", "InvalidAuthenticationInfo");
        response->SetBodyStream(std::make_unique<Azure::Core::IO::MemoryBodyStream>(empty_body, 0));
        return response;
    }
};

TEST(StorageAzureConfiguration, OneLakeTableReportsATokenThatTheStorageRefuses)
{
    std::vector<std::string> refused_tokens;
    StorageAzureConfigurationFriend conf;
    conf.setInitializationAsOneLake(
        "",
        [](const auto &, const auto &) { return std::pair{SecretString("token-1"), std::chrono::system_clock::now() + std::chrono::hours(1)}; },
        [&](std::string_view refused_token) { refused_tokens.emplace_back(refused_token); },
        /* use_blob_endpoint */ true);
    ASTs engine_args{make_intrusive<ASTLiteral>(String("abfss://ws@onelake.dfs.fabric.microsoft.com/lh.Lakehouse/Tables/ns/t1"))};
    conf.fromAST(engine_args, Context::getGlobalContextInstance(), false);

    const auto & params = conf.getConnectionParams();
    auto client_options = params.client_options;
    client_options.Retry.MaxRetries = 0;
    client_options.Transport.Transport = std::make_shared<UnauthorizedStorageTransport>();
    const Azure::Storage::Blobs::BlobContainerClient client(
        "https://onelake.blob.fabric.microsoft.com/ws",
        std::get<std::shared_ptr<AzureBlobStorage::TokenProviderCredential>>(params.auth_method),
        client_options);

    EXPECT_THROW(client.GetBlobClient("t1").GetProperties(), Azure::Storage::StorageException);
    EXPECT_EQ(refused_tokens, std::vector<std::string>{"token-1"});
}

TEST(StorageAzureConfiguration, FromASTWithAccount)
{
    std::string query = "DESCRIBE TABLE azureBlobStorage('https://azurite1:10000/devstoreaccount1', 'test_container', 'test_blob.csv', 'account_name', 'account_key')";

    ASTs engine_args = getEngineArgs(query);
    StorageAzureConfigurationFriend conf;
    conf.fromAST(engine_args, Context::getGlobalContextInstance(), false);

    ASSERT_TRUE(std::holds_alternative<std::shared_ptr<Azure::Storage::StorageSharedKeyCredential>>(conf.getConnectionParams().auth_method));
}

TEST(StorageAzureConfiguration, FromASTWithURL)
{
    std::string query = "DESCRIBE TABLE azureBlobStorage('https://azurite1:10000/devstoreaccount1?foo=bar', 'test_container', 'test_blob.csv')";

    ASTs engine_args = getEngineArgs(query);
    StorageAzureConfigurationFriend conf;
    conf.fromAST(engine_args, Context::getGlobalContextInstance(), false);

    ASSERT_TRUE(std::holds_alternative<std::shared_ptr<Azure::Identity::ManagedIdentityCredential>>(conf.getConnectionParams().auth_method));
}

TEST(StorageAzureConfiguration, FromASTWithVersionId)
{
    std::string query = "DESCRIBE TABLE azureBlobStorage('https://azurite1:10000/devstoreaccount1', 'test_container', 'test_blob.csv', 'account_name', 'account_key', version_id = '2026-11-23T10:00:00.1234567Z')";

    ASTs engine_args = getEngineArgs(query);
    StorageAzureConfigurationFriend conf;
    conf.fromAST(engine_args, Context::getGlobalContextInstance(), false);

    EXPECT_EQ(conf.getBlobVersionId(), "2026-11-23T10:00:00.1234567Z");
}

TEST(StorageAzureConfiguration, FromASTWithoutVersionId)
{
    std::string query = "DESCRIBE TABLE azureBlobStorage('https://azurite1:10000/devstoreaccount1', 'test_container', 'test_blob.csv', 'account_name', 'account_key')";

    ASTs engine_args = getEngineArgs(query);
    StorageAzureConfigurationFriend conf;
    conf.fromAST(engine_args, Context::getGlobalContextInstance(), false);

    EXPECT_TRUE(conf.getBlobVersionId().empty());
}

TEST(StorageAzureConfiguration, FromASTWithExtraCredentialsAndAccount)
{
    std::string query = "DESCRIBE TABLE azureBlobStorage('https://azurite1:10000/devstoreaccount1', 'test_container', 'test_blob.csv', 'account_name', 'account_key', extra_credentials(client_id='test_client_id', tenant_id='test_tenant_id'))";

    ASTs engine_args = getEngineArgs(query);
    StorageAzureConfigurationFriend conf;

    ASSERT_THROW_ERROR_CODE(conf.fromAST(engine_args, Context::getGlobalContextInstance(), false), Exception, ErrorCodes::BAD_ARGUMENTS, "Choose only one");
}

TEST(StorageAzureConfiguration, FromASTWithPartialExtraCredentials)
{
    std::string query = "DESCRIBE TABLE azureBlobStorage('https://azurite1:10000/devstoreaccount1', 'test_container', 'test_blob.csv', 'account_name', 'account_key', extra_credentials(tenant_id='test_tenant_id'))";

    ASTs engine_args = getEngineArgs(query);
    StorageAzureConfigurationFriend conf;

    ASSERT_THROW_ERROR_CODE(conf.fromAST(engine_args, Context::getGlobalContextInstance(), false), Exception, ErrorCodes::BAD_ARGUMENTS, "'client_id' is missing");
}

/// Regression coverage for STID 4283-5f31. The arg-count guard inside
/// `addStructureAndFormatToArgsIfNeededAzure` previously threw `LOGICAL_ERROR`, which aborts in
/// debug builds. These tests call the changed helper directly so that reverting it back to
/// `LOGICAL_ERROR` would fail here. The CREATE TABLE / table-function paths in the stateless test
/// are rejected earlier by `fromAST`, so they do not guard this helper.
TEST(StorageAzureConfiguration, AddStructureAndFormatTooFewArgs)
{
    /// Single argument is the `DeltaLakeAzure(<arg>)` "lightweight loading" shape that reaches the
    /// helper (it is not a named collection, so the arg-count branch runs).
    std::string query = "DESCRIBE TABLE azureBlobStorage('https://azurite1:10000/devstoreaccount1')";

    ASTs engine_args = getEngineArgs(query);
    StorageAzureConfigurationFriend conf;

    ASSERT_THROW_ERROR_CODE(
        conf.addStructureAndFormatToArgsIfNeeded(engine_args, "", "Parquet", Context::getGlobalContextInstance(), /*with_structure=*/false),
        Exception,
        ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
        "Expected 3 to");
}

TEST(StorageAzureConfiguration, AddStructureAndFormatTooManyArgs)
{
    std::string query = "DESCRIBE TABLE azureBlobStorage('a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k')";

    ASTs engine_args = getEngineArgs(query);
    StorageAzureConfigurationFriend conf;

    ASSERT_THROW_ERROR_CODE(
        conf.addStructureAndFormatToArgsIfNeeded(engine_args, "", "Parquet", Context::getGlobalContextInstance(), /*with_structure=*/false),
        Exception,
        ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
        "Expected 3 to");
}

/// Distributed query preparation rewrites the args; extra_credentials must be skipped and kept.
TEST(StorageAzureConfiguration, AddStructureAndFormatKeepsExtraCredentials)
{
    std::string query = "DESCRIBE TABLE azureBlobStorage('https://azurite1:10000/devstoreaccount1', 'test_container', 'test_blob.csv', extra_credentials(client_id='test_client_id', tenant_id='test_tenant_id'))";

    ASTs engine_args = getEngineArgs(query);
    StorageAzureConfigurationFriend conf;
    conf.addStructureAndFormatToArgsIfNeeded(engine_args, "a Int32", "Parquet", Context::getGlobalContextInstance(), /*with_structure=*/true);

    /// (url, container, blobpath, format, compression, structure, extra_credentials)
    ASSERT_EQ(engine_args.size(), 7u);
    EXPECT_EQ(engine_args[3]->as<ASTLiteral>()->value.safeGet<String>(), "Parquet");
    EXPECT_EQ(engine_args[5]->as<ASTLiteral>()->value.safeGet<String>(), "a Int32");
    const auto * credentials = engine_args.back()->as<ASTFunction>();
    ASSERT_TRUE(credentials);
    EXPECT_EQ(credentials->name, "extra_credentials");
}

TEST(StorageAzureConfiguration, AddStructureAndFormatKeepsKeyValueArgumentsAndExtraCredentials)
{
    std::string query = "DESCRIBE TABLE azureBlobStorage('https://azurite1:10000/devstoreaccount1', 'test_container', 'test_blob.csv', extra_credentials(client_id='test_client_id', tenant_id='test_tenant_id'), partition_strategy = 'none')";

    ASTs engine_args = getEngineArgs(query);
    StorageAzureConfigurationFriend conf;
    conf.addStructureAndFormatToArgsIfNeeded(engine_args, "a Int32", "Parquet", Context::getGlobalContextInstance(), /*with_structure=*/true);

    /// (url, container, blobpath, format, compression, structure, partition_strategy = 'none', extra_credentials)
    ASSERT_EQ(engine_args.size(), 8u);
    EXPECT_EQ(engine_args[5]->as<ASTLiteral>()->value.safeGet<String>(), "a Int32");
    EXPECT_EQ(engine_args[6]->formatWithSecretsOneLine(), "partition_strategy = 'none'");
    const auto * credentials = engine_args[7]->as<ASTFunction>();
    ASSERT_TRUE(credentials);
    EXPECT_EQ(credentials->name, "extra_credentials");
}

/// delta-kernel builds its credentials from the shared connection parameters, whose `forbid_implicit_credentials`
/// a concurrent opted-in session may have cleared, so the check must refuse a restricted session regardless.
TEST(StorageAzureConfiguration, ServerIdentityCheckIgnoresSharedFlag)
{
    AzureBlobStorage::ConnectionParams params;
    params.endpoint.storage_account_url = "https://testaccount.blob.core.windows.net";
    params.endpoint.container_name = "testcontainer";
    params.auth_method = std::make_shared<Azure::Identity::WorkloadIdentityCredential>(Azure::Identity::WorkloadIdentityCredentialOptions{});
    params.follows_session_restriction = true;
    params.forbid_implicit_credentials = false;

    ASSERT_THROW_ERROR_CODE(
        params.checkSessionMayUseServerIdentityIgnoringSharedFlag(/*restrict_server_credentials=*/ true),
        Exception,
        ErrorCodes::ACCESS_DENIED,
        "server's own identity");
    ASSERT_NO_THROW(params.checkSessionMayUseServerIdentityIgnoringSharedFlag(/*restrict_server_credentials=*/ false));

    /// A disk, or a table on a disk, takes its configuration from the server and is not checked.
    params.follows_session_restriction = false;
    ASSERT_NO_THROW(params.checkSessionMayUseServerIdentityIgnoringSharedFlag(/*restrict_server_credentials=*/ true));
}

}

#endif
