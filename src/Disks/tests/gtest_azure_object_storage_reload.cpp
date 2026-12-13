#include "config.h"

#if USE_AZURE_BLOB_STORAGE

#include <memory>
#include <sstream>

#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureBlobStorageCommon.h>
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureObjectStorage.h>
#include <Common/tests/gtest_global_context.h>

#include <Poco/AutoPtr.h>
#include <Poco/Util/XMLConfiguration.h>

#include <azure/storage/blobs/blob_container_client.hpp>

#include <gtest/gtest.h>

/// A config reload can point the client of an Azure disk at another endpoint. The location the storage
/// reports must follow the client: backups compare it with the location a snapshot recorded to decide
/// whether the client of the disk reaches the objects of the snapshot.
TEST(AzureObjectStorageReload, LocationFollowsTheRebuiltClient)
{
    DB::AzureBlobStorage::ConnectionParams params;
    params.endpoint.storage_account_url = "http://a.invalid:10000";
    params.endpoint.account_name = "acct";
    params.endpoint.container_name = "conta";

    DB::AzureObjectStorage storage(
        "azure",
        std::make_unique<DB::AzureBlobStorage::ContainerClient>(
            Azure::Storage::Blobs::BlobContainerClient("http://a.invalid:10000/acct/conta"), /* blob_prefix */ ""),
        std::make_unique<DB::AzureBlobStorage::RequestSettings>(),
        params,
        /* object_namespace */ "conta",
        /* description */ "http://a.invalid:10000/acct",
        /* common_key_prefix */ "");

    std::istringstream xml(R"(<clickhouse><disk>
        <endpoint>http://b.invalid:10000/acct/contb/pfx</endpoint>
        <account_name>acct</account_name>
        <account_key>a2V5</account_key>
    </disk></clickhouse>)");
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config(new Poco::Util::XMLConfiguration(xml));

    storage.applyNewSettings(
        *config, "disk", getContext().context,
        DB::IObjectStorage::ApplyNewSettingsOptions{.allow_client_change = true, .force_client_rebuild = true});

    EXPECT_EQ(storage.getDescription(), "http://b.invalid:10000/acct");
    EXPECT_EQ(storage.getObjectsNamespace(), "contb/pfx");
    EXPECT_EQ(storage.getRootPrefix(), "contb/pfx");
    const auto source = storage.getClientAndNamespace();
    EXPECT_EQ(source.objects_namespace, "contb/pfx");
    EXPECT_EQ(source.client->GetBlobClient("k").GetUrl(), "http://b.invalid:10000/acct/contb/pfx/k");
}

#endif
