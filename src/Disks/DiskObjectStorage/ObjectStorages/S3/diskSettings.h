#pragma once

#include "config.h"

#if USE_AWS_S3

#include <Poco/Util/AbstractConfiguration.h>
#include <Interpreters/Context_fwd.h>
#include <IO/S3Settings.h>

#include <IO/S3/Client.h>
#include <Databases/DataLake/StorageCredentials.h>
#include <Parsers/StorageID.h>

namespace DB
{

std::unique_ptr<S3::Client> getClient(
    const std::string & endpoint,
    const S3Settings & settings,
    ContextPtr context,
    bool for_disk_s3,
    std::optional<std::string> opt_disk_name = {},
    std::optional<std::function<std::shared_ptr<DataLake::IStorageCredentials>()>> refresh_credentials_callback = std::nullopt,
    bool is_loading_from_existing_metadata = false,
    bool force_anonymous_load_fallback = false,
    bool is_replayed_definition = false,
    std::shared_ptr<Aws::Auth::AWSCredentialsProvider> credentials_provider = nullptr);

std::unique_ptr<S3::Client> getClient(
    const S3::URI & url_,
    const S3Settings & settings,
    ContextPtr context,
    bool for_disk_s3,
    std::optional<std::string> opt_disk_name = {},
    std::optional<std::function<std::shared_ptr<DataLake::IStorageCredentials>()>> refresh_credentials_callback = std::nullopt,
    bool is_loading_from_existing_metadata = false,
    bool force_anonymous_load_fallback = false,
    bool is_replayed_definition = false,
    std::shared_ptr<Aws::Auth::AWSCredentialsProvider> credentials_provider = nullptr);
}

#endif
