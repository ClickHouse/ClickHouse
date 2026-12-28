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

/// The URI that `getClient(endpoint, ...)` uses: its key ends with '/'. See `S3::URI` for `reject_user_info`.
S3::URI getClientURI(const std::string & endpoint, S3UriStyle uri_style, bool reject_user_info = true);

std::unique_ptr<S3::Client> getClient(
    const std::string & endpoint,
    const S3Settings & settings,
    ContextPtr context,
    bool for_disk_s3,
    std::optional<std::string> opt_disk_name = {},
    std::optional<std::function<std::shared_ptr<DataLake::IStorageCredentials>()>> refresh_credentials_callback = std::nullopt,
    bool is_loading_from_existing_metadata = false,
    bool force_anonymous_load_fallback = false,
    bool is_replayed_definition = false);

std::unique_ptr<S3::Client> getClient(
    const S3::URI & url_,
    const S3Settings & settings,
    ContextPtr context,
    bool for_disk_s3,
    std::optional<std::string> opt_disk_name = {},
    std::optional<std::function<std::shared_ptr<DataLake::IStorageCredentials>()>> refresh_credentials_callback = std::nullopt,
    bool is_loading_from_existing_metadata = false,
    bool force_anonymous_load_fallback = false,
    bool is_replayed_definition = false);
}

#endif
