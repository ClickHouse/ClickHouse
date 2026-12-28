#include <Storages/ObjectStorageQueue/ObjectStorageQueueMoveDestinationAccess.h>

#include "config.h"

#include <Access/Common/AccessType.h>
#include <Common/RemoteHostFilter.h>
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureBlobStorageCommon.h>
#include <IO/S3/URI.h>
#include <IO/parseURI.h>

#include <Poco/URI.h>

#include <algorithm>
#include <optional>
#include <string_view>


namespace DB
{

namespace
{

enum class MoveDestinationKind : uint8_t
{
    S3,
    Azure,
};

std::optional<MoveDestinationKind> getMoveDestinationKind(std::string_view name)
{
    /// The prefix is accepted for every queue setting, see `normalizeSetting` in `StorageObjectStorageQueue.cpp`.
    static constexpr std::string_view legacy_prefix = "s3queue_";
    if (name.starts_with(legacy_prefix))
        name.remove_prefix(legacy_prefix.size());

    if (name == "after_processing_move_uri")
        return MoveDestinationKind::S3;
    if (name == "after_processing_move_connection_string" || name == "after_processing_move_container")
        return MoveDestinationKind::Azure;
    return std::nullopt;
}

AccessTypeObjects::Source getAccessSource(MoveDestinationKind kind)
{
    switch (kind)
    {
        case MoveDestinationKind::S3:
            return AccessTypeObjects::Source::S3;
        case MoveDestinationKind::Azure:
            return AccessTypeObjects::Source::AZURE;
    }
}

/// A value that is not a `String` is never empty here: it is checked like a destination that cannot be parsed.
bool isEmptyValue(const Field & value)
{
    return value.getType() == Field::Types::String && value.safeGet<String>().empty();
}

bool changesSourceObjects(const SettingChange & change)
{
    /// `after_processing` other than `keep` modifies the source files.
    return (change.name == "after_processing" || change.name == "s3queue_after_processing")
        && change.value.safeGet<String>() != "keep";
}

/// A table moves files only to the destination of its own storage type, see `ObjectStorageQueuePostProcessor::process`.
AccessRightsElements getMoveDestinationAccess(const SettingsChanges & changes, MoveDestinationKind table_kind, bool own_engine)
{
    const bool sets_destination = std::ranges::any_of(
        changes,
        [&](const SettingChange & change) { return getMoveDestinationKind(change.name) == table_kind && !isEmptyValue(change.value); });
    if (!sets_destination && !(own_engine && std::ranges::any_of(changes, changesSourceObjects)))
        return {};

    /// Unfiltered on purpose: a move has no single destination path to match a filter against.
    /// For `after_processing`, the URL of the table is not known here either.
    /// For S3, the move writes keys built from `after_processing_move_prefix` and the source keys, and uses only
    /// the bucket of the URI, not its key.
    const auto source = getAccessSource(table_kind);
    AccessRightsElements res;
    res.emplace_back(AccessType::WRITE, AccessTypeObjects::toStringSource(source));
    return res;
}

}

AccessRightsElements getS3QueueMoveDestinationAccess(const SettingsChanges & changes, bool own_engine)
{
    return getMoveDestinationAccess(changes, MoveDestinationKind::S3, own_engine);
}

AccessRightsElements getAzureQueueMoveDestinationAccess(const SettingsChanges & changes, bool own_engine)
{
    return getMoveDestinationAccess(changes, MoveDestinationKind::Azure, own_engine);
}

void checkObjectStorageQueueS3MoveDestinationHost(
    const String & move_uri,
    const RemoteHostFilter & filter,
    bool reject_user_info)
{
#if USE_AWS_S3
    if (!move_uri.empty())
        S3::URI(
            move_uri,
            /* allow_archive_path_syntax */ false,
            /* keep_presigned_query_parameters */ true,
            S3UriStyle::AUTO,
            /* validate_bucket_name */ true,
            reject_user_info)
            .checkRemoteHostFilter(filter);
#else
    UNUSED(move_uri, filter, reject_user_info);
#endif
}

bool objectStorageQueueS3MoveDestinationHasUserInfo(const String & move_uri)
{
#if USE_AWS_S3
    if (move_uri.empty())
        return false;
    try
    {
        return S3::URI(
                   move_uri,
                   /* allow_archive_path_syntax */ false,
                   /* keep_presigned_query_parameters */ true,
                   S3UriStyle::AUTO,
                   /* validate_bucket_name */ true,
                   /* reject_user_info */ false)
            .user_info_ignored;
    }
    catch (const Exception &)
    {
        /// A destination that does not parse fails at the move. It must not stop the load of the table.
        return false;
    }
#else
    UNUSED(move_uri);
    return false;
#endif
}

void checkObjectStorageQueueAzureMoveDestinationHost(
    const String & move_connection_string,
    const String & move_container,
    const RemoteHostFilter & filter)
{
#if USE_AZURE_BLOB_STORAGE
    if (!move_connection_string.empty())
    {
        AzureBlobStorage::ConnectionParams connection_params;
        AzureBlobStorage::processURL(move_connection_string, move_container, connection_params.endpoint, connection_params.auth_method);
        filter.checkURL(parseURI(connection_params.getConnectionURLWithoutQuery()));
    }
#else
    UNUSED(move_connection_string, move_container, filter);
#endif
}

}
