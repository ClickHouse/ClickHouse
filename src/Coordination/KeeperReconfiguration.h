#pragma once
#include <Coordination/KeeperSnapshotManager.h>
#include <Coordination/RaftServerConfig.h>

namespace DB
{
/// Not only adding/removing servers, but also changing their priorities.
ClusterUpdateActions joiningToClusterUpdates(const ClusterConfigPtr & cfg, std::string_view joining);

ClusterUpdateActions leavingToClusterUpdates(const ClusterConfigPtr & cfg, std::string_view leaving);

/// False if `updates` both change and remove a server, set the priority of server `leader_id` to 0, leave no current participant, or remove the last current participant with a non-zero priority.
bool isValidClusterUpdate(const ClusterConfigPtr & cfg, const ClusterUpdateActions & updates, int64_t leader_id);

String serializeClusterConfig(const ClusterConfigPtr & cfg, const ClusterUpdateActions & updates = {});
}
