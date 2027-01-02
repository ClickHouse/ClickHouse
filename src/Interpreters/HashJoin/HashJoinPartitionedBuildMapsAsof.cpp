#include <Interpreters/HashJoin/HashJoinPartitionedBuildImpl.h>

namespace DB::JoinPartitionedBuild
{
template Result BuildTask::runWithMaps<HashJoin::MapsAsof>();
}
