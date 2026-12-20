#include <Interpreters/HashJoin/HashJoinPartitionedBuildImpl.h>

namespace DB::JoinPartitionedBuild
{
template BuildResult BuildTask::run<HashJoin::MapsAsof>();
}
