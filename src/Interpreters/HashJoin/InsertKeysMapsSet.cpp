#include <Interpreters/HashJoin/InsertKeys.h>

namespace DB
{
template BuildResult HashJoinTable::insert<HashJoin::MapsSet>(
    const InsertSettings &,
    const InsertRows &,
    size_t,
    absl::FunctionRef<void(size_t, bool)>,
    absl::FunctionRef<bool(size_t)>,
    const SavedKeys &);
}
