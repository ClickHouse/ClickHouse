#include <Interpreters/HashJoin/InsertKeys.h>

namespace DB
{
template bool HashJoinTable::insertImpl<HashJoin::MapsAsof>(InsertContext &);
}
