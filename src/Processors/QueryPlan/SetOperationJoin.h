#pragma once

#include <Core/Block_fwd.h>
#include <Core/Joins.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context_fwd.h>

#include <memory>

namespace DB
{

class JoinStepLogical;

/// Renames the columns of an arm of a set operation by position: the join addresses them by name, and an arm can repeat a name.
ActionsDAG makeSetOperationArmRenaming(const Block & arm_header, size_t arm);

/// Rewrites a set operation as a join on all columns with `<=>`, which matches `NULL` with `NULL` like the set operation does.
/// The join outputs the columns of the left arm.
std::unique_ptr<JoinStepLogical> makeSetOperationJoin(
    JoinSetOperation operation, const SharedHeader & left_header, const SharedHeader & right_header, const ContextPtr & context);

}
