#pragma once

#include <Storages/CheckResults.h>
#include <Storages/MergeTree/MergeTreeData.h>


namespace DB
{

/** Verifies the projection parts of a part with a lightweight delete mask against the part's rows for `CHECK TABLE`, and adds
  * the outcome to `result`, the outcome of the other checks of the part.
  *
  * Every projection part which is not broken is calculated again from the parent part twice, once from the rows which exist
  * and once from all rows. A projection part equal to the calculation from all rows, but not to the other one, holds
  * lightweight-deleted rows, as older versions wrote it: it is marked broken, so queries read the parent part instead, and the
  * next mutation or merge rebuilds it. See `checkProjectionContents` in the source file for the details.
  *
  * It runs even if the other checks failed, because they fail for the projection parts they find broken, and the part can have
  * other projection parts with lightweight-deleted rows. The projections which could not be verified are added to the message
  * whether the part passed or failed.
  *
  * The check reads the columns which the projections require from the whole parent part, so it is opt-in, see the setting
  * `check_query_verify_projection_deleted_rows`.
  */
CheckResult addProjectionContentsCheck(const MergeTreeData::DataPartPtr & part, const ContextPtr & context, CheckResult result);

}
