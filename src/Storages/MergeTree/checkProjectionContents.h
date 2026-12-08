#pragma once

#include <Storages/CheckResults.h>
#include <Storages/MergeTree/MergeTreeData.h>


namespace DB
{

struct ProjectionContentsCheckResult
{
    /// The projections whose parts do not match their parent part. Not empty means that the check failed.
    String error;
    /// The projections whose parts could not be verified, see `checkProjectionContents`.
    String note;
};

/** Verifies the projection parts of a part with a lightweight delete mask against the part's rows.
  *
  * Every projection part which is not broken is calculated again from the parent part twice, once from the rows
  * which exist and once from all rows, and the three results are compared as sets of rows (an aggregate
  * projection is compared by its finalized values for each key). A projection part equal to the calculation
  * from the rows which exist is correct. A projection part equal to the calculation from all rows, but not to
  * the other one, holds lightweight-deleted rows, as older versions wrote it: it is marked broken, so queries
  * read the parent part instead and `MATERIALIZE PROJECTION` rebuilds it. A normal projection part equal to
  * neither is reported as an error. An aggregate projection part equal to neither is reported as a note, because
  * its states can legitimately differ (for example, floating-point sums in a different order, or the functions
  * which sample their input). A projection part which this check marked broken before is reported again, until a mutation
  * or a merge rebuilds it.
  *
  * The check reads the columns which the projections require from the whole parent part, so it is opt-in,
  * see the setting `check_query_verify_projection_deleted_rows`.
  */
ProjectionContentsCheckResult checkProjectionContents(const MergeTreeData::DataPartPtr & part, const ContextPtr & context);

/// Runs `checkProjectionContents` for `CHECK TABLE` and adds its outcome to `result`, the outcome of the other checks of the part.
/// It runs even if the other checks failed, because they fail for the projection parts they find broken, and the part can have
/// other projection parts with lightweight-deleted rows. The projections which could not be verified are added to the message
/// whether the part passed or failed.
CheckResult addProjectionContentsCheck(const MergeTreeData::DataPartPtr & part, const ContextPtr & context, CheckResult result);

}
