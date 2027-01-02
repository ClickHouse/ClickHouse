#pragma once

#include <Access/EnabledRowPolicies.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

class IStorage;
struct StorageID;

/// SELECT row policies of `storage` combined with those of every storage its rows come from
/// (see IStorage::getUnderlyingStorages). Returns nullptr when no policy applies.
RowPolicyFilterPtr getRowPolicyFilterForStorage(const IStorage & storage, const ContextPtr & context, RowPolicyFilterPtr * own_filter = nullptr);

/// Same, but the policies of `storage` itself are looked up by `storage_id`, not by its current name:
/// `EXCHANGE TABLES` or `RENAME TABLE` can rename the storage while a query reads it.
RowPolicyFilterPtr getRowPolicyFilterForStorage(
    const IStorage & storage, const StorageID & storage_id, const ContextPtr & context, RowPolicyFilterPtr * own_filter = nullptr);

/// Same, but nullptr also when the combined filter is always true, i.e. when nothing has to be filtered.
/// If `own_filter` is set, it receives the policies of `storage` itself exactly as they were combined into
/// the result (policies can change concurrently, so a second lookup may return different ones).
RowPolicyFilterPtr getEffectiveRowPolicyFilter(const IStorage & storage, const ContextPtr & context, RowPolicyFilterPtr * own_filter = nullptr);
RowPolicyFilterPtr getEffectiveRowPolicyFilter(
    const IStorage & storage, const StorageID & storage_id, const ContextPtr & context, RowPolicyFilterPtr * own_filter = nullptr);

/// Whether a row policy keeps the user of `context` from reading all rows of `storage`, looked up by `storage_id`: it filters them,
/// or `throw_on_unmatched_row_policies` refuses the user because no row policy of the table is for them.
bool isReadRestrictedByRowPolicies(const IStorage & storage, const StorageID & storage_id, const ContextPtr & context);

/// The context to analyze a row policy filter in: its names are read as written, whatever the settings of the reader.
/// The plan that uses the filter must own it (`QueryPlan::addInterpreterContext`): functions keep their context weakly.
ContextPtr makeContextForRowPolicyFilter(const ContextPtr & context);

}
