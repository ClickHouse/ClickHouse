#pragma once

#include <Access/EnabledRowPolicies.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

class IStorage;
struct StorageID;

/// SELECT row policies of `storage` combined with those of every storage its rows come from
/// (see IStorage::getUnderlyingStorages). Returns nullptr when no policy applies.
RowPolicyFilterPtr getRowPolicyFilterForStorage(const IStorage & storage, const ContextPtr & context);

/// Same, but the policies of `storage` itself are looked up by `storage_id`, not by its current name:
/// `EXCHANGE TABLES` or `RENAME TABLE` can rename the storage while a query reads it.
RowPolicyFilterPtr getRowPolicyFilterForStorage(const IStorage & storage, const StorageID & storage_id, const ContextPtr & context);

/// Same, but nullptr also when the combined filter is always true, i.e. when nothing has to be filtered.
RowPolicyFilterPtr getEffectiveRowPolicyFilter(const IStorage & storage, const ContextPtr & context);
RowPolicyFilterPtr getEffectiveRowPolicyFilter(const IStorage & storage, const StorageID & storage_id, const ContextPtr & context);

}
