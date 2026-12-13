#pragma once

#include <Access/EnabledRowPolicies.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

class IStorage;

/// SELECT row policies of `storage` combined with those of every storage its rows come from
/// (see IStorage::getUnderlyingStorages). Returns nullptr when no policy applies.
RowPolicyFilterPtr getRowPolicyFilterForStorage(const IStorage & storage, const ContextPtr & context);

/// Same, but nullptr also when the combined filter is always true, i.e. when nothing has to be filtered.
RowPolicyFilterPtr getEffectiveRowPolicyFilter(const IStorage & storage, const ContextPtr & context);

/// A copy of `context` that does not see the reader's external and temporary tables and whose current database is `database`;
/// keep it alive as long as the plan using it.
ContextMutablePtr makeContextForRowPolicyFilter(const ContextPtr & context, const String & database);

}
