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

/// Whether a row policy keeps the user of `context` from reading all rows of `storage`: it filters them,
/// or `throw_on_unmatched_row_policies` refuses the user because no row policy of the table is for them.
bool isReadRestrictedByRowPolicies(const IStorage & storage, const ContextPtr & context);

}
