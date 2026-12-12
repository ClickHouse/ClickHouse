#pragma once

#include <Access/EnabledRowPolicies.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>

namespace DB
{

class IStorage;

/// SELECT row policies of `storage` combined with those of every storage its rows come from
/// (see IStorage::getUnderlyingStorages). Returns nullptr when no policy applies.
RowPolicyFilterPtr getRowPolicyFilterForStorage(const IStorage & storage, const ContextPtr & context);

/// Same, but nullptr also when the combined filter is always true, i.e. when nothing has to be filtered.
RowPolicyFilterPtr getEffectiveRowPolicyFilter(const IStorage & storage, const ContextPtr & context);

/// Whether reading `storage` with full access can return rows that a SELECT row policy hides from the user of
/// `context`. A storage that returns only its own rows is judged by its policies; any other storage reads tables or
/// servers that cannot be inspected here, so it counts whenever a row policy filters rows of some table for the user.
bool mayExposeRowsHiddenByRowPolicy(const StoragePtr & storage, const ContextPtr & context);

}
