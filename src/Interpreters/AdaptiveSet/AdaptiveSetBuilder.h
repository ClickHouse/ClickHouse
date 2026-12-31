#pragma once

#include <Interpreters/AdaptiveSet/Builders/IAdaptiveSetBuilder.h>
#include <Interpreters/Set.h>


namespace DB
{

/// Whether `createAdaptiveSetBuilder` can build `set`. The caller guarantees that `set` has its header, knows
/// whether it keeps explicit elements, and has no keys yet. The adaptive build needs:
/// - the overflow mode `throw` for the size limits;
/// - fingerprints that decode into the keys when the set keeps explicit elements (see
///   `Set::finishWithAdaptiveSet`).
bool canCreateAdaptiveSetBuilder(const Set & set);

/// Creates the builder of the keys of `set` for `num_streams` streams, in which at most `max_build_workers`
/// threads do the work of a stage. Keys of 1 or 2 bytes get the builder of `createShortKeySetBuilder`.
/// The caller has configured spilling on the empty set and guarantees `canCreateAdaptiveSetBuilder`.
AdaptiveSetBuilderPtr createAdaptiveSetBuilder(SetPtr set, size_t num_streams, size_t max_build_workers);

}
