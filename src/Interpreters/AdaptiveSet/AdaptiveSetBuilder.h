#pragma once

#include <Interpreters/AdaptiveSet/Builders/IAdaptiveSetBuilder.h>
#include <Interpreters/Set.h>


namespace DB
{

/// Whether `createAdaptiveSetBuilder` can build `set`. The caller guarantees that `set` has its header, knows
/// whether it keeps explicit elements, and has no keys yet. The adaptive build applies to fixed-size
/// keys of 4 to 32 bytes in the `throw` overflow mode.
bool canCreateAdaptiveSetBuilder(const Set & set);

/// Creates the builder of the keys of `set` for `num_streams` streams, in which at most `max_build_workers`
/// threads do the work of a stage. The caller guarantees `canCreateAdaptiveSetBuilder`.
AdaptiveSetBuilderPtr createAdaptiveSetBuilder(SetPtr set, size_t num_streams, size_t max_build_workers);

}
