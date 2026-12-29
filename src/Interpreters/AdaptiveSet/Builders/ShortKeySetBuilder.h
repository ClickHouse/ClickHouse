#pragma once

#include <Interpreters/AdaptiveSet/Encoding/FingerprintEncoding.h>
#include <Interpreters/AdaptiveSet/Builders/IAdaptiveSetBuilder.h>
#include <Interpreters/Set.h>


namespace DB
{

/// Creates the builder of a set whose key is one number of `Key`, `UInt8` or `UInt16` (the methods `key8` and
/// `key16`), a type of at most 65,536 values: each stream inserts its keys into its own `FixedHashSet`, a byte
/// for every value of the type, and the build merges these tables into the set. The caller guarantees
/// `canCreateAdaptiveSetBuilder`.
template <typename Key>
AdaptiveSetBuilderPtr createShortKeySetBuilder(SetPtr set, FingerprintEncoding encoding, size_t num_streams, size_t max_build_workers);

}
