#pragma once

#include <Interpreters/AdaptiveSet/Encoding/FingerprintEncoding.h>
#include <Interpreters/AdaptiveSet/Builders/IAdaptiveSetBuilder.h>
#include <Interpreters/Set.h>


namespace DB
{

/// Creates the builder of a set whose key is one number of 1 or 2 bytes (the methods `key8` and `key16`), a
/// type of at most 65,536 values: each stream sets the bits of its keys in its own bitmap of every value of
/// the type, and the set gets a `FixedHashSet<UInt8>`, a byte for every value, for keys of 1 byte or a
/// `BitmapSet` of every value for keys of 2 bytes. The caller guarantees `canCreateAdaptiveSetBuilder`.
AdaptiveSetBuilderPtr createShortKeySetBuilder(SetPtr set, FingerprintEncoding encoding, size_t num_streams);

}
