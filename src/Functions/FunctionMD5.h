#pragma once

#include <base/types.h>

#include <cstddef>

namespace DB
{

/// `halfMD5` of many rows at a time, with the multi-buffer kernel of `MD5`. The arguments are those of the functions in
/// `Common/SipHashStrings.h`, but no padding is needed around `chars`.
void halfMD5Strings(const char * chars, const UInt64 * offsets, size_t num_rows, UInt64 * hashes);
void halfMD5FixedStrings(const char * chars, size_t n, size_t num_rows, UInt64 * hashes);
void halfMD5Combine(UInt64 * hashes, const UInt64 * rhs, size_t num_rows);
void halfMD5CombineWith(UInt64 * hashes, UInt64 rhs, size_t num_rows);

}
