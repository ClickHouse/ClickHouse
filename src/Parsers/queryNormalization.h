#pragma once

#include <base/types.h>
#include <base/sanitizer_defs.h>
#include <Common/PODArray.h>
#include <Common/SetWithMemoryTracking.h>


namespace DB
{

struct HighlightedRange;

UInt64 normalizedQueryHash(const char * begin, const char * end, bool keep_names);
UInt64 normalizedQueryHash(const String & query, bool keep_names);
/// Sums the per-token hashes, so it wraps by design - and the attribute has to be here rather than
/// on the out-of-line definition, where it would be silently ignored.
UInt64 NO_SANITIZE_UNSIGNED_OVERFLOW normalizedQueryHashUnordered(const char * begin, const char * end);
void normalizeQueryToPODArray(const char * begin, const char * end, PaddedPODArray<UInt8> & res_data, bool keep_names);

/// Appends the text to `res_data` with the identifiers replaced by `id1`, `id2`, and so on, in order of appearance.
/// `highlights` are the ranges collected by the parser, see `Expected`. They tell an identifier from a keyword, a function, etc.
/// A word outside of these ranges is an identifier unless it is a keyword or is followed by an opening bracket.
void renameIdentifiers(
    const char * begin, const char * end, const SetWithMemoryTracking<HighlightedRange> & highlights, PaddedPODArray<UInt8> & res_data);

}
