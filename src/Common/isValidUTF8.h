#pragma once

#include <base/types.h>

namespace DB::UTF8
{

UInt8 isValidUTF8(const UInt8 * data, UInt64 len);

/// The offset of the first ill-formed sequence, or `len` if `data` is valid UTF-8. The bytes before it are valid UTF-8.
size_t validPrefixSize(const UInt8 * data, size_t len);

/// The same, but reads the 3 bytes before `data` and up to 63 bytes after `data + len`, which `PaddedPODArray` allows.
size_t validPrefixSizePadded(const UInt8 * data, size_t len);

bool isASCII(const UInt8 * data, size_t len);

/// Whether each row of a `String` column, given its `offsets` (with `offsets[-1] == 0`), or of a `FixedString(n)` column
/// if `offsets` is null, is valid UTF-8. Reads up to 63 bytes after the last row, which the padding of `PaddedPODArray`
/// allows.
void isValidUTF8Rows(const UInt8 * chars, const UInt64 * offsets, size_t n, size_t count, UInt8 * res);

/// The same for a `String` column, which also copies the rows before the first invalid one to `dst`, the place of the
/// first row. Writes at most `offsets[count - 1] - offsets[-1]` bytes there.
void isValidUTF8RowsCopy(const UInt8 * chars, const UInt64 * offsets, size_t count, UInt8 * res, UInt8 * dst);

/// Whether each row of a `String` column, given its `offsets` (with `offsets[-1] == 0`), or of a `FixedString(n)` column
/// if `offsets` is null, is ASCII. Reads up to 63 bytes after the last row, which the padding of `PaddedPODArray` allows.
void isASCIIRows(const UInt8 * chars, const UInt64 * offsets, size_t n, size_t count, UInt8 * res);

}
