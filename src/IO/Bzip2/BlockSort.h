#pragma once

#include <base/types.h>

#include <cstddef>


namespace DB::Bzip2
{

/// The number of elements of the workspace of `blockSort` for a block of the given size.
constexpr size_t blockSortWorkspaceSize(size_t size)
{
    return size + size / 2 + 64;
}

/** The Burrows-Wheeler transform of a block: the last column of the matrix of all rotations of the block in sorted order.
  *
  * The block is changed (it is rotated). The last column is written as bytes to the workspace after its first `size` elements.
  * Returns the number of the row of the block itself in the sorted matrix.
  * If the block is a repetition of a shorter string, there are several such rows, and the last one is returned.
  *
  * The size has to be from 1 to 2^30.
  */
UInt32 blockSort(UInt8 * block, UInt32 size, Int32 * workspace);

}
