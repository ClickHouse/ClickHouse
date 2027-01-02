#pragma once

#include <base/types.h>

namespace DB
{

/// The sizes of a compressed block: of the block in a file, with its checksum and header, and of the data in it.
struct CompressedBlockSizes
{
    UInt32 compressed_size = 0;
    UInt32 decompressed_size = 0;
};

}
