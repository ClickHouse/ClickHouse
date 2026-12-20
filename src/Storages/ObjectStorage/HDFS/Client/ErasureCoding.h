#pragma once

#include <Storages/ObjectStorage/HDFS/Client/Protocol.h>

#include <memory>


/// Erasure coding of HDFS: the data of a file is split into cells of `cell_size` bytes, which go round-robin
/// to `data_units` internal blocks of a block group, and for every stripe of `data_units` cells, `parity_units`
/// parity cells are computed and written to the parity internal blocks.
/// https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HDFSErasureCoding.html

namespace DB::HDFS
{

/// Computes the parity units from the data units, and reconstructs the erased units.
/// The same as `RSRawEncoder`/`RSRawDecoder` and `XORRawEncoder`/`XORRawDecoder` of Hadoop,
/// so the parity is compatible.
class ErasureCoder
{
public:
    virtual ~ErasureCoder() = default;

    /// `data` are `data_units` buffers, `parity` are `parity_units` buffers, all of `size` bytes.
    virtual void encode(const VectorWithMemoryTracking<const UInt8 *> & data, const VectorWithMemoryTracking<UInt8 *> & parity, size_t size) const = 0;

    /// `inputs` are `data_units + parity_units` buffers of `size` bytes, nullptr for the units that are not available.
    /// At least `data_units` of them must be available. Reconstructs the units with the indices `erased` into `outputs`.
    virtual void decode(const VectorWithMemoryTracking<const UInt8 *> & inputs, const VectorWithMemoryTracking<size_t> & erased,
        const VectorWithMemoryTracking<UInt8 *> & outputs, size_t size) const = 0;
};

/// Throws `INCORRECT_DATA` if the dimensions of the policy are invalid.
void checkErasureCodingPolicy(const ErasureCodingPolicy & policy);

/// Creates the coder for a policy: the codecs `rs` and `xor`. Throws `NOT_IMPLEMENTED` for the others (`rs-legacy`).
std::unique_ptr<ErasureCoder> createErasureCoder(const ErasureCodingPolicy & policy);

/// The length of the internal block `index` of a block group with `group_length` bytes of data.
/// The same as `StripedBlockUtil.getInternalBlockLength` in Hadoop.
UInt64 getInternalBlockLength(UInt64 group_length, UInt64 cell_size, UInt64 data_units, UInt64 index);

}
