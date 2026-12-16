#pragma once

#include <Common/SipHash.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Processors/Chunk.h>
#include <Core/Block_fwd.h>

namespace DB
{

class WriteBuffer;

/// Computes a single hash value from all columns and rows of the input.
/// With `ignore_order`, each row is hashed on its own and the row hashes are added up modulo 2^128,
/// so the result does not depend on the order of rows (but does depend on how many times each row occurs).
class HashOutputFormat final  : public IOutputFormat
{
public:
    HashOutputFormat(WriteBuffer & out_, SharedHeader header_, bool ignore_order_);
    String getName() const override;

private:
    void consume(Chunk chunk) override;
    void finalizeImpl() override;

    const bool ignore_order;
    SipHash hash;
    UInt128 sum_of_row_hashes = 0;
};

}
