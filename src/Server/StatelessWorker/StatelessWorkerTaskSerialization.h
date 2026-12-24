#pragma once

namespace DB
{

struct DistributedQueryTaskBatch;
class WriteBuffer;
class ReadBuffer;

void serializeTaskBatch(const DistributedQueryTaskBatch & batch, WriteBuffer & out);
/// Rejects a batch of an unsupported version or with more stages or tasks than a real one has.
void deserializeTaskBatch(DistributedQueryTaskBatch & batch, ReadBuffer & in);

}
