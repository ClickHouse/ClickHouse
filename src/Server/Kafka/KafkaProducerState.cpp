#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Server/Kafka/KafkaProducerState.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>

namespace DB
{
namespace
{
/// Sequences wrap around to zero.
Int32 nextSequence(const KafkaProducerState::Batch & batch)
{
    return static_cast<Int32>((static_cast<Int64>(batch.sequence) + batch.count) % (1LL << 31));
}
}

KafkaProducerState::Verdict KafkaProducerState::check(Int16 batch_epoch, Int32 sequence, Int32 count) const
{
    if (batch_epoch < epoch)
        return {Kafka::BrokerError::INVALID_PRODUCER_EPOCH, {}};
    /// The state can have expired. Accepting any sequence could hide a missing batch, and with this error clients start over.
    if (version < 0 && batches.empty() && sequence != 0)
        return {Kafka::BrokerError::UNKNOWN_PRODUCER_ID, {}};
    if (batch_epoch > epoch)
        return {sequence == 0 ? Kafka::BrokerError::NONE : Kafka::BrokerError::OUT_OF_ORDER_SEQUENCE_NUMBER, {}};
    for (const auto & batch : batches)
        if (batch.sequence == sequence && batch.count == count)
            return {Kafka::BrokerError::NONE, batch};
    if (sequence == next)
        return {};
    /// The distance is modulo 2^31, so the smaller half of it is ahead.
    const auto ahead = (static_cast<Int64>(sequence) - next + (1LL << 31)) % (1LL << 31);
    return {ahead < (1LL << 30) ? Kafka::BrokerError::OUT_OF_ORDER_SEQUENCE_NUMBER : Kafka::BrokerError::DUPLICATE_SEQUENCE_NUMBER, {}};
}

void KafkaProducerState::add(Int16 batch_epoch, Int32 sequence, Int32 count, Int64 relative_offset)
{
    if (batch_epoch != epoch)
        batches.clear();
    epoch = batch_epoch;
    if (batches.size() == max_batches)
        batches.erase(batches.begin());
    batches.push_back({sequence, count, relative_offset, true});
    next = nextSequence(batches.back());
}

void KafkaProducerState::withdrawFrom(size_t index)
{
    next = batches[index].sequence;
    batches.resize(index);
}

void KafkaProducerState::commit(Int64 block_offset)
{
    for (auto & batch : batches)
        if (std::exchange(batch.is_new, false))
            batch.offset += block_offset;
    ++version;
}

String KafkaProducerState::serialize(Int64 block_offset) const
{
    WriteBufferFromOwnString out;
    out << "1 " << epoch;
    for (const auto & batch : batches)
        out << ' ' << batch.sequence << ' ' << batch.count << ' ' << (batch.is_new ? batch.offset + block_offset : batch.offset);
    return out.str();
}

KafkaProducerState KafkaProducerState::parse(const String & data, Int32 version)
{
    KafkaProducerState result;
    result.version = version;
    ReadBufferFromString in(data);
    assertString("1 ", in);
    readIntText(result.epoch, in);
    while (!in.eof())
    {
        auto & batch = result.batches.emplace_back();
        assertChar(' ', in);
        readIntText(batch.sequence, in);
        assertChar(' ', in);
        readIntText(batch.count, in);
        assertChar(' ', in);
        readIntText(batch.offset, in);
    }
    if (!result.batches.empty())
        result.next = nextSequence(result.batches.back());
    return result;
}
}
