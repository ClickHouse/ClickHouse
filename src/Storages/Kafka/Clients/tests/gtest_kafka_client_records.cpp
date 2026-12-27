#include <Storages/Kafka/Clients/Protocol/CRC32C.h>
#include <Storages/Kafka/Clients/Protocol/Compression.h>
#include <Storages/Kafka/Clients/Protocol/Records.h>
#include <Storages/Kafka/Clients/tests/MemoryPeak.h>

#include <gtest/gtest.h>

#include <base/types.h>

#include <pcg_random.hpp>

#include <limits>

using namespace DB::Kafka::Protocol;
using DB::Kafka::RecordBytes;
using DB::Kafka::ErrorKind;
using DB::Kafka::Exception;
using DB::Kafka::RecordHeader;

TEST(KafkaClientRecords, RecordBatchRoundTripsWithASingleRecord)
{
    BatchRecord record;
    record.key = RecordBytes{"k"};
    record.value = RecordBytes{"v"};
    const RecordBatch batch = RecordBatch::make(0, {record});

    Writer w;
    batch.encode(w);
    Reader r(w.view());
    const RecordBatch got = RecordBatch::decode(r);
    EXPECT_EQ(got, batch);
    EXPECT_TRUE(r.empty());
}

TEST(KafkaClientRecords, RecordBatchRoundTripsWithHeadersNullsAndEmptyValues)
{
    BatchRecord first;
    first.offset_delta = 0;
    first.timestamp_delta = 0;
    first.key = std::nullopt;
    first.value = RecordBytes{"first"};
    first.headers = {{"h1", RecordBytes{"v1"}}};

    BatchRecord second;
    second.offset_delta = 1;
    second.timestamp_delta = 100;
    second.key = RecordBytes{"k2"};
    second.value = std::nullopt;
    second.headers = {{"h2", std::nullopt}, {"h3", RecordBytes{}}};

    const RecordBatch batch = RecordBatch::make(42, {first, second});
    EXPECT_EQ(batch.last_offset_delta, 1);
    EXPECT_EQ(batch.max_timestamp, 100);
    EXPECT_EQ(batch.nextOffset(), 44);

    Writer w;
    batch.encode(w);
    Reader r(w.view());
    const RecordBatch got = RecordBatch::decode(r);
    EXPECT_EQ(got, batch);
}

TEST(KafkaClientRecords, CRCMismatchIsRejected)
{
    BatchRecord record;
    record.key = RecordBytes{"k"};
    record.value = RecordBytes{"v"};
    const RecordBatch batch = RecordBatch::make(0, {record});

    Writer w;
    batch.encode(w);
    String bytes = w.take();
    /// Flip a bit inside the CRC-covered region (after the 21-byte prefix:
    /// baseOffset 8 + batchLength 4 + partitionLeaderEpoch 4 + magic 1 + crc 4).
    bytes[21] ^= 0x01;
    Reader r(bytes);
    try
    {
        RecordBatch::decode(r);
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
        EXPECT_TRUE(String(e.message()).contains("CRC mismatch"));
    }
}

namespace
{

/// The codec of a batch is in its attributes.
constexpr Int16 attributes_of_gzip = 1;

/// A batch with a valid CRC that declares `record_count` records and has `records` as their bytes.
String rawBatch(Int32 record_count, std::string_view records, Int16 attributes = 0)
{
    Writer fields;
    fields.writeInt16(attributes); /// not compressed by default
    fields.writeInt32(0); /// lastOffsetDelta
    fields.writeInt64(0); /// firstTimestamp
    fields.writeInt64(0); /// maxTimestamp
    fields.writeInt64(-1); /// producerId
    fields.writeInt16(-1); /// producerEpoch
    fields.writeInt32(-1); /// baseSequence
    fields.writeInt32(record_count);
    fields.writeRaw(records);
    const String crc_region = fields.take();

    Writer w;
    w.writeInt64(0); /// baseOffset
    w.writeInt32(static_cast<Int32>(4 + 1 + 4 + crc_region.size())); /// batchLength: everything after itself
    w.writeInt32(0); /// partitionLeaderEpoch
    w.writeInt8(2); /// magic
    w.writeUInt32(crc32c(crc_region));
    w.writeRaw(crc_region);
    return w.take();
}

/// A record without a key and a value that declares `header_count` headers and has `headers` as their bytes.
String recordWithHeaderCount(Int32 header_count, std::string_view headers)
{
    Writer body;
    body.writeInt8(0); /// attributes
    body.writeVarlong(0); /// timestampDelta
    body.writeVarint(0); /// offsetDelta
    body.writeVarint(-1); /// no key
    body.writeVarint(-1); /// no value
    body.writeVarint(header_count);
    body.writeRaw(headers);
    Writer record;
    record.writeVarint(static_cast<Int32>(body.view().size()));
    record.writeRaw(body.view());
    return record.take();
}

String protocolErrorOf(const String & bytes)
{
    Reader r(bytes);
    try
    {
        RecordBatch::decode(r);
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
        return e.message();
    }
    ADD_FAILURE() << "expected throw";
    return {};
}

}

TEST(KafkaClientRecords, ARecordCountThatTheBytesCannotHoldIsRejected)
{
    /// 61 bytes that declare two billion records: nothing is allocated for them.
    const String empty = rawBatch(std::numeric_limits<Int32>::max(), {});
    EXPECT_EQ(empty.size(), 61);
    EXPECT_TRUE(protocolErrorOf(empty).contains("Record count 2147483647 exceeds")) << protocolErrorOf(empty);

    /// One record less than declared.
    BatchRecord record;
    Writer one;
    {
        const RecordBatch batch = RecordBatch::make(0, {record});
        Writer w;
        batch.encode(w);
        /// The record is what follows the 61 bytes of the header of the batch.
        one.writeRaw(w.view().substr(61));
    }
    EXPECT_EQ(one.view().size(), 7);
    EXPECT_TRUE(protocolErrorOf(rawBatch(2, one.view())).contains("Record count 2 exceeds"));

    /// The same bytes with the right count are a batch.
    const String valid = rawBatch(1, one.view());
    Reader r(valid);
    EXPECT_EQ(RecordBatch::decode(r).records, (DB::VectorWithMemoryTracking<BatchRecord>{record}));
}

TEST(KafkaClientRecords, AHeaderCountThatTheRecordCannotHoldIsRejected)
{
    const String no_headers = rawBatch(1, recordWithHeaderCount(std::numeric_limits<Int32>::max(), {}));
    EXPECT_TRUE(protocolErrorOf(no_headers).contains("Record header count 2147483647 exceeds")) << protocolErrorOf(no_headers);

    /// The smallest header takes two bytes: an empty key and no value.
    Writer header;
    header.writeVarint(0);
    header.writeVarint(-1);
    EXPECT_TRUE(protocolErrorOf(rawBatch(1, recordWithHeaderCount(2, header.view()))).contains("Record header count 2 exceeds"));

    const String valid = rawBatch(1, recordWithHeaderCount(1, header.view()));
    Reader r(valid);
    const auto batch = RecordBatch::decode(r);
    ASSERT_EQ(batch.records.size(), 1);
    EXPECT_EQ(batch.records[0].headers, (DB::VectorWithMemoryTracking<RecordHeader>{{"", std::nullopt}}));
}

TEST(KafkaClientRecords, ACountDoesNotSizeTheAllocationBeyondTheBytesOfTheBatch)
{
    /// The largest counts that the bytes can hold are not refused at once, and an element in memory is many
    /// times larger than its smallest encoding. The bytes are one valid element and a megabyte that is not
    /// elements at all: the decoding fails at the second element, and what was reserved before it is seen
    /// only in the peak of the memory.
    constexpr size_t payload_size = 1 << 20;
    const String garbage(payload_size, '\x7F');

    auto peak_of_decoding = [](const String & bytes, const char * error)
    {
        return DB::Kafka::Tests::peakMemoryOf([&]
        {
            const String message = protocolErrorOf(bytes);
            EXPECT_TRUE(message.contains(error)) << message;
        });
    };

    /// Records of 7 bytes: a reservation by the count would take 15 times the bytes.
    {
        Writer records;
        records.writeRaw(recordWithHeaderCount(0, {}));
        ASSERT_EQ(records.view().size(), 7);
        records.writeRaw(garbage);
        const auto count = static_cast<Int32>(records.view().size() / 7);
        EXPECT_LE(peak_of_decoding(rawBatch(count, records.view()), "Negative record length"), static_cast<Int64>(2 * payload_size));
    }

    /// Headers of 2 bytes: a reservation by the count would take 28 times the bytes.
    {
        Writer headers;
        headers.writeVarint(0);
        headers.writeVarint(-1);
        headers.writeRaw(garbage);
        const auto count = static_cast<Int32>(headers.view().size() / 2);
        EXPECT_LE(
            peak_of_decoding(rawBatch(1, recordWithHeaderCount(count, headers.view())), "Null record header key"),
            static_cast<Int64>(2 * payload_size));
    }
}

TEST(KafkaClientRecords, RecordsThatDoNotFitIntoTheMemoryLimitAreRefused)
{
    /// The smallest record is seven bytes, and it is fifteen times as much in memory: a megabyte of a fetch
    /// is fifteen megabytes of records, and a compressed megabyte is as many as the producer wanted.
    /// The limit of the memory of the one who reads applies to the records.
    constexpr size_t count = 150'000;
    Writer records;
    for (size_t i = 0; i < count; ++i)
        records.writeRaw(recordWithHeaderCount(0, {}));
    ASSERT_EQ(records.view().size(), 7 * count);
    const String plain = rawBatch(static_cast<Int32>(count), records.view());
    const String compressed
        = rawBatch(static_cast<Int32>(count), compress(CompressionType::Gzip, records.view()), attributes_of_gzip);
    ASSERT_LT(compressed.size(), size_t{64} << 10);

    constexpr Int64 limit = 4 << 20;
    for (const auto & bytes : {plain, compressed})
    {
        EXPECT_TRUE(DB::Kafka::Tests::memoryLimitRefuses(limit, [&] { decodeBatches(bytes); }));
        EXPECT_TRUE(DB::Kafka::Tests::memoryLimitRefuses(limit, [&] { assembleFetchedRecords(bytes, 0, false, {}); }));

        /// With room for them, the same bytes are the records.
        EXPECT_FALSE(DB::Kafka::Tests::memoryLimitRefuses(Int64{1} << 30, [&]
        {
            EXPECT_EQ(assembleFetchedRecords(bytes, 0, false, {}).records.size(), count);
        }));
    }
}

TEST(KafkaClientRecords, TheBytesOfARecordThatDoNotFitIntoTheMemoryLimitAreRefused)
{
    /// One record with eight megabytes in one of its fields, and half of that as the limit of the one who
    /// reads. The bytes of the batch are not under the limit here: they are what a broker has sent, the
    /// frame of its response. The copy of the field out of them is refused: it is not made and then found
    /// too large when something else is allocated, so the peak of the memory stays under the limit.
    constexpr size_t field_size = 8 << 20;
    constexpr Int64 limit = 4 << 20;
    const RecordBytes large(field_size, 'x');

    BatchRecord with_key;
    with_key.key = large;
    BatchRecord with_value;
    with_value.value = large;
    BatchRecord with_header_key;
    with_header_key.headers = {{large, std::nullopt}};
    BatchRecord with_header_value;
    with_header_value.headers = {{"h", large}};

    size_t index = 0;
    for (const auto & record : {with_key, with_value, with_header_key, with_header_value})
    {
        SCOPED_TRACE(index);
        ++index;
        Writer w;
        RecordBatch::make(0, {record}).encode(w);
        const String bytes = w.take();
        ASSERT_GT(bytes.size(), field_size);

        const auto decoding = DB::Kafka::Tests::runUnderMemoryLimit(limit, [&] { decodeBatches(bytes); });
        EXPECT_TRUE(decoding.is_refused);
        EXPECT_LE(decoding.peak, limit);

        const auto assembling
            = DB::Kafka::Tests::runUnderMemoryLimit(limit, [&] { assembleFetchedRecords(bytes, 0, false, {}); });
        EXPECT_TRUE(assembling.is_refused);
        EXPECT_LE(assembling.peak, limit);

        /// With room for it, the same bytes are the record.
        EXPECT_FALSE(DB::Kafka::Tests::memoryLimitRefuses(Int64{1} << 30, [&]
        {
            EXPECT_EQ(assembleFetchedRecords(bytes, 0, false, {}).records.size(), 1);
        }));
    }
}

TEST(KafkaClientRecords, AFewHeadersTakeOneAllocation)
{
    /// Three headers of two bytes are less than one `RecordHeader` in memory: the bytes alone would reserve
    /// nothing, and the array would grow three times, for every record.
    Writer headers;
    for (size_t i = 0; i < 3; ++i)
    {
        headers.writeVarint(0);
        headers.writeVarint(-1);
    }
    const String bytes = rawBatch(1, recordWithHeaderCount(3, headers.view()));
    Reader r(bytes);
    const auto batch = RecordBatch::decode(r);
    ASSERT_EQ(batch.records.size(), 1);
    EXPECT_EQ(batch.records[0].headers.size(), 3);
    EXPECT_EQ(batch.records[0].headers.capacity(), 3);
}

TEST(KafkaClientRecords, NonV2MagicIsRejectedAsNotSupported)
{
    const RecordBatch batch = RecordBatch::make(0, {BatchRecord{}});
    Writer w;
    batch.encode(w);
    String bytes = w.take();
    /// Magic sits after baseOffset(8) + batchLength(4) + partitionLeaderEpoch(4).
    bytes[16] = 1;
    Reader r(bytes);
    try
    {
        RecordBatch::decode(r);
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::NotSupported);
    }
}

TEST(KafkaClientRecords, CompressedBatchRoundTripsPerCodec)
{
    BatchRecord first;
    first.key = RecordBytes{"k"};
    /// What every codec makes smaller: records that a codec makes larger are written without it.
    RecordBytes repetitive;
    for (size_t i = 0; i < 20; ++i)
        repetitive += "the quick brown fox jumps over the lazy dog, repeatedly and compressibly; ";
    first.value = repetitive;
    BatchRecord second;
    second.offset_delta = 1;
    second.key = std::nullopt;
    second.value = RecordBytes{"another value"};
    const RecordBatch batch = RecordBatch::make(7, {first, second});

    std::vector<CompressionType> codecs{CompressionType::Gzip, CompressionType::Lz4, CompressionType::Zstd};
    if (compressionSupported(CompressionType::Snappy))
        codecs.push_back(CompressionType::Snappy);

    for (const auto codec : codecs)
    {
        Writer w;
        batch.encode(w, codec);
        Reader r(w.view());
        const RecordBatch got = RecordBatch::decode(r);
        EXPECT_TRUE(r.empty()) << compressionTypeName(codec);
        EXPECT_EQ(got.compressionType(), codec);
        EXPECT_EQ(got.records, batch.records) << compressionTypeName(codec);
        EXPECT_EQ(got.base_offset, batch.base_offset);
        EXPECT_EQ(got.last_offset_delta, batch.last_offset_delta);
    }
}

TEST(KafkaClientRecords, AGzipBatchOfSeveralMembersIsReadWhole)
{
    BatchRecord first;
    first.value = RecordBytes{"first"};
    BatchRecord second;
    second.offset_delta = 1;
    second.value = RecordBytes{"second"};

    /// The bytes of the records: what follows the 61 bytes of the header of a batch.
    const auto bytes_of_records = [](DB::VectorWithMemoryTracking<BatchRecord> records)
    {
        Writer w;
        RecordBatch::make(0, std::move(records)).encode(w);
        return String(w.view().substr(61));
    };
    const String both = bytes_of_records({first, second});
    const size_t size_of_first = bytes_of_records({first}).size();
    ASSERT_LT(size_of_first, both.size());

    /// Each record is a gzip member of its own. A Java consumer reads both: `GZIPInputStream` goes on to
    /// the next member.
    const String first_member = compress(CompressionType::Gzip, std::string_view(both).substr(0, size_of_first));
    const String members = first_member + compress(CompressionType::Gzip, std::string_view(both).substr(size_of_first));

    const String batch_of_two = rawBatch(2, members, attributes_of_gzip);
    Reader r(batch_of_two);
    const RecordBatch got = RecordBatch::decode(r);
    EXPECT_TRUE(r.empty());
    EXPECT_EQ(got.compressionType(), CompressionType::Gzip);
    EXPECT_EQ(got.records, (DB::VectorWithMemoryTracking<BatchRecord>{first, second}));

    /// A batch that declares the record of the first member only: the second member is not left out
    /// without a word.
    const String declares_one = protocolErrorOf(rawBatch(1, members, attributes_of_gzip));
    EXPECT_TRUE(declares_one.contains("Trailing bytes after records in batch")) << declares_one;

    /// Bytes after the member that are not a member.
    const String with_other_bytes = protocolErrorOf(rawBatch(1, first_member + "not a member", attributes_of_gzip));
    EXPECT_TRUE(with_other_bytes.contains("Gzip decompression")) << with_other_bytes;
}

TEST(KafkaClientRecords, RecordsThatACodecMakesLargerAreWrittenWithoutIt)
{
    /// Bytes that no codec makes smaller: each of them only adds its framing. The seed is fixed, so
    /// the bytes are the same in every run.
    pcg64 rng(42);
    RecordBytes noise(500, '\0');
    for (auto & byte : noise)
        byte = static_cast<char>(rng() & 0xFF);
    BatchRecord record;
    record.value = noise;
    const RecordBatch batch = RecordBatch::make(7, {record});

    Writer without_codec;
    batch.encode(without_codec);

    std::vector<CompressionType> codecs{CompressionType::Gzip, CompressionType::Lz4, CompressionType::Zstd};
    if (compressionSupported(CompressionType::Snappy))
        codecs.push_back(CompressionType::Snappy);

    for (const auto codec : codecs)
    {
        /// The codec does make them larger: otherwise the test is about nothing.
        ASSERT_GT(compress(codec, noise).size(), noise.size()) << compressionTypeName(codec);

        /// The batch is the one without a codec, byte for byte: its attributes are what tells a reader
        /// how to read the records, and its size is what the producer has counted.
        Writer w;
        batch.encode(w, codec);
        EXPECT_EQ(w.view(), without_codec.view()) << compressionTypeName(codec);

        Reader r(w.view());
        const RecordBatch got = RecordBatch::decode(r);
        EXPECT_TRUE(r.empty()) << compressionTypeName(codec);
        EXPECT_EQ(got.compressionType(), CompressionType::None) << compressionTypeName(codec);
        EXPECT_EQ(got.records, batch.records) << compressionTypeName(codec);
    }
}

namespace
{

/// A data or control batch for the read_committed assembly tests.
RecordBatch makeTransactionalBatch(Int64 base_offset, Int64 producer_id, bool transactional, size_t record_count)
{
    DB::VectorWithMemoryTracking<BatchRecord> records;
    for (size_t i = 0; i < record_count; ++i)
    {
        BatchRecord record;
        record.offset_delta = static_cast<Int32>(i);
        record.value = RecordBytes{fmt::format("value-{}", base_offset + static_cast<Int64>(i))};
        records.push_back(std::move(record));
    }
    RecordBatch batch = RecordBatch::make(base_offset, std::move(records));
    batch.producer_id = producer_id;
    if (transactional)
        batch.attributes |= 0x10;
    return batch;
}

/// A control batch with one transaction marker: type 0 = ABORT, 1 = COMMIT.
RecordBatch makeControlBatch(Int64 base_offset, Int64 producer_id, Int16 marker_type)
{
    BatchRecord marker;
    /// Control record key: version Int16 (0), type Int16, big-endian.
    RecordBytes key(4, '\0');
    key[3] = static_cast<char>(marker_type);
    marker.key = std::move(key);
    RecordBatch batch = RecordBatch::make(base_offset, {marker});
    batch.producer_id = producer_id;
    batch.attributes |= 0x10 | 0x20;
    return batch;
}

std::vector<Int64> offsetsOf(const AssembledRecords & assembled)
{
    std::vector<Int64> out;
    for (const auto & record : assembled.records)
        out.push_back(record.offset);
    return out;
}

}

TEST(KafkaClientRecords, AssembleFiltersAbortedTransactionsUnderReadCommitted)
{
    /// Producer 7: an aborted transaction (offsets 0-1 + ABORT marker at 2),
    /// then a committed one (offsets 3-4 + COMMIT marker at 5).
    const String blob = encodeBatches(
        {makeTransactionalBatch(0, 7, true, 2),
         makeControlBatch(2, 7, 0),
         makeTransactionalBatch(3, 7, true, 2),
         makeControlBatch(5, 7, 1)});

    const auto read_committed = assembleFetchedRecords(blob, 0, true, {{.producer_id = 7, .first_offset = 0}});
    EXPECT_EQ(offsetsOf(read_committed), (std::vector<Int64>{3, 4}));
    EXPECT_EQ(read_committed.next_offset, 6);
    EXPECT_FALSE(read_committed.truncated);

    /// The same blob under read_uncommitted returns everything but the markers.
    const auto read_uncommitted = assembleFetchedRecords(blob, 0, false, {});
    EXPECT_EQ(offsetsOf(read_uncommitted), (std::vector<Int64>{0, 1, 3, 4}));
    EXPECT_EQ(read_uncommitted.next_offset, 6);
}

TEST(KafkaClientRecords, AssembleKeepsNonTransactionalRecordsOfAnAbortedProducer)
{
    /// The aborted range applies only to batches with the transactional bit.
    const String blob = encodeBatches({makeTransactionalBatch(0, 7, false, 2), makeControlBatch(2, 7, 0)});
    const auto assembled = assembleFetchedRecords(blob, 0, true, {{.producer_id = 7, .first_offset = 0}});
    EXPECT_EQ(offsetsOf(assembled), (std::vector<Int64>{0, 1}));
    EXPECT_EQ(assembled.next_offset, 3);
}

TEST(KafkaClientRecords, AssembleDropsTrailingAbortedRecordsWithoutAMarker)
{
    /// The ABORT marker may be past the fetched range: the records still vanish.
    const String blob = encodeBatches({makeTransactionalBatch(10, 7, true, 3)});
    const auto assembled = assembleFetchedRecords(blob, 10, true, {{.producer_id = 7, .first_offset = 10}});
    EXPECT_TRUE(assembled.records.empty());
    EXPECT_EQ(assembled.next_offset, 13);
}

TEST(KafkaClientRecords, ControlBatchFlagIsExposed)
{
    RecordBatch batch = RecordBatch::make(7, {BatchRecord{}});
    batch.attributes = 0x20;
    Writer w;
    batch.encode(w);
    Reader r(w.view());
    const RecordBatch got = RecordBatch::decode(r);
    EXPECT_TRUE(got.isControl());
    EXPECT_EQ(got.nextOffset(), 8);
}

TEST(KafkaClientRecords, MultiBatchBlobRoundTrips)
{
    const RecordBatch b1 = RecordBatch::make(0, {BatchRecord{}});
    BatchRecord r2;
    r2.value = RecordBytes{"x"};
    const RecordBatch b2 = RecordBatch::make(10, {r2});

    const String blob = encodeBatches({b1, b2});
    const DecodedBatches got = decodeBatches(blob);
    EXPECT_FALSE(got.truncated);
    ASSERT_EQ(got.batches.size(), 2);
    EXPECT_EQ(got.batches[0], b1);
    EXPECT_EQ(got.batches[1], b2);
}

TEST(KafkaClientRecords, TruncatedTrailingBatchIsToleratedAndFlaggedCutInsideTheSecondBatchBody)
{
    BatchRecord rec;
    rec.value = RecordBytes{"payload-payload-payload"};
    const RecordBatch b1 = RecordBatch::make(0, {rec});
    const RecordBatch b2 = RecordBatch::make(1, {rec});
    String blob = encodeBatches({b1, b2});

    blob.resize(blob.size() - 5);
    const DecodedBatches got = decodeBatches(blob);
    EXPECT_TRUE(got.truncated);
    ASSERT_EQ(got.batches.size(), 1);
    EXPECT_EQ(got.batches[0], b1);
}

TEST(KafkaClientRecords, TruncatedTrailingBatchIsToleratedAndFlaggedCutInsideTheSecondBatchLengthPrefix)
{
    BatchRecord rec;
    rec.value = RecordBytes{"payload-payload-payload"};
    const RecordBatch b1 = RecordBatch::make(0, {rec});
    const RecordBatch b2 = RecordBatch::make(1, {rec});
    String blob = encodeBatches({b1, b2});

    const size_t first_size = encodeBatches({b1}).size();
    blob.resize(first_size + 6);
    const DecodedBatches got = decodeBatches(blob);
    EXPECT_TRUE(got.truncated);
    ASSERT_EQ(got.batches.size(), 1);
}

TEST(KafkaClientRecords, TruncatedTrailingBatchIsToleratedAndFlaggedEmptyBlobDecodesToNothing)
{
    const DecodedBatches got = decodeBatches({});
    EXPECT_FALSE(got.truncated);
    EXPECT_TRUE(got.batches.empty());
}

TEST(KafkaClientRecords, ABatchWhoseOffsetsAreOutsideTheRangeIsRejected)
{
    /// The offset after the batch would be one more than the largest value.
    const String blob = encodeBatches({RecordBatch::make(std::numeric_limits<Int64>::max(), {BatchRecord{}})});
    try
    {
        assembleFetchedRecords(blob, 0, false, {});
        FAIL() << "expected an exception";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
        EXPECT_TRUE(String(e.message()).contains("is outside the range of offsets")) << e.message();
    }
}

TEST(KafkaClientRecords, ARecordWhoseOffsetIsOutsideTheRangeIsRejected)
{
    /// The batch itself is inside the range, and the delta of its record is not what the batch says:
    /// first it is past the largest value, then it is the largest value, which has no position after it.
    for (const Int32 offset_delta : {10, 5})
    {
        BatchRecord record;
        record.offset_delta = offset_delta;
        const String blob = encodeBatches({RecordBatch::make(std::numeric_limits<Int64>::max() - 5, {record})});
        try
        {
            assembleFetchedRecords(blob, 0, false, {});
            FAIL() << "expected an exception for the delta " << offset_delta;
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Protocol);
            EXPECT_TRUE(String(e.message()).contains("is outside the range of offsets")) << e.message();
        }
    }

    /// The last offset that has a position after it.
    BatchRecord record;
    record.offset_delta = 4;
    const String blob = encodeBatches({RecordBatch::make(std::numeric_limits<Int64>::max() - 5, {record})});
    const auto assembled = assembleFetchedRecords(blob, 0, false, {});
    EXPECT_EQ(offsetsOf(assembled), (std::vector<Int64>{std::numeric_limits<Int64>::max() - 1}));
}

TEST(KafkaClientRecords, ThePositionAfterABatchIsAfterEachRecordThatIsReturned)
{
    /// A batch with a valid checksum whose header ends at the offset 0, and whose record is at the offset 5.
    BatchRecord record;
    record.offset_delta = 5;
    RecordBatch batch = RecordBatch::make(0, {record});
    ASSERT_EQ(batch.last_offset_delta, 0);
    const String blob = encodeBatches({batch});

    const auto assembled = assembleFetchedRecords(blob, 0, false, {});
    EXPECT_EQ(offsetsOf(assembled), (std::vector<Int64>{5}));
    EXPECT_EQ(assembled.next_offset, 6);

    /// A fetch from the position of the header (1) gets this batch again, and the record with it.
    /// From the position after the record it does not.
    EXPECT_EQ(offsetsOf(assembleFetchedRecords(blob, 1, false, {})), (std::vector<Int64>{5}));
    const auto again = assembleFetchedRecords(blob, assembled.next_offset, false, {});
    EXPECT_TRUE(again.records.empty());
    EXPECT_EQ(again.next_offset, 6);

    /// The records do not have to be in the order of the offsets for it.
    BatchRecord first;
    first.offset_delta = 7;
    BatchRecord second;
    second.offset_delta = 2;
    const auto unordered = assembleFetchedRecords(encodeBatches({RecordBatch::make(10, {first, second})}), 10, false, {});
    EXPECT_EQ(offsetsOf(unordered), (std::vector<Int64>{17, 12}));
    EXPECT_EQ(unordered.next_offset, 18);

    /// The records that are not returned do not move the position, as in librdkafka, which did not read them:
    /// the marker of a transaction, and the records of an aborted transaction.
    RecordBatch marker = makeControlBatch(0, 7, 1);
    marker.records[0].offset_delta = 5;
    const auto after_marker = assembleFetchedRecords(encodeBatches({marker}), 0, true, {});
    EXPECT_TRUE(after_marker.records.empty());
    EXPECT_EQ(after_marker.next_offset, 1);

    RecordBatch aborted = makeTransactionalBatch(0, 7, true, 1);
    aborted.records[0].offset_delta = 5;
    const auto after_aborted = assembleFetchedRecords(encodeBatches({aborted}), 0, true, {{.producer_id = 7, .first_offset = 0}});
    EXPECT_TRUE(after_aborted.records.empty());
    EXPECT_EQ(after_aborted.next_offset, 1);
}

TEST(KafkaClientRecords, ThePositionAfterACompactedBatchIsTheOneOfItsHeader)
{
    /// Compaction removes records and keeps the header: the batch still ends at the offset 9.
    RecordBatch batch = RecordBatch::make(0, {BatchRecord{}});
    batch.last_offset_delta = 9;
    const auto assembled = assembleFetchedRecords(encodeBatches({batch}), 0, false, {});
    EXPECT_EQ(offsetsOf(assembled), (std::vector<Int64>{0}));
    EXPECT_EQ(assembled.next_offset, 10);
}

TEST(KafkaClientRecords, ATimestampOutsideTheRangeWrapsAround)
{
    /// A producer writes any timestamp of the batch and any delta of a record.
    BatchRecord record;
    record.timestamp_delta = 1;
    RecordBatch batch = RecordBatch::make(0, {record});
    batch.first_timestamp = std::numeric_limits<Int64>::max();
    const String blob = encodeBatches({batch});

    const auto assembled = assembleFetchedRecords(blob, 0, false, {});
    ASSERT_EQ(assembled.records.size(), 1);
    EXPECT_EQ(assembled.records[0].timestamp_ms, std::numeric_limits<Int64>::min());
}
