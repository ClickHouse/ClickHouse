#include <gtest/gtest.h>
#include <config.h>

#if USE_PARQUET

#include <Processors/Formats/Impl/Parquet/Prefetcher.h>
#include <Processors/Formats/Impl/Parquet/Reader.h>
#include <Processors/Formats/Impl/Parquet/ThriftUtil.h>
#include <Core/Settings.h>
#include <Formats/FormatParserSharedResources.h>
#include <IO/SeekableReadBuffer.h>
#include <IO/WithFileSize.h>
#include <IO/WriteBufferFromString.h>
#include <Common/CurrentThread.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadStatus.h>
#include <base/unit.h>

#include <cmath>
#include <cstring>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace ProfileEvents
{
    extern const Event ParquetPrefetcherAdaptiveGapReads;
    extern const Event S3GetObject;
    extern const Event ReadBufferFromS3InitMicroseconds;
    extern const Event ReadBufferFromS3Microseconds;
    extern const Event ReadBufferFromS3Bytes;
}

using namespace DB;
using namespace DB::Parquet;

namespace
{

using Reads = std::vector<std::pair<size_t, size_t>>;

/// Supports `readBigAt` and is not a local file, like a buffer reading from object storage.
class LoggingRemoteBuffer : public SeekableReadBuffer, public WithFileSize
{
public:
    explicit LoggingRemoteBuffer(size_t size) : SeekableReadBuffer(nullptr, 0), data(size, 'x') {}

    off_t seek(off_t, int) override { return 0; }
    off_t getPosition() override { return 0; }
    std::optional<size_t> tryGetFileSize() override { return data.size(); }
    bool supportsReadAt() override { return true; }

    size_t readBigAt(char * to, size_t n, size_t offset, const std::function<bool(size_t)> &) const override
    {
        reads.emplace_back(offset, n);
        memcpy(to, data.data() + offset, n);
        if (fake_s3)
        {
            const size_t s3_bytes = fake_s3->s3_bytes.value_or(n);
            ProfileEvents::increment(ProfileEvents::S3GetObject, fake_s3->requests);
            ProfileEvents::increment(ProfileEvents::ReadBufferFromS3InitMicroseconds, fake_s3->first_byte_us);
            ProfileEvents::increment(ProfileEvents::ReadBufferFromS3Bytes, s3_bytes);
            ProfileEvents::increment(ProfileEvents::ReadBufferFromS3Microseconds,
                fake_s3->first_byte_us + static_cast<UInt64>(std::llround(static_cast<double>(s3_bytes) / fake_s3->rate * 1e6)));
        }
        return n;
    }

    void write(size_t offset, const std::string & content) { data.replace(offset, content.size(), content); }

    /// What the S3 counters of the calling thread would show for each read, if set.
    struct FakeS3
    {
        size_t requests = 1;
        UInt64 first_byte_us = 0;
        double rate = 0;
        /// Bytes that came from S3, if not all of the read.
        std::optional<size_t> s3_bytes;
    };
    std::optional<FakeS3> fake_s3;

    mutable Reads reads;

private:
    std::string data;
};

/// `count` reads of `bytes` with time to first byte `latency` and transfer rate `rate`.
void feed(RemoteReadCostModel & model, size_t count, size_t bytes, double latency, double rate)
{
    for (size_t i = 0; i < count; ++i)
        model.addRead(bytes, latency + static_cast<double>(bytes) / rate, latency);
}

UInt64 adaptiveGapReads()
{
    return ProfileEvents::global_counters[ProfileEvents::ParquetPrefetcherAdaptiveGapReads];
}

struct Fixture
{
    explicit Fixture(bool setting = true)
        : buf(16 * MiB)
        , resources(FormatParserSharedResources::singleThreaded(Settings{}))
        , ext(std::make_shared<SharedResourcesExt>())
    {
        MainThreadStatus::getInstance();
        options.min_bytes_for_seek = 4 * MiB;
        options.bytes_per_read_task = 16 * MiB;
        options.is_remote_fs = true;
        options.format.parquet.adaptive_remote_min_bytes_for_seek = setting;
    }

    /// Learns a gap of 1 ms x 256 MiB/s = 268,435 bytes.
    void feedQuarterMiBGap() const { feed(ext->remote_read_cost_model, 4, MiB, 0.001, 256.0 * MiB); }

    void init() { prefetcher.init(&buf, options, resources, /*is_cancelled=*/ nullptr, &ext->remote_read_cost_model); }

    /// Registers ranges [offset, offset + length), requests the first one and returns the reads it made.
    Reads readFirst(const std::vector<std::pair<size_t, size_t>> & ranges, size_t num_requested = 1)
    {
        init();
        std::vector<PrefetchHandle> handles;
        for (const auto & [offset, length] : ranges)
            handles.push_back(prefetcher.registerRange(offset, length, /*likely_to_be_used=*/ true));
        prefetcher.finalizeRanges();

        VectorWithMemoryTracking<PrefetchHandle *> to_start;
        for (size_t i = 0; i < num_requested; ++i)
            to_start.push_back(&handles[i]);
        MemoryUsageDiff diff(ReadStage::ColumnData);
        prefetcher.startPrefetch(to_start, &diff);
        auto data = prefetcher.getRangeData(handles[0]);
        EXPECT_EQ(data.size(), ranges[0].second);

        for (auto & handle : handles)
            handle.reset(&diff);
        diff.finalized = true;
        return buf.reads;
    }

    LoggingRemoteBuffer buf;
    FormatParserSharedResourcesPtr resources;
    std::shared_ptr<SharedResourcesExt> ext;
    ReadOptions options;
    Prefetcher prefetcher;
};

}

TEST(ParquetRemoteReadCostModel, CostModel)
{
    {
        /// Unknown until 4 reads of 256 KiB and more gave a time to first byte and a transfer rate.
        RemoteReadCostModel model;
        EXPECT_EQ(model.breakEvenGap(), 0u);
        feed(model, 3, MiB, 0.001, 256.0 * MiB);
        EXPECT_EQ(model.breakEvenGap(), 0u);
        feed(model, 1, MiB, 0.001, 256.0 * MiB);
        EXPECT_NEAR(static_cast<double>(model.breakEvenGap()), 0.001 * 256.0 * MiB, 1.0);
    }
    {
        /// A read below 256 KiB gives a time to first byte, but no transfer rate.
        RemoteReadCostModel model;
        feed(model, 4, 200 * KiB, 0.001, 256.0 * MiB);
        feed(model, 3, MiB, 0.001, 256.0 * MiB);
        EXPECT_EQ(model.breakEvenGap(), 0u);
        feed(model, 1, MiB, 0.001, 256.0 * MiB);
        EXPECT_NEAR(static_cast<double>(model.breakEvenGap()), 0.001 * 256.0 * MiB, 1.0);
    }
    {
        /// The time to first byte is the minimum, which grows by 0.2% per read.
        RemoteReadCostModel model;
        feed(model, 1, MiB, 0.002, 256.0 * MiB);
        feed(model, 3, MiB, 0.001, 256.0 * MiB);
        EXPECT_NEAR(static_cast<double>(model.breakEvenGap()), 0.001 * 256.0 * MiB, 1.0);
        feed(model, 3, MiB, 0.005, 256.0 * MiB);
        EXPECT_NEAR(static_cast<double>(model.breakEvenGap()), 0.001 * 1.002 * 1.002 * 1.002 * 256.0 * MiB, 1.0);
    }
    {
        /// The transfer rate is a moving average with weight 1/4 for the newest read.
        RemoteReadCostModel model;
        feed(model, 2, 200 * KiB, 0.001, 256.0 * MiB);
        feed(model, 3, MiB, 0.001, 256.0 * MiB);
        feed(model, 1, MiB, 0.001, 128.0 * MiB);
        EXPECT_NEAR(static_cast<double>(model.breakEvenGap()), 0.001 * (0.25 * 128.0 + 0.75 * 256.0) * MiB, 1.0);
    }
    {
        /// The first byte of a 1 MiB read comes 2 ms after the 3 ms of small reads, and the read ends 4 ms later: it is
        /// transferred in 6 ms. That holds for the first published gap, and for reads before the first small read.
        RemoteReadCostModel model;
        feed(model, 4, 64 * KiB, 0.003, 256.0 * MiB);
        for (size_t i = 0; i < 3; ++i)
            model.addRead(MiB, 0.009, 0.005);
        EXPECT_EQ(model.breakEvenGap(), 0u);
        model.addRead(MiB, 0.009, 0.005);
        EXPECT_NEAR(static_cast<double>(model.breakEvenGap()), 0.003 / 0.006 * MiB, 0.01 * MiB);

        RemoteReadCostModel large_reads_first;
        for (size_t i = 0; i < 4; ++i)
            large_reads_first.addRead(MiB, 0.009, 0.005);
        EXPECT_NEAR(static_cast<double>(large_reads_first.breakEvenGap()), 0.005 / 0.004 * MiB, 0.01 * MiB);
        feed(large_reads_first, 1, 64 * KiB, 0.003, 256.0 * MiB);
        EXPECT_NEAR(static_cast<double>(large_reads_first.breakEvenGap()), 0.003 / 0.006 * MiB, 0.01 * MiB);
    }
    {
        /// The first byte of every 1 MiB read comes 2 ms after the 3 ms of small reads, and the read ends 4 ms later:
        /// it is transferred in 6 ms, not 4 ms.
        RemoteReadCostModel model;
        feed(model, 4, 64 * KiB, 0.003, 256.0 * MiB);
        for (size_t i = 0; i < 32; ++i)
        {
            feed(model, 1, 64 * KiB, 0.003, 256.0 * MiB);
            model.addRead(MiB, 0.009, 0.005);
        }
        EXPECT_NEAR(static_cast<double>(model.breakEvenGap()), 0.003 * 1.002 / (0.006 - 0.003 * 0.002) * MiB, 0.001 * MiB);
    }
    {
        /// A time to first byte that varies independently of the read size is not transfer time.
        RemoteReadCostModel model;
        for (size_t i = 0; i < 32; ++i)
        {
            feed(model, 1, 64 * KiB, 0.001, 256.0 * MiB);
            feed(model, 1, MiB, 0.003, 256.0 * MiB);
            feed(model, 1, 64 * KiB, 0.003, 256.0 * MiB);
            feed(model, 1, MiB, 0.001, 256.0 * MiB);
        }
        EXPECT_NEAR(static_cast<double>(model.breakEvenGap()), 0.001 * 256.0 * MiB, 0.001 * 0.001 * 256.0 * MiB);
    }
}

/// A gap that costs more to read than a request is not read through.
TEST(ParquetPrefetcherAdaptiveGap, GapG)
{
    const std::vector<std::pair<size_t, size_t>> ranges = {{0, 64 * KiB}, {576 * KiB, 64 * KiB}};
    {
        Fixture f;
        f.feedQuarterMiBGap();
        const UInt64 before = adaptiveGapReads();
        EXPECT_EQ(f.readFirst(ranges), (Reads{{0, 64 * KiB}}));
        EXPECT_EQ(adaptiveGapReads() - before, 1u);
    }
    {
        Fixture f(/*setting=*/ false);
        f.feedQuarterMiBGap();
        const UInt64 before = adaptiveGapReads();
        EXPECT_EQ(f.readFirst(ranges), (Reads{{0, 640 * KiB}}));
        EXPECT_EQ(adaptiveGapReads() - before, 0u);
    }
}

/// The learned gap is at least 64 KiB.
TEST(ParquetPrefetcherAdaptiveGap, Floor)
{
    {
        Fixture f;
        feed(f.ext->remote_read_cost_model, 4, MiB, 0.001, 10.0 * MiB);
        EXPECT_EQ(f.readFirst({{0, 64 * KiB}, {164 * KiB, 64 * KiB}}), (Reads{{0, 64 * KiB}}));
    }
    {
        Fixture f;
        feed(f.ext->remote_read_cost_model, 4, MiB, 0.001, 10.0 * MiB);
        EXPECT_EQ(f.readFirst({{0, 64 * KiB}, {96 * KiB, 64 * KiB}}), (Reads{{0, 160 * KiB}}));
    }
    {
        /// A learned gap below one byte.
        Fixture f;
        feed(f.ext->remote_read_cost_model, 4, MiB, 0.000001, 0.5 * MiB);
        EXPECT_EQ(f.readFirst({{0, 64 * KiB}, {164 * KiB, 64 * KiB}}), (Reads{{0, 64 * KiB}}));
    }
}

/// A learned gap of at least `min_bytes_for_seek` changes nothing.
TEST(ParquetPrefetcherAdaptiveGap, Inert)
{
    Fixture f;
    feed(f.ext->remote_read_cost_model, 4, MiB, 0.01, 800.0 * MiB);
    const UInt64 before = adaptiveGapReads();
    EXPECT_EQ(f.readFirst({{0, 64 * KiB}, {576 * KiB, 64 * KiB}}), (Reads{{0, 640 * KiB}}));
    EXPECT_EQ(adaptiveGapReads() - before, 0u);
}

/// The first read of a remote file's tail is cut to the learned gap, but not below 128 KiB.
TEST(ParquetPrefetcherAdaptiveGap, FooterReadSize)
{
    {
        /// Nothing learned yet.
        Fixture f;
        f.init();
        EXPECT_EQ(f.prefetcher.remoteFooterReadSize(2 * MiB), 2 * MiB);
    }
    {
        Fixture f;
        f.feedQuarterMiBGap();
        f.init();
        EXPECT_EQ(f.prefetcher.remoteFooterReadSize(2 * MiB), f.ext->remote_read_cost_model.breakEvenGap());
        EXPECT_NEAR(static_cast<double>(f.prefetcher.remoteFooterReadSize(2 * MiB)), 0.001 * 256.0 * MiB, 1.0);
        /// Never larger than the default.
        EXPECT_EQ(f.prefetcher.remoteFooterReadSize(128 * KiB), 128 * KiB);
    }
    {
        Fixture f;
        feed(f.ext->remote_read_cost_model, 4, MiB, 0.001, 10.0 * MiB);
        f.init();
        EXPECT_EQ(f.prefetcher.remoteFooterReadSize(2 * MiB), 128 * KiB);
    }
    {
        /// A learned gap of at least `min_bytes_for_seek` keeps the default.
        Fixture f;
        feed(f.ext->remote_read_cost_model, 4, MiB, 0.01, 800.0 * MiB);
        f.init();
        EXPECT_EQ(f.prefetcher.remoteFooterReadSize(2 * MiB), 2 * MiB);
    }
    {
        Fixture f(/*setting=*/ false);
        f.feedQuarterMiBGap();
        f.init();
        EXPECT_EQ(f.prefetcher.remoteFooterReadSize(2 * MiB), 2 * MiB);
    }
}

/// Reads that sent one S3 request each teach the model the request's time to first byte and transfer rate.
TEST(ParquetPrefetcherAdaptiveGap, LearnsFromS3Reads)
{
    /// Reads `count` MiB, one by one.
    auto read_mibs = [](Fixture & f, size_t count)
    {
        f.init();
        std::string to(MiB, '\0');
        for (size_t i = 0; i < count; ++i)
            f.prefetcher.readSync(to.data(), MiB, i * MiB);
        return f.ext->remote_read_cost_model.breakEvenGap();
    };
    const LoggingRemoteBuffer::FakeS3 s3{.requests = 1, .first_byte_us = 1000, .rate = 256.0 * MiB, .s3_bytes = std::nullopt};
    {
        Fixture f;
        f.buf.fake_s3 = s3;
        EXPECT_NEAR(static_cast<double>(read_mibs(f, 4)), 0.001 * 256.0 * MiB, 0.005 * 0.001 * 256.0 * MiB);
    }
    {
        /// A read that sent two requests is not a sample.
        Fixture f;
        f.buf.fake_s3 = s3;
        f.buf.fake_s3->requests = 2;
        EXPECT_EQ(read_mibs(f, 4), 0u);
    }
    {
        Fixture f(/*setting=*/ false);
        f.buf.fake_s3 = s3;
        EXPECT_EQ(read_mibs(f, 4), 0u);
    }
    {
        /// Only 128 KiB of each read came from S3, too few for a transfer rate.
        Fixture f;
        f.buf.fake_s3 = s3;
        f.buf.fake_s3->s3_bytes = 128 * KiB;
        EXPECT_EQ(read_mibs(f, 4), 0u);
    }
}

/// The first read of a remote file's tail, which holds the footer, has the size the model gives.
TEST(ParquetPrefetcherAdaptiveGap, FooterReadUsesLearnedSize)
{
    parq::FileMetaData metadata;
    metadata.__set_version(2);
    parq::SchemaElement root;
    root.__set_name("schema");
    root.__set_num_children(0);
    metadata.__set_schema({root});
    metadata.__set_num_rows(0);
    metadata.__set_row_groups({});
    WriteBufferFromOwnString out;
    serializeThriftStruct(metadata, out);
    std::string tail = out.str();
    const auto footer_size = static_cast<int32_t>(tail.size());
    tail.append(reinterpret_cast<const char *>(&footer_size), 4);
    tail += "PAR1";

    auto first_read = [&](Fixture & f)
    {
        f.buf.write(0, "PAR1");
        f.buf.write(16 * MiB - tail.size(), tail);
        f.init();
        EXPECT_EQ(Reader::readFileFooter(f.prefetcher, /*footer_read_size=*/ 0)->metadata.version, 2);
        return f.buf.reads.at(0);
    };
    {
        Fixture f;
        feed(f.ext->remote_read_cost_model, 4, MiB, 0.001, 10.0 * MiB);
        EXPECT_EQ(first_read(f), std::make_pair(16 * MiB - 128 * KiB, 128 * KiB));
    }
    {
        Fixture f(/*setting=*/ false);
        feed(f.ext->remote_read_cost_model, 4, MiB, 0.001, 10.0 * MiB);
        EXPECT_EQ(first_read(f), std::make_pair(16 * MiB - 16 * MiB / 100, 16 * MiB / 100));
    }
}

#endif
