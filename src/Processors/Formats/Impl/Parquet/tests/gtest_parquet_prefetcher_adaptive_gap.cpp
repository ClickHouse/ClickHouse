#include <gtest/gtest.h>
#include <config.h>

#if USE_PARQUET

#include <Processors/Formats/Impl/Parquet/Prefetcher.h>
#include <Core/Settings.h>
#include <Formats/FormatParserSharedResources.h>
#include <IO/SeekableReadBuffer.h>
#include <IO/WithFileSize.h>
#include <Common/CurrentThread.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadStatus.h>
#include <base/unit.h>

#include <cstring>
#include <string>
#include <utility>
#include <vector>

namespace ProfileEvents
{
    extern const Event ParquetPrefetcherAdaptiveGapReads;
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
        return n;
    }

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
        resources->opaque = ext;
        options.min_bytes_for_seek = 4 * MiB;
        options.bytes_per_read_task = 16 * MiB;
        options.is_remote_fs = true;
        options.format.parquet.adaptive_remote_min_bytes_for_seek = setting;
    }

    /// Learns a gap of 1 ms x 256 MiB/s = 268,435 bytes.
    void feedQuarterMiBGap() { feed(ext->remote_read_cost_model, 4, MiB, 0.001, 256.0 * MiB); }

    void init() { prefetcher.init(&buf, options, resources); }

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
        /// Unknown until 4 reads gave a time to first byte and 2 of them a transfer rate.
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
        feed(model, 1, MiB, 0.001, 256.0 * MiB);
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
        feed(model, 1, MiB, 0.001, 256.0 * MiB);
        feed(model, 1, MiB, 0.001, 128.0 * MiB);
        EXPECT_NEAR(static_cast<double>(model.breakEvenGap()), 0.001 * (0.25 * 128.0 + 0.75 * 256.0) * MiB, 1.0);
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

#endif
