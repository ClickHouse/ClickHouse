#include "config.h"

#if USE_LANCE

#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatSettings.h>
#include <Interpreters/Context.h>
#include <Storages/ObjectStorage/DataLakes/Lance/LanceQuerySession.h>
#include <Storages/ObjectStorage/DataLakes/Lance/LanceReadSource.h>
#include <Storages/ObjectStorage/DataLakes/Lance/LanceWrapper.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadStatus.h>
#include <Common/tests/gtest_global_context.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <condition_variable>
#include <mutex>
#include <set>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <vector>

using namespace DB;

namespace ProfileEvents
{
extern const Event LanceArrowFieldMappingsBuilt;
extern const Event LanceBatchSourcesActive;
extern const Event LanceBatchesRead;
}

namespace
{
Lance::TableStateSnapshot makeSnapshot(UInt64 version, UInt8 seed)
{
    Lance::TableStateSnapshot snapshot;
    snapshot.version = version;
    snapshot.manifest_id.fill(seed);
    snapshot.manifest_size = 512;
    snapshot.manifest_sha256.fill(seed + 1);
    return snapshot;
}

/// A record batch of `columns`, exported to the Arrow C data interface as Lance exports it.
Lance::ExportedBatch exportBatch(const Columns & columns, const DataTypes & types, size_t rows)
{
    ::ArrowArray array{};
    ArrowIPC::exportRecordBatchToC(columns, types, FormatSettings{}, 0, rows, array);
    return Lance::ExportedBatch(array);
}

Lance::ArrowSchemaPtr makeSchema(const Names & names, const DataTypes & types)
{
    ::ArrowSchema schema{};
    ArrowIPC::exportSchemaToC(names, types, FormatSettings{}, schema);
    SCOPE_EXIT({ schema.release(&schema); });
    return std::make_shared<const ArrowIPC::ArrowSchema>(ArrowIPC::importSchemaFromC(schema));
}

Lance::ArrowSchemaPtr makeInt64Schema()
{
    return makeSchema({"id"}, {make_intrusive<DataTypeInt64>()});
}

Lance::ExportedBatch makeBatch(Int64 first_value, size_t rows)
{
    auto column = ColumnInt64::create();
    for (size_t index = 0; index < rows; ++index)
        column->insertValue(first_value + static_cast<Int64>(index));
    return exportBatch({std::move(column)}, {make_intrusive<DataTypeInt64>()}, rows);
}

/// The value of the row `row` of the single `Int64` column of an exported batch.
Int64 valueAt(const Lance::ExportedBatch & batch, size_t row)
{
    const auto & array = batch.get();
    const auto & column = *array.children[0];
    return static_cast<const Int64 *>(column.buffers[1])[column.offset + array.offset + static_cast<Int64>(row)];
}

Block makeInt64Header()
{
    Block header;
    auto type = make_intrusive<DataTypeInt64>();
    header.insert({type->createColumn(), type, "id"});
    return header;
}

Lance::ExportedBatch makeDuplicateFieldBatch()
{
    auto first = ColumnInt64::create();
    first->insertValue(1);
    auto second = ColumnInt64::create();
    second->insertValue(2);
    const auto type = make_intrusive<DataTypeInt64>();
    return exportBatch({std::move(first), std::move(second)}, {type, type}, 1);
}

Lance::ArrowSchemaPtr makeDuplicateFieldSchema()
{
    const auto type = make_intrusive<DataTypeInt64>();
    return makeSchema({"id", "id"}, {type, type});
}

struct FakeBatchProviderState
{
    std::mutex mutex;
    std::condition_variable condition;
    std::set<std::thread::id> consumers;
    size_t expected_initial_consumers = 0;
    size_t initial_batches_delivered = 0;
    size_t released_batches = 0;
    bool block_until_cancel = false;
    bool receiver_waiting = false;
    bool cancelled = false;
};

class FakeBatchProvider final : public Lance::BatchProvider
{
public:
    FakeBatchProvider(
        std::shared_ptr<FakeBatchProviderState> state_, size_t batch_count, size_t rows_per_batch, bool fail_after_batches_ = false)
        : shared_state(std::move(state_))
        , fail_after_batches(fail_after_batches_)
        , projected_schema(makeInt64Schema())
    {
        batches.reserve(batch_count);
        for (size_t index = 0; index < batch_count; ++index)
        {
            batches.push_back({
                .record_batch = makeBatch(static_cast<Int64>(index * rows_per_batch), rows_per_batch),
                .rows = rows_per_batch,
                .bytes = rows_per_batch * sizeof(Int64),
            });
        }
    }

    FakeBatchProvider(
        std::shared_ptr<FakeBatchProviderState> state_,
        std::vector<Lance::ExportedBatch> record_batches,
        Lance::ArrowSchemaPtr schema_ = makeInt64Schema())
        : shared_state(std::move(state_))
        , fail_after_batches(false)
        , projected_schema(std::move(schema_))
    {
        batches.reserve(record_batches.size());
        for (auto & record_batch : record_batches)
        {
            const auto rows = record_batch.rows();
            batches.push_back({
                .record_batch = std::move(record_batch),
                .rows = rows,
                .bytes = rows * sizeof(Int64),
            });
        }
    }

    std::optional<Lance::Scan::Batch> nextBatch() override
    {
        std::unique_lock lock(shared_state->mutex);
        const bool initial_call = shared_state->consumers.insert(std::this_thread::get_id()).second;
        if (initial_call && shared_state->expected_initial_consumers != 0)
        {
            shared_state->condition.notify_all();
            shared_state->condition.wait(
                lock,
                [&] { return shared_state->consumers.size() == shared_state->expected_initial_consumers || shared_state->cancelled; });
        }

        if (shared_state->block_until_cancel)
        {
            shared_state->receiver_waiting = true;
            shared_state->condition.notify_all();
            shared_state->condition.wait(lock, [&] { return shared_state->cancelled; });
            return std::nullopt;
        }

        if (next_batch == batches.size())
        {
            if (fail_after_batches)
            {
                producer_stats.producer_error = 1;
                throw std::runtime_error("fake Lance producer error");
            }
            producer_stats.producer_eof = 1;
            return std::nullopt;
        }

        auto result = std::move(batches[next_batch]);
        ++next_batch;
        ++producer_stats.queue_pop_batches;
        if (initial_call && shared_state->expected_initial_consumers != 0)
        {
            ++shared_state->initial_batches_delivered;
            shared_state->condition.notify_all();
            shared_state->condition.wait(
                lock,
                [&]
                { return shared_state->initial_batches_delivered == shared_state->expected_initial_consumers || shared_state->cancelled; });
        }
        return result;
    }

    void releaseBatch(UInt64) noexcept override
    {
        std::lock_guard lock(shared_state->mutex);
        ++shared_state->released_batches;
    }

    void requestCancel() noexcept override
    {
        std::lock_guard lock(shared_state->mutex);
        shared_state->cancelled = true;
        producer_stats.producer_cancel = 1;
        shared_state->condition.notify_all();
    }

    [[nodiscard]] const Lance::ArrowSchemaPtr & schema() const override { return projected_schema; }
    [[nodiscard]] Lance::Scan::Stats stats() const noexcept override
    {
        std::lock_guard lock(shared_state->mutex);
        return producer_stats;
    }

private:
    std::shared_ptr<FakeBatchProviderState> shared_state;
    bool fail_after_batches;
    std::vector<Lance::Scan::Batch> batches;
    size_t next_batch = 0;
    Lance::ArrowSchemaPtr projected_schema;
    Lance::Scan::Stats producer_stats;
};

class FakeCountProvider final : public Lance::CountSource::Provider
{
public:
    explicit FakeCountProvider(std::optional<size_t> rows_, bool fail_ = false)
        : rows(rows_)
        , fail(fail_)
    {
    }

    std::optional<size_t> countRows() override
    {
        ++count_calls;
        if (fail)
            throw std::runtime_error("fake Lance count error");
        return rows;
    }

    void requestCancel() noexcept override
    {
        cancelled = true;
    }

    std::optional<size_t> rows;
    bool fail;
    size_t count_calls = 0;
    bool cancelled = false;
};
}

TEST(LanceQuerySession, IdentityKeyStableAndSensitiveToCredentials)
{
    Lance::DatasetOptions a{.uri = "/tmp/ds", .use_s3 = false};
    Lance::DatasetOptions b = a;
    EXPECT_EQ(a.identityKey(), b.identityKey());

    b.s3_access_key_id = "other";
    b.use_s3 = true;
    EXPECT_NE(a.identityKey(), b.identityKey());
}

TEST(LanceQuerySession, IdentityKeyDelimitsAdjacentFields)
{
    Lance::DatasetOptions a{.uri = "s3://bucket/ds", .use_s3 = true, .s3_region = "ab", .s3_endpoint = "c"};
    Lance::DatasetOptions b{.uri = "s3://bucket/ds", .use_s3 = true, .s3_region = "a", .s3_endpoint = "bc"};
    EXPECT_NE(a.identityKey(), b.identityKey());
}

TEST(LanceQuerySession, IdentityKeySensitiveToTimeouts)
{
    Lance::DatasetOptions a{.uri = "s3://bucket/ds", .use_s3 = true};
    Lance::DatasetOptions b = a;
    b.s3_request_timeout_ms = 1000;
    EXPECT_NE(a.identityKey(), b.identityKey());

    Lance::DatasetOptions c = a;
    c.s3_connect_timeout_ms = 1000;
    EXPECT_NE(a.identityKey(), c.identityKey());
    EXPECT_NE(b.identityKey(), c.identityKey());
}

TEST(LanceQuerySession, SnapshotKeyIgnoresCredentialsAndTimeouts)
{
    Lance::DatasetOptions a{.uri = "s3://bucket/ds", .use_s3 = true, .s3_endpoint = "http://localhost:11111"};
    a.s3_access_key_id = "key1";
    a.s3_secret_access_key = "secret1";
    a.s3_session_token = "token1";

    /// Temporary credentials refreshed between query analysis and execution.
    Lance::DatasetOptions rotated = a;
    rotated.s3_access_key_id = "key2";
    rotated.s3_secret_access_key = "secret2";
    rotated.s3_session_token = "token2";
    rotated.s3_request_timeout_ms = 1000;
    EXPECT_NE(a.identityKey(), rotated.identityKey());
    EXPECT_EQ(a.snapshotKey(), rotated.snapshotKey());

    Lance::DatasetOptions other_uri = a;
    other_uri.uri = "s3://bucket/other";
    EXPECT_NE(a.snapshotKey(), other_uri.snapshotKey());

    Lance::DatasetOptions other_endpoint = a;
    other_endpoint.s3_endpoint = "http://localhost:22222";
    EXPECT_NE(a.snapshotKey(), other_endpoint.snapshotKey());
}

TEST(LanceQuerySession, PinSurvivesCredentialRefresh)
{
    auto context = Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto session = Lance::QuerySession::get(context);

    Lance::DatasetOptions analysis{.uri = "s3://bucket/ds", .use_s3 = true, .s3_session_token = "token1"};
    Lance::DatasetOptions execution = analysis;
    execution.s3_session_token = "token2";

    const auto snapshot = makeSnapshot(3, 1);
    session->pinSnapshot(analysis.snapshotKey(), snapshot);
    EXPECT_EQ(session->getPinnedSnapshot(execution.snapshotKey()), snapshot);
}

TEST(LanceQuerySession, PinSnapshotIsIdempotent)
{
    auto context = Context::createCopy(getContext().context);
    context->makeQueryContext();

    /// Pinning a different snapshot for the same identity is a `LOGICAL_ERROR`, which aborts debug and
    /// sanitizer builds, so it is not checked here.
    auto session = Lance::QuerySession::get(context);
    const auto snapshot = makeSnapshot(3, 1);
    session->pinSnapshot("id1", snapshot);
    session->pinSnapshot("id1", snapshot);
    EXPECT_EQ(session->getPinnedSnapshot("id1"), snapshot);
}

TEST(LanceQuerySession, GetOrOpenReusesHandleWithinSession)
{
    auto context = Context::createCopy(getContext().context);
    context->makeQueryContext();
    auto session = Lance::QuerySession::get(context);

    Lance::DatasetOptions options{.uri = "/path/that/does/not/exist/for/session/test"};
    /// Both calls fail the same way; the second must not leave a half-open entry.
    EXPECT_THROW(std::ignore = session->getOrOpen(options), Exception);
    EXPECT_EQ(session->openCount(), 0u);
}

TEST(LanceQuerySession, SessionSharedAcrossGetCalls)
{
    auto context = Context::createCopy(getContext().context);
    context->makeQueryContext();

    auto session1 = Lance::QuerySession::get(context);
    auto session2 = Lance::QuerySession::get(context);
    EXPECT_EQ(session1.get(), session2.get());
}

TEST(LanceScanCoordinator, ConcurrentConsumersReceiveEveryBatchExactlyOnce)
{
    constexpr size_t consumer_count = 4;
    constexpr size_t batch_count = 64;
    auto state = std::make_shared<FakeBatchProviderState>();
    state->expected_initial_consumers = consumer_count;
    auto coordinator = Lance::ScanCoordinator::createWithProvider(std::make_unique<FakeBatchProvider>(state, batch_count, 1), false);

    std::mutex result_mutex;
    std::vector<Int64> ids;
    std::vector<std::thread> consumers;
    for (size_t index = 0; index < consumer_count; ++index)
    {
        consumers.emplace_back(
            [&]
            {
                while (auto batch = coordinator->nextBatch())
                {
                    const auto id = valueAt(batch->recordBatch(), 0);
                    std::lock_guard lock(result_mutex);
                    ids.push_back(id);
                }
            });
    }
    for (auto & consumer : consumers)
        consumer.join();

    std::sort(ids.begin(), ids.end());
    ASSERT_EQ(ids.size(), batch_count);
    for (size_t index = 0; index < batch_count; ++index)
        EXPECT_EQ(ids[index], static_cast<Int64>(index));
    EXPECT_EQ(state->consumers.size(), consumer_count);
    EXPECT_EQ(state->released_batches, batch_count);
    EXPECT_EQ(coordinator->state(), Lance::ScanCoordinator::State::Ended);
}

/// A fragment with deletion vectors can yield an empty batch before the surviving rows.
/// The empty batch must be skipped, not treated as the end of the scan.
TEST(LanceScanCoordinator, EmptyBatchDoesNotEndScan)
{
    for (const std::optional<UInt64> row_limit : {std::optional<UInt64>{}, std::optional<UInt64>{10}})
    {
        auto state = std::make_shared<FakeBatchProviderState>();
        std::vector<Lance::ExportedBatch> batches;
        batches.push_back(makeBatch(0, 0));
        batches.push_back(makeBatch(2, 2));
        batches.push_back(makeBatch(4, 0));
        auto coordinator = Lance::ScanCoordinator::createWithProvider(
            std::make_unique<FakeBatchProvider>(state, std::move(batches)),
            false,
            row_limit);

        std::vector<Int64> ids;
        while (auto batch = coordinator->nextBatch())
        {
            for (size_t row = 0; row < batch->recordBatch().rows(); ++row)
                ids.push_back(valueAt(batch->recordBatch(), row));
        }

        EXPECT_EQ(ids, (std::vector<Int64>{2, 3}));
        EXPECT_EQ(state->released_batches, 3);
        EXPECT_EQ(coordinator->state(), Lance::ScanCoordinator::State::Ended);
    }
}

TEST(LanceReadCancellation, SiblingReadsHaveIndependentHandles)
{
    auto first = std::make_shared<Lance::ReadCancellation>(nullptr);
    auto second = std::make_shared<Lance::ReadCancellation>(nullptr);

    EXPECT_NE(first->handle()->raw(), second->handle()->raw());
    first->requestCancel();
    EXPECT_NE(first->handle()->raw(), second->handle()->raw());
}

TEST(LanceScanCoordinator, ProducerErrorPropagatesOnce)
{
    constexpr size_t consumer_count = 4;
    auto state = std::make_shared<FakeBatchProviderState>();
    state->expected_initial_consumers = consumer_count;
    auto coordinator = Lance::ScanCoordinator::createWithProvider(std::make_unique<FakeBatchProvider>(state, 0, 0, true), false);

    std::atomic_size_t exceptions = 0;
    std::vector<std::thread> consumers;
    for (size_t index = 0; index < consumer_count; ++index)
    {
        consumers.emplace_back(
            [&]
            {
                try
                {
                    std::ignore = coordinator->nextBatch();
                }
                catch (const std::runtime_error &)
                {
                    ++exceptions;
                }
            });
    }
    for (auto & consumer : consumers)
        consumer.join();

    EXPECT_EQ(exceptions, 1);
    EXPECT_EQ(coordinator->state(), Lance::ScanCoordinator::State::Failed);
    EXPECT_TRUE(state->cancelled);
}

namespace
{

/// The first consumer fails to take the last batch, while the second one observes the natural end of the data.
class FailingWhileOtherConsumerEndsProvider final : public Lance::BatchProvider
{
public:
    std::optional<Lance::Scan::Batch> nextBatch() override
    {
        std::unique_lock lock(mutex);
        const bool is_first_call = calls == 0;
        ++calls;
        if (is_first_call)
        {
            failing_consumer_entered = true;
            condition.notify_all();
            condition.wait(lock, [&] { return release_failure; });
            throw std::runtime_error("fake Lance batch import error");
        }
        producer_stats.producer_eof = 1;
        return std::nullopt;
    }

    void releaseBatch(UInt64) noexcept override { }
    void requestCancel() noexcept override { }
    [[nodiscard]] const Lance::ArrowSchemaPtr & schema() const override { return projected_schema; }
    [[nodiscard]] Lance::Scan::Stats stats() const noexcept override
    {
        std::lock_guard lock(mutex);
        return producer_stats;
    }

    mutable std::mutex mutex;
    std::condition_variable condition;
    size_t calls = 0;
    bool failing_consumer_entered = false;
    bool release_failure = false;

private:
    Lance::ArrowSchemaPtr projected_schema = makeInt64Schema();
    Lance::Scan::Stats producer_stats;
};

}

TEST(LanceScanCoordinator, ConsumerErrorAfterNaturalEndPropagates)
{
    auto provider_holder = std::make_unique<FailingWhileOtherConsumerEndsProvider>();
    auto & provider = *provider_holder;
    auto coordinator = Lance::ScanCoordinator::createWithProvider(std::move(provider_holder), false);

    std::atomic_bool failing_consumer_threw = false;
    std::thread failing_consumer(
        [&]
        {
            try
            {
                std::ignore = coordinator->nextBatch();
            }
            catch (const std::runtime_error &)
            {
                failing_consumer_threw = true;
            }
        });
    {
        std::unique_lock lock(provider.mutex);
        provider.condition.wait(lock, [&] { return provider.failing_consumer_entered; });
    }

    EXPECT_FALSE(coordinator->nextBatch().has_value());
    EXPECT_EQ(coordinator->state(), Lance::ScanCoordinator::State::Ended);

    {
        std::lock_guard lock(provider.mutex);
        provider.release_failure = true;
    }
    provider.condition.notify_all();
    failing_consumer.join();

    EXPECT_TRUE(failing_consumer_threw);
    EXPECT_EQ(coordinator->state(), Lance::ScanCoordinator::State::Failed);
}

TEST(LanceScanCoordinator, CancelWakesWaitingConsumer)
{
    auto state = std::make_shared<FakeBatchProviderState>();
    state->block_until_cancel = true;
    auto coordinator = Lance::ScanCoordinator::createWithProvider(std::make_unique<FakeBatchProvider>(state, 0, 0), false);

    std::thread consumer([&] { EXPECT_FALSE(coordinator->nextBatch().has_value()); });
    {
        std::unique_lock lock(state->mutex);
        state->condition.wait(lock, [&] { return state->receiver_waiting; });
    }
    coordinator->cancel();
    consumer.join();

    EXPECT_TRUE(state->cancelled);
    EXPECT_EQ(coordinator->state(), Lance::ScanCoordinator::State::Cancelled);
}

TEST(LanceScanCoordinator, DestructorCancelsProvider)
{
    auto state = std::make_shared<FakeBatchProviderState>();
    {
        auto coordinator = Lance::ScanCoordinator::createWithProvider(std::make_unique<FakeBatchProvider>(state, 1, 1), false);
    }
    EXPECT_TRUE(state->cancelled);
}

TEST(LanceScanCoordinator, GlobalLimitSlicesLastBatch)
{
    auto state = std::make_shared<FakeBatchProviderState>();
    auto coordinator = Lance::ScanCoordinator::createWithProvider(std::make_unique<FakeBatchProvider>(state, 1, 8), false, 3);

    auto batch = coordinator->nextBatch();
    ASSERT_TRUE(batch.has_value());
    EXPECT_EQ(batch->rows(), 3);
    EXPECT_EQ(batch->recordBatch().rows(), 3);
    EXPECT_EQ(valueAt(batch->recordBatch(), 2), 2);
    batch.reset();
    EXPECT_EQ(state->released_batches, 1);
    EXPECT_TRUE(state->cancelled);
    EXPECT_EQ(coordinator->state(), Lance::ScanCoordinator::State::Ended);
    EXPECT_FALSE(coordinator->nextBatch().has_value());
}

TEST(LanceScanCoordinator, NoLimitConsumesCompleteBatch)
{
    auto state = std::make_shared<FakeBatchProviderState>();
    auto coordinator = Lance::ScanCoordinator::createWithProvider(std::make_unique<FakeBatchProvider>(state, 1, 8), false);

    auto batch = coordinator->nextBatch();
    ASSERT_TRUE(batch.has_value());
    EXPECT_EQ(batch->rows(), 8);
    batch.reset();
    EXPECT_FALSE(coordinator->nextBatch().has_value());
    EXPECT_FALSE(state->cancelled);
}

/// Sanitizer builds do not intercept allocations, so the memory tracker does not see them.
#if !defined(SANITIZER)
TEST(LanceScanCoordinator, ReleasingProducerBatchDoesNotCreditConsumerMemory)
{
    constexpr size_t rows = 1 << 20;
    constexpr Int64 batch_bytes = rows * sizeof(Int64);

    auto state = std::make_shared<FakeBatchProviderState>();
    std::unique_ptr<Lance::BatchProvider> provider;
    {
        /// Like the Rust producer on a Tokio thread, allocate the batch outside of the consumer's memory tracking.
        MemoryTrackerBlockerInThread blocker(VariableContext::User);
        provider = std::make_unique<FakeBatchProvider>(state, 1, rows);
    }
    auto coordinator = Lance::ScanCoordinator::createWithProvider(std::move(provider), false);

    std::thread consumer(
        [&]
        {
            ThreadStatus thread_status;
            auto & memory_tracker = CurrentThread::get().memory_tracker;

            auto batch = coordinator->nextBatch();
            ASSERT_TRUE(batch.has_value());
            EXPECT_EQ(batch->rows(), rows);

            /// The output converted from the batch stays alive after the batch is released.
            std::vector<Int64> retained_output(rows, 1);
            CurrentThread::flushUntrackedMemory();
            const Int64 charged_before_release = memory_tracker.get();
            EXPECT_GE(charged_before_release, batch_bytes);

            batch.reset();
            CurrentThread::flushUntrackedMemory();
            EXPECT_GT(memory_tracker.get(), charged_before_release - batch_bytes / 2);
            EXPECT_EQ(retained_output.back(), 1);
        });
    consumer.join();
    EXPECT_EQ(state->released_batches, 1);
}
#endif

TEST(LanceScanCoordinator, EmptyProviderEndsCleanly)
{
    auto state = std::make_shared<FakeBatchProviderState>();
    auto coordinator = Lance::ScanCoordinator::createWithProvider(std::make_unique<FakeBatchProvider>(state, 0, 0), false);

    EXPECT_FALSE(coordinator->nextBatch().has_value());
    EXPECT_EQ(coordinator->state(), Lance::ScanCoordinator::State::Ended);
}

TEST(LanceBatchSource, BuildsOneFieldMappingPerActiveSource)
{
    constexpr size_t batch_count = 4;
    auto state = std::make_shared<FakeBatchProviderState>();
    auto coordinator = Lance::ScanCoordinator::createWithProvider(
        std::make_unique<FakeBatchProvider>(state, batch_count, 1), false);
    const auto header = makeInt64Header();
    Lance::BatchSource first(header, header, coordinator, {}, {}, nullptr, FormatSettings{});
    Lance::BatchSource second(header, header, coordinator, {}, {}, nullptr, FormatSettings{});

    const auto mappings_before = CurrentThread::getProfileEvents()[ProfileEvents::LanceArrowFieldMappingsBuilt];
    const auto active_before = CurrentThread::getProfileEvents()[ProfileEvents::LanceBatchSourcesActive];
    const auto batches_before = CurrentThread::getProfileEvents()[ProfileEvents::LanceBatchesRead];

    EXPECT_TRUE(first.generate());
    EXPECT_TRUE(second.generate());
    EXPECT_TRUE(first.generate());
    EXPECT_TRUE(second.generate());
    EXPECT_FALSE(first.generate());
    EXPECT_FALSE(second.generate());

    EXPECT_EQ(CurrentThread::getProfileEvents()[ProfileEvents::LanceArrowFieldMappingsBuilt] - mappings_before, 2);
    EXPECT_EQ(CurrentThread::getProfileEvents()[ProfileEvents::LanceBatchSourcesActive] - active_before, 2);
    EXPECT_EQ(CurrentThread::getProfileEvents()[ProfileEvents::LanceBatchesRead] - batches_before, batch_count);
}

TEST(LanceBatchSource, ConvertsBatches)
{
    auto state = std::make_shared<FakeBatchProviderState>();
    std::vector<Lance::ExportedBatch> batches;
    batches.push_back(makeBatch(5, 3));
    auto coordinator = Lance::ScanCoordinator::createWithProvider(std::make_unique<FakeBatchProvider>(state, std::move(batches)), false);
    const auto header = makeInt64Header();
    Lance::BatchSource source(header, header, coordinator, {}, {}, nullptr, FormatSettings{});

    auto chunk = source.generate();
    ASSERT_TRUE(chunk);
    ASSERT_EQ(chunk.getNumColumns(), 1);
    ASSERT_EQ(chunk.getNumRows(), 3);
    EXPECT_EQ(chunk.getColumns().front()->getInt(0), 5);
    EXPECT_EQ(chunk.getColumns().front()->getInt(2), 7);
    EXPECT_FALSE(source.generate());
    EXPECT_EQ(state->released_batches, 1);
}

TEST(LanceBatchSource, DuplicateFieldsCancelCoordinatorAndPropagate)
{
    auto state = std::make_shared<FakeBatchProviderState>();
    std::vector<Lance::ExportedBatch> batches;
    batches.push_back(makeDuplicateFieldBatch());
    auto coordinator = Lance::ScanCoordinator::createWithProvider(
        std::make_unique<FakeBatchProvider>(state, std::move(batches), makeDuplicateFieldSchema()), false);
    const auto header = makeInt64Header();
    Lance::BatchSource source(header, header, coordinator, {}, {}, nullptr, FormatSettings{});

    EXPECT_THROW(std::ignore = source.generate(), Exception);
    EXPECT_TRUE(state->cancelled);
    EXPECT_EQ(coordinator->state(), Lance::ScanCoordinator::State::Cancelled);
}

class LanceCountSource : public testing::TestWithParam<std::tuple<size_t, size_t, std::vector<size_t>>>
{
};

TEST_P(LanceCountSource, EmitsBoundedZeroColumnChunksAndCountsOnce)
{
    const auto [rows, max_block_size, expected_chunk_rows] = GetParam();
    auto provider = std::make_unique<FakeCountProvider>(rows);
    auto * provider_ptr = provider.get();
    Lance::CountSource source(Block{}, std::move(provider), max_block_size);

    std::vector<size_t> chunk_rows;
    while (true)
    {
        auto chunk = source.generate();
        if (!chunk)
            break;
        EXPECT_EQ(chunk.getNumColumns(), 0);
        chunk_rows.push_back(chunk.getNumRows());
    }

    EXPECT_EQ(chunk_rows, expected_chunk_rows);
    EXPECT_EQ(provider_ptr->count_calls, 1);
    EXPECT_FALSE(provider_ptr->cancelled);
}

INSTANTIATE_TEST_SUITE_P(
    Boundaries,
    LanceCountSource,
    testing::Values(
        std::tuple<size_t, size_t, std::vector<size_t>>{0, 4, {}},
        std::tuple<size_t, size_t, std::vector<size_t>>{1, 4, {1}},
        std::tuple<size_t, size_t, std::vector<size_t>>{4, 4, {4}},
        std::tuple<size_t, size_t, std::vector<size_t>>{9, 4, {4, 4, 1}}));

TEST(LanceCountSource, RejectsZeroMaxBlockSize)
{
    EXPECT_THROW(
        Lance::CountSource(Block{}, std::make_unique<FakeCountProvider>(1), 0),
        Exception);
}

TEST(LanceCountSource, EmitsDefaultPhysicalColumns)
{
    const auto header = makeInt64Header();
    Lance::CountSource source(header, std::make_unique<FakeCountProvider>(3), 2);

    auto first = source.generate();
    ASSERT_TRUE(first);
    ASSERT_EQ(first.getNumColumns(), 1);
    ASSERT_EQ(first.getNumRows(), 2);
    EXPECT_EQ(first.getColumns().front()->getInt(0), 0);
    EXPECT_EQ(first.getColumns().front()->getInt(1), 0);

    auto second = source.generate();
    ASSERT_TRUE(second);
    ASSERT_EQ(second.getNumColumns(), 1);
    ASSERT_EQ(second.getNumRows(), 1);
    EXPECT_EQ(second.getColumns().front()->getInt(0), 0);
    EXPECT_FALSE(source.generate());
}

TEST(LanceCountSource, CountFailureCancelsAndPropagates)
{
    auto provider = std::make_unique<FakeCountProvider>(std::nullopt, true);
    auto * provider_ptr = provider.get();
    Lance::CountSource source(Block{}, std::move(provider), 1);
    EXPECT_THROW(std::ignore = source.generate(), std::runtime_error);
    EXPECT_EQ(provider_ptr->count_calls, 1);
    EXPECT_TRUE(provider_ptr->cancelled);
}

#endif
