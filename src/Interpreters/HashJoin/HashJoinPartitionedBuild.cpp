#include <Interpreters/HashJoin/HashJoinPartitionedBuild.h>

#include <base/scope_guard.h>
#include <Common/AllocatorWithMemoryTracking.h>
#include <Common/Exception.h>

#include <algorithm>
#include <bit>
#include <new>
#include <utility>

namespace DB::ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace DB::JoinPartitionedBuild
{
namespace
{
constexpr size_t scatter_bytes_per_partition = 2 * 4096;
}

BuildResult BuildWorker::run(const BuildTask & task, Operations & operations)
{
    for (;;)
    {
        auto input = claimInputBatch();

        /// Insert while waiting for space, then drain what other workers publish after we run out of blocks.
        while (!input || !build.tryReserveOutput(input->reserved_output_bytes))
        {
            if (build.stopped())
                return {};

            if (auto partition = takeReadyPartition())
            {
                if (!operations.insert(*partition) || (task.settings.check_spill_budget && task.exhausted()))
                    return {.capacity_limit_reached = true};
                build.freeBuffers(partition->first);
            }
            else if (input)
                waitForSpaceOrPartition(input->reserved_output_bytes);
            else if (!build.waitForMorePartitions())
                return {};
        }

        /// Skipped rows and empty partitions need less than the pre-histogram bound.
        SCOPE_EXIT({ build.releaseOutput(input->reserved_output_bytes); });
        if (build.stopped())
            return {};
        operations.scatter(*this, *input);
        build.publishBlocks(input->blocks.size());
    }
}

std::optional<InputBatch> BuildWorker::claimInputBatch()
{
    const auto & layout = build.layout;
    const size_t per_worker_bytes = build.output_capacity / build.worker_count;
    const size_t end_block = build.endBlock();
    size_t first = build.next_block.load(std::memory_order_relaxed);
    while (first < end_block && !build.stopped())
    {
        InputBatch batch;
        size_t retained_bytes = 0;
        size_t end = first;
        while (end < end_block && end - first < build.max_blocks_per_batch)
        {
            const auto & block = build.blocks[end];
            const size_t rows = block.selector.size();
            const size_t source_rows = block.join_masks.front().getSize();
            const size_t retained = retained_bytes + layout.retainedBytes(rows, source_rows);
            const size_t output = layout.maxOutputBytes(batch.rows + rows);

            /// The first block can exceed one worker's share because the plan covers the largest block.
            if (end != first
                && (output > per_worker_bytes || retained > build.retained_bytes_per_worker
                    || batch.rows + rows > std::numeric_limits<UInt32>::max()))
                break;
            batch.rows += rows;
            batch.source_rows += source_rows;
            retained_bytes = retained;
            batch.reserved_output_bytes = output;
            ++end;
        }
        if (build.next_block.compare_exchange_weak(first, end, std::memory_order_relaxed))
        {
            batch.blocks = std::span(build.blocks).subspan(first, end - first);
            return batch;
        }
    }
    return std::nullopt;
}

void BuildWorker::allocateDestinations(InputBatch & batch)
{
    for (size_t partition = 0; partition < build.layout.partition_count; ++partition)
    {
        const UInt32 rows = rows_per_partition[partition];
        if (!rows)
            continue;

        const size_t bytes = build.layout.bufferBytes(rows);
        if (bytes > batch.reserved_output_bytes)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Scatter buffer requires {} bytes, reserved {}", bytes, batch.reserved_output_bytes);
        auto * buffer = new (allocateWithMemoryTracking(bytes, 0)) Buffer{nullptr, rows};
        batch.reserved_output_bytes -= bytes;
        destinations[partition] = buffer;
        cursors[partition] = buffer->data();
        has_destinations[build.lockFor(partition)] = 1;
    }
}

void SharedBuild::markReadyAndUnlock(size_t lock_index, std::unique_lock<std::mutex> lock)
{
    if (queue_ready[lock_index].load(std::memory_order_relaxed))
        return;

    queue_ready[lock_index].store(true);
    lock.unlock();
    wakeup.notify();
}

void BuildWorker::publishDestinations()
{
    for (size_t offset = 0; offset < build.worker_count; ++offset)
    {
        const size_t lock_index = (worker_index + offset) % build.worker_count;
        if (!std::exchange(has_destinations[lock_index], 0))
            continue;

        std::unique_lock lock(build.queue_locks[lock_index].mutex);
        bool ready = false;
        for (size_t partition = lock_index; partition < destinations.size(); partition += build.worker_count)
        {
            if (Buffer * buffer = std::exchange(destinations[partition], nullptr))
            {
                auto & queue = build.queues[partition];
                queue.append(buffer);
                ready |= !queue.has_writer;
            }
        }
        if (ready)
            build.markReadyAndUnlock(lock_index, std::move(lock));
    }
}

std::optional<size_t> BuildWorker::chooseQueueLock() const
{
    if (build.queue_ready[worker_index].load())
        return worker_index;

    /// Rotate the starting point for stealing so that idle workers spread across groups.
    for (size_t offset = 0; offset < build.worker_count; ++offset)
    {
        const size_t index = (start_search_at + offset) % build.worker_count;
        if (build.queue_ready[index].load())
            return index;
    }
    return std::nullopt;
}

std::optional<PartitionToInsert> BuildWorker::takeReadyPartition()
{
    if (build.stopped())
        return std::nullopt;

    const auto chosen = chooseQueueLock();
    if (!chosen)
        return std::nullopt;

    std::lock_guard lock(build.queue_locks[*chosen].mutex);
    size_t ready = 0;
    size_t partition = *chosen;
    size_t largest_rows = 0;
    for (size_t index = *chosen; index < build.queues.size(); index += build.worker_count)
    {
        const auto & queue = build.queues[index];
        if (queue.has_writer || !queue.first)
            continue;
        ++ready;
        if (queue.rows > largest_rows)
        {
            largest_rows = queue.rows;
            partition = index;
        }
    }
    if (!ready)
        return std::nullopt; /// Another thread got there first. Both wait paths recheck.
    if (ready == 1)
        build.queue_ready[*chosen].store(false);

    const auto detached = std::exchange(build.queues[partition], PartitionQueue{.has_writer = true});
    start_search_at = (*chosen + 1) % build.worker_count;
    return std::optional<PartitionToInsert>(std::in_place, build, partition, detached.first, detached.rows);
}

PartitionToInsert::~PartitionToInsert()
{
    if (first)
    {
        build.stop();
        build.freeBuffers(first);
        return;
    }
    if (build.stopped())
        return;

    const size_t lock_index = build.lockFor(index);
    std::unique_lock lock(build.queue_locks[lock_index].mutex);
    auto & queue = build.queues[index];
    queue.has_writer = false;
    if (queue.first)
        build.markReadyAndUnlock(lock_index, std::move(lock));
}

namespace
{
/// Register under the notifier's mutex and recheck the predicate before sleeping to avoid a lost wakeup.
struct WaitingWorker
{
    Wakeup & wakeup;
    std::unique_lock<std::mutex> lock;

    explicit WaitingWorker(Wakeup & wakeup_)
        : wakeup(wakeup_)
        , lock(wakeup.mutex)
    {
        wakeup.waiting_workers.fetch_add(1);
    }

    ~WaitingWorker() { wakeup.waiting_workers.fetch_sub(1); }
};
}

bool SharedBuild::hasReadyPartition() const
{
    return std::ranges::any_of(queue_ready, [](const auto & ready) { return ready.load(); });
}

void BuildWorker::waitForSpaceOrPartition(size_t bytes_needed)
{
    const auto can_continue
        = [&] { return build.stopped() || build.available_output_bytes.load() >= bytes_needed || build.hasReadyPartition(); };

    WaitingWorker waiting(build.wakeup);
    build.wakeup.work_or_space_available.wait(waiting.lock, can_continue);
}

void SharedBuild::startStep()
{
    next_block.store(first_block, std::memory_order_relaxed);
    unpublished_blocks.store(endBlock() - first_block, std::memory_order_relaxed);
}

void SharedBuild::publishBlocks(size_t count)
{
    if (unpublished_blocks.fetch_sub(count) == count)
        wakeup.notify();
}

bool SharedBuild::waitForMorePartitions()
{
    WaitingWorker waiting(wakeup);
    while (!stopped())
    {
        /// Read the count first. The final worker publishes its buffers before reaching zero.
        const bool all_blocks_published = unpublished_blocks.load() == 0;
        if (hasReadyPartition())
            return true;
        if (all_blocks_published)
            return false;
        wakeup.work_or_space_available.wait(waiting.lock);
    }
    return false;
}

void Wakeup::notify()
{
    if (waiting_workers.load() != 0)
    {
        std::lock_guard lock(mutex);
        work_or_space_available.notify_all();
    }
}

void SharedBuild::stop() noexcept
{
    stop_requested.store(true);
    wakeup.notify();
}

void PartitionQueue::append(Buffer * buffer) noexcept
{
    if (last)
        last->next = buffer;
    else
        first = buffer;
    last = buffer;
    rows += buffer->row_count;
}

void SharedBuild::freeBuffers(Buffer *& first) noexcept
{
    size_t freed_bytes = 0;
    while (first)
    {
        Buffer * buffer = first;
        first = buffer->next;
        const size_t bytes = layout.bufferBytes(buffer->row_count);
        deallocateWithMemoryTracking(buffer, bytes);
        freed_bytes += bytes;
    }
    releaseOutput(freed_bytes);
}

bool SharedBuild::tryReserveOutput(size_t bytes) noexcept
{
    size_t available = available_output_bytes.load();
    while (available >= bytes)
    {
        if (available_output_bytes.compare_exchange_weak(available, available - bytes))
            return true;
    }
    return false;
}

void SharedBuild::releaseOutput(size_t bytes) noexcept
{
    if (bytes)
    {
        available_output_bytes.fetch_add(bytes);
        wakeup.notify();
    }
}

namespace
{
Layout layoutOf(const HashJoinTable & table, size_t key_columns, bool keep_blocks)
{
    return table.dispatchMaps(
        [&]<typename Maps>
        {
            return table.dispatchType(
                [&]<HashJoin::Type type>() -> Layout
                {
                    using Map = JoinMapOf<type, Maps>;
                    using Key = typename Map::key_type;
                    const size_t record_bytes = withLocator<Maps>(
                        keep_blocks,
                        []<Locator locator>()
                        {
                            using Record = KeyAndRowRef<Key, std::is_same_v<Maps, HashJoin::MapsAsof>, locator>;
                            return Record::bytes;
                        });
                    using KeyGetter = typename KeyGetterForType<type, Map>::Type;
                    using Source = BlockKeys<KeyGetter, Key>;
                    return {
                        .partition_count = Map::NUM_BUCKETS,
                        .record_bytes = record_bytes,
                        .saved_hash_bytes = std::is_same_v<Key, std::string_view> ? sizeof(size_t) : 0,
                        .prepared_key_bytes = Source::prepared ? sizeof(Key) : 0,
                        .key_columns = key_columns,
                        .block_bytes = sizeof(Source),
                        .needs_skip_map = PreparedKeyGetter<KeyGetter>};
                });
        });
}
}

size_t Layout::retainedBytes(size_t rows, size_t source_rows) const
{
    const size_t routes = rows * (sizeof(UInt16) + saved_hash_bytes);
    const size_t keys = prepared_key_bytes ? source_rows * prepared_key_bytes + 128 : 0;
    return block_bytes + routes + keys;
}

size_t Layout::temporaryBytes(size_t source_rows) const
{
    /// Sparse selections can need two skip maps alongside the merged null map.
    const size_t mask_bytes = std::bit_ceil(source_rows + 128);
    return key_columns * 128 + (needs_skip_map ? 3 : 1) * mask_bytes + hash_scratch_bytes;
}

size_t Layout::bufferBytes(size_t rows) const
{
    return sizeof(Buffer) + rows * record_bytes;
}

size_t Layout::maxOutputBytes(size_t rows) const
{
    return rows * record_bytes + std::min(rows, partition_count) * sizeof(Buffer);
}

Plan::Plan(const HashJoinTable & table, size_t workers, size_t block_count_, size_t key_columns, bool keep_blocks)
    : layout(layoutOf(table, key_columns, keep_blocks))
    , worker_count(std::min(workers, layout.partition_count))
    , block_count(block_count_)
    , track_referenced_blocks(table.holds<HashJoin::MapsOne>() || table.holds<HashJoin::MapsSet>())
{
}

void Plan::addBlock(UInt32 block_no, size_t rows, size_t source_rows)
{
    first_block_no = std::min(first_block_no, block_no);
    last_block_no = std::max(last_block_no, block_no);
    temporary_bytes_per_worker = std::max(temporary_bytes_per_worker, layout.temporaryBytes(source_rows));
    if (layout.partition_count == 1)
        return;

    const size_t output = layout.maxOutputBytes(rows);
    largest_output_bytes = std::max(largest_output_bytes, output);
    total_output_bytes = JoinSpillBudget::add(total_output_bytes, output);
    output_capacity = std::min(total_output_bytes, JoinSpillBudget::mul(worker_count, largest_output_bytes));

    const size_t retained = layout.retainedBytes(rows, source_rows);
    retained_bytes_per_worker = std::max(retained_bytes_per_worker, retained);
    total_retained_bytes = JoinSpillBudget::add(total_retained_bytes, retained);
}

size_t Plan::fixedBytes(size_t workers, size_t retained_per_worker) const
{
    const size_t per_partition = sizeof(UInt32) + sizeof(char *) + sizeof(Buffer *);
    const size_t per_worker = layout.partition_count * per_partition + workers * sizeof(UInt8);
    const size_t queues = layout.partition_count * sizeof(PartitionQueue) + workers * (sizeof(QueueLock) + sizeof(std::atomic<bool>));
    const size_t marks = referencedBlockCount() * sizeof(UInt8);
    const size_t metadata = sizeof(SharedBuild) + block_count * sizeof(InputBlock) + marks;
    const size_t scheduling = layout.partition_count == 1 ? 0 : queues + workers * per_worker;
    const size_t retained = std::min(total_retained_bytes, JoinSpillBudget::mul(workers, retained_per_worker));
    const size_t scratch = JoinSpillBudget::add(retained, JoinSpillBudget::mul(workers, temporary_bytes_per_worker));
    return JoinSpillBudget::add(metadata + scheduling, scratch);
}

size_t Plan::minimumBytes() const
{
    return JoinSpillBudget::add(fixedBytes(1, retained_bytes_per_worker), largest_output_bytes);
}

size_t Plan::bytes() const
{
    return JoinSpillBudget::add(fixedBytes(worker_count, retained_bytes_per_worker), output_capacity);
}

size_t Plan::extendForBatching(size_t available, size_t cell_bytes)
{
    const size_t target = std::max(worker_count * layout.partition_count * scatter_bytes_per_partition, cell_bytes / 5);
    const size_t minimum = bytes();
    const size_t limit = JoinSpillBudget::add(minimum, available);
    size_t upper = std::min({total_output_bytes, target, limit});
    if (upper <= output_capacity)
        return 0;

    /// More output can wait for insertion even when each scatter processes one block.
    if (!can_batch || block_count / worker_count < 2)
    {
        const size_t extra = std::min(available, upper - output_capacity);
        output_capacity += extra;
        return extra;
    }

    const auto retained = [&](size_t output)
    {
        const size_t rows = output / worker_count / layout.record_bytes;
        return std::max(retained_bytes_per_worker, layout.retainedBytes(rows, rows));
    };
    const auto fits = [&](size_t output) { return fixedBytes(worker_count, retained(output)) <= limit - output; };
    if (!fits(upper))
    {
        size_t lower = output_capacity;
        while (lower < upper)
        {
            const size_t mid = lower + (upper - lower) / 2 + 1;
            if (fits(mid))
                lower = mid;
            else
                upper = mid - 1;
        }
    }
    if (upper <= output_capacity)
        return 0;

    output_capacity = upper;
    retained_bytes_per_worker = retained(upper);
    max_blocks_per_batch = block_count / worker_count;
    return bytes() - minimum;
}

SharedBuild::SharedBuild(const Plan & plan, const std::atomic<bool> & cancelled_, Wakeup & wakeup_)
    : layout(plan.layout)
    , worker_count(plan.worker_count)
    , max_blocks_per_batch(plan.max_blocks_per_batch)
    , retained_bytes_per_worker(plan.retained_bytes_per_worker)
    , output_capacity(plan.output_capacity)
    , queues(layout.partition_count == 1 ? 0 : layout.partition_count)
    , queue_locks(queues.empty() ? 0 : worker_count)
    , queue_ready(queue_locks.size())
    , first_block_no(plan.first_block_no)
    , referenced_blocks(plan.referencedBlockCount())
    , available_output_bytes(output_capacity)
    , cancelled(cancelled_)
    , wakeup(wakeup_)
{
    blocks.reserve(plan.block_count);
}

SharedBuild::~SharedBuild()
{
    for (auto & queue : queues)
        freeBuffers(queue.first);
    chassert(available_output_bytes.load() == output_capacity);
}

BuildWorker::BuildWorker(SharedBuild & build_, size_t worker_index_)
    : build(build_)
    , worker_index(worker_index_)
    , start_search_at(worker_index)
    , rows_per_partition(build.layout.partition_count)
    , cursors(build.layout.partition_count)
    , destinations(build.layout.partition_count)
    , has_destinations(build.worker_count)
{
}

BuildWorker::~BuildWorker()
{
    for (auto & buffer : destinations)
        if (buffer)
            build.freeBuffers(buffer);
}

}
