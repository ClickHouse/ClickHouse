#include <Interpreters/HashJoin/HashJoinPartitionedBuild.h>

#include <base/scope_guard.h>
#include <Common/AllocatorWithMemoryTracking.h>
#include <Common/Exception.h>

#include <algorithm>
#include <new>
#include <utility>

namespace DB::ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace DB::JoinPartitionedBuild
{

Result BuildWorker::run(const BuildTask & task, Operations & operations)
{
    for (;;)
    {
        const InputBlock * input = claimInput();
        const size_t output_bytes = input ? build.outputBytes(*input) : 0;

        /// Insert while waiting for space, then insert what the other workers publish after the last block is taken.
        while (!input || !build.tryReserveOutput(output_bytes))
        {
            if (build.stopped())
                return Result::Stopped;

            if (auto partition = takeReadyPartition())
            {
                if (!operations.insert(*partition) || task.exhausted())
                    return Result::Refused;
                /// Leave the records to the destructor, which stops the build before it frees them.
                if (build.stopped())
                    return Result::Stopped;
                build.freeBuffers(partition->first);
            }
            else if (input)
                waitForSpaceOrPartition(output_bytes);
            else if (!build.waitForMorePartitions())
                return build.stopped() ? Result::Stopped : Result::Complete;
        }

        reserved_output_bytes = output_bytes;
        /// Skipped rows and empty buckets need less than the reservation.
        SCOPE_EXIT({ build.releaseOutput(std::exchange(reserved_output_bytes, 0)); });
        if (build.stopped())
            return Result::Stopped;
        operations.scatter(*this, *input);
        build.publishBlock();
    }
}

const InputBlock * BuildWorker::claimInput()
{
    size_t index = build.next_block.load(std::memory_order_relaxed);
    while (index < build.blocks.size() && !build.stopped())
        if (build.next_block.compare_exchange_weak(index, index + 1, std::memory_order_relaxed))
            return &build.blocks[index];
    return nullptr;
}

void BuildWorker::allocateDestinations()
{
    for (size_t partition = 0; partition < build.layout.partition_count; ++partition)
    {
        const UInt32 rows = rows_per_partition[partition];
        if (!rows)
            continue;

        const size_t bytes = build.layout.bufferBytes(rows);
        if (bytes > reserved_output_bytes)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Scatter buffer requires {} bytes, reserved {}", bytes, reserved_output_bytes);
        auto * buffer = new (allocateWithMemoryTracking(bytes, 0)) Buffer{nullptr, rows};
        reserved_output_bytes -= bytes;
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

void BuildWorker::publishDestinations(size_t clause)
{
    const size_t first_queue = clause * build.layout.partition_count;
    for (size_t offset = 0; offset < build.worker_count; ++offset)
    {
        const size_t lock_index = (home_lock + offset) % build.worker_count;
        if (!std::exchange(has_destinations[lock_index], 0))
            continue;

        std::unique_lock lock(build.queue_locks[lock_index].mutex);
        bool ready = false;
        for (size_t partition = lock_index; partition < destinations.size(); partition += build.worker_count)
        {
            if (Buffer * buffer = std::exchange(destinations[partition], nullptr))
            {
                auto & queue = build.queues[first_queue + partition];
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
    if (build.queue_ready[home_lock].load())
        return home_lock;

    /// Start at a different group each time, so that idle workers spread across the groups.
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
    size_t partition = 0;
    size_t largest_rows = 0;
    const size_t partition_count = build.layout.partition_count;
    for (size_t first_queue = 0; first_queue < build.queues.size(); first_queue += partition_count)
    {
        for (size_t index = first_queue + *chosen; index < first_queue + partition_count; index += build.worker_count)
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
        /// Stop first: with these records freed, another worker could take the build for `finished`.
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

void SharedBuild::publishBlock()
{
    if (unpublished_blocks.fetch_sub(1) == 1)
        wakeup.notify();
}

bool SharedBuild::finished() const noexcept
{
    /// Read the count first. Once it is zero, no worker reserves output any more.
    return unpublished_blocks.load() == 0 && available_output_bytes.load() == output_capacity;
}

bool SharedBuild::waitForMorePartitions()
{
    WaitingWorker waiting(wakeup);
    while (!stopped())
    {
        if (finished())
            return false;
        if (hasReadyPartition())
            return true;
        wakeup.work_or_space_available.wait(waiting.lock);
    }
    return false;
}

void Wakeup::notify()
{
    if (waiting_workers.load() != 0)
        notifyAfterAnyChange();
}

void Wakeup::notifyAfterAnyChange()
{
    std::lock_guard lock(mutex);
    work_or_space_available.notify_all();
}

void SharedBuild::stop() noexcept
{
    stop_requested.store(true);
    wakeup.notify();
}

bool SharedBuild::isReferenced(UInt32 block_no) const
{
    return referenced_blocks.empty() || referenced_blocks[block_no - first_block_no];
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

size_t SharedBuild::outputBytes(const InputBlock & block) const
{
    return block.clauses.size() * layout.maxOutputBytes(block.clauses.front().join_mask_column.getSize());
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

Layout layoutOf(const HashJoinTable & table, bool keeps_set_blocks)
{
    const auto of_maps = [&]<typename Maps>
    {
        return table.dispatchType(
            [&]<HashJoin::Type type>() -> Layout
            {
                using Map = JoinMapOf<type, Maps>;
                const size_t record_bytes = withLocator<Maps>(
                    keeps_set_blocks,
                    []<Locator locator>()
                    {
                        return KeyAndRowRef<typename Map::key_type, std::is_same_v<Maps, HashJoin::MapsAsof>, locator>::bytes;
                    });
                return {.partition_count = Map::NUM_BUCKETS, .record_bytes = record_bytes};
            });
    };
    if (table.holds<HashJoin::MapsOne>())
        return of_maps.template operator()<HashJoin::MapsOne>();
    if (table.holds<HashJoin::MapsAll>())
        return of_maps.template operator()<HashJoin::MapsAll>();
    if (table.holds<HashJoin::MapsAsof>())
        return of_maps.template operator()<HashJoin::MapsAsof>();
    return of_maps.template operator()<HashJoin::MapsSet>();
}

SharedBuild::SharedBuild(
    const Layout & layout_,
    size_t workers,
    size_t clauses,
    VectorWithMemoryTracking<InputBlock> blocks_,
    size_t output_capacity_,
    bool tracks_referenced_blocks,
    const std::atomic<bool> & cancelled_,
    Wakeup & wakeup_)
    : layout(layout_)
    , worker_count(std::min(workers, layout.partition_count))
    , output_capacity(output_capacity_)
    , queues(clauses * layout.partition_count)
    , queue_locks(worker_count)
    , queue_ready(worker_count)
    , blocks(std::move(blocks_))
    , unpublished_blocks(blocks.size())
    , available_output_bytes(output_capacity)
    , cancelled(cancelled_)
    , wakeup(wakeup_)
{
    if (tracks_referenced_blocks && !blocks.empty())
    {
        const auto [first, last] = std::ranges::minmax_element(blocks, {}, &InputBlock::block_no);
        first_block_no = first->block_no;
        referenced_blocks.resize(last->block_no - first_block_no + 1);
    }
}

SharedBuild::~SharedBuild()
{
    for (auto & queue : queues)
        freeBuffers(queue.first);
    chassert(available_output_bytes.load() == output_capacity);
}

BuildWorker::BuildWorker(SharedBuild & build_, size_t worker_index)
    : build(build_)
    , home_lock(worker_index % build.worker_count)
    , start_search_at(home_lock)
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
