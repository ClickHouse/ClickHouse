#include <Interpreters/FileCache/EvictionCandidates.h>
#include <Interpreters/FileCache/Metadata.h>
#include <base/EnumReflection.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>

#include <ranges>


namespace ProfileEvents
{
    extern const Event FilesystemCacheEvictMicroseconds;
    extern const Event FilesystemCacheFailedEvictionCandidates;
}

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int FAULT_INJECTED;
}

namespace FailPoints
{
    extern const char file_cache_dynamic_resize_fail_to_evict[];
    extern const char file_cache_pause_eviction_after_removing_files[];
    extern const char file_cache_pause_eviction_with_locked_key[];
}

void QueueEvictionInfo::releaseHoldSpace(const CacheStateGuard::Lock & lock)
{
    if (hold_space)
    {
        hold_space->release(lock);
        hold_space = {};
    }
}

std::string QueueEvictionInfo::toString() const
{
    WriteBufferFromOwnString wb;
    wb << "description: " << description;
    wb << ", " << "user: " << user_id;
    wb << ", " << "size to evict: " << size_to_evict;
    wb << ", " << "elements to evict: " << elements_to_evict;
    if (hold_space)
    {
        wb << ", " << "hold space size: " << hold_space->getSize();
        wb << ", " << "hold space elements: " << hold_space->getElements();
    }
    return wb.str();
}

void QueueEvictionInfo::setEvictTarget(const QueueEvictionInfo & other)
{
    size_to_evict = other.size_to_evict;
    elements_to_evict = other.elements_to_evict;
}

void QueueEvictionInfo::absorbHoldSpace(IFileCachePriority::HoldSpacePtr other_hold)
{
    if (!other_hold)
        return;
    if (hold_space)
        hold_space->merge(std::move(other_hold));
    else
        hold_space = std::move(other_hold);
}

EvictionInfo::EvictionInfo(QueueID queue_id, QueueEvictionInfoPtr info)
{
    addImpl(queue_id, std::move(info), /* replace_if_exists */false);
}

std::string EvictionInfo::toString() const
{
    WriteBufferFromOwnString wb;
    wb << "total size to evict: " << size_to_evict
       << ", total elements to evict: " << elements_to_evict
       << ", total hold size: " << hold_size
       << ", total hold elements: " << hold_elements;
    for (const auto & [queue_id, info] : *this)
        wb << ", [queue id " << queue_id << ", " << info->toString() << "]";
    return wb.str();
}

void EvictionInfo::releaseHoldSpace(const CacheStateGuard::Lock & lock)
{
    for (auto & [_, elem] : *this)
        elem->releaseHoldSpace(lock);
    hold_size = 0;
    hold_elements = 0;
}

void EvictionInfo::add(EvictionInfoPtr && info)
{
    /// Take the pins before moving the entries: if `addImpl` throws mid-loop,
    /// already-moved entries must not outlive the pins they rely on.
    takeKeptAliveCacheUsage(*info);
    for (auto && [queue_id, info_] : *info)
        addImpl(queue_id, std::move(info_), /* replace_if_exists */false);
}

void EvictionInfo::addOrUpdate(EvictionInfoPtr && info)
{
    takeKeptAliveCacheUsage(*info);
    for (auto && [queue_id, info_] : *info)
        addImpl(queue_id, std::move(info_), /* replace_if_exists */true);
}

void EvictionInfo::addImpl(
    const QueueID & queue_id,
    QueueEvictionInfoPtr info,
    bool replace_if_exists)
{
    const size_t incoming_size = info->size_to_evict;
    const size_t incoming_elements = info->elements_to_evict;
    const size_t incoming_hold_size = info->hold_space ? info->hold_space->getSize() : 0;
    const size_t incoming_hold_elements = info->hold_space ? info->hold_space->getElements() : 0;

    auto [it, inserted] = try_emplace(queue_id, std::move(info));
    if (inserted)
    {
        size_to_evict += incoming_size;
        elements_to_evict += incoming_elements;
        hold_size += incoming_hold_size;
        hold_elements += incoming_hold_elements;
        return;
    }

    if (!replace_if_exists)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Queue with id {} already exists", queue_id);

    /// Target is replaced — adjust by delta. Hold is additive — just add incoming.
    size_to_evict -= it->second->size_to_evict;
    elements_to_evict -= it->second->elements_to_evict;
    it->second->setEvictTarget(*info);
    it->second->absorbHoldSpace(std::move(info->hold_space));
    size_to_evict += it->second->size_to_evict;
    elements_to_evict += it->second->elements_to_evict;
    hold_size += incoming_hold_size;
    hold_elements += incoming_hold_elements;
}

const QueueEvictionInfo & EvictionInfo::get(const QueueID & queue_id) const
{
    if (auto it = find(queue_id); it != end())
    {
        return *it->second;
    }
    else
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Eviction info for queue with id {} does not exist ({})",
            queue_id, toString());
    }
}

std::string EvictionCandidates::FailedCandidates::getFirstErrorMessage() const
{
    if (failed_candidates_per_key.empty())
        return "";

    const auto & first_failed = failed_candidates_per_key[0];
    if (!first_failed.error_messages.empty())
        return first_failed.error_messages[0];

    chassert(false);
    return "";
}

EvictionCandidates::EvictionCandidates(IFileCachePriority::OnEvictCallback on_evict_callback_)
    : log(getLogger("EvictionCandidates"))
    , on_evict_callback(std::move(on_evict_callback_))
{
}

EvictionCandidates::~EvictionCandidates()
{
    /// Here `queue_entries_to_invalidate` contains queue entries
    /// for file segments which were successfully removed in evict().
    /// This set is non-empty in destructor only if there was
    /// an exception before we called finalize() or in the middle of finalize().
    LOG_TEST(log, "Will invalidate {} queue entries", queue_entries_to_invalidate.size());
    for (const auto & iterator : queue_entries_to_invalidate)
    {
        /// In this case we need to finalize the state of queue entries
        /// which correspond to removed files segments to make sure
        /// consistent state of cache.
        iterator->invalidate();
    }

    /// We cannot reset evicting flag if we already removed queue entries.
    if (removed_queue_entries)
        return;

    /// Here `candidates` contain only those file segments
    /// which failed to be removed during evict()
    /// because there was some exception before evict()
    /// or in the middle of evict().
    for (const auto & [key, key_candidates] : candidates)
    {
        // Reset the evicting state
        // (as the corresponding file segments were not yet removed).
        for (const auto & candidate : key_candidates.candidates)
            candidate->resetEvictingFlag();
    }
}

void EvictionCandidates::add(const FileSegmentMetadataPtr & candidate, LockedKey & locked_key)
{
    const auto & queue_iterator = candidate->getQueueIterator();
    if (!queue_iterator)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Queue iterator is not set for eviction candidate");

    auto * guard = &queue_iterator->getPriorityGuard();
    auto [it, inserted] = candidates.try_emplace(locked_key.getKey(), locked_key.getKeyMetadata(), guard);
    if (inserted)
    {
        /// All candidates of one key share one priority guard, so the key is
        /// registered under that guard only once.
        candidates_by_priority_guard[guard].push_back(locked_key.getKey());
    }
    else
    {
        /// `removeQueueEntries` takes one write lock per guard and iterates all candidates of
        /// each key under it, so all candidates of one key must share that guard.
        chassert(&it->second.candidates.front()->getQueueIterator()->getPriorityGuard() == guard,
                 "Candidate's guard differs from previously registered guard for the same key");
    }

    it->second.candidates.push_back(candidate);
    candidate->setEvictingFlag(locked_key);
    ++candidates_size;
    candidates_bytes += candidate->size();
}

void EvictionCandidates::addAfterEvictWriteCallback(CachePriorityGuard * guard, AfterEvictWriteCallback && callback)
{
    after_evict_write_callbacks[guard].push_back(std::move(callback));
}

void EvictionCandidates::addAfterEvictStateCallback(AfterEvictStateCallback && callback)
{
    after_evict_state_callbacks.push_back(std::move(callback));
}

void EvictionCandidates::removeQueueEntries()
{
    /// Remove queue entries of eviction candidates.
    /// This will release space we consider to be hold for them.
    LOG_TEST(log, "Will remove {} eviction candidates", size());

    for (auto & [guard, keys] : candidates_by_priority_guard)
    {
        auto lock = guard->writeLock();
        for (auto & key : keys)
        {
            auto & key_candidates = candidates.at(key);
            auto locked_key = key_candidates.key_metadata->lock();
            for (auto & candidate : key_candidates.candidates)
            {
                chassert(candidate->releasable());
                auto queue_iterator = candidate->getQueueIterator();

                /// `lock` must protect this iterator's queue: `queue_iterator->remove` below
                /// mutates that queue and must not run under a different mutex.
                chassert(&queue_iterator->getPriorityGuard() == guard);

                /// Save the inner queue type before invalidation so we can
                /// restore entries to their original queue if dynamic resize fails.
                original_queue_types[candidate.get()] = queue_iterator->getNestedOrThis()->getType();

                /// The entry is removed under the same write lock right after, so use
                /// `invalidateBeforeRemove` to skip registering it for background cleanup.
                queue_iterator->invalidateBeforeRemove(lock);
                candidate->file_segment->markDelayedRemovalAndResetQueueIterator();

                /// We need to set removed flag in file segment metadata,
                /// because in dynamic cache resize we first remove queue entries,
                /// then evict which also removes file segment metadata,
                /// but we need to make sure that this file segment is not requested from cache in the meantime.
                /// In ordinary eviction we use `evicting` flag for this purpose,
                /// but here we cannot, because `evicting` is a property of a queue entry,
                /// but at this point for dynamic cache resize we have already deleted all queue entries.
                candidate->setRemovedFlag(*locked_key);

                queue_iterator->remove(lock);
            }
        }
    }
    removed_queue_entries = true;
}

void EvictionCandidates::restoreKeyCandidates(
    IFileCachePriority & priority,
    const CachePriorityGuard::WriteLock & lock,
    const CacheStateGuard::Lock & state_lock,
    const KeyMetadataPtr & key_metadata,
    const std::vector<FileSegmentMetadataPtr> & key_candidates)
{
    auto locked_key = key_metadata->tryLock();
    if (!locked_key)
    {
        /// Unreachable: `tryLock` returns null only for a non-`ACTIVE` key, and a key whose
        /// candidates we failed to remove was not removed from the metadata either.
        LOG_ERROR(log, "Unexpected state: key {} does not exist", key_metadata->key);
        chassert(false);
        return;
    }

    for (const auto & candidate : key_candidates)
    {
        try
        {
            const auto & file_segment = candidate->file_segment;
            /// `FileSegmentMetadata::size` is the reserved size, which for a partially
            /// downloaded segment is larger than the downloaded size logged below.
            const auto restored_size = candidate->size();

            LOG_DEBUG(
                log, "Adding back file segment {}:{}, restored size: {}, downloaded size: {}",
                file_segment->key(), file_segment->offset(), restored_size, file_segment->getDownloadedSize());

            auto restored_iterator = priority.addForRestore(
                key_metadata,
                file_segment->offset(),
                restored_size,
                getOriginalQueueType(candidate.get()),
                lock,
                &state_lock);

            candidate->setRemovedFlag(*locked_key, /* value */false);
            file_segment->restoreQueueIteratorAfterDelayedRemoval(restored_iterator);
        }
        catch (...)
        {
            tryLogCurrentException(
                log, fmt::format("Failed to restore queue entry for {}:{}",
                                 key_metadata->key, candidate->file_segment->offset()));
            chassert(false);
        }
    }
}

void EvictionCandidates::restoreQueueEntries(IFileCachePriority & priority, const CacheStateGuard::Lock & state_lock)
{
    for (auto & [guard, keys] : candidates_by_priority_guard)
    {
        auto lock = guard->writeLock();
        for (const auto & key : keys)
        {
            auto & key_candidates = candidates.at(key);
            restoreKeyCandidates(priority, lock, state_lock, key_candidates.key_metadata, key_candidates.candidates);
        }
    }
}

void EvictionCandidates::restoreFailedQueueEntries(
    IFileCachePriority & priority, const CacheStateGuard::Lock & state_lock)
{
    for (const auto & key_candidates : failed_candidates.failed_candidates_per_key)
    {
        chassert(!key_candidates.candidates.empty());
        chassert(key_candidates.guard);
        auto lock = key_candidates.guard->writeLock();
        restoreKeyCandidates(priority, lock, state_lock, key_candidates.key_metadata, key_candidates.candidates);
    }
}

/// A candidate which passed `checkCandidateCanBeEvicted`, with its file and size captured
/// for the steps which run after the check.
struct EvictionCandidates::CheckedCandidate
{
    CheckedCandidate(const FileSegmentMetadataPtr & candidate_, const KeyMetadata & key_metadata)
        : candidate(candidate_)
        , file(key_metadata.getFileSegmentFile(*candidate->file_segment))
        , disk_accounted_size(candidate->file_segment->getDiskAccountedSize())
    {
    }

    const FileSegment & fileSegment() const { return *candidate->file_segment; }

    FileSegmentMetadataPtr candidate;
    FileSegmentFile file;
    /// Taken before the detach, after which `FileSegment::getDiskAccountedSize` returns
    /// the reserved size, not the aligned one which `FilesystemCacheSize` counts.
    size_t disk_accounted_size;
};

void EvictionCandidates::evict()
{
    if (candidates.empty())
        return;

    auto timer = DB::CurrentThread::getProfileEvents().timer(ProfileEvents::FilesystemCacheEvictMicroseconds);

    /// If queue entries are already removed, then nothing to invalidate.
    if (!removed_queue_entries)
        queue_entries_to_invalidate.reserve(candidates_size);

    /// A memory limit exception in the middle of a key would leave file segments evicting forever:
    /// with their files deleted, or as failed candidates which nothing restores.
    LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

    for (auto & [_, key_candidates] : candidates)
    {
        const auto & key_metadata = key_candidates.key_metadata;
        KeyCandidates failed_key_candidates(key_metadata, key_candidates.guard);

        while (!key_candidates.candidates.empty())
        {
            /// Check the next candidates: those which fail go to `failed_key_candidates`.
            CandidatesChunk chunk;
            takeCandidatesChunk(key_candidates, chunk, failed_key_candidates);
            if (chunk.empty())
                continue;

            /// Delete the files without the key lock:
            /// an evicting or removed file segment is hidden from everyone else.
            for (const auto & checked_candidate : chunk)
                checked_candidate.file.remove(/* can_be_broken */false, log);

            fiu_do_on(FailPoints::file_cache_pause_eviction_after_removing_files, {
                FailPointInjection::pauseFailPoint(FailPoints::file_cache_pause_eviction_after_removing_files);
            });

            /// Erase the file segments from the key metadata under the key lock.
            {
                /// Locked without `tryLock`, which allocates the `LockedKey`.
                LockedKey locked_key(key_metadata);
                if (locked_key.getKeyState() != KeyMetadata::KeyState::ACTIVE)
                {
                    /// A key cannot be removed while eviction candidates are still there.
                    /// Their queue entries stay evicting, which keeps the file segments hidden.
                    LOG_ERROR(log, "Key {} is not active (state: {}), cannot finish the eviction of {} file segments",
                              key_metadata->key, magic_enum::enum_name(locked_key.getKeyState()), chunk.size());
                    chassert(false);
                    continue;
                }

                FailPointInjection::pauseFailPoint(FailPoints::file_cache_pause_eviction_with_locked_key);

                for (const auto & checked_candidate : chunk)
                    eraseCandidateFromKeyMetadata(checked_candidate.fileSegment(), locked_key);
            }

            /// Call the callbacks, again without the key lock.
            callOnEvictCallbacks(chunk, key_metadata->origin->user_id);
        }

        if (!failed_key_candidates.candidates.empty())
            failed_candidates.failed_candidates_per_key.push_back(std::move(failed_key_candidates));
    }
}

void EvictionCandidates::takeCandidatesChunk(
    KeyCandidates & key_candidates,
    CandidatesChunk & chunk,
    KeyCandidates & failed_key_candidates)
{
    chassert(chunk.empty());

    auto & candidates_of_key = key_candidates.candidates;
    const size_t chunk_size = std::min(candidates_of_key.size(), max_candidates_chunk_size);
    chunk.reserve(chunk_size);

    for (const auto & candidate : candidates_of_key | std::views::reverse | std::views::take(chunk_size))
    {
        try
        {
            checkCandidateCanBeEvicted(*candidate);
            chunk.emplace_back(candidate, *key_candidates.key_metadata);
        }
        catch (...)
        {
            const auto error_message = getCurrentExceptionMessage(true);

            /// Sum up reserved size, which is the queue entry size.
            failed_candidates.total_cache_size += candidate->size();
            failed_candidates.total_cache_elements += 1;
            failed_key_candidates.candidates.push_back(candidate);
            failed_key_candidates.error_messages.push_back(error_message);

            ProfileEvents::increment(ProfileEvents::FilesystemCacheFailedEvictionCandidates);

            LOG_ERROR(log, "Failed to evict file segment ({}): {}",
                      candidate->file_segment->getInfoForLog(), error_message);
        }
    }

    /// Shrink the list only now: the destructor resets the evicting flag of whatever is still in it.
    candidates_of_key.resize(candidates_of_key.size() - chunk_size);
}

void EvictionCandidates::checkCandidateCanBeEvicted(const FileSegmentMetadata & candidate) const
{
    if (!candidate.releasable())
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Eviction candidate is not releasable: {}",
                        candidate.file_segment->getInfoForLog());
    }

    /// `removeQueueEntries` resets the queue iterator, which hides the file segment as well.
    const auto queue_iterator = candidate.getQueueIterator();
    if (queue_iterator && queue_iterator->getEntry()->getState() != IFileCachePriority::Entry::State::Evicting)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Eviction candidate is not in evicting state: {}",
                        candidate.file_segment->getInfoForLog());
    }

    if (removed_queue_entries)
    {
        /// Affects only dynamic cache resize.
        fiu_do_on(FailPoints::file_cache_dynamic_resize_fail_to_evict, {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Failed to evict file segment");
        });
    }

    /// The check needs the file, which is still there.
    chassert(candidate.file_segment->assertCorrectness());
}

void EvictionCandidates::eraseCandidateFromKeyMetadata(const FileSegment & file_segment, LockedKey & locked_key)
{
    IFileCachePriority::IteratorPtr iterator;
    if (!removed_queue_entries)
    {
        iterator = file_segment.getQueueIterator();
        chassert(iterator);
    }

    try
    {
        locked_key.detachAndEraseFileSegment(file_segment);
    }
    catch (...)
    {
        tryLogCurrentException(log);
        chassert(false);
    }

    /// `detachAndEraseFileSegment` above does not invalidate the queue entry, because:
    ///   evict() is done without a cache priority lock while finalize() is done under the lock.
    ///   In evict() we:
    ///     - remove file segment from filesystem
    ///     - remove it from cache metadata
    ///   In finalize() we:
    ///     - remove corresponding queue entry from priority queue
    ///
    ///   We do not invalidate queue entry now in evict(),
    ///   because invalidation of queue entries needs to be done under cache lock.
    ///   Why? Firstly, as long as queue entry exists,
    ///   the corresponding space in cache is considered to be hold,
    ///   and once queue entry is removed/invalidated - the space is released.
    ///   Secondly, after evict() and finalize() stages we will also add back the
    ///   "reserved size" (<= actually released size),
    ///   but until we do this - we cannot allow other threads to think that
    ///   this released space is free to take, as it is not -
    ///   it was freed in favour of some reserver, so we can make it visibly
    ///   free only for that particular reserver.

    if (iterator)
        queue_entries_to_invalidate.push_back(iterator);
}

void EvictionCandidates::callOnEvictCallbacks(const CandidatesChunk & chunk, const FileCacheOriginInfo::UserID & user_id) const
{
    if (!on_evict_callback)
        return;

    for (const auto & checked_candidate : chunk)
    {
        try
        {
            on_evict_callback(checked_candidate.fileSegment(), checked_candidate.disk_accounted_size, user_id);
        }
        catch (...)
        {
            tryLogCurrentException(log, "On-evict callback failed; ignored");
        }
    }
}

void EvictionCandidates::afterEvictWrite()
{
    for (auto & [guard, callbacks] : after_evict_write_callbacks)
    {
        auto lock = guard->writeLock();
        for (auto & func : callbacks)
            func(lock);
    }

    after_evict_write_callbacks.clear();
}

void EvictionCandidates::afterEvictState(const CacheStateGuard::Lock & lock)
{
    /// We invalidate queue entries under state lock,
    /// because this space will be replaced by reserver,
    /// so we need to make sure this is done atomically.
    ///
    /// Note: this step is not needed in case of dynamic cache resize,
    ///       because we remove queue entries in advance, before actual eviction.
    while (!queue_entries_to_invalidate.empty())
    {
        auto iterator = queue_entries_to_invalidate.back();
        iterator->invalidate();
        queue_entries_to_invalidate.pop_back();
    }

    for (auto & func : after_evict_state_callbacks)
        func(lock);
    after_evict_state_callbacks.clear();
}

}
