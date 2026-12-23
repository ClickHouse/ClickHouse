#include <Storages/MergeTree/UniqueKey/DeleteBitmapStore.h>

#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Interpreters/TransactionManager.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Common/Exception.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>

#include <fmt/ranges.h>

#include <algorithm>
#include <map>
#include <unordered_set>

namespace ProfileEvents
{
    extern const Event UniqueKeyBitmapLoadMicroseconds;
}

namespace DB
{

namespace FailPoints
{
    extern const char unique_key_read_bitmap_pause_before_resolving_part[];
    extern const char unique_key_read_bitmap_pause_before_pinning_versions[];
    extern const char unique_key_read_bitmap_pause_before_reading_versions[];
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The two states a part has to be in for anything it holds to be observable.
constexpr MergeTreeData::DataPartStates RESOLVABLE_STATES
    = {MergeTreeData::DataPartState::Active, MergeTreeData::DataPartState::Outdated};

/// Not `part.name`: a bitmap file name may not depend on the table's `format_version`, and the two
/// spellings differ for the pre-custom-partitioning one.
String partNameV1(const IMergeTreeDataPart & part)
{
    return part.info.getPartNameV1();
}

}

DeleteBitmapStore::DeleteBitmapStore(const MergeTreeData & data_, DeleteBitmapCachePtr cache_)
    : log(getLogger("DeleteBitmapStore"))
    , cache(std::move(cache_))
    , data(data_)
{
}

DataPartPtr DeleteBitmapStore::findPart(const MergeTreePartInfo & info) const
{
    return data.getPartIfExists(info, RESOLVABLE_STATES);
}

/// ---- Reads ----

DeleteBitmapStore::BitmapAndVersion
DeleteBitmapStore::readBitmap(const MergeTreePartInfo & part_info, CSN snapshot_csn) const
{
    chassert(!partsLockHeldByCurrentThread(), fmt::format("reading the delete bitmap of {} under a parts lock", part_info.getPartNameV1()));

    /// We might need to consult the keeper for authoritative CSN later
    auto component_guard = Coordination::setCurrentComponent("DeleteBitmapStore::readBitmap");

    /// Held for the whole read: a force-detach of the part can erase its entry meanwhile.
    const auto entry = findEntry(part_info);
    if (!entry)
        return {std::make_shared<DeleteBitmap>(), 0};

    const auto [csns, complete] = versionsUpTo(*entry, snapshot_csn);
    if (csns.empty())
        return {std::make_shared<DeleteBitmap>(), 0};

    FailPointInjection::pauseFailPoint(FailPoints::unique_key_read_bitmap_pause_before_resolving_part);

    const auto part = findPart(part_info);
    if (!part)
    {
        if (!isIndexed(part_info, *entry))
            throw Exception(ErrorCodes::ABORTED,
                "Part {} was removed while its delete bitmap was being read", part_info.getPartNameV1());
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Delete bitmap versions of part {} are indexed, but the part is in neither Active nor "
            "Outdated", part_info.getPartNameV1());
    }

    FailPointInjection::pauseFailPoint(FailPoints::unique_key_read_bitmap_pause_before_pinning_versions);

    /// The newest visible version names the union.
    const CSN newest = csns.back();

    auto load = [&]
    {
        const auto versions = pinVersions(*entry, newest);
        /// The pinning skips a version whose holder is out of the set, so a drop that took the parts before it
        /// would make the read find nothing. The drop erases the entry under the exclusive parts lock that the
        /// pinning took shared, so it is seen here.
        if (!isIndexed(part_info, *entry))
            throw Exception(ErrorCodes::ABORTED,
                "Part {} was removed while its delete bitmap was being read", part_info.getPartNameV1());
        FailPointInjection::pauseFailPoint(FailPoints::unique_key_read_bitmap_pause_before_reading_versions);
        auto united = std::make_shared<DeleteBitmap>();

        /// Several versions can land between two reads, so the longest cached union may be more than one version
        /// below. Each lookup costs less than the file read it saves.
        size_t cached_prefix_size = 0;
        if (cache && versions.size() > 1)
        {
            /// Built once, so the part identity is copied once
            auto cache_key = DeleteBitmapCache::makeKey(part->getDeleteBitmapCacheIdentity(), /*version=*/0);
            for (size_t prefix_size = versions.size() - 1; prefix_size >= 1; --prefix_size)
            {
                cache_key.version = versions[prefix_size - 1].csn;
                cache_key.version_count = prefix_size;

                if (const auto prefix = cache->get(cache_key))
                {
                    united->merge(*prefix);
                    cached_prefix_size = prefix_size;
                    break;
                }
            }
        }

        for (size_t i = cached_prefix_size; i < versions.size(); ++i)
            united->merge(*readVersion(*part, *entry, versions[i]));

        return united;
    };

    if (!cache)
        return {load(), newest};

    const auto key = DeleteBitmapCache::makeKey(
        part->getDeleteBitmapCacheIdentity(), newest, csns.size());

    /// A key names one complete union, of every version up to its csn. A read that is not complete may hit the cache
    /// but does not insert: a merge that later carries the missed version gives the same csn and count, so its key
    /// would name a different union.
    auto cached = complete ? cache->getOrSet(key, load).first : cache->get(key);
    return {cached ? std::move(cached) : load(), newest};
}

ConstDeleteBitmapPtr DeleteBitmapStore::readLatestBitmap(const MergeTreePartInfo & part) const
{
    /// `UNBOUNDED_CSN`, not a snapshot: the candidate set is already committed-only, so the max is the newest
    return readBitmap(part, UNBOUNDED_CSN).first;
}

/// Deliberately a directory listing and not the index: this is `system.parts` introspection, and
/// what it must show is the files physically present -- including the ones this part stages for
/// others, which are versions of those targets and appear nowhere in this part's index entry.
std::vector<DeleteBitmapFileOps::BitmapFile>
DeleteBitmapStore::listBitmaps(const MergeTreePartInfo & part_info) const
{
    auto component_guard = Coordination::setCurrentComponent("DeleteBitmapStore::listBitmaps");

    const auto part = findPart(part_info);
    if (!part)
        return {};

    auto files = DeleteBitmapFileOps::enumerateFiles(part->getDataPartStorage());
    DeleteBitmapFileOps::sortByVersion(files);
    return files;
}

/// ---- The index ----

DeleteBitmapStore::PartEntryPtr DeleteBitmapStore::getOrCreateEntry(const MergeTreePartInfo & part) const
{
    std::lock_guard lock(entries_mutex);
    auto & entry = entries[part];
    if (!entry)
        entry = std::make_shared<PartEntry>();
    return entry;
}

DeleteBitmapStore::PartEntryPtr DeleteBitmapStore::findEntry(const MergeTreePartInfo & part) const
{
    std::lock_guard lock(entries_mutex);
    const auto it = entries.find(part);
    return it == entries.end() ? nullptr : it->second;
}

bool DeleteBitmapStore::isIndexed(const MergeTreePartInfo & part, const PartEntry & entry) const
{
    std::lock_guard lock(entries_mutex);
    const auto it = entries.find(part);
    return it != entries.end() && it->second.get() == &entry;
}

void DeleteBitmapStore::dropPart(const IMergeTreeDataPart & part, const DataPartsAnyLock & parts_lock)
{
    PartEntryPtr dropped;
    {
        std::lock_guard lock(entries_mutex);
        if (const auto it = entries.find(part.info); it != entries.end())
        {
            /// Held past the erase so the check below runs with `entries_mutex` released.
            dropped = it->second;
            entries.erase(it);
        }
    }

    if (dropped)
    {
        OutwardLinks held;
        {
            std::lock_guard entry_lock(dropped->mutex);
            held = std::move(dropped->outward);
        }

        /// Outside the dropped entry's lock: the targets' locks come next. Unlinking is not
        /// optional -- a link to a part that is out of the set makes every later read of the
        /// target throw for as long as the process lives.
        Strings orphaned;
        for (const auto & link : held)
        {
            removeAllLinks(part.info, link.target);

            /// A kill of the part's own rows targets the entry erased above; nothing to unlink.
            if (link.target == part.info)
                continue;

            /// A version is a delta, so no holder is redundant: an Active target left with no holder
            /// has lost real kills.
            const auto target_entry = findEntry(link.target);
            if (!target_entry)
                continue;

            std::lock_guard target_lock(target_entry->mutex);
            if (target_entry->inward.empty()
                && data.getPartIfExistsUnlocked(link.target, {MergeTreeData::DataPartState::Active}, parts_lock))
                orphaned.push_back(link.target.getPartNameV1());
        }

        std::sort(orphaned.begin(), orphaned.end());

        if (!orphaned.empty())
            LOG_ERROR(log,
                "Part '{}' left the part set holding the only delete bitmap of {} target(s) ({}), "
                "and its directory is already removed, so the kills it held are lost",
                partNameV1(part), orphaned.size(), fmt::join(orphaned, ", "));
    }
}

void DeleteBitmapStore::dropParts(const std::vector<DataPartPtr> & parts, const DataPartsAnyLock & parts_lock)
{
    for (const auto & part : parts)
        dropPart(*part, parts_lock);

    /// One cache scan for the whole batch, not one per part.
    if (!cache)
        return;

    std::unordered_set<String> identities;
    for (const auto & part : parts)
        identities.insert(part->getDeleteBitmapCacheIdentity());
    cache->removeEntriesForParts(identities);
}

void DeleteBitmapStore::dropAllParts(const std::vector<DataPartPtr> & parts, const DataPartsAnyLock & lock)
{
    {
        std::lock_guard entries_lock(entries_mutex);
        std::erase_if(entries, [&](const auto & entry) { return !data.getPartIfExistsUnlocked(entry.first, RESOLVABLE_STATES, lock); });
    }

    if (!cache || parts.empty())
        return;

    std::unordered_set<String> part_ids;
    part_ids.reserve(parts.size());
    for (const auto & part : parts)
        part_ids.insert(part->getDeleteBitmapCacheIdentity());
    cache->removeEntriesForParts(part_ids);
}

void DeleteBitmapStore::loadPart(const MergeTreePartInfo & part, const IDataPartStorage & storage)
{
    std::vector<BitmapLink> links;
    for (const auto & file : DeleteBitmapFileOps::enumerateFiles(storage))
    {
        const auto target = MergeTreePartInfo::tryParsePartName(
            file.target, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
        if (!target)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Delete bitmap '{}' in part '{}' does not name a parseable part, so the rows it "
                "kills cannot be found. Refusing to load the part rather than serve those rows",
                file.fileName(), part.getPartNameV1());

        links.push_back({*target, file.version});
    }

    if (!links.empty())
        registerLinks(part, links);
}

void DeleteBitmapStore::addInwardLink(PartEntry & entry, const HeldBy & link)
{
    const auto at = std::lower_bound(entry.inward.begin(), entry.inward.end(), link, ByCsn{});
    if (at == entry.inward.end() || !(*at == link))
        entry.inward.insert(at, link);
}

void DeleteBitmapStore::resolveUnknownVersions(PartEntry & entry) const
{
    std::vector<MergeTreePartInfo> holders;
    {
        std::lock_guard entry_lock(entry.mutex);
        for (auto it = std::lower_bound(entry.inward.begin(), entry.inward.end(), ByCsn::UNKNOWN_CSN_ORDER, ByCsn{});
             it != entry.inward.end(); ++it)
        {
            chassert(!it->carried, fmt::format("Carried link of holder {} has no version",
                it->holder.getPartNameV1()));
            holders.push_back(it->holder);
        }
    }

    for (const auto & holder_info : holders)
    {
        /// With no entry mutex held: this takes the parts lock, and `grabOldParts` reaches the
        /// same entry the other way round.
        const auto holder = findPart(holder_info);
        /// Not Active or Outdated: cleanup took it, or it is still loading. Its kills are carried,
        /// at a known csn, by the merge result that replaced it.
        if (!holder)
            continue;

        const auto own = resolveOwnVersion(holder);
        if (!own)
            continue;

        std::lock_guard entry_lock(entry.mutex);
        /// Found again: the tail can have moved, or another reader resolved this one already.
        const auto tail = std::lower_bound(entry.inward.begin(), entry.inward.end(), ByCsn::UNKNOWN_CSN_ORDER, ByCsn{});
        const auto it = std::find_if(tail, entry.inward.end(),
            [&](const HeldBy & link) { return link.holder == holder_info; });
        if (it == entry.inward.end())
            continue;

        entry.inward.erase(it);
        addInwardLink(entry, {holder_info, own->csn, /*carried=*/false});
    }
}

std::optional<DeleteBitmapStore::Version>
DeleteBitmapStore::resolveOwnVersion(const DataPartPtr & holder)
{
    chassert(!partsLockHeldByCurrentThread(), fmt::format("resolving the version of {} under a parts lock", holder->name));
    /// TODO(unique-key): support REPEATABLE_READ, currently we ignore the COMMITTING
    /// The stored csn is set only once the transaction is finalized, while the part is visible from the
    /// moment the transaction log knows its csn, so resolve it the way part visibility does.
    const VersionInfo info = holder->version->getInfo();
    const CSN csn = info.creation_csn != Tx::UnknownCSN ? info.creation_csn : TransactionManager::getCSN(info.creation_tid);
    if (!isSettledCSN(csn))
        return {};
    return Version{csn, holder, /*carried=*/false};
}

std::pair<std::vector<CSN>, bool>
DeleteBitmapStore::versionsUpTo(PartEntry & entry, CSN snapshot_csn) const
{
    resolveUnknownVersions(entry);

    /// A bounded snapshot sees every csn at or below it in the transaction log, so its list is complete. An unbounded
    /// read is not: another read may have left a link without a csn that lands below the newest one listed.
    bool complete = snapshot_csn != UNBOUNDED_CSN;

    std::vector<CSN> csns;
    {
        std::lock_guard lock(entry.mutex);
        const auto end = std::upper_bound(entry.inward.begin(), entry.inward.end(), snapshot_csn, ByCsn{});
        for (auto it = entry.inward.begin(); it != end; ++it)
            if (csns.empty() || csns.back() != it->csn)
                csns.push_back(it->csn);

        /// A link without a csn sorts last. With none left, a version that lands later commits above the newest csn
        /// listed, or is a merge's union of versions already listed: the union up to that csn cannot change.
        complete = complete || entry.inward.empty() || entry.inward.back().csn != Tx::UnknownCSN;
    }

    return {std::move(csns), complete};
}

void DeleteBitmapStore::CarriedBitmap::addFile(
    const MergeTreePartInfo & target, CSN csn, DataPartPtr held_in, DeleteBitmapFileOps::BitmapFile file)
{
    link = {target, std::max(link.csn, csn)};
    files.push_back({std::move(held_in), std::move(file)});
}

DeleteBitmap DeleteBitmapStore::CarriedBitmap::readUnion() const
{
    DeleteBitmap bitmap_union;
    for (const auto & [held_in, file] : files)
    {
        const auto version = DeleteBitmapFileOps::tryReadBitmap(held_in->getDataPartStorage(), file);
        if (!version)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Part {} holds a delete bitmap for part {}, but its directory does not have {}",
                held_in->name, link.target.getPartNameV1(), file.fileName());
        bitmap_union.merge(*version);
    }
    return bitmap_union;
}

bool DeleteBitmapStore::isHeldByContainingPart(const HeldBy & link, const MergeTreePartInfo & holder)
{
    return link.holder != holder && link.holder.contains(holder);
}

std::vector<DeleteBitmapStore::Version>
DeleteBitmapStore::pinVersions(PartEntry & entry, CSN newest) const
{
    const auto parts_lock = data.readLockParts();
    std::lock_guard lock(entry.mutex);

    /// A merge that rolls back after losing its commit reply keeps its links until cleanup takes its result
    const auto find_holder = [&](const HeldBy & link) -> DataPartPtr
    {
        auto holder = data.getPartIfExistsUnlocked(link.holder, RESOLVABLE_STATES, parts_lock);
        return holder && holder->version->getInfo().creation_csn != Tx::RolledBackCSN ? holder : nullptr;
    };

    std::vector<Version> versions;
    const auto end = std::upper_bound(entry.inward.cbegin(), entry.inward.cend(), newest, ByCsn{});
    for (auto it = entry.inward.cbegin(); it != end; ++it)
    {
        const auto [first, last] = std::equal_range(entry.inward.cbegin(), end, it->csn, ByCsn{});
        const auto contains_it = [&](const HeldBy & other) { return isHeldByContainingPart(other, it->holder) && find_holder(other); };
        if (auto holder = find_holder(*it); holder && std::none_of(first, last, contains_it))
            versions.push_back({it->csn, std::move(holder), it->carried});
    }
    return versions;
}

DeleteBitmapPtr DeleteBitmapStore::readVersion(const IMergeTreeDataPart & part, const PartEntry & entry, const Version & version) const
{
    ProfileEventTimeIncrement<Time::Microseconds> measure(ProfileEvents::UniqueKeyBitmapLoadMicroseconds);
    const String name = partNameV1(part);

    chassert(version.held_in);

    /// One name, no fallback. Nothing moves a bitmap after its part is published, so the index
    /// knows exactly where the bytes are -- and a resolver that tried the other names could not
    /// tell a wrong name from a missing file, which is how a lost bitmap reads as an empty one.
    const auto file = version.fileFor(name);
    if (auto held = DeleteBitmapFileOps::tryReadBitmap(version.held_in->getDataPartStorage(), file))
        return held;

    if (!findPart(part.info) && !isIndexed(part.info, entry))
        throw Exception(ErrorCodes::ABORTED, "Part {} was removed while its delete bitmap was being read", name);

    throw Exception(ErrorCodes::LOGICAL_ERROR,
        "Delete bitmap version {} of part {} is indexed as held by part {}, but that part's "
        "directory does not have it",
        version.csn, name, partNameV1(*version.held_in));
}

/// ---- The index ----

void DeleteBitmapStore::registerLinks(const MergeTreePartInfo & holder, const std::vector<BitmapLink> & links)
{
    for (const auto & link : links)
    {
        const auto entry = getOrCreateEntry(link.target);
        std::lock_guard lock(entry->mutex);
        addInwardLink(*entry, {holder, link.csn, /*carried=*/link.csn != Tx::UnknownCSN});
    }

    /// The other end
    const auto entry = getOrCreateEntry(holder);
    std::lock_guard lock(entry->mutex);
    entry->outward.insert(links.begin(), links.end());
}

void DeleteBitmapStore::registerStagedBitmaps(const MergeTreePartInfo & holder, const std::vector<MergeTreePartInfo> & targets)
{
    std::vector<BitmapLink> links;
    links.reserve(targets.size());
    for (const auto & target : targets)
        links.push_back({target, /*csn=*/0});
    registerLinks(holder, links);
}

void DeleteBitmapStore::removeAllLinks(const MergeTreePartInfo & holder, const MergeTreePartInfo & target)
{
    if (const auto entry = findEntry(target))
    {
        /// By holder, which the csn order cannot answer. Same trade as the staged case above.
        std::lock_guard lock(entry->mutex);
        std::erase_if(entry->inward, [&](const HeldBy & link) { return link.holder == holder; });
    }

    if (const auto entry = findEntry(holder))
    {
        /// By target, which the link's own hash cannot answer. Rollback and `dropPart` only.
        std::lock_guard lock(entry->mutex);
        absl::erase_if(entry->outward, [&](const BitmapLink & link) { return link.target == target; });
    }
}

void DeleteBitmapStore::removeStagedBitmaps(const MergeTreePartInfo & holder, const std::vector<MergeTreePartInfo> & targets)
{
    for (const auto & target : targets)
        removeAllLinks(holder, target);
}

std::vector<DeleteBitmapStore::CarriedBitmap>
DeleteBitmapStore::selectCarriedBitmaps(const std::vector<MergeTreePartInfo> & sources) const
{
    auto component_guard = Coordination::setCurrentComponent("DeleteBitmapStore::selectCarriedBitmaps");

    const std::unordered_set<MergeTreePartInfo> merged(sources.begin(), sources.end());
    std::map<MergeTreePartInfo, CarriedBitmap> by_target;

    for (const auto & source_info : sources)
    {
        const auto source = findPart(source_info);
        if (!source)
            throw Exception(ErrorCodes::ABORTED,
                "Cannot merge part {}: it is in neither Active nor Outdated, so the delete bitmaps "
                "it holds for other parts cannot be read, and dropping them would resurrect rows",
                source_info.getPartNameV1());

        const auto source_version = resolveOwnVersion(source);

        for (const auto & link : getOutwardLinks(source_info))
        {
            /// Absorbed, not carried: the merge rewrites the target's rows and simply does not
            /// write the dead ones, so the bitmap dies with its target.
            if (merged.contains(link.target))
                continue;

            /// A dead entry, derived rather than stored: no reader can see the target any more, so
            /// nothing can observe what this bitmap kills.
            if (!data.isVisibleToAnyReader(link.target, data.readLockParts()))
                continue;

            const auto version = link.csn != Tx::UnknownCSN
                ? std::optional<Version>{{link.csn, source, /*carried=*/true}}
                : source_version;
            if (!version)
                continue;

            by_target[link.target].addFile(link.target, version->csn, source, version->fileFor(link.target.getPartNameV1()));
        }
    }

    std::vector<CarriedBitmap> carried;
    for (auto & [_, bitmap] : by_target)
        carried.push_back(std::move(bitmap));

    return carried;
}

std::vector<DeleteBitmapStore::BitmapLink> DeleteBitmapStore::getOutwardLinks(const MergeTreePartInfo & holder) const
{
    const auto entry = findEntry(holder);
    if (!entry)
        return {};

    std::lock_guard lock(entry->mutex);
    return {entry->outward.begin(), entry->outward.end()};
}

bool DeleteBitmapStore::hasPublishedInwardLink(
    const MergeTreePartInfo & target, const IMergeTreeDataPart & holder, CSN csn, const DataPartsAnyLock & lock) const
{
    const auto entry = findEntry(target);
    if (!entry)
        return false;

    /// A covering part that carries `target` at a csn above `csn` releases `holder` too when:
    ///  - `holder` was removed in a transaction: by a merge or a mutation, which carried its kills in the union;
    ///    the only way, as UNIQUE KEY refuses `ALTER ... PARTITION` and, inside a transaction, TRUNCATE;
    ///  - no snapshot can see `holder`: a reader below the newer csn would still read `holder`.
    const bool carrier_may_be_newer = !holder.version->getInfo().removal_tid.isNonTransactional() && holder.version->canBeRemoved();

    /// Only carried links can match, and a carried link is registered with its csn.
    std::vector<HeldBy> carriers;
    {
        std::lock_guard entry_lock(entry->mutex);
        const auto [first, last] = std::equal_range(entry->inward.begin(), entry->inward.end(), csn, ByCsn{});
        /// A part that covers `holder` is a merge result `holder` was a source of, and such a
        /// merge writes its sources' bitmaps for outside targets into the result.
        const auto carriers_end = carrier_may_be_newer ? entry->inward.end() : last;
        for (auto it = first; it != carriers_end; ++it)
            if (isHeldByContainingPart(*it, holder.info))
                carriers.push_back(*it);
    }

    for (const auto & candidate : carriers)
    {
        const auto carrier = data.getPartIfExistsUnlocked(candidate.holder, RESOLVABLE_STATES, lock);
        if (carrier && isSettledCSN(carrier->version->getInfo().creation_csn))
            return true;
    }

    return false;
}

bool DeleteBitmapStore::isPinned(const IMergeTreeDataPart & part, const DataPartsAnyLock & lock) const
{
    const CSN holder_csn = part.version->getInfo().creation_csn;

    /// A rolled-back write's bitmaps never publish, so waiting for one would pin the part forever.
    if (holder_csn == Tx::RolledBackCSN)
        return false;

    for (const auto & link : getOutwardLinks(part.info))
    {
        /// Kills of the part's own rows die with it, so waiting on a carrier would wait forever.
        if (link.target == part.info)
            continue;

        const CSN csn = link.csn ? link.csn : holder_csn;
        if (hasPublishedInwardLink(link.target, part, csn, lock))
            continue;

        /// Still visible, and nowhere else: this part is the only place the kills exist.
        if (data.isVisibleToAnyReader(link.target, lock))
            return true;
    }
    return false;
}

}
