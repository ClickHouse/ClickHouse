#include <Disks/CustomDiskRegistry.h>

#include <Disks/IDisk.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/ReadOnlyDiskWrapper.h>
#include <Interpreters/FileCache/FileCacheFactory.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ThreadPool.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/setThreadName.h>

#include <algorithm>
#include <chrono>

namespace DB
{

namespace ErrorCodes
{
    extern const int FAULT_INJECTED;
    extern const int UNKNOWN_DISK;
}

namespace FailPoints
{
    extern const char custom_disk_registry_fail_to_allocate_wrapper_registration[];
    extern const char custom_disk_registry_pause_before_shutdown[];
}

static void shutdownDisk(const String & name, const DiskPtr & disk, const LoggerPtr & log)
{
    try
    {
        disk->shutdown();
    }
    catch (...)
    {
        tryLogCurrentException(log, "while shutting down custom disk " + backQuote(name));
    }
}

/// The filesystem cache of a `cache` disk is registered under the name of the disk, and it would outlive the disk and keep
/// the name taken. Called when the disk has been shut down and destroyed, or was never created, so the cache is not used by it.
static void releaseFilesystemCacheName(const String & name, const LoggerPtr & log)
{
    try
    {
        FileCacheFactory::instance().removeNameOfReleasedDisk(name);
    }
    catch (...)
    {
        tryLogCurrentException(log, "while releasing the filesystem cache of custom disk " + backQuote(name));
    }
}

CustomDiskRegistry::CustomDiskRegistry()
    : log(getLogger("CustomDiskRegistry"))
{
}

CustomDiskRegistry::~CustomDiskRegistry()
{
    try
    {
        shutdown();
    }
    catch (...)
    {
        tryLogCurrentException(log);
    }
}

CustomDiskRegistrationPtr CustomDiskRegistry::getOrCreate(const String & name, CustomDiskRegistrations & nested)
{
    std::lock_guard lock(mutex);
    return getOrCreateLocked(name, nested);
}

CustomDiskRegistrationPtr CustomDiskRegistry::getOrCreateLocked(const String & name, CustomDiskRegistrations & nested)
{
    auto [it, inserted] = registrations.try_emplace(name);
    auto & entry = it->second;
    if (auto registration = entry.registration.lock())
        return registration;

    /// Everything is allocated before anything is changed, and `nested` is taken over only once nothing can throw anymore.
    /// Otherwise an exception would destroy the nested registrations here, under `mutex` and under the mutex of the caller,
    /// and destroying a registration releases its disk, which locks both. It would also leave behind an entry without
    /// a registration, which means that the disk is being unregistered, see `tryGet`.
    try
    {
        /// The entry is removed in `release`, together with the disk. If it is still here, the last registration is
        /// being destroyed, and the disk it was created for stays registered: keep the registrations of the disks
        /// that disk wraps. The destructor of a registration keeps them until it has called `canRelease`.
        SharedCustomDiskRegistrations shared_nested = entry.nested.lock();
        std::shared_ptr<CustomDiskRegistrations> new_nested;
        if (!shared_nested)
        {
            new_nested = std::make_shared<CustomDiskRegistrations>();
            shared_nested = new_nested;
        }

        /// Only for a disk that wraps other disks: this is where the registrations of those must survive.
        if (!nested.empty())
        {
            fiu_do_on(FailPoints::custom_disk_registry_fail_to_allocate_wrapper_registration,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED,
                    "Failed to allocate the registration of custom disk {} (fault injected)", backQuote(name));
            });
        }

        auto registration = std::make_shared<CustomDiskRegistration>(name, shared_nested);

        /// Nothing throws from here on.
        if (new_nested)
            new_nested->swap(nested);
        entry.registration = registration;
        entry.nested = shared_nested;
        return registration;
    }
    catch (...)
    {
        if (inserted)
            registrations.erase(it);
        throw;
    }
}

CustomDiskRegistrationPtr CustomDiskRegistry::tryGet(const String & name) const
{
    std::lock_guard lock(mutex);

    auto it = registrations.find(name);
    if (it == registrations.end())
        return nullptr;

    auto registration = it->second.registration.lock();
    /// The last registration is being destroyed, and the disk is about to be unregistered. Taking no
    /// registration and using the disk anyway would leave the user of the disk without it.
    if (!registration)
        throw Exception(ErrorCodes::UNKNOWN_DISK,
            "Custom disk {} is being unregistered, because the last table or database using it is gone", backQuote(name));
    return registration;
}

CustomDiskRegistrationPtr CustomDiskRegistry::tryGetAlive(const String & name) const
{
    std::lock_guard lock(mutex);

    auto it = registrations.find(name);
    if (it == registrations.end())
        return nullptr;
    return it->second.registration.lock();
}

bool CustomDiskRegistry::canRelease(const String & name) const
{
    std::lock_guard lock(mutex);

    auto it = registrations.find(name);
    return it != registrations.end() && it->second.registration.expired();
}

CustomDiskRegistry::PendingShutdown CustomDiskRegistry::release(const String & name, DiskPtr disk)
{
    /// Everything is allocated before anything is changed: once the name is pending, the disk has to reach
    /// `scheduleShutdown`, otherwise `waitForShutdown` would wait for it forever.
    PendingShutdown pending;
    auto & disk_to_shutdown = pending.disk_to_shutdown.emplace_back();
    disk_to_shutdown.name = name;
    if (disk)
    {
        std::map<String, DiskPtr> node_source;
        node_source.emplace(name, nullptr);
        disk_to_shutdown.lingering_node = node_source.extract(node_source.begin());
    }

    /// The disk wrapped by a `cache` layer, see `wasReleased`. `read_only = true` wraps the disk built for the same definition.
    String wrapped_disk_name;
    if (disk)
    {
        DiskPtr inner = disk;
        if (dynamic_cast<const ReadOnlyDiskWrapper *>(inner.get()))
            inner = inner->getDelegateDiskIfExists();
        if (const auto * object_disk = dynamic_cast<const DiskObjectStorage *>(inner.get()))
        {
            if (auto wrapped = object_disk->getWrappedDisk())
                wrapped_disk_name = wrapped->getName();
        }
    }

    std::lock_guard lock(mutex);

    if (disk && !shutdown_called && !thread)
        thread = std::make_unique<ThreadFromGlobalPoolNoTracingContextPropagation>([this] { run(); });

    /// If something below throws, the name stays here, which is harmless: `wasReleased` only makes
    /// `SYSTEM WAIT BLOBS CLEANUP` wait for the shutdown of a disk with this name, and there is none.
    if (disk)
        released_names.insert_or_assign(name, std::move(wrapped_disk_name));

    auto pending_name = names_pending_shutdown.insert(name);
    if (disk)
    {
        try
        {
            retiring_disks.emplace(name, disk);
        }
        catch (...)
        {
            names_pending_shutdown.erase(pending_name);
            throw;
        }
    }

    /// Nothing throws from here on.
    registrations.erase(name);
    disk_to_shutdown.disk = std::move(disk);
    return pending;
}

void CustomDiskRegistry::rememberDefinitionLoadedFromExistingMetadata(UInt128 settings_hash)
{
    std::lock_guard lock(mutex);
    definitions_loaded_from_existing_metadata.insert(settings_hash);
}

bool CustomDiskRegistry::isDefinitionLoadedFromExistingMetadata(UInt128 settings_hash) const
{
    std::lock_guard lock(mutex);
    return definitions_loaded_from_existing_metadata.contains(settings_hash);
}

void CustomDiskRegistry::rememberBuiltDefinition(UInt128 settings_hash)
{
    std::lock_guard lock(mutex);
    built_definitions.insert(settings_hash);
}

bool CustomDiskRegistry::wasReleased(const String & name, String & wrapped_disk_name) const
{
    std::lock_guard lock(mutex);
    auto it = released_names.find(name);
    if (it == released_names.end())
        return false;
    wrapped_disk_name = it->second;
    return true;
}

bool CustomDiskRegistry::isShuttingDown(const String & name) const
{
    std::lock_guard lock(mutex);
    return names_pending_shutdown.contains(name) || lingering_disks.contains(name);
}

bool CustomDiskRegistry::isBuiltDefinition(UInt128 settings_hash) const
{
    std::lock_guard lock(mutex);
    return built_definitions.contains(settings_hash);
}

void CustomDiskRegistry::scheduleShutdown(PendingShutdown pending)
{
    chassert(pending.disk_to_shutdown.size() == 1);

    if (pending.disk_to_shutdown.front().disk)
    {
        std::lock_guard lock(mutex);
        if (!shutdown_called)
        {
            /// Started by `release`, and taken away only by `shutdown`, which sets `shutdown_called`.
            chassert(thread);
            disks_to_shutdown.splice(disks_to_shutdown.end(), pending.disk_to_shutdown);
            disks_to_shutdown_cv.notify_one();
            return;
        }
    }

    /// There is nothing to shut down, or the server is shutting down and there is nothing to wait for anymore.
    finishShutdown(std::move(pending.disk_to_shutdown.front()));
}

/// TSA_NO_THREAD_SAFETY_ANALYSIS because TSA does not support `std::unique_lock` used with `std::condition_variable`.
bool CustomDiskRegistry::waitForShutdown(const String & name, UInt128 settings_hash) TSA_NO_THREAD_SAFETY_ANALYSIS
{
    /// A disk is usually referenced only briefly after the last table using it is gone.
    static constexpr auto max_wait_for_referenced_disk = std::chrono::seconds(10);
    /// A disk with the same definition can be used again, but a new one starts with fresh metadata (e.g. after
    /// a failed attach that left the old one with stale metadata), so it is preferred if the wait is short.
    static constexpr auto max_wait_for_referenced_disk_with_same_definition = std::chrono::seconds(1);

    std::unique_lock lock(mutex);
    shutdown_finished_cv.wait(lock, [&]() TSA_NO_THREAD_SAFETY_ANALYSIS { return !names_pending_shutdown.contains(name); });

    auto it = lingering_disks.find(name);
    if (it == lingering_disks.end())
        return true;

    const bool same_definition = it->second->getCustomDiskSettings() == settings_hash;
    const auto max_wait = same_definition ? max_wait_for_referenced_disk_with_same_definition : max_wait_for_referenced_disk;

    auto can_create = [&]() TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        return !names_pending_shutdown.contains(name) && !lingering_disks.contains(name);
    };

    if (shutdown_finished_cv.wait_for(lock, max_wait, can_create))
        return true;

    /// The last external reference to the disk may have disappeared during the wait, and the disk moved from
    /// `lingering_disks` to `names_pending_shutdown`. Nothing uses it anymore, so its shutdown is waited for
    /// however long it takes, like the shutdowns already pending when this method was entered.
    shutdown_finished_cv.wait(lock, [&]() TSA_NO_THREAD_SAFETY_ANALYSIS { return !names_pending_shutdown.contains(name); });
    if (!lingering_disks.contains(name))
        return true;

    if (!same_definition)
        LOG_WARNING(log, "Custom disk {} released earlier, with another definition, is still referenced after {} seconds",
            backQuote(name), max_wait_for_referenced_disk.count());
    return false;
}

std::optional<DiskPtr> CustomDiskRegistry::tryTakeReleasedDisk(
    const String & name, CustomDiskRegistrations & nested, CustomDiskRegistrationPtr & registration)
{
    std::lock_guard lock(mutex);

    if (names_pending_shutdown.contains(name))
        return std::nullopt;

    auto it = lingering_disks.find(name);
    if (it == lingering_disks.end())
        return DiskPtr{};

    /// Created before the disk is taken: if it cannot be, the disk stays a lingering one, which is still tracked.
    registration = getOrCreateLocked(name, nested);

    /// The disk stays lingering and retiring until `finishTakingReleasedDisk`, i.e. until it is in the selector: if it cannot
    /// be added there, it is still tracked, and the registration above, destroyed by the caller, releases nothing but the name.
    /// It is not shut down meanwhile, because the returned pointer references it.
    return it->second;
}

void CustomDiskRegistry::finishTakingReleasedDisk(const String & name, const DiskPtr & disk)
{
    std::lock_guard lock(mutex);

    auto it = lingering_disks.find(name);
    if (it != lingering_disks.end() && it->second == disk)
        lingering_disks.erase(it);
    std::erase_if(retiring_disks, [&](const auto & retiring_disk) { return retiring_disk.second.lock() == disk; });
    LOG_DEBUG(log, "Custom disk {} is used again before it was shut down", backQuote(name));
    /// `waitForShutdown` is done with the disk as well, which is in the selector again.
    shutdown_finished_cv.notify_all();
}

std::vector<std::pair<String, DiskPtr>> CustomDiskRegistry::getRetiringDisks()
{
    std::lock_guard lock(mutex);

    std::vector<std::pair<String, DiskPtr>> result;
    for (auto it = retiring_disks.begin(); it != retiring_disks.end();)
    {
        if (auto disk = it->second.lock())
        {
            result.emplace_back(it->first, std::move(disk));
            ++it;
        }
        else
        {
            it = retiring_disks.erase(it);
        }
    }
    return result;
}

void CustomDiskRegistry::shutdown()
{
    std::unique_ptr<ThreadFromGlobalPoolNoTracingContextPropagation> thread_to_join;
    {
        std::lock_guard lock(mutex);
        shutdown_called = true;
        thread_to_join = std::move(thread);
        disks_to_shutdown_cv.notify_one();
    }

    if (thread_to_join)
        thread_to_join->join();

    /// Like the disks of the disk selector, the disks still referenced by something are shut down when the server shuts down.
    std::map<String, DiskPtr> remaining_disks;
    {
        std::lock_guard lock(mutex);
        remaining_disks.swap(lingering_disks);
    }
    for (const auto & [name, disk] : remaining_disks)
        shutdownDisk(name, disk, log);
}

/// TSA_NO_THREAD_SAFETY_ANALYSIS because TSA does not support `std::unique_lock` used with `std::condition_variable`.
void CustomDiskRegistry::run() TSA_NO_THREAD_SAFETY_ANALYSIS
{
    DB::setThreadName(ThreadName::CUSTOM_DISK_SHUTDOWN);

    /// Nothing notifies about the last other reference to a lingering disk being dropped, so they are checked periodically.
    static constexpr auto lingering_disks_check_period = std::chrono::milliseconds(100);

    std::unique_lock lock(mutex);
    while (true)
    {
        auto has_work = [this]() TSA_NO_THREAD_SAFETY_ANALYSIS { return shutdown_called || !disks_to_shutdown.empty(); };
        if (lingering_disks.empty())
            disks_to_shutdown_cv.wait(lock, has_work);
        else
            disks_to_shutdown_cv.wait_for(lock, lingering_disks_check_period, has_work);

        /// The scheduled disks are shut down even when the server is shutting down: the disks
        /// released while the tables are being shut down are not in the disk selector anymore.
        if (!disks_to_shutdown.empty())
        {
            DiskToShutdown disk_to_shutdown = std::move(disks_to_shutdown.front());
            disks_to_shutdown.pop_front();

            lock.unlock();
            FailPointInjection::pauseFailPoint(FailPoints::custom_disk_registry_pause_before_shutdown);
            finishShutdown(std::move(disk_to_shutdown));
            lock.lock();
            continue;
        }

        shutdownUnreferencedLingeringDisks(lock);

        if (shutdown_called)
            return;
    }
}

void CustomDiskRegistry::finishShutdown(DiskToShutdown disk_to_shutdown)
{
    if (auto disk = std::move(disk_to_shutdown.disk))
    {
        bool referenced = false;
        {
            std::lock_guard lock(mutex);
            /// `shutdown` makes the disk reject further requests, so it may only be called when nothing can
            /// use the disk anymore. The disk is no longer reachable by name, so no new reference to it can
            /// appear, and holding the only one left means there is no user of it either. Otherwise the
            /// disk waits until the other references are gone. A new disk with the same definition is not
            /// created meanwhile: this one is used again instead, see `tryTakeReleasedDisk`.
            if (disk.use_count() != 1)
            {
                referenced = true;
                LOG_DEBUG(log, "Custom disk {} is still referenced after being unregistered, it will be shut down when the references are gone",
                    backQuote(disk_to_shutdown.name));
                /// The node was allocated by `release`, so that the disk stays tracked.
                chassert(!disk_to_shutdown.lingering_node.empty() && disk_to_shutdown.lingering_node.key() == disk_to_shutdown.name);
                disk_to_shutdown.lingering_node.mapped() = std::move(disk);
                [[maybe_unused]] const auto inserted = lingering_disks.insert(std::move(disk_to_shutdown.lingering_node));
                chassert(inserted.inserted);
                disks_to_shutdown_cv.notify_one();
            }
        }

        if (!referenced)
        {
            shutdownDisk(disk_to_shutdown.name, disk, log);
            /// The reference is dropped before the next disk is taken: that may be the disk this one
            /// wraps, which is shut down only if nothing else references it.
            disk.reset();
            releaseFilesystemCacheName(disk_to_shutdown.name, log);
        }
    }
    else
    {
        /// The disk was never added to the selector, e.g. because its creator threw. A `cache` creator may have taken
        /// the name of a filesystem cache already, which nothing else owns: no disk with this name exists.
        releaseFilesystemCacheName(disk_to_shutdown.name, log);
    }

    std::lock_guard lock(mutex);
    removePendingName(disk_to_shutdown.name);
    shutdown_finished_cv.notify_all();
}

/// TSA_NO_THREAD_SAFETY_ANALYSIS because TSA does not support `std::unique_lock`.
void CustomDiskRegistry::shutdownUnreferencedLingeringDisks(std::unique_lock<std::mutex> & lock) TSA_NO_THREAD_SAFETY_ANALYSIS
{
    std::vector<DiskToShutdown> unreferenced_disks;
    try
    {
        /// A disk taken from `lingering_disks` has to be in `names_pending_shutdown` and in `unreferenced_disks`, so everything
        /// is allocated before it is taken. If an allocation fails, the disk stays a lingering one and is checked again later.
        unreferenced_disks.reserve(std::ranges::count_if(lingering_disks, [](const auto & lingering) { return lingering.second.use_count() == 1; }));
        for (auto it = lingering_disks.begin(); it != lingering_disks.end() && unreferenced_disks.size() < unreferenced_disks.capacity();)
        {
            /// A disk is referenced by the disks wrapping it, so it is not taken together with them, but on a later check.
            if (it->second.use_count() == 1)
            {
                DiskToShutdown disk_to_shutdown{.name = it->first, .disk = nullptr, .lingering_node = {}};
                names_pending_shutdown.insert(it->first);
                disk_to_shutdown.disk = std::move(it->second);
                it = lingering_disks.erase(it);
                unreferenced_disks.push_back(std::move(disk_to_shutdown));
            }
            else
            {
                ++it;
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "while taking the unreferenced custom disks to shut down");
    }

    if (unreferenced_disks.empty())
        return;

    lock.unlock();
    for (auto & disk_to_shutdown : unreferenced_disks)
    {
        shutdownDisk(disk_to_shutdown.name, disk_to_shutdown.disk, log);
        disk_to_shutdown.disk.reset();
        releaseFilesystemCacheName(disk_to_shutdown.name, log);
    }
    lock.lock();

    for (const auto & disk_to_shutdown : unreferenced_disks)
        removePendingName(disk_to_shutdown.name);
    shutdown_finished_cv.notify_all();
}

void CustomDiskRegistry::removePendingName(const String & name)
{
    auto it = names_pending_shutdown.find(name);
    chassert(it != names_pending_shutdown.end());
    if (it != names_pending_shutdown.end())
        names_pending_shutdown.erase(it);
}

}
