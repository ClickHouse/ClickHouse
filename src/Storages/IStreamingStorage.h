#pragma once

#include <Storages/IStorage.h>
#include <Storages/StreamingBackgroundControl.h>
#include <Interpreters/DatabaseCatalog.h>

#include <atomic>
#include <mutex>

namespace DB
{

class ASTSQLSecurity;
struct FormatSettings;

namespace ActionLocks
{
    extern const StorageActionBlockType StreamConsume;
}

/// Shared implementation of background task controls for streaming storages
class IStreamingStorage : public IStorage
{
public:
    using IStorage::IStorage;

    bool isStreamingStorage() const final { return true; }

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr context) const override;
    void alter(const AlterCommands & commands, ContextPtr context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard) override;

    /// Releases the definer. An engine that overrides it must call it.
    void drop() override;

    /// Records that the table takes `key`, which decides what it consumes or how it parses it, from the named collection
    /// `collection`, so that `ALTER NAMED COLLECTION` can't change what is parsed as the definer: `MODIFY SQL SECURITY`
    /// can't set a definer then, and the data is parsed without it. The creator of the table refuses a fresh definition
    /// with a definer with `StreamingSQLSecurity::checkDefinerNotFromNamedCollection`. Called before `startup`.
    void setDefinerKeyFromNamedCollection(const String & collection, const String & key);

    bool takesDefinerKeyFromNamedCollection() const { return !definer_key_from_named_collection.empty(); }

    /// Throws if `sql_security` is `DEFINER` and the table takes a key from a named collection, see `setDefinerKeyFromNamedCollection`.
    void checkDefinerNotFromNamedCollection(const ASTSQLSecurity & sql_security) const;

    /// `StreamingSQLSecurity::makeParsingContext`, without the definer if the table takes a key from a named collection.
    ContextMutablePtr makeParsingContext(const ContextMutablePtr & context, const StorageInMemoryMetadata & metadata) const;

    /// `StreamingSQLSecurity::makeParsingFormatSettings`: the format settings pinned to the engine `context` for parsing
    /// the data consumed in the background, so the same data is parsed the same way with any definer. The engine's source
    /// hands the result to the format explicitly, together with the parsing context from `makeParsingContext`.
    std::optional<FormatSettings> makeParsingFormatSettings(const ContextPtr & context, const StorageInMemoryMetadata & metadata) const;

    /// The same on top of the format settings that the table built itself, for an engine that doesn't keep them in `context`.
    FormatSettings makeParsingFormatSettings(
        FormatSettings table_format_settings, const ContextPtr & context, const StorageInMemoryMetadata & metadata) const;

    /// STOP/PAUSE: block future cycles
    ActionLock getActionLock(StorageActionBlockType action_type) override
    {
        if (action_type == ActionLocks::StreamConsume)
            return stream_control.block();
        return {};
    }

    /// START: resume promptly rather than waiting for the next scheduled wake-up.
    void onActionLockRemove(StorageActionBlockType action_type) override
    {
        if (action_type == ActionLocks::StreamConsume)
            scheduleStreamingTasks();
    }

    /// REFRESH: run exactly one out-of-order cycle now, even while blocked.
    void refreshBackgroundActivity() override
    {
        if (DatabaseCatalog::instance().getDependentViews(getStorageID()).empty())
            return;
        stream_control.requestRefreshOnce();
        scheduleStreamingTasks();
    }

    /// CANCEL/STOP: abort the in-flight cycle before its durable boundary.
    void cancelBackgroundActivity() override
    {
        stream_control.requestCancel();
    }

    /// Called by the engine's source to observe the cancel epoch.
    UInt64 currentCancelEpoch() const { return stream_control.currentCancelEpoch(); }
    bool isConsumeCancelRequested(UInt64 epoch_snapshot) const { return stream_control.isCancelRequested(epoch_snapshot); }

protected:
    StreamingBackgroundControl stream_control;

    /// Set when storage starts shutting down, so background tasks finish asap.
    std::atomic<bool> shutdown_called{false};

private:
    String definer_named_collection;
    String definer_key_from_named_collection;

    /// Warn only once per load (per storage instance) that a stored definer is ignored, see `makeParsingContext`.
    mutable std::once_flag definer_ignored_warning_flag;

    /// Schedule engine streaming task(s) for one out-of-order run, unless shutting down.
    void scheduleStreamingTasks()
    {
        if (shutdown_called)
            return;
        scheduleStreamingTasksImpl();
    }

    /// Schedule engine background task holder(s). The only behavior that differs between engines.
    virtual void scheduleStreamingTasksImpl() = 0;
};

}
