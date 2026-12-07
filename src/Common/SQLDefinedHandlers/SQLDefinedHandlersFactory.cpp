#include <Common/SQLDefinedHandlers/SQLDefinedHandlersFactory.h>
#include <Common/SQLDefinedHandlers/SQLDefinedHandlerFromAST.h>

#include <Access/DefinerDependencies.h>
#include <Parsers/ASTCreateHandlerQuery.h>
#include <Parsers/ASTDropHandlerQuery.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Core/BackgroundSchedulePool.h>
#include <Interpreters/Context.h>
#include <Interpreters/StorageID.h>
#include <base/sleep.h>

#include <algorithm>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int HANDLER_ALREADY_EXISTS;
    extern const int HANDLER_DOESNT_EXIST;
    extern const int AMBIGUOUS_HANDLER;
    extern const int KEEPER_EXCEPTION;
    extern const int FAULT_INJECTED;
}

namespace FailPoints
{
    extern const char sql_defined_handlers_snapshot_fail[];
}

SQLDefinedHandlersFactory & SQLDefinedHandlersFactory::instance()
{
    static SQLDefinedHandlersFactory instance;
    return instance;
}

SQLDefinedHandlersFactory::~SQLDefinedHandlersFactory()
{
    shutdown();
}

void SQLDefinedHandlersFactory::shutdown()
{
    shutdown_called = true;
    if (update_task)
        update_task->deactivate();
    metadata_storage.reset();
}

bool SQLDefinedHandlersFactory::loadIfNot(std::lock_guard<std::mutex> & lock)
{
    if (loaded)
        return false;

    auto context = Context::getGlobalContextInstance();
    metadata_storage = SQLDefinedHandlersMetadataStorage::create(context);

    loaded_handlers = metadata_storage->getAll();
    rebuildSnapshot(lock, /* reconcile_definers */ true);
    /// The snapshot is fully applied: mark its version loaded so the background watch does not immediately
    /// treat it as pending (a no-op for non-replicated storage).
    metadata_storage->commitReload();

    if (metadata_storage->isReplicated())
    {
        update_task = context->getSchedulePool()->createTask(StorageID::createEmpty(), "SQLDefinedHandlersUpdate", [this] { updateFunc(); });
        update_task->activate();
        update_task->schedule();
    }

    loaded = true;
    return true;
}

void SQLDefinedHandlersFactory::loadIfNot()
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);
}

namespace
{

void reconcileDefiners(const SQLDefinedHandlers & handlers)
{
    UnorderedMapWithMemoryTracking<String, String> handler_definers;
    for (const auto & [name, handler] : handlers)
        if (handler->sql_security_type == SQLSecurityType::DEFINER && handler->definer)
            handler_definers.emplace(name, *handler->definer);
    DefinerDependencies::instance().setHandlerDefiners(handler_definers);
}

/// Builds the snapshot that a DDL query publishes after its write. The failpoint stands for an allocation failure here.
SQLDefinedHandlersPtr makeSnapshot(const SQLDefinedHandlers & handlers)
{
    fiu_do_on(FailPoints::sql_defined_handlers_snapshot_fail,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure while building the snapshot of handlers");
    });
    return std::make_shared<const SQLDefinedHandlers>(handlers);
}

}

void SQLDefinedHandlersFactory::rebuildSnapshot(std::lock_guard<std::mutex> &, bool reconcile_definers)
{
    snapshot = std::make_shared<const SQLDefinedHandlers>(loaded_handlers);

    if (reconcile_definers)
        reconcileDefiners(loaded_handlers);
}

void SQLDefinedHandlersFactory::resyncAfterUncertainWrite(
    const std::string & handler_name, const SQLDefinedHandlerPtr & written, std::lock_guard<std::mutex> & lock)
{
    /// The write may well have committed before the error surfaced (a lost connection after the `multi` was
    /// applied reports an error for a change that is already durable), so the outcome is unknown and the local
    /// snapshot cannot be assumed to still match the source of truth. Re-read the authoritative set so this
    /// replica does not keep routing requests with a definition that Keeper has already replaced or deleted.
    try
    {
        loaded_handlers = metadata_storage->getAll();
        rebuildSnapshot(lock, /* reconcile_definers */ true);
        metadata_storage->commitReload();
    }
    catch (...)
    {
        /// Even the re-read failed, so the current state of the affected handler is still unknown. Fail closed:
        /// stop serving it locally rather than serving a possibly stale definition until the background watch
        /// fires. The background update task restores it if it does still exist in Keeper.
        tryLogCurrentException(log, fmt::format(
            "Could not re-read the handlers after an uncertain write of handler `{}`, dropping it from the local snapshot",
            handler_name));
        /// An exception here would replace the one of the write and skip failing closed
        LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
        loaded_handlers.erase(handler_name);
        rebuildSnapshot(lock, /* reconcile_definers */ false);
        /// The write may be durable, so its definer cannot be dropped either.
        if (written && written->sql_security_type == SQLSecurityType::DEFINER && written->definer)
            DefinerDependencies::instance().addHandlerDefiner(handler_name, *written->definer);
    }
}

SQLDefinedHandlersPtr SQLDefinedHandlersFactory::getAll()
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);
    return snapshot;
}

bool SQLDefinedHandlersFactory::exists(const std::string & handler_name)
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);
    return loaded_handlers.contains(handler_name);
}

bool SQLDefinedHandlersFactory::isReplicated()
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);
    return metadata_storage->isReplicated();
}

namespace
{

bool protocolsOverlap(const std::optional<String> & a, const std::optional<String> & b)
{
    /// A handler without a protocol matches all protocols, so it overlaps with anything.
    if (!a || !b)
        return true;
    return *a == *b;
}

bool methodsOverlap(const VectorWithMemoryTracking<String> & a, const VectorWithMemoryTracking<String> & b)
{
    for (const auto & m : a)
        if (std::find(b.begin(), b.end(), m) != b.end())
            return true;
    return false;
}

/// Whether two exact/prefix URL patterns can match a common path. Prefixes match on a path-segment
/// boundary (see `SQLDefinedHandler::urlPrefixMatches`), so the overlap check uses the same rule:
/// a prefix overlaps an exact URL iff it matches that URL, and two prefixes overlap iff one base path
/// matches the other (then every path under the longer base is matched by both).
bool urlsOverlap(const SQLDefinedHandler & a, const SQLDefinedHandler & b)
{
    using T = SQLDefinedHandler::URLMatchType;

    /// Ambiguity cannot be statically checked when a regexp is involved.
    if (a.url_match_type == T::Regexp || b.url_match_type == T::Regexp)
        return false;

    const bool a_prefix = a.url_match_type == T::Prefix;
    const bool b_prefix = b.url_match_type == T::Prefix;

    if (!a_prefix && !b_prefix)
        return a.url == b.url;                               /// exact vs exact
    if (a_prefix && b_prefix)
        return SQLDefinedHandler::urlPrefixMatches(a.url, b.url)
            || SQLDefinedHandler::urlPrefixMatches(b.url, a.url);  /// prefix vs prefix
    if (a_prefix)
        return SQLDefinedHandler::urlPrefixMatches(a.url, b.url);  /// prefix a vs exact b
    return SQLDefinedHandler::urlPrefixMatches(b.url, a.url);      /// exact a vs prefix b
}

}

void SQLDefinedHandlersFactory::checkAmbiguity(const SQLDefinedHandler & candidate, const SQLDefinedHandlers & handlers)
{
    for (const auto & [name, existing] : handlers)
    {
        if (name == candidate.name)
            continue;

        if (protocolsOverlap(candidate.protocol, existing->protocol)
            && methodsOverlap(candidate.methods, existing->methods)
            && urlsOverlap(candidate, *existing))
        {
            throw Exception(ErrorCodes::AMBIGUOUS_HANDLER,
                "Handler `{}` is ambiguous with the existing handler `{}`: "
                "they can match the same HTTP request (URL, method and protocol overlap)",
                candidate.name, name);
        }
    }
}

void SQLDefinedHandlersFactory::createFromSQL(const ASTCreateHandlerQuery & query)
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);

    if (metadata_storage->isReplicated())
    {
        createReplicated(query, lock);
        return;
    }

    /// Check existence before building so that `CREATE HANDLER IF NOT EXISTS` is a true no-op on an
    /// existing handler: it must not fail while validating the unused replacement (an invalid regexp or
    /// unsupported TYPE in the new query). Mirrors `NamedCollectionFactory::createFromSQL`.
    if (loaded_handlers.contains(query.handler_name))
    {
        if (query.if_not_exists)
            return;
        throw Exception(ErrorCodes::HANDLER_ALREADY_EXISTS, "A handler `{}` already exists", query.handler_name);
    }

    /// Build (validates the query and computes the canonical statement), then check ambiguity, then persist.
    auto handler = makeSQLDefinedHandler(query);
    checkAmbiguity(*handler, loaded_handlers);

    /// Load the handler and build the new snapshot before persisting it, and undo that if `store` fails. Neither the undo
    /// nor publishing the snapshot allocates, so a stored handler is never left unloaded by an exception (e.g. the memory
    /// limit) after `store`, and requests never see a handler that was not stored.
    const auto it = loaded_handlers.emplace(query.handler_name, handler).first;
    SQLDefinedHandlersPtr new_snapshot;
    try
    {
        new_snapshot = makeSnapshot(loaded_handlers);
        metadata_storage->store(query.handler_name, handler->create_statement, /* replace */ false);
    }
    catch (...)
    {
        loaded_handlers.erase(it);
        throw;
    }
    /// The handler is stored, so the state in memory must follow it
    LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
    snapshot = std::move(new_snapshot);
    reconcileDefiners(loaded_handlers);
}

void SQLDefinedHandlersFactory::createReplicated(const ASTCreateHandlerQuery & query, std::lock_guard<std::mutex> & lock)
{
    /// Re-read the whole set from Keeper at a known root version, check ambiguity against it, then persist
    /// the new handler conditionally on that version. If another replica changed the set in between, the
    /// write is rejected and we retry: this serializes the ambiguity check with the write across replicas,
    /// so two replicas cannot both commit handlers that overlap under different names.
    for (size_t attempt = 0; attempt < max_replicated_write_attempts; ++attempt)
    {
        Int32 version = 0;
        auto current = metadata_storage->getAll(version);

        if (current.contains(query.handler_name))
        {
            loaded_handlers = std::move(current);
            rebuildSnapshot(lock, /* reconcile_definers */ true);
            if (query.if_not_exists)
                return;
            throw Exception(ErrorCodes::HANDLER_ALREADY_EXISTS, "A handler `{}` already exists", query.handler_name);
        }

        /// Build only after confirming the handler does not already exist, so `IF NOT EXISTS` is a true
        /// no-op and never fails validating the unused replacement query. If validation rejects the
        /// statement, first reconcile the local snapshot to the fresh Keeper state it was decided from:
        /// otherwise the one replica that just proved its cache is stale (e.g. `checkAmbiguity` failed
        /// against a handler created on another replica) would keep serving the old set until the
        /// background watch fires.
        SQLDefinedHandlerPtr handler;
        try
        {
            handler = makeSQLDefinedHandler(query);
            checkAmbiguity(*handler, current);
        }
        catch (...)
        {
            loaded_handlers = std::move(current);
            rebuildSnapshot(lock, /* reconcile_definers */ true);
            throw;
        }

        bool stored = false;
        try
        {
            stored = metadata_storage->store(query.handler_name, handler->create_statement, /* replace */ false, version);
        }
        catch (...)
        {
            /// The new handler may already be durable - see `resyncAfterUncertainWrite` - in which case this
            /// replica would otherwise not serve an endpoint that already exists in the source of truth.
            resyncAfterUncertainWrite(query.handler_name, handler, lock);
            throw;
        }

        if (stored)
        {
            /// The handler is stored, so the state in memory must follow it
            LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
            current.emplace(query.handler_name, handler);
            loaded_handlers = std::move(current);
            rebuildSnapshot(lock, /* reconcile_definers */ true);
            return;
        }
        /// The set changed concurrently (root version mismatch, or the same name was just created on
        /// another replica): re-read and re-validate.
    }

    throw Exception(ErrorCodes::KEEPER_EXCEPTION,
        "Could not create handler `{}`: the set of handlers kept changing concurrently", query.handler_name);
}

void SQLDefinedHandlersFactory::removeFromSQL(const ASTDropHandlerQuery & query)
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);

    if (metadata_storage->isReplicated())
    {
        removeReplicated(query, lock);
        return;
    }

    if (!loaded_handlers.contains(query.handler_name))
    {
        if (query.if_exists)
            return;
        throw Exception(ErrorCodes::HANDLER_DOESNT_EXIST, "Cannot drop handler `{}`, because it doesn't exist", query.handler_name);
    }

    /// As in `createFromSQL`: unload the handler and build the new snapshot before removing it from storage, and undo that
    /// if `remove` fails. The node of the handler is kept, so the undo does not allocate.
    auto node = loaded_handlers.extract(query.handler_name);
    SQLDefinedHandlersPtr new_snapshot;
    try
    {
        new_snapshot = makeSnapshot(loaded_handlers);
        metadata_storage->remove(query.handler_name);
    }
    catch (...)
    {
        loaded_handlers.insert(std::move(node));
        throw;
    }
    /// The handler is removed from storage, so the state in memory must follow it
    LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
    snapshot = std::move(new_snapshot);
    reconcileDefiners(loaded_handlers);
    LOG_INFO(log, "Dropped handler `{}`", query.handler_name);
}

void SQLDefinedHandlersFactory::removeReplicated(const ASTDropHandlerQuery & query, std::lock_guard<std::mutex> & lock)
{
    /// Resolve existence against the persistent store rather than the local snapshot, which may be stale
    /// on a replica that has not yet reloaded a handler created on another replica. `removeIfExists`
    /// returns whether a znode was actually removed: for a plain `DROP` a missing handler is an error,
    /// for `DROP IF EXISTS` it is a no-op. Either way the version-bumping removal is the source of truth.
    bool removed = false;
    try
    {
        removed = metadata_storage->removeIfExists(query.handler_name);
    }
    catch (...)
    {
        /// The removal may already have committed - see `resyncAfterUncertainWrite`. Without this, a committed
        /// `DROP HANDLER` whose reply was lost would leave this replica serving the deleted endpoint until the
        /// background watch notices the root-version bump.
        resyncAfterUncertainWrite(query.handler_name, nullptr, lock);
        throw;
    }

    /// Record the deletion as soon as the version-bumping removal in the source of truth has committed, before
    /// the snapshot reload below - which may throw (a transient Keeper read error, or another stored handler
    /// that fails to parse) and would otherwise let a real deletion of a replicated HTTP endpoint exit without
    /// any server-side record. Log only when a znode was actually removed, so `DROP HANDLER IF EXISTS` on an
    /// absent handler stays a silent no-op.
    if (removed)
        LOG_INFO(log, "Dropped handler `{}`", query.handler_name);

    /// Once `removeIfExists` returns, the persistent store has proven this handler is gone - either we removed
    /// it here, or it was already absent. Drop it from the local snapshot first, before the full reload below,
    /// so that even if that reload throws (a transient Keeper read error, or another stored handler that fails
    /// to parse) this replica fail-closes and stops serving a handler the source of truth no longer has, rather
    /// than keeping it until the background watch eventually fires.
    {
        LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
        loaded_handlers.erase(query.handler_name);
        rebuildSnapshot(lock, /* reconcile_definers */ false);
    }

    /// Then rebuild the local snapshot from the now-current persistent state to also pick up any concurrent
    /// changes and re-arm the update watch. This matters in the stale-cache direction too: if this replica
    /// still held the handler in `loaded_handlers` but Keeper had already removed it, the erase above already
    /// stopped serving it; this reload brings in everything else another replica may have changed.
    ///
    /// The reload is best-effort: the drop has already committed in the source of truth and the erase above
    /// has already fail-closed this replica, so a transient read error here must not turn a committed drop
    /// into a client-visible failure - a retry would only report `HANDLER_DOESNT_EXIST`, and `ON CLUSTER`
    /// DDL would mark the query failed on replicas that have in fact applied it. Log and let the background
    /// update task bring in whatever else changed.
    try
    {
        loaded_handlers = metadata_storage->getAll();
        rebuildSnapshot(lock, /* reconcile_definers */ true);
        metadata_storage->commitReload();
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format(
            "Could not re-read the handlers after dropping handler `{}`. "
            "The drop has committed and the handler is no longer served by this replica; "
            "the background update task will pick up any other concurrent changes",
            query.handler_name));
    }

    if (!removed && !query.if_exists)
        throw Exception(ErrorCodes::HANDLER_DOESNT_EXIST, "Cannot drop handler `{}`, because it doesn't exist", query.handler_name);
}

void SQLDefinedHandlersFactory::loadLatest(std::lock_guard<std::mutex> & lock)
{
    loadIfNot(lock);

    if (!metadata_storage->isReplicated())
        return;

    Int32 version = 0;
    loaded_handlers = metadata_storage->getAll(version);
    rebuildSnapshot(lock, /* reconcile_definers */ true);
}

void SQLDefinedHandlersFactory::loadLatest()
{
    std::lock_guard lock(mutex);
    loadLatest(lock);
}

bool SQLDefinedHandlersFactory::prepareCreate(const String & handler_name)
{
    std::lock_guard lock(mutex);
    loadLatest(lock);
    return loaded_handlers.contains(handler_name);
}

String SQLDefinedHandlersFactory::prepareAlter(const String & handler_name)
{
    std::lock_guard lock(mutex);
    loadLatest(lock);

    auto it = loaded_handlers.find(handler_name);
    if (it == loaded_handlers.end())
        throw Exception(ErrorCodes::HANDLER_DOESNT_EXIST, "Cannot alter handler `{}`, because it doesn't exist", handler_name);
    return it->second->create_statement;
}

bool SQLDefinedHandlersFactory::updateFromSQL(
    const ASTCreateHandlerQuery & alter_query, const String & expected_base, const ASTCreateHandlerQuery & merged)
{
    std::lock_guard lock(mutex);
    loadIfNot(lock);

    if (metadata_storage->isReplicated())
        return updateReplicated(alter_query, expected_base, merged, lock);

    auto it = loaded_handlers.find(alter_query.handler_name);
    if (it == loaded_handlers.end())
        throw Exception(ErrorCodes::HANDLER_DOESNT_EXIST, "Cannot alter handler `{}`, because it doesn't exist", alter_query.handler_name);

    if (it->second->create_statement != expected_base)
        return false;

    /// Build the merged handler (no write yet), check ambiguity against the others, then persist.
    auto updated = makeSQLDefinedHandler(merged);

    /// The handler is replaced in place (`checkAmbiguity` skips the handler with the same name) and the new snapshot is
    /// built before `store`, so neither restoring the old handler nor publishing the snapshot allocates.
    auto old = std::exchange(it->second, updated);
    SQLDefinedHandlersPtr new_snapshot;
    /// Keep the ambiguity check and the persistent write under a single recovery scope: if either the
    /// check or `store` fails (e.g. Keeper returns an error or loses the connection), restore the old
    /// handler so that `loaded_handlers` is never left missing an entry that still exists in storage.
    try
    {
        checkAmbiguity(*updated, loaded_handlers);
        new_snapshot = makeSnapshot(loaded_handlers);
        metadata_storage->store(alter_query.handler_name, updated->create_statement, true);
    }
    catch (...)
    {
        it->second = std::move(old);
        throw;
    }

    /// The new definition is stored, so the state in memory must follow it
    LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
    snapshot = std::move(new_snapshot);
    reconcileDefiners(loaded_handlers);
    return true;
}

bool SQLDefinedHandlersFactory::updateReplicated(
    const ASTCreateHandlerQuery & alter_query, const String & expected_base, const ASTCreateHandlerQuery & merged,
    std::lock_guard<std::mutex> & lock)
{
    /// Like createReplicated: re-read the set at a known root version, check that the handler is still the one the
    /// ALTER was merged onto, check ambiguity, and persist conditionally on that version, retrying if another
    /// replica changed the set in between.
    for (size_t attempt = 0; attempt < max_replicated_write_attempts; ++attempt)
    {
        Int32 version = 0;
        auto current = metadata_storage->getAll(version);

        auto it = current.find(alter_query.handler_name);
        if (it == current.end())
        {
            loaded_handlers = std::move(current);
            rebuildSnapshot(lock, /* reconcile_definers */ true);
            throw Exception(ErrorCodes::HANDLER_DOESNT_EXIST, "Cannot alter handler `{}`, because it doesn't exist", alter_query.handler_name);
        }

        if (it->second->create_statement != expected_base)
        {
            loaded_handlers = std::move(current);
            rebuildSnapshot(lock, /* reconcile_definers */ true);
            return false;
        }

        /// As in `createReplicated`: a validation failure was decided from the fresh Keeper state, so
        /// reconcile the local snapshot to it before rethrowing, instead of leaving this replica serving
        /// the stale set until the background watch fires.
        SQLDefinedHandlerPtr updated;
        try
        {
            updated = makeSQLDefinedHandler(merged);
            checkAmbiguity(*updated, current);
        }
        catch (...)
        {
            loaded_handlers = std::move(current);
            rebuildSnapshot(lock, /* reconcile_definers */ true);
            throw;
        }

        bool stored = false;
        try
        {
            stored = metadata_storage->store(alter_query.handler_name, updated->create_statement, /* replace */ true, version);
        }
        catch (...)
        {
            /// The new definition may already be durable - see `resyncAfterUncertainWrite`. Without this, a
            /// committed `ALTER HANDLER` whose reply was lost would leave this replica routing requests with
            /// the old URL, methods and query until the background watch fires.
            resyncAfterUncertainWrite(alter_query.handler_name, updated, lock);
            throw;
        }

        if (stored)
        {
            /// The new definition is stored, so the state in memory must follow it
            LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
            current[alter_query.handler_name] = updated;
            loaded_handlers = std::move(current);
            rebuildSnapshot(lock, /* reconcile_definers */ true);
            return true;
        }
        /// The set changed concurrently: re-read and re-validate.
    }

    throw Exception(ErrorCodes::KEEPER_EXCEPTION,
        "Could not alter handler `{}`: the set of handlers kept changing concurrently", alter_query.handler_name);
}

void SQLDefinedHandlersFactory::reloadFromSQL()
{
    std::lock_guard lock(mutex);
    if (loadIfNot(lock))
        return;

    loaded_handlers = metadata_storage->getAll();
    rebuildSnapshot(lock, /* reconcile_definers */ true);
    /// Advance the loaded version only now that the new snapshot has been fully read, parsed and applied,
    /// so a reload that throws above does not skip the failed version on the next `waitUpdate`.
    metadata_storage->commitReload();
}

void SQLDefinedHandlersFactory::updateFunc()
{
    LOG_TRACE(log, "SQL-defined handlers background updating thread started");

    while (!shutdown_called.load())
    {
        try
        {
            if (metadata_storage->waitUpdate())
                reloadFromSQL();
        }
        catch (const Coordination::Exception & e)
        {
            if (Coordination::isHardwareError(e.code))
            {
                LOG_INFO(log, "Lost ZooKeeper connection, will try to connect again: {}", DB::getCurrentExceptionMessage(true));
                sleepForSeconds(1);
            }
            else
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
                chassert(false);
            }
            continue;
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
            chassert(false);
            continue;
        }
    }

    LOG_TRACE(log, "SQL-defined handlers background updating thread finished");
}

}
