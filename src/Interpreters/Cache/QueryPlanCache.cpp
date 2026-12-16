#include <Interpreters/Cache/QueryPlanCache.h>

#include <algorithm>

#include <Common/CurrentMetrics.h>
#include <Common/FieldVisitorHash.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Core/Settings.h>
#include <Storages/ColumnDefault.h>


namespace ProfileEvents
{
    extern const Event QueryPlanCacheMisses;
}

namespace CurrentMetrics
{
    extern const Metric QueryPlanCacheBytes;
    extern const Metric QueryPlanCacheEntries;
}

namespace DB
{

bool isSettingIgnoredInQueryPlanCache(std::string_view setting_name)
{
    /// Cache control: settings that select or sidestep the cache itself.
    return setting_name == "allow_experimental_query_plan_cache"
        || setting_name == "enable_query_plan_cache"
        || setting_name == "query_plan_cache_size_in_bytes_quota"
        || setting_name.starts_with("query_cache_")
        || setting_name.ends_with("_query_cache")
        /// HTTP protocol details: applied after the plan and never baked into a plan step.
        || setting_name == "send_progress_in_http_headers"
        || setting_name == "http_response_headers"
        /// Generic resource limits: enforced by execution-time guards, not stored on any plan step.
        || setting_name == "max_execution_time"
        || setting_name == "max_memory_usage"
        || setting_name == "max_rows_to_read"
        || setting_name == "max_bytes_to_read"
        || setting_name == "max_result_rows"
        || setting_name == "max_result_bytes"
        /// Thread fan-out is decided when the pipeline is built from the plan, not stored
        /// on the plan itself, so different thread counts can safely share a cached plan.
        || setting_name == "max_threads"
        || setting_name == "max_insert_threads"
        /// Expression JIT: cacheable plans are always built with compilation disabled
        /// (compiled function nodes cannot be serialized); the JIT is applied when the
        /// plan builds its pipelines, so these settings do not affect the cached plan.
        || setting_name == "compile_expressions"
        || setting_name == "min_count_to_compile_expression"
        /// Logging and profiling: orthogonal to plan structure.
        || setting_name == "log_comment"
        || setting_name.starts_with("log_queries")
        || setting_name == "log_profile_events";
    /// Sort-related limits (`max_rows_to_sort`, `max_bytes_to_sort`) and `extremes` are
    /// intentionally NOT ignored: they are baked into `SortingStep` / `ExtremesStep`,
    /// so two queries with different values of these settings must not share a plan.
    /// The set limits (`max_rows_in_set`, `max_bytes_in_set`) are NOT ignored either: the analyzer
    /// builds and checks a set while folding an all-constant `IN` expression, and a hit, which
    /// skips analysis and only carries the folded constant, cannot re-enforce a tightened limit.
    /// The `output_format_*` settings are NOT ignored either: SQL functions such as `toJSONString` and
    /// `formatRow` read them, and a deterministic call with constant arguments is folded into the plan
    /// as a constant computed with the settings of the warm-up execution.
    /// `query_plan_cache_allow_scalar_subqueries` is also intentionally NOT ignored: it
    /// affects whether a query is eligible at all and whether scalar subqueries are folded
    /// into the plan as constants. If it were ignored, an entry stored while it was enabled
    /// could be reused by a later execution that explicitly disabled it, reusing a stale
    /// baked scalar value.
}

bool QueryPlanCacheKey::operator==(const QueryPlanCacheKey & other) const
{
    return ast_hash == other.ast_hash
        && semantic_settings_hash == other.semantic_settings_hash
        && current_database == other.current_database
        && user_id == other.user_id
        && current_user_roles == other.current_user_roles;
}

bool QueryPlanCacheDependency::operator==(const QueryPlanCacheDependency & other) const
{
    return database == other.database
        && table == other.table
        && uuid == other.uuid
        && metadata_version == other.metadata_version
        && row_policy_hash == other.row_policy_hash
        && columns == other.columns
        && access_checked_columns == other.access_checked_columns
        && columns_unknown == other.columns_unknown
        && is_view == other.is_view;
}

size_t QueryPlanCacheKeyHasher::operator()(const QueryPlanCacheKey & key) const
{
    SipHash hash;

    hash.update(key.ast_hash.low64);
    hash.update(key.ast_hash.high64);
    hash.update(key.semantic_settings_hash);
    hash.update(key.current_database);

    if (key.user_id.has_value())
        hash.update(*key.user_id);

    for (const auto & role_id : key.current_user_roles)
        hash.update(role_id);

    return hash.get64();
}

QueryPlanCache::QueryPlanCache(size_t max_size_in_bytes, size_t max_entries)
    : Base(CurrentMetrics::QueryPlanCacheBytes, CurrentMetrics::QueryPlanCacheEntries, max_size_in_bytes, max_entries)
{
}

void QueryPlanCache::updateConfiguration(size_t max_size_in_bytes, size_t max_entries)
{
    /// Shrinking the cache evicts entries through `onEntryRemoval`, which must not run between a
    /// same-key `set` releasing the old resident's charge and overwriting that resident: the old
    /// entry would be evicted and its bytes subtracted a second time. See `admission_mutex`.
    std::lock_guard admission_lock(admission_mutex);

    setMaxSizeInBytes(max_size_in_bytes);
    setMaxCount(max_entries);
    /// max_count=0 means "unlimited" in LRUCachePolicy, but for the query plan cache
    /// we treat 0 as "disabled" - clear all existing entries.
    if (max_size_in_bytes == 0 || max_entries == 0)
        clearUnlocked();
}

QueryPlanCache::MappedPtr QueryPlanCache::get(const QueryPlanCacheKey & key)
{
    auto result = Base::get(key);
    if (result)
    {
        /// Reject entries with incompatible format version. Removed through `remove` (not
        /// `Base::remove`) so that the per-user charge and the weight record are released too.
        if (result->format_version != QUERY_PLAN_CACHE_FORMAT_VERSION)
        {
            remove(key, result);
            ProfileEvents::increment(ProfileEvents::QueryPlanCacheMisses);
            return nullptr;
        }
        /// `QueryPlanCacheHits` is incremented by the caller only after the entry passed
        /// validation and materialized successfully: a hit means "a cached plan was used",
        /// not "an entry was found".
    }
    else
    {
        ProfileEvents::increment(ProfileEvents::QueryPlanCacheMisses);
    }
    return result;
}

bool QueryPlanCache::set(const QueryPlanCacheKey & key, QueryPlanCacheEntry entry, size_t max_size_in_bytes_for_user)
{
    /// Admission, charging and insertion must be one atomic step with respect to `clear`,
    /// `updateConfiguration` and other `set` calls. Otherwise a `SYSTEM DROP QUERY PLAN CACHE` running
    /// between charging and insertion wipes this entry's accounting while the entry itself goes on to
    /// become resident, and two concurrent misses of one user could both pass the quota check against
    /// the same per-user byte count, so `query_plan_cache_size_in_bytes_quota` would not be a hard cap.
    /// See `admission_mutex`.
    std::lock_guard admission_lock(admission_mutex);

    /// CacheBase treats max_count=0 as "unlimited", but for the query plan cache
    /// we treat 0 as "disabled". Guard against inserting into a disabled cache.
    if (maxSizeInBytes() == 0 || maxCount() == 0)
        return false;

    if (!canStoreForUser(key, entry, max_size_in_bytes_for_user))
        return false;

    /// Stamp the inserter and the key so that `onEntryRemoval` can decrement the
    /// right user counter and erase the matching `entry_weights` record when this
    /// entry is later evicted.
    entry.inserter_user_id = key.user_id;
    entry.cache_key = key;
    const size_t entry_weight = QueryPlanCacheEntryWeight{}(entry);

    /// An entry larger than the whole cache can never stay resident: `Base::set` would admit it
    /// and evict it again inside the same call. Skip the pointless insert/evict churn.
    if (entry_weight > maxSizeInBytes())
        return false;

    /// Build the mapped value before charging, so a failed allocation here leaves no accounting behind.
    auto entry_ptr = std::make_shared<QueryPlanCacheEntry>(std::move(entry));

    /// The record of the entry this `set` replaces under the same key, if any. Its charge is released
    /// only once `Base::set` has overwritten it: if `Base::set` throws first, the prior entry stays
    /// resident and must keep both its record and its charge.
    std::optional<EntryWeight> prior_record;
    {
        std::lock_guard lock(per_user_mutex);

        /// Same-key replacement is silent in `LRU/SLRUCachePolicy::set`: it overwrites
        /// the existing cell without invoking `onEntryRemoval`. Account the prior
        /// entry's weight ourselves so `per_user_bytes` and `entry_weights` stay in sync.
        /// This is keyed only by `key` (no entry-identity check) on purpose: `set` is the
        /// authoritative writer of the new state, so whatever record is present for `key`
        /// is being superseded and its charge must be released (after `Base::set`) regardless
        /// of which entry it belonged to.
        ///
        /// Charge the new entry BEFORE `Base::set`. A newly inserted entry lands in the SLRU
        /// probationary queue and can be evicted synchronously inside `Base::set` (through
        /// `removeOverflow`) when the cache is full of protected entries. That eviction runs
        /// `onEntryRemoval`, which subtracts the charge and erases the `entry_weights` record - so
        /// the charge must already be present. Charging only after `Base::set` would let an entry
        /// evicted during insertion leave a ghost charge for a non-resident key, permanently
        /// shrinking the user's `query_plan_cache_size_in_bytes_quota` until the key is re-inserted
        /// or the cache is cleared.
        ///
        /// Both the weight record and the user charge allocate a map node and can throw. Do every
        /// allocating step first and release the prior entry's charge only after `Base::set`
        /// succeeded: until then, the prior entry is still resident and must keep its charge. The
        /// record is installed first (overwriting the prior record in place, which does not allocate)
        /// and the user is charged second; on a failed charge the record is restored to its prior
        /// value (or erased if there was none), which cannot throw. The reverse order would leave a
        /// charge with no record to release it.
        const EntryWeight new_record{key.user_id, entry_weight, entry_ptr.get()};
        auto [record_it, inserted] = entry_weights.try_emplace(key, new_record);
        if (!inserted)
        {
            prior_record = record_it->second;
            record_it->second = new_record;
        }

        if (key.user_id.has_value())
        {
            try
            {
                per_user_bytes[*key.user_id] += entry_weight;
            }
            catch (...)
            {
                if (prior_record)
                    record_it->second = *prior_record;
                else
                    entry_weights.erase(record_it);
                throw;
            }
        }
    }

    try
    {
        Base::set(key, entry_ptr);
    }
    catch (...)
    {
        /// `Base::set` threw without leaving the entry resident: the policies can throw only while allocating
        /// the new cell, and nothing after they install it allocates (see `SLRUCachePolicy::removeOverflow`).
        /// If the entry was evicted
        /// synchronously before the throw, `onEntryRemoval` already cleared its record, so roll back
        /// only what is still charged. Release only while the record still identifies *this* entry:
        /// a concurrent same-key `set` may have already released our charge (its own replacement
        /// bookkeeping) and installed its own record, whose charge must not be dropped here.
        std::lock_guard lock(per_user_mutex);
        if (auto it = entry_weights.find(key); it != entry_weights.end() && it->second.entry == entry_ptr.get())
        {
            /// The new entry was never installed, so a prior entry under the same key is still
            /// resident: give it back its record (its charge was never released).
            decrementUserBytes(it->second.user_id, it->second.weight);
            if (prior_record)
                it->second = *prior_record;
            else
                entry_weights.erase(it);
        }
        else if (prior_record)
        {
            /// The new entry was installed over the prior one and evicted again before the throw:
            /// the prior entry is gone, release its charge.
            decrementUserBytes(prior_record->user_id, prior_record->weight);
        }
        throw;
    }

    /// `Base::set` may evict the entry it has just installed: `SLRUCachePolicy` puts a new entry
    /// into the probationary queue, and `removeOverflow` evicts it at once when the protected queue
    /// holds most of the cache. That eviction runs `onEntryRemoval`, which erases the weight record
    /// of the key. Such a state can persist across identical executions (the protected entries stay
    /// protected while they are hit), so report the entry as not admitted: the caller then falls back
    /// to normal planning instead of executing the cacheable logical plan with no possible hit.
    /// `admission_mutex` keeps other `set` calls out, so the record can only be ours or gone.
    std::lock_guard lock(per_user_mutex);
    /// `Base::set` overwrote the prior entry under the same key: release its charge (never throws).
    if (prior_record)
        decrementUserBytes(prior_record->user_id, prior_record->weight);
    const auto it = entry_weights.find(key);
    return it != entry_weights.end() && it->second.entry == entry_ptr.get();
}

void QueryPlanCache::remove(const QueryPlanCacheKey & key, const MappedPtr & entry)
{
    /// Remove only while the resident under `key` is still the exact entry the caller looked up:
    /// a concurrent execution may have already replaced it with a fresh plan, which must survive.
    if (!Base::removeIfMatches(key, [&](const MappedPtr & resident) { return resident == entry; }))
        return;

    /// `LRUCachePolicy::remove` / `SLRUCachePolicy::remove` bypass `onEntryRemoval` (only LRU/SLRU
    /// eviction runs it), so release the per-user charge and the weight record here, mirroring the
    /// same-key replacement bookkeeping in `set`.
    ///
    /// Release only while `entry_weights[key]` still identifies the exact entry we just evicted.
    /// `removeIfMatches` above dropped the residency of `entry` outside `per_user_mutex`; between
    /// that and this lock a concurrent `set` of the same key can run to completion - releasing our
    /// record's charge (its own replacement bookkeeping), charging its fresh plan, and installing a
    /// new record. Keyed only by `key`, we would then release the fresh plan's charge and leave it
    /// resident but unaccounted, undercounting `query_plan_cache_size_in_bytes_quota` until the key
    /// is re-inserted or the cache is cleared. The identity check makes the release a no-op in that
    /// race: the fresh plan keeps its accounting, and our entry's charge was already released by the
    /// concurrent `set`.
    std::lock_guard lock(per_user_mutex);
    if (auto it = entry_weights.find(key); it != entry_weights.end() && it->second.entry == entry.get())
    {
        decrementUserBytes(it->second.user_id, it->second.weight);
        entry_weights.erase(it);
    }
}

void QueryPlanCache::decrementUserBytes(const std::optional<UUID> & user_id, size_t weight) TSA_REQUIRES(per_user_mutex)
{
    if (!user_id.has_value())
        return;

    auto it = per_user_bytes.find(*user_id);
    if (it == per_user_bytes.end())
        return;

    if (it->second <= weight)
        per_user_bytes.erase(it);
    else
        it->second -= weight;
}

void QueryPlanCache::clear()
{
    /// Excludes a concurrent `set` from the whole drop, so that no entry can be inserted after its
    /// accounting was erased here. See `admission_mutex`.
    std::lock_guard admission_lock(admission_mutex);
    clearUnlocked();
}

void QueryPlanCache::clearUnlocked()
{
    Base::clear();
    std::lock_guard lock(per_user_mutex);
    per_user_bytes.clear();
    entry_weights.clear();
}

size_t QueryPlanCache::sizeInBytes() const
{
    return Base::sizeInBytes();
}

size_t QueryPlanCache::count() const
{
    return Base::count();
}

std::vector<QueryPlanCache::KeyMapped> QueryPlanCache::dump() const
{
    return Base::dump();
}

bool QueryPlanCache::canStoreForUser(const QueryPlanCacheKey & key, const QueryPlanCacheEntry & entry, size_t max_size_in_bytes_for_user) const
{
    if (!key.user_id.has_value() || max_size_in_bytes_for_user == 0)
        return true;

    const size_t new_entry_size = QueryPlanCacheEntryWeight{}(entry);

    /// Early rejection: a single entry larger than the quota can never fit.
    if (new_entry_size > max_size_in_bytes_for_user)
        return false;

    /// O(1) admission: read the cached per-user byte count maintained by `set` and
    /// `onEntryRemoval`. The caller holds `admission_mutex`, so no other insertion can charge the
    /// user between this check and the charge in `set`: the quota is a hard cap. Concurrent
    /// removals only lower the count, which keeps the check conservative.
    std::lock_guard lock(per_user_mutex);
    auto it = per_user_bytes.find(*key.user_id);
    size_t current_size_for_user = it == per_user_bytes.end() ? 0 : it->second;

    /// A same-key insertion is a replacement: `set` first releases the old entry's weight
    /// (see the `entry_weights` bookkeeping there) before charging the new one, so admission
    /// must compare against the size that will remain *after* that release. Otherwise a user
    /// already at the quota can never refresh an invalidated plan - the stale entry keeps its
    /// weight counted here, the new (identical-key) entry is rejected, the stale entry stays
    /// resident, and every later execution re-pays `validate` + replanning without ever
    /// updating the cache.
    if (auto weight_it = entry_weights.find(key); weight_it != entry_weights.end())
        current_size_for_user -= std::min(weight_it->second.weight, current_size_for_user);

    return current_size_for_user + new_entry_size <= max_size_in_bytes_for_user;
}

void QueryPlanCache::onEntryRemoval(size_t weight_loss, const MappedPtr & mapped_ptr)
{
    if (!mapped_ptr)
        return;

    std::lock_guard lock(per_user_mutex);

    decrementUserBytes(mapped_ptr->inserter_user_id, weight_loss);

    /// LRU/SLRU eviction is the only path that reaches `onEntryRemoval`: same-key replacement
    /// overwrites the cell without a callback (handled in `set` directly) and `removeIfMatches`
    /// bypasses it too (handled in `remove`). The evicted entry is therefore still the resident of
    /// record, so its `entry_weights` record matches it. Erase that record - guarded by identity so
    /// a fresh same-key entry's record is never dropped - to keep a future `set`/`remove` for this
    /// key from seeing a stale weight and double-decrementing.
    if (mapped_ptr->cache_key.has_value())
    {
        if (auto it = entry_weights.find(*mapped_ptr->cache_key); it != entry_weights.end() && it->second.entry == mapped_ptr.get())
            entry_weights.erase(it);
    }
}

UInt64 SemanticSettings::computeHash(const Settings & settings)
{
    SipHash hash;

    for (const auto setting_name : settings.getAllRegisteredNames())
    {
        if (isSettingIgnoredInQueryPlanCache(setting_name))
            continue;

        hash.update(setting_name);
        applyVisitor(FieldVisitorHash(hash), settings.get(setting_name));
    }

    return hash.get64();
}

Int64 computeSchemaHash(const StorageInMemoryMetadata & metadata)
{
    SipHash hash;

    /// Hash the AST itself rather than its text: `formatForLogging` applies `query_masking_rules`,
    /// so two different expressions could produce the same text, and changing one into the other
    /// would leave the hash, and therefore a stale cached plan, unchanged.
    auto hash_ast = [&hash](const ASTPtr & ast)
    {
        ast->updateTreeHash(hash, /*ignore_aliases=*/ false);
    };

    /// Hash all columns: name + type + default kind + default expression.
    /// The default kind (Default/Materialized/Alias/Ephemeral) and its expression
    /// must be part of the hash so that `ALTER TABLE MODIFY COLUMN` invalidates
    /// cached plans: ALIAS columns are evaluated at SELECT time and directly affect
    /// query results.
    for (const auto & column : metadata.columns)
    {
        hash.update(column.name);
        hash.update(column.type->getName());
        hash.update(static_cast<UInt8>(column.default_desc.kind));
        if (column.default_desc.expression)
            hash_ast(column.default_desc.expression);
    }

    if (metadata.sorting_key.expression_list_ast)
        hash_ast(metadata.sorting_key.expression_list_ast);

    if (metadata.partition_key.expression_list_ast)
        hash_ast(metadata.partition_key.expression_list_ast);

    if (metadata.primary_key.expression_list_ast)
        hash_ast(metadata.primary_key.expression_list_ast);

    /// `ASSUME` constraints rewrite predicates during analysis (`optimize_using_constraints`),
    /// so a cached plan can bake in a simplification that a dropped or changed constraint would
    /// invalidate. For storages whose `metadata_version` stays 0 this content hash is the only
    /// guard, so the constraints must be part of it.
    hash.update(metadata.constraints.toString());

    /// For views, the stored SELECT query is the part of the schema that matters most:
    /// the view body is inlined into cached plans, so a changed body must produce a
    /// different hash even when the output columns stay the same. Normal views store the
    /// body in `select.inner_query`; materialized views in `select.select_query`.
    if (metadata.select.inner_query)
        hash_ast(metadata.select.inner_query);
    if (metadata.select.select_query)
        hash_ast(metadata.select.select_query);

    /// The SQL security type and definer determine the context a view body executes under.
    /// An invoker-view plan must not survive an `ALTER ... MODIFY SQL SECURITY DEFINER/NONE`
    /// or a `MODIFY DEFINER`, even when the body and columns stay the same: the eligibility
    /// re-check in validation rejects such an entry once these change the hash.
    if (metadata.sql_security_type)
        hash.update(static_cast<UInt8>(*metadata.sql_security_type));
    if (metadata.definer)
        hash.update(*metadata.definer);

    /// Mask to positive Int64 range to distinguish from metadata_version (small positive integers).
    return static_cast<Int64>(hash.get64() & 0x7FFFFFFFFFFFFFFF);
}

}
