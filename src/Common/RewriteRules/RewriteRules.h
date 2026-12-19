#pragma once

#include <Common/logger_useful.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <boost/noncopyable.hpp>

#include <Parsers/IAST_fwd.h>
#include <Common/RewriteRules/RewriteRulesStorage.h>
#include <Common/RewriteRules/RewriteRuleObject.h>

namespace DB
{

class IAST;

class RewriteRules : boost::noncopyable
{
public:
    static RewriteRules & instance();

    ~RewriteRules();

    RewriteRuleObjectPtr get(const std::string & rule_name) const;

    RewriteRuleObjectPtr tryGet(const std::string & rule_name) const;

    RewriteRuleObjectsList getAll() const;

    /// `allow_settings_after_format_in_insert` is the value of the setting the statement was parsed with,
    /// see `RewriteRulesStorage::checkReadsBack`. The same for `updateRule`.
    void createRule(const ASTCreateRewriteRuleQuery & query, bool allow_settings_after_format_in_insert);

    void removeRule(const ASTDropRewriteRuleQuery & query);

    void updateRule(const ASTAlterRewriteRuleQuery & query, bool allow_settings_after_format_in_insert);

    bool usesReplicatedStorage();

    bool loadIfNot();

    void reload();

    void shutdown();

protected:
    mutable RewriteRuleObjectsList loaded_rewrite_rules;
    mutable std::mutex mutex;

    bool loadIfNot(std::lock_guard<std::mutex> & lock) const;

    void reloadImpl(std::lock_guard<std::mutex> & lock);

    /// Reconciles the local cache with the storage after a rule write threw, because the write
    /// may have committed in Keeper before the error surfaced.
    void resyncAfterUncertainWrite(const std::string & rule_name, std::lock_guard<std::mutex> & lock);

    void screenLoadedRules(RewriteRuleObjectsList & rules) const;

    const LoggerPtr log = getLogger("RewriteRule");

    mutable bool loaded = false;
    /// Set when the local cache was changed without a matching change in the storage (see
    /// `resyncAfterUncertainWrite`), so the background task must re-read the rules even if the
    /// storage reports no new version. Cleared by a successful `reloadImpl`. Guarded by `mutex`.
    bool reload_pending = false;
    std::atomic<bool> shutdown_called = false;
    mutable std::unique_ptr<RewriteRulesStorage> storage;
    mutable BackgroundSchedulePoolTaskHolder update_task;

    bool exists(
        const std::string & rule_name,
        std::lock_guard<std::mutex> & lock) const;

    MutableRewriteRuleObjectPtr getMutable(const std::string & rule_name, std::lock_guard<std::mutex> & lock) const;

    void add(const std::string & rule_name, MutableRewriteRuleObjectPtr rule, std::lock_guard<std::mutex> & lock);

    void add(RewriteRuleObjectsList rules, std::lock_guard<std::mutex> & lock);

    void remove(const std::string & rule_name, std::lock_guard<std::mutex> & lock);

    MutableRewriteRuleObjectPtr tryGet(const std::string & rule_name, std::lock_guard<std::mutex> & lock) const;

    void updateFunc();
};

}
