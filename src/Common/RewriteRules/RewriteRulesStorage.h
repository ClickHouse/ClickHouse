#pragma once
#include <Interpreters/Context_fwd.h>

#include <Common/RewriteRules/RewriteRuleObject.h>
#include <Parsers/ASTCreateRewriteRuleQuery.h>
#include <Parsers/ASTAlterRewriteRuleQuery.h>
#include <Parsers/ASTDropRewriteRuleQuery.h>

namespace DB
{

class RewriteRulesStorage : private WithContext
{
public:
    static std::unique_ptr<RewriteRulesStorage> create(const ContextPtr & context);

    /// Checks that the text of the rule that is going to be stored (`whole_query`) reads back as the
    /// same rule, and throws if it does not. The text is the tokens of the statement as the user
    /// wrote them, and it is read back with the default parser settings, not with those of the
    /// session that runs `CREATE RULE` / `ALTER RULE`. `allow_settings_after_format_in_insert` is
    /// the value of the setting the statement was parsed with: the only setting of a session that
    /// changes how a rule is parsed.
    static void checkReadsBack(const ASTCreateRewriteRuleQuery & query, bool allow_settings_after_format_in_insert);

    [[nodiscard]] RewriteRuleObjectsList getAll() const;

    [[nodiscard]] MutableRewriteRuleObjectPtr get(const std::string & rule_name) const;

    void create(const RewriteRuleObjectPtr & query);

    void remove(const std::string & rule_name);

    bool removeIfExists(const std::string & rule_name);

    void update(const RewriteRuleObjectPtr & query);

    void shutdown();

    /// Return true if update was made
    bool waitUpdate();

    /// Acknowledge that the snapshot the last `getAll` returned is now the rule set this
    /// replica serves. Until it is called, `waitUpdate` keeps reporting the update, so a
    /// reload that failed after listing is retried rather than taken for done.
    void commitUpdate();

    [[nodiscard]] bool isReplicated() const;

private:
    class IRewriteRulesStorage;
    class LocalStorage;
    class ZooKeeperStorage;

    std::shared_ptr<IRewriteRulesStorage> impl_storage;

    RewriteRulesStorage(std::shared_ptr<IRewriteRulesStorage> storage_, ContextPtr context_);

    [[nodiscard]] std::vector<std::string> listRules() const;

    /// Reads the listed rules one at a time, skipping those removed since they were listed.
    [[nodiscard]] RewriteRuleObjectsList readRules(const std::vector<std::string> & rule_names) const;

    [[nodiscard]] ASTCreateRewriteRuleQuery readCreateQuery(const std::string & rule_name) const;

    void writeCreateQuery(const String & rule_name, const String & create_query, bool replace = false);
};


}
