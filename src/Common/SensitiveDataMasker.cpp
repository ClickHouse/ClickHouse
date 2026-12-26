#include <Common/SensitiveDataMasker.h>
#include <Common/maskURIPassword.h>

#include <set>
#include <string>
#include <atomic>

#include <Poco/Util/AbstractConfiguration.h>

#include <Common/logger_useful.h>
#include <Common/re2.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/ProfileEvents.h>

#ifndef NDEBUG
#    include <iostream>
#endif


namespace ProfileEvents
{
    extern const Event QueryMaskingRulesMatch;
}


namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_COMPILE_REGEXP;
    extern const int LOGICAL_ERROR;
    extern const int NO_ELEMENTS_IN_CONFIG;
    extern const int INVALID_CONFIG_PARAMETER;
}

class SensitiveDataMasker::MaskingRule
{
private:
    const std::string name;
    const std::string replacement_string;
    const std::string regexp_string;

    const bool throw_on_match;

    const RE2 regexp;
    const std::string_view replacement;

#ifndef NDEBUG
    mutable std::atomic<std::uint64_t> matches_count = 0;
#endif

public:
    //* TODO: option with hyperscan? https://software.intel.com/en-us/articles/why-and-how-to-replace-pcre-with-hyperscan
    // re2::set should also work quite fast, but it doesn't return the match position, only which regexp was matched

    MaskingRule(
        const std::string & name_,
        const std::string & regexp_string_,
        const std::string & replacement_string_,
        bool throw_on_match_
    )
        : name(name_)
        , replacement_string(replacement_string_)
        , regexp_string(regexp_string_)
        , throw_on_match(throw_on_match_)
        , regexp(regexp_string, RE2::Quiet)
        , replacement(replacement_string)
    {
        if (!regexp.ok())
            throw Exception(ErrorCodes::CANNOT_COMPILE_REGEXP,
                "SensitiveDataMasker: cannot compile re2: {}, error: {}. "
                "Look at https://github.com/google/re2/wiki/Syntax for reference.",
                regexp_string_, regexp.error());
    }

    uint64_t applyThrow(std::string & data) const
    {
        auto m = RE2::GlobalReplace(&data, regexp, replacement);

        if (throw_on_match && m > 0)
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The rule {} was triggered on the log line {}",
                name, data);
        }


#ifndef NDEBUG
        matches_count += m;
#endif
        return m;
    }

    uint64_t applyNoThrow(std::string & data) const
    {
        /// FIXME(nikitamikhylov): There is a misuse of the SensitiveDataMasker class.
        /// It is used in some places where we serialize a query to the storage (Keeper for example).
        /// Effectively breaking it by wiping the crucial information (credentials, etc).
        /// So, rules that may touch a query (those that mask passwords) should be checked in `applyThrow` method only.
        if (throw_on_match)
            return 0;

        auto m = RE2::GlobalReplace(&data, regexp, replacement);
#ifndef NDEBUG
        matches_count += m;
#endif
        return m;

    }

    /// Whether the regexp matches `data`, without replacing anything.
    bool matches(std::string_view data) const
    {
        return RE2::PartialMatch(data, regexp);
    }

    /// Whether `applyNoThrow` would replace anything in `data`, without replacing it.
    bool matchesNoThrow(std::string_view data) const
    {
        if (throw_on_match)
            return false;

        return RE2::PartialMatch(data, regexp);
    }

    const std::string & getName() const { return name; }
    const std::string & getReplacementString() const { return replacement_string; }
#ifndef NDEBUG
    uint64_t getMatchesCount() const { return matches_count; }
#endif

};

SensitiveDataMasker::SensitiveDataMasker() = default;
SensitiveDataMasker::~SensitiveDataMasker() = default;

SensitiveDataMasker::MaskerMultiVersion SensitiveDataMasker::sensitive_data_masker{};
std::mutex SensitiveDataMasker::rule_sources_mutex;
SensitiveDataMasker::MaskingRules SensitiveDataMasker::config_rules;
SensitiveDataMasker::MaskingRules SensitiveDataMasker::sql_defined_rules;

void SensitiveDataMasker::setInstance(std::unique_ptr<SensitiveDataMasker>&& sensitive_data_masker_)
{
    if (!sensitive_data_masker_)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The 'sensitive_data_masker' is not set");

    std::lock_guard lock(rule_sources_mutex);
    config_rules = std::move(sensitive_data_masker_->all_masking_rules);
    publishRules();
}

void SensitiveDataMasker::setSQLDefinedRules(std::unique_ptr<SensitiveDataMasker>&& sql_defined_masker)
{
    if (!sql_defined_masker)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The masker of SQL-defined rules is not set");

    std::lock_guard lock(rule_sources_mutex);
    sql_defined_rules = std::move(sql_defined_masker->all_masking_rules);
    publishRules();
}

void SensitiveDataMasker::publishRules()
{
    if (config_rules.empty() && sql_defined_rules.empty())
    {
        sensitive_data_masker.set(nullptr);
        return;
    }

    auto masker = std::make_unique<SensitiveDataMasker>();
    masker->all_masking_rules.reserve(config_rules.size() + sql_defined_rules.size());
    masker->all_masking_rules.insert(masker->all_masking_rules.end(), config_rules.begin(), config_rules.end());
    masker->all_masking_rules.insert(masker->all_masking_rules.end(), sql_defined_rules.begin(), sql_defined_rules.end());
    sensitive_data_masker.set(std::move(masker));
}

void SensitiveDataMasker::validateRule(
    const std::string & rule_description, const std::string & regexp_string, const std::string & replacement_string)
{
    if (regexp_string.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The REGEXP of {} must not be empty", rule_description);

    const RE2 regexp(regexp_string, RE2::Quiet);
    if (!regexp.ok())
    {
        /// RE2 formats the error as "<category>: <fragment of the pattern>".
        std::string error = regexp.error();
        const std::string fragment_suffix = ": " + regexp.error_arg();
        if (!regexp.error_arg().empty() && error.ends_with(fragment_suffix))
            error.resize(error.size() - fragment_suffix.size());
        throw Exception(ErrorCodes::CANNOT_COMPILE_REGEXP, "Cannot compile the REGEXP of {}: {}", rule_description, error);
    }

    std::string error;
    if (!regexp.CheckRewriteString(replacement_string, &error))
    {
        if (error.ends_with('.'))
            error.pop_back();
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid REPLACE of {}: {}", rule_description, error);
    }
}

SensitiveDataMasker::MaskerMultiVersion::Version SensitiveDataMasker::getInstance()
{
    return sensitive_data_masker.get();
}

SensitiveDataMasker::SensitiveDataMasker(const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix)
{
    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys(config_prefix, keys);
    LoggerPtr logger = getLogger("SensitiveDataMaskerConfigRead");

    std::set<std::string> used_names;
    std::set<std::string> used_rules;

    for (const auto & rule : keys)
    {
        /// Rules names are expected to be unique and be in a form of "rule1", "rule2", etc.
        if (startsWith(rule, "rule"))
        {
            auto rule_config_prefix = config_prefix + "." + rule;

            if (!used_rules.insert(rule).second)
            {
                throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
                    "There are at least two rules with the same prefix '{}' in the query_masking_rules configuration", rule);
            }

            auto rule_name = config.getString(rule_config_prefix + ".name", rule_config_prefix);
            if (!used_names.insert(rule_name).second)
            {
                throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
                                "query_masking_rules configuration contains more than one rule named '{}'.", rule_name);
            }

            auto regexp = config.getString(rule_config_prefix + ".regexp", "");

            if (regexp.empty())
            {
                throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG,
                                "query_masking_rules configuration, rule '{}' has no <regexp> node or <regexp> "
                                "is empty.", rule_name);
            }

            auto replace = config.getString(rule_config_prefix + ".replace", "******");
            auto throw_on_match = config.getBool(rule_config_prefix + ".throw_on_match", false);

            try
            {
                addMaskingRule(rule_name, regexp, replace, throw_on_match);
            }
            catch (DB::Exception & e)
            {
                e.addMessage("while adding query masking rule '" + rule_name + "'.");
                throw;
            }
        }
        else
        {
            LOG_WARNING(logger, "Unused param {}.{}", config_prefix, rule);
        }
    }

    auto rules_count = rulesCount();
    if (rules_count > 0)
        LOG_INFO(logger, "{} query masking rules loaded.", rules_count);
}

void SensitiveDataMasker::addMaskingRule(
    const std::string & name,
    const std::string & regexp_string,
    const std::string & replacement_string,
    bool throw_on_match)
{
    all_masking_rules.push_back(std::make_shared<const MaskingRule>(name, regexp_string, replacement_string, throw_on_match));
}

void SensitiveDataMasker::addMaskingRules(const SensitiveDataMasker & other)
{
    all_masking_rules.insert(all_masking_rules.end(), other.all_masking_rules.begin(), other.all_masking_rules.end());
}


size_t SensitiveDataMasker::wipeSensitiveDataThrow(std::string & data) const
{
    size_t matches = 0;
    for (const auto & rule : all_masking_rules)
        matches += rule->applyThrow(data);
    return matches;
}

std::optional<std::string> SensitiveDataMasker::tryWipeSensitiveDataThrow(std::string_view data) const
{
    std::optional<std::string> result;
    size_t matches = 0;
    for (const auto & rule : all_masking_rules)
    {
        /// Nothing is copied until a rule matches: the rules before it did not change `data`.
        if (!result)
        {
            if (!rule->matches(data))
                continue;
            result.emplace(data);
        }
        matches += rule->applyThrow(*result);
    }
    if (!matches)
        return std::nullopt;
    return result;
}

bool SensitiveDataMasker::hasSensitiveData(std::string_view data) const
{
    for (const auto & rule : all_masking_rules)
        if (rule->matchesNoThrow(data))
            return true;
    return false;
}

size_t SensitiveDataMasker::wipeSensitiveData(std::string & data) const
{
    size_t matches = 0;
    for (const auto & rule : all_masking_rules)
        matches += rule->applyNoThrow(data);

    if (matches)
        ProfileEvents::increment(ProfileEvents::QueryMaskingRulesMatch, matches);

    return matches;
}

#ifndef NDEBUG
void SensitiveDataMasker::printStats()
{
    for (auto & rule : all_masking_rules)
    {
        std::cout << rule->getName() << " (replacement to " << rule->getReplacementString() << ") matched " << rule->getMatchesCount()
                  << " times" << std::endl;
    }
}
#endif

size_t SensitiveDataMasker::rulesCount() const
{
    return all_masking_rules.size();
}


void maskMessageText(std::string & text)
{
    if (auto masker = SensitiveDataMasker::getInstance())
        masker->wipeSensitiveData(text);
    maskSecretsInText(text);
}

void maskExplainText(std::string & text)
{
    if (auto masker = SensitiveDataMasker::getInstance())
        masker->wipeSensitiveData(text);
    maskCredentialsInText(text);
}

std::string wipeSensitiveDataAndCutToLength(std::string str, size_t max_length, bool wipe_sensitive)
{
    std::string res = std::move(str);

    if (wipe_sensitive)
        if (auto masker = SensitiveDataMasker::getInstance())
            masker->wipeSensitiveData(res);

    size_t length = res.length();
    if (max_length && (length > max_length))
    {
        constexpr size_t max_extra_msg_len = sizeof("... (truncated 18446744073709551615 characters)");
        if (max_length < max_extra_msg_len)
            return "(removed " + std::to_string(length) + " characters)";
        max_length -= max_extra_msg_len;
        res.resize(max_length);
        res.append("... (truncated " + std::to_string(length - max_length) +  " characters)");
    }

    return res;
}

}
