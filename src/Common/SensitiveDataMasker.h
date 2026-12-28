#pragma once

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>
#include <Common/MultiVersion.h>

namespace Poco
{
namespace Util
{
    class AbstractConfiguration;
}
}

/// SensitiveDataMasker allows to remove sensitive data from queries using set of regexp-based rules

/// It's used as a singleton via getInstance method

/// Initially it's empty (nullptr) and after manual initialization
/// (one-time, done by setInstance call) it takes the proper value which
/// is stored in unique_ptr.

/// It looks like the singleton is the best option here, as
/// two users of that object (OwnSplitChannel & Interpreters/executeQuery)
/// can't own/share that Masker properly without synchronization & locks,
/// and we can't afford setting global locks for each logged line.

/// I've considered singleton alternatives, but it's unclear who should own the object,
/// and it introduce unnecessary complexity in implementation (passing references back and forward):
///
///  context can't own, as Context is destroyed before logger,
///    and logger lives longer and logging can still happen after Context destruction.
///    resetting masker in the logger at the moment of
///    context destruction can't be done without synchronization / locks in a safe manner.
///
///  logger is Poco derived and i didn't want to brake it's interface,
///    also logger can be dynamically reconfigured without server restart,
///    and it actually recreates OwnSplitChannel when reconfiguration happen,
///    so that makes it's quite tricky. So it a bad candidate for owning masker too.

namespace DB
{
class SensitiveDataMasker
{
private:
    class MaskingRule;
    std::vector<std::unique_ptr<MaskingRule>> all_masking_rules;
    using MaskerMultiVersion = MultiVersion<SensitiveDataMasker>;
    static MaskerMultiVersion sensitive_data_masker;

public:
    SensitiveDataMasker(const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix);
    ~SensitiveDataMasker();

    /// Returns the number of matched rules.
    size_t wipeSensitiveData(std::string & data) const;
    size_t wipeSensitiveDataThrow(std::string & data) const;

    /// Like `wipeSensitiveDataThrow`, but `data` is not copied unless a rule matches: returns the wiped copy of `data`,
    /// or nothing if no rule matched, which is the common case.
    [[nodiscard]] std::optional<std::string> tryWipeSensitiveDataThrow(std::string_view data) const;

    /// Whether `wipeSensitiveData` would mask anything in `data`. Leaves `data` and the
    /// `QueryMaskingRulesMatch` profile event alone, since nothing is masked.
    [[nodiscard]] bool hasSensitiveData(std::string_view data) const;

    /// setInstance is not thread-safe and should be called once in single-thread mode.
    /// https://github.com/ClickHouse/ClickHouse/pull/6810#discussion_r321183367
    static void setInstance(std::unique_ptr<SensitiveDataMasker>&& sensitive_data_masker_);
    static MaskerMultiVersion::Version getInstance();

    /// Used in tests.
    void addMaskingRule(
        const std::string & name,
        const std::string & regexp_string,
        const std::string & replacement_string,
        bool throw_on_match
    );

#ifndef NDEBUG
    void printStats();
#endif

    [[nodiscard]] size_t rulesCount() const;
};

/// Wipes sensitive data and cuts to a specified maximum length in one function call.
/// If the maximum length is zero then the function doesn't cut to the maximum length.
std::string wipeSensitiveDataAndCutToLength(std::string str, size_t max_length, bool wipe_sensitive);

/// The masking of exception messages: `query_masking_rules` first, as they may match text that the built-in masking would
/// change, then `maskSecretsInText`. For a part of a message that is cut before the message is masked.
void maskMessageText(std::string & text);

/// The masking of `EXPLAIN` output: `query_masking_rules`, then `maskCredentialsInText`.
void maskExplainText(std::string & text);

}
