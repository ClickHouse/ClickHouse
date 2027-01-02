#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <string>
#include <thread>

#include <Poco/AutoPtr.h>
#include <Poco/Message.h>
#include <Poco/RegularExpression.h>
#include <Poco/Util/MapConfiguration.h>

#include <Common/Exception.h>
#include <Loggers/Loggers.h>
#include <Loggers/OwnPatternFormatter.h>
#include <Loggers/OwnSplitChannel.h>

using namespace DB;

namespace
{

class TestSplitChannel : public OwnSplitChannelBase
{
public:
    using OwnSplitChannelBase::filteredOut;

    void log(const Poco::Message &) override {}
    void log(Poco::Message &&) override {}
    void setChannelProperty(const std::string &, const std::string &, const std::string &) override {}
    void addChannel(ChannelPtr, const std::string &, int, const ProfileEvents::Event &, const ProfileEvents::Event &) override {}
    void addTextLog(std::shared_ptr<DB::TextLogQueue>, int) override {}
    void setTextLogLevel(int) override {}
    void setLevel(const std::string &, int) override {}
};

std::shared_ptr<const Poco::RegularExpression> compile(const std::string & pattern)
{
    if (pattern.empty())
        return nullptr;
    return std::make_shared<const Poco::RegularExpression>(pattern);
}

std::shared_ptr<RegexpFilterRules> makeRules(const std::string & positive, const std::string & negative)
{
    auto rules = std::make_shared<RegexpFilterRules>();
    rules->global_rule.positive = compile(positive);
    rules->global_rule.negative = compile(negative);
    return rules;
}

Poco::Message makeMessage(const std::string & source, const std::string & text)
{
    return Poco::Message(source, text, Poco::Message::PRIO_INFORMATION);
}

}

TEST(RegexpFilterChannel, BasicSemantics)
{
    TestSplitChannel channel;
    channel.setFilterFormatter(new OwnPatternFormatter(/*color_=*/false));

    channel.setFilterRules(makeRules(".*Read.*", ""));
    EXPECT_FALSE(channel.filteredOut(makeMessage("executeQuery", "Read 1")));
    EXPECT_TRUE(channel.filteredOut(makeMessage("executeQuery", "Write 1")));

    channel.setFilterRules(makeRules("", ".*from.*"));
    EXPECT_FALSE(channel.filteredOut(makeMessage("x", "to a")));
    EXPECT_TRUE(channel.filteredOut(makeMessage("x", "from a")));

    channel.setFilterRules(nullptr);
    EXPECT_FALSE(channel.filteredOut(makeMessage("x", "anything")));
}

TEST(RegexpFilterChannel, UnanchoredSubstringMatch)
{
    TestSplitChannel channel;
    channel.setFilterFormatter(new OwnPatternFormatter(/*color_=*/false));

    /// A bare pattern is searched for anywhere in the formatted line: no `.*` wrapping is needed.
    channel.setFilterRules(makeRules("Read", ""));
    EXPECT_FALSE(channel.filteredOut(makeMessage("executeQuery", "Read 1")));
    EXPECT_TRUE(channel.filteredOut(makeMessage("executeQuery", "Write 1")));

    channel.setFilterRules(makeRules("", "Trace"));
    EXPECT_FALSE(channel.filteredOut(makeMessage("x", "nothing here")));
    EXPECT_TRUE(channel.filteredOut(makeMessage("x", "some Trace output")));
}

TEST(RegexpFilterChannel, PerLoggerOverrideAndExplicitEmpty)
{
    TestSplitChannel channel;
    channel.setFilterFormatter(new OwnPatternFormatter(/*color_=*/false));

    /// Mirrors `buildFilterRules`' default: a per-logger rule with no explicit negative uses the global negative and adds a positive.
    auto rules = makeRules("", ".*Trace.*");
    RegexpFilterRule per_logger;
    per_logger.positive = compile(".*Read.*");
    per_logger.negative = rules->global_rule.negative;
    rules->by_logger.try_emplace("executeQuery", std::move(per_logger));

    channel.setFilterRules(rules);
    EXPECT_TRUE(channel.filteredOut(makeMessage("executeQuery", "Trace x")));
    EXPECT_FALSE(channel.filteredOut(makeMessage("executeQuery", "Read x")));
    EXPECT_TRUE(channel.filteredOut(makeMessage("other", "Trace x")));

    /// An empty per-logger rule disables both conditions for that logger.
    auto rules_disabled = makeRules(".*Read.*", ".*Trace.*");
    RegexpFilterRule disabled;
    rules_disabled->by_logger.try_emplace("quiet", std::move(disabled));
    channel.setFilterRules(rules_disabled);
    EXPECT_FALSE(channel.filteredOut(makeMessage("quiet", "Trace x")));
    EXPECT_TRUE(channel.filteredOut(makeMessage("other", "Trace x")));
}

/// The snapshot is immutable, so each read sees one complete rule set (checked under TSan).
TEST(RegexpFilterChannel, ConcurrentPublishAndRead)
{
    TestSplitChannel channel;
    channel.setFilterFormatter(new OwnPatternFormatter(/*color_=*/false));

    auto keep_everything = makeRules(".*", "");
    auto drop_everything = makeRules("", ".*");

    std::atomic<bool> stop{false};
    std::thread reader(
        [&]
        {
            while (!stop.load(std::memory_order_relaxed))
                (void)channel.filteredOut(makeMessage("logger", "message"));
        });

    for (size_t i = 0; i < 10000; ++i)
        channel.setFilterRules((i % 2 == 0) ? keep_everything : drop_everything);

    stop.store(true, std::memory_order_relaxed);
    reader.join();
}

TEST(RegexpFilterChannel, RejectMoreThan20CapturingGroups)
{
    auto make_pattern = [](size_t groups)
    {
        std::string pattern;
        for (size_t i = 0; i < groups; ++i)
            pattern += "(a)";
        return pattern;
    };

    /// Poco's `RegularExpression::Match` fits 20 capturing groups (63-int ovector); 20 must still work.
    Poco::AutoPtr<Poco::Util::MapConfiguration> config_ok(new Poco::Util::MapConfiguration);
    config_ok->setString("logger.log_line_regexp", make_pattern(20));
    EXPECT_NE(Loggers::buildFilterRules(*config_ok), nullptr);

    /// 21 capturing groups would fail at match time and silently disable the filter, so reject at load time.
    Poco::AutoPtr<Poco::Util::MapConfiguration> config_too_many(new Poco::Util::MapConfiguration);
    config_too_many->setString("logger.log_line_regexp", make_pattern(21));
    EXPECT_THROW(Loggers::buildFilterRules(*config_too_many), DB::Exception);

    /// Single-quoted named groups `(?'name'...)` are capturing too.
    std::string single_quoted;
    for (size_t i = 0; i < 21; ++i)
        single_quoted += "(?'g" + std::to_string(i) + "'a)";
    Poco::AutoPtr<Poco::Util::MapConfiguration> config_single_quoted(new Poco::Util::MapConfiguration);
    config_single_quoted->setString("logger.log_line_regexp", single_quoted);
    EXPECT_THROW(Loggers::buildFilterRules(*config_single_quoted), DB::Exception);
}
