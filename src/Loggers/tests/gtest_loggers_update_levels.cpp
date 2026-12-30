#include <gtest/gtest.h>

#include <Common/Logger.h>
#include <Loggers/Loggers.h>

#include <Poco/AutoPtr.h>
#include <Poco/Channel.h>
#include <Poco/Logger.h>
#include <Poco/Message.h>
#include <Poco/Util/XMLConfiguration.h>

#include <sstream>
#include <string>
#include <vector>

/// `Loggers::updateLevels` runs on every config reload, whatever triggered it: a change of a config file, a change
/// of the memory available to the process (`CgroupsMemoryUsageObserver`), `SYSTEM RELOAD CONFIG`. It must not make
/// the loggers owned by shared pointers permanent (or the loggers of dropped tables stay in the registry and every
/// reload walks a bigger one under its mutex), and it must apply the levels of the configuration.

namespace
{

using ConfigPtr = Poco::AutoPtr<Poco::Util::XMLConfiguration>;

/// No log files, no console, synchronous: the loggers of the tests write nowhere.
ConfigPtr makeConfig(const std::string & level, const std::string & levels = "")
{
    std::istringstream xml( // STYLE_CHECK_ALLOW_STD_STRING_STREAM
        "<clickhouse><logger><level>" + level + "</level><console>0</console><async>0</async><levels>" + levels
        + "</levels></logger></clickhouse>");
    return new Poco::Util::XMLConfiguration(xml);
}

std::string explicitLevel(const std::string & name, const std::string & level)
{
    return "<logger><name>" + name + "</name><level>" + level + "</level></logger>";
}

class LoggersUpdateLevels : public ::testing::Test
{
protected:
    void SetUp() override
    {
        /// The tests set the levels of all loggers of the process, and the channel of the root logger: restore them
        /// for the tests that run after. The levels are restored with `Poco::Logger::setLevel(ROOT, ...)`, under the
        /// mutex of the registry: a pointer from `Poco::Logger::has` to a logger that the test does not own could be
        /// left dangling by another thread that destroys the logger as soon as the mutex is released.
        saved_root_level = Poco::Logger::root().getLevel();
        saved_root_channel = Poco::AutoPtr<Poco::Channel>(Poco::Logger::root().getChannel(), /* shared = */ true);

        application = &Poco::Logger::get("LoggersUpdateLevelsTestApplication");
        /// The loggers that existed before the test keep their channels.
        std::vector<std::string> existing_loggers;
        Poco::Logger::names(existing_loggers);
        loggers.buildLoggers(*makeConfig("information"), *application, "", existing_loggers);
    }

    void TearDown() override
    {
        Poco::Logger::setLevel(Poco::Logger::ROOT, saved_root_level);
        Poco::Logger::root().setChannel(saved_root_channel.get());
    }

    Loggers loggers;
    Poco::Logger * application = nullptr;

private:
    int saved_root_level = 0;
    Poco::AutoPtr<Poco::Channel> saved_root_channel;
};

}

/// A config reload must not make the loggers owned by shared pointers permanent.
/// `updateLevels` used to call `Poco::Logger::get` for every logger, and `get` takes a logger over from its shared
/// pointers: the loggers of dropped tables and finished sessions stayed in the registry forever, and every reload
/// walked a bigger registry under its mutex. Checked both for a reload that does not change the logging configuration
/// and for one that does.
TEST_F(LoggersUpdateLevels, DoesNotKeepLoggersOwnedBySharedPointers)
{
    /// Like the logger of a table: owned by the shared pointers of the table, destroyed with it.
    const std::string name = "LoggersUpdateLevelsTest.table (8a9e6c1e-7a4b-4f1e-9c2d-3b5f0e6a7d81)";
    {
        LoggerPtr table_logger = getLogger(name);
        /// Reloads while the table exists: one without changes of the logging configuration, one with.
        loggers.updateLevels(*makeConfig("information"), *application);
        loggers.updateLevels(*makeConfig("debug"), *application);
        EXPECT_EQ(table_logger->getLevel(), Poco::Message::PRIO_DEBUG);
    }
    /// The table is dropped: its logger must leave the registry together with the last pointer to it.
    EXPECT_EQ(Poco::Logger::has(name), nullptr);
}

/// The levels of a changed logging configuration are applied: `logger.level` to every logger, the root and the
/// application logger included, and `logger.levels` to the loggers it names: an existing one, one that does not exist
/// yet (it is created), and one in the legacy syntax `<levels><name>level</name></levels>`. A logger whose entry is
/// removed from `logger.levels` gets the global level again.
TEST_F(LoggersUpdateLevels, AppliesChangedLevels)
{
    const std::string plain = "LoggersUpdateLevelsTest.plain";
    const std::string with_level = "LoggersUpdateLevelsTest.with_level";
    const std::string not_created = "LoggersUpdateLevelsTest.not_created_before";
    /// The legacy syntax takes the name of the logger from the element, so it cannot contain dots.
    const std::string legacy = "LoggersUpdateLevelsTestLegacy";
    LoggerPtr plain_logger = getLogger(plain);
    LoggerPtr with_level_logger = getLogger(with_level);

    loggers.updateLevels(*makeConfig("information"), *application);
    EXPECT_EQ(plain_logger->getLevel(), Poco::Message::PRIO_INFORMATION);
    EXPECT_EQ(with_level_logger->getLevel(), Poco::Message::PRIO_INFORMATION);
    EXPECT_EQ(Poco::Logger::root().getLevel(), Poco::Message::PRIO_INFORMATION);

    /// Explicit levels: of an existing logger, of a logger that does not exist yet, and in the legacy syntax.
    const std::string levels = explicitLevel(with_level, "error") + explicitLevel(not_created, "warning") + "<" + legacy
        + ">fatal</" + legacy + ">";
    loggers.updateLevels(*makeConfig("debug", levels), *application);
    EXPECT_EQ(plain_logger->getLevel(), Poco::Message::PRIO_DEBUG);
    EXPECT_EQ(application->getLevel(), Poco::Message::PRIO_DEBUG);
    EXPECT_EQ(Poco::Logger::root().getLevel(), Poco::Message::PRIO_DEBUG);
    EXPECT_EQ(with_level_logger->getLevel(), Poco::Message::PRIO_ERROR);
    ASSERT_NE(Poco::Logger::has(not_created), nullptr);
    EXPECT_EQ(Poco::Logger::has(not_created)->getLevel(), Poco::Message::PRIO_WARNING);
    ASSERT_NE(Poco::Logger::has(legacy), nullptr);
    EXPECT_EQ(Poco::Logger::has(legacy)->getLevel(), Poco::Message::PRIO_FATAL);

    /// Without the explicit levels, every logger gets the global level.
    loggers.updateLevels(*makeConfig("trace"), *application);
    EXPECT_EQ(plain_logger->getLevel(), Poco::Message::PRIO_TRACE);
    EXPECT_EQ(with_level_logger->getLevel(), Poco::Message::PRIO_TRACE);
    EXPECT_EQ(Poco::Logger::has(not_created)->getLevel(), Poco::Message::PRIO_TRACE);
    EXPECT_EQ(Poco::Logger::has(legacy)->getLevel(), Poco::Message::PRIO_TRACE);
}
