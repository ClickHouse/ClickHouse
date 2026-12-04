#include <Poco/Logger.h>
#include <Common/Logger.h>
#include <Common/MemoryTrackerBlockerInThread.h>

/// The logger registry allocates under its mutex. A tracked allocation there can throw or make the memory tracker
/// log, which looks up a logger and takes the same mutex again.

LoggerPtr getLogger(const std::string & name)
{
    MemoryTrackerBlockerInThread blocker(VariableContext::Global);
    return Poco::Logger::getShared(name);
}

LoggerPtr getLoggerNotOwnedBySharedPtr(const std::string & name)
{
    MemoryTrackerBlockerInThread blocker(VariableContext::Global);
    return Poco::Logger::getShared(name, false);
}

LoggerPtr createLogger(const std::string & name, Poco::Channel * channel, Poco::Message::Priority level)
{
    MemoryTrackerBlockerInThread blocker(VariableContext::Global);
    return Poco::Logger::createShared(name, channel, level);
}

LoggerRawPtr getRawLogger(const std::string & name)
{
    MemoryTrackerBlockerInThread blocker(VariableContext::Global);
    return &Poco::Logger::get(name);
}

LoggerRawPtr createRawLogger(const std::string & name, Poco::Channel * channel, Poco::Message::Priority level)
{
    MemoryTrackerBlockerInThread blocker(VariableContext::Global);
    return &Poco::Logger::create(name, channel, level);
}

bool hasLogger(const std::string & name)
{
    return Poco::Logger::has(name);
}
