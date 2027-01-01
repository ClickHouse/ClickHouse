#pragma once

#include <memory>
#include <string>

namespace DB
{
class IKafkaExceptionInfoSink
{
public:
    virtual void setExceptionInfo(const std::string & text, bool with_stacktrace);
    virtual ~IKafkaExceptionInfoSink();
};

using IKafkaExceptionInfoSinkPtr = std::shared_ptr<IKafkaExceptionInfoSink>;
using IKafkaExceptionInfoSinkWeakPtr = std::weak_ptr<IKafkaExceptionInfoSink>;

}
