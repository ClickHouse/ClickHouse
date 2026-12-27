#include <Storages/Kafka/IKafkaExceptionInfoSink.h>

#include <base/defines.h>

namespace DB
{

void IKafkaExceptionInfoSink::setExceptionInfo(const std::string & text, bool with_stacktrace)
{
    UNUSED(text);
    UNUSED(with_stacktrace);
}

IKafkaExceptionInfoSink::~IKafkaExceptionInfoSink() = default;

}
