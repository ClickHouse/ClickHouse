#pragma once

#include <optional>
#include <Server/TCPServerConnectionFactory.h>
#include <base/types.h>

namespace DB
{
class IServer;

TCPServerConnectionFactory::Ptr createKafkaHandlerFactory(IServer & server, const String & config_path, const std::optional<String> & user);
}
