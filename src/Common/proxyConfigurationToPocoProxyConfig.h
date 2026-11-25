#pragma once

#include <Poco/Net/HTTPClientSession.h>

namespace DB
{

struct ProxyConfiguration;

}


namespace DB
{

Poco::Net::HTTPClientSession::ProxyConfig proxyConfigurationToPocoProxyConfig(const DB::ProxyConfiguration & proxy_configuration);

std::string buildPocoNonProxyHosts(const std::string & no_proxy_hosts_string);

}
