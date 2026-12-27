#include <Storages/Kafka/Clients/ClientConfig.h>

namespace DB::Kafka
{

const char * securityProtocolName(SecurityProtocol protocol) noexcept
{
    switch (protocol)
    {
        case SecurityProtocol::Plaintext: return "plaintext";
        case SecurityProtocol::SSL: return "ssl";
        case SecurityProtocol::SASLPlaintext: return "sasl_plaintext";
        case SecurityProtocol::SASLSSL: return "sasl_ssl";
    }
    return "unknown";
}

}
