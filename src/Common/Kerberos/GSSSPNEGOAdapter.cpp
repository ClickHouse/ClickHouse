#include <Common/Kerberos/GSSSPNEGOAdapter.h>

#include <Common/Exception.h>
#include <Common/Kerberos/GSSKerberosContext.h>
#include <Common/Kerberos/GSSReplayCache.h>
#include <Common/Kerberos/Keytab.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

namespace Kerberos
{

String GSSSPNEGOMechanism::acceptToken(std::string_view token)
{
    return context.step(token);
}

bool GSSSPNEGOMechanism::isEstablished() const
{
    return context.isComplete();
}

bool GSSSPNEGOMechanism::integrityAvailable() const
{
    return context.isComplete() && (context.getFlags() & GSSFlag::INTEGRITY) != 0;
}

String GSSSPNEGOMechanism::getMIC(std::string_view message)
{
    return context.getMIC(message);
}

void GSSSPNEGOMechanism::verifyMIC(std::string_view message, std::string_view mic)
{
    context.verifyMIC(message, mic);
}

NegotiateAcceptor::NegotiateAcceptor(
    std::shared_ptr<const Keytab> keytab,
    std::optional<PrincipalName> acceptor_principal,
    UInt32 clock_skew,
    std::shared_ptr<GSSReplayCache> replay_cache,
    VectorWithMemoryTracking<Int32> permitted_encryption_types)
    : context(std::make_unique<GSSKerberosAcceptor>(
          std::move(keytab), std::move(acceptor_principal), clock_skew, std::move(replay_cache), std::move(permitted_encryption_types)))
    , mechanism(*context)
    , spnego(mechanism)
{
}

NegotiateAcceptor::~NegotiateAcceptor() = default;

String NegotiateAcceptor::processToken(std::string_view token)
{
    return spnego.processToken(token);
}

bool NegotiateAcceptor::isEstablished() const
{
    return spnego.isEstablished() && context->isComplete();
}

bool NegotiateAcceptor::usesSPNEGO() const
{
    return spnego.usesSPNEGO();
}

std::string_view NegotiateAcceptor::getMechanism() const
{
    return spnego.negotiatedMechanism();
}

void NegotiateAcceptor::checkEstablished() const
{
    if (!isEstablished())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The `Negotiate` authentication is not complete");
}

const PrincipalName & NegotiateAcceptor::getClientPrincipal() const
{
    checkEstablished();
    return context->getClientPrincipal();
}

const PrincipalName & NegotiateAcceptor::getServerPrincipal() const
{
    checkEstablished();
    return context->getServerPrincipal();
}

UInt32 NegotiateAcceptor::getFlags() const
{
    checkEstablished();
    return context->getFlags();
}

}

}
