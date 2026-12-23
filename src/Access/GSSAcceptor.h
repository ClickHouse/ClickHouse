#pragma once

#include "config.h"

#include <Access/Credentials.h>
#include <Common/Logger.h>
#include <base/types.h>

#include <memory>

#if USE_SSL
#   define MAYBE_NORETURN
#else
#   define MAYBE_NORETURN [[noreturn]]
#endif

namespace DB
{

#if USE_SSL
namespace Kerberos
{
class NegotiateAcceptor;
}
#endif

/// The credentials of HTTP `Negotiate` authentication: SPNEGO or plain Kerberos 5 tokens checked against a keytab.
class GSSAcceptorContext
    : public Credentials
{
public:
    /// The `kerberos` section of the server configuration.
    struct Params
    {
        /// The service principal that clients must use, see `GSSAcceptor.cpp`. Empty: any principal of the keytab.
        String principal;
        /// If not empty, only clients of this realm are accepted.
        String realm;
        /// Empty: `KRB5_KTNAME`, `default_keytab_name` of `krb5.conf`, `/etc/krb5.keytab`.
        String keytab;
    };

    explicit GSSAcceptorContext(const Params & params_);
    ~GSSAcceptorContext() override;

    GSSAcceptorContext(const GSSAcceptorContext &) = delete;
    GSSAcceptorContext(GSSAcceptorContext &&) = delete;
    GSSAcceptorContext & operator= (const GSSAcceptorContext &) = delete;
    GSSAcceptorContext & operator= (GSSAcceptorContext &&) = delete;

    [[nodiscard]] const String & getRealm() const;
    [[nodiscard]] bool isFailed() const;

    /// Processes one token of the client and returns the reply token, which may be empty.
    /// Never throws for a bad token: the context is then marked failed and the error is logged.
    MAYBE_NORETURN String processToken(const String & input_token, LoggerPtr log);

private:
    void reset();

    const Params params;

    bool is_failed = false;
    String realm;

#if USE_SSL
    std::unique_ptr<Kerberos::NegotiateAcceptor> acceptor;
    /// For a `principal` that names only the service: the first component that the service principal must have.
    String required_service;
#endif
};

}

#undef MAYBE_NORETURN
