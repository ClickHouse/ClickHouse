#pragma once

#include "config.h"

#include <Access/Credentials.h>
#include <Common/Logger.h>
#include <base/types.h>
#include <memory>

#if USE_KRB5
#   include <gssapi/gssapi.h>
#   include <gssapi/gssapi_ext.h>
#   include <gssapi/gssapi_krb5.h>
/// krb5.h (pulled in transitively) defines `TRUE`/`FALSE` as C macros, which collide with
/// enumerators of the same name (e.g. `RPNEvaluationIndexUsefulnessState` in MergeTreeIndices.h)
/// in any translation unit that includes both. The GSSAPI code here uses the `GSS_C_*` symbols,
/// not these macros, so drop them to avoid leaking them to every includer.
#   undef TRUE
#   undef FALSE
#   define MAYBE_NORETURN
#else
#   define MAYBE_NORETURN [[noreturn]]
#endif

namespace Poco { class Logger; }

namespace DB
{

#if USE_KRB5
/// Copy a GSS buffer into a String verbatim, preserving any trailing NUL bytes.
/// Exposed for unit testing; see the definition for the rationale.
String bufferToString(const gss_buffer_desc & buf);
#endif

class GSSAcceptorContext
    : public Credentials
{
public:
    struct Params
    {
        String mechanism = "1.2.840.113554.1.2.2"; // OID: krb5
        String principal;
        String realm;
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
    MAYBE_NORETURN String processToken(const String & input_token, LoggerPtr log);

private:
    void reset();
    void resetHandles() noexcept;
    void initHandles();

    const Params params;

    bool is_failed = false;
    String realm;

#if USE_KRB5
    gss_ctx_id_t context_handle = GSS_C_NO_CONTEXT;
    gss_cred_id_t acceptor_credentials_handle = GSS_C_NO_CREDENTIAL;
#endif
};

}

#undef MAYBE_NORETURN
