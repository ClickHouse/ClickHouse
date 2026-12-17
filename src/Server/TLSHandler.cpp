#include <Server/TLSHandler.h>

#include <Common/Exception.h>
#include <Common/logger_useful.h>


#if USE_SSL
#include <Poco/Net/Utility.h>
#include <Poco/StringTokenizer.h>
#include <Server/CertificateReloader.h>

#include <mutex>

namespace DB::ErrorCodes
{
    extern const int OPENSSL_ERROR;
}
#endif

#if !defined(USE_SSL) || USE_SSL == 0
namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
}
#endif

DB::TLSHandler::TLSHandler(
    const StreamSocket & socket,
    [[maybe_unused]] const LayeredConfiguration & config_,
    [[maybe_unused]] const std::string & prefix_,
    TCPProtocolStackData & stack_data_)
    : Poco::Net::TCPServerConnection(socket)
#if USE_SSL
    , config(config_)
    , prefix(prefix_)
#endif
    , stack_data(stack_data_)
{
#if USE_SSL
    params.privateKeyFile = config.getString(prefix + SSLManager::CFG_PRIV_KEY_FILE, "");
    params.certificateFile = config.getString(prefix + SSLManager::CFG_CERTIFICATE_FILE, params.privateKeyFile);

    /// Without a key pair of its own, a layer that verifies clients serves the certificate and settings of `openSSL.server`.
    std::string settings_prefix = prefix;
    if (params.privateKeyFile.empty() || params.certificateFile.empty())
    {
        bool verifies_clients = prefix != SSLManager::CFG_SERVER_PREFIX
            && (config.has(prefix + SSLManager::CFG_VER_MODE) || config.has(prefix + SSLManager::CFG_VER_DEPTH)
                || config.has(prefix + SSLManager::CFG_EXTENDED_VERIFICATION)
                || !config.getString(prefix + SSLManager::CFG_CA_LOCATION, "").empty());
        const std::string server_key_file = config.getString(SSLManager::CFG_SERVER_PREFIX + SSLManager::CFG_PRIV_KEY_FILE, "");
        const std::string server_certificate_file
            = config.getString(SSLManager::CFG_SERVER_PREFIX + SSLManager::CFG_CERTIFICATE_FILE, server_key_file);
        params.privateKeyFile.clear();
        params.certificateFile.clear();

        if (!verifies_clients)
        {
            LOG_DEBUG(&Poco::Logger::get("TLSHandler"), "No private key and/or certificate specified for TLS, using default context.");
            return;
        }

        settings_prefix = SSLManager::CFG_SERVER_PREFIX;
        uses_server_certificate = true;
        static_private_key_file = server_key_file;
        static_certificate_file = server_certificate_file;
        LOG_DEBUG(
            &Poco::Logger::get("TLSHandler"),
            "No private key and/or certificate specified for TLS in '{}', using the certificate of '{}' with its own client verification.",
            prefix, SSLManager::CFG_SERVER_PREFIX);
    }

    params.caLocation = config.getString(prefix + SSLManager::CFG_CA_LOCATION, "");
    const std::string & ca_prefix = params.caLocation.empty() ? settings_prefix : prefix;
    if (params.caLocation.empty() && uses_server_certificate)
    {
        params.caLocation = config.getString(SSLManager::CFG_SERVER_PREFIX + SSLManager::CFG_CA_LOCATION, "");
    }
    else if (params.caLocation.empty())
    {
        auto ctx = SSLManager::instance().defaultServerContext();
        params.caLocation = ctx->getCAPaths().caLocation;
    }

    // optional options for which we have defaults defined
    params.verificationMode = SSLManager::VAL_VER_MODE;
    const std::string & ver_mode_prefix = config.hasProperty(prefix + SSLManager::CFG_VER_MODE) ? prefix : settings_prefix;
    if (config.hasProperty(ver_mode_prefix + SSLManager::CFG_VER_MODE))
    {
        // either: none, relaxed, strict, once
        std::string mode = config.getString(ver_mode_prefix + SSLManager::CFG_VER_MODE);
        params.verificationMode = Poco::Net::Utility::convertVerificationMode(mode);
    }

    params.verificationDepth = config.getInt(
        prefix + SSLManager::CFG_VER_DEPTH, config.getInt(settings_prefix + SSLManager::CFG_VER_DEPTH, SSLManager::VAL_VER_DEPTH));
    params.loadDefaultCAs = config.getBool(ca_prefix + SSLManager::CFG_ENABLE_DEFAULT_CA, SSLManager::VAL_ENABLE_DEFAULT_CA);
    params.cipherList = config.getString(settings_prefix + SSLManager::CFG_CIPHER_LIST, SSLManager::VAL_CIPHER_LIST);
    params.cipherList = config.getString(settings_prefix + SSLManager::CFG_CYPHER_LIST, params.cipherList); // for backwards compatibility
    params.cipherSuites = config.getString(settings_prefix + SSLManager::CFG_CIPHER_SUITES, "");

    bool require_tlsv1 = config.getBool(settings_prefix + SSLManager::CFG_REQUIRE_TLSV1, false);
    bool require_tlsv1_1 = config.getBool(settings_prefix + SSLManager::CFG_REQUIRE_TLSV1_1, false);
    bool require_tlsv1_2 = config.getBool(settings_prefix + SSLManager::CFG_REQUIRE_TLSV1_2, false);
    if (require_tlsv1_2)
        usage = Context::TLSV1_2_SERVER_USE;
    else if (require_tlsv1_1)
        usage = Context::TLSV1_1_SERVER_USE;
    else if (require_tlsv1)
        usage = Context::TLSV1_SERVER_USE;
    else
        usage = Context::SERVER_USE;

    params.dhParamsFile = config.getString(settings_prefix + SSLManager::CFG_DH_PARAMS_FILE, "");
    params.ecdhCurve    = config.getString(settings_prefix + SSLManager::CFG_ECDH_CURVE, "");

    std::string disabled_protocols_list = config.getString(settings_prefix + SSLManager::CFG_DISABLE_PROTOCOLS, "");
    Poco::StringTokenizer dp_tok(disabled_protocols_list, ";,", Poco::StringTokenizer::TOK_TRIM | Poco::StringTokenizer::TOK_IGNORE_EMPTY);
    disabled_protocols = 0;
    for (const auto & token : dp_tok)
    {
        if (token == "sslv2")
            disabled_protocols |= Context::PROTO_SSLV2;
        else if (token == "sslv3")
            disabled_protocols |= Context::PROTO_SSLV3;
        else if (token == "tlsv1")
            disabled_protocols |= Context::PROTO_TLSV1;
        else if (token == "tlsv1_1")
            disabled_protocols |= Context::PROTO_TLSV1_1;
        else if (token == "tlsv1_2")
            disabled_protocols |= Context::PROTO_TLSV1_2;
        else if (token == "tlsv1_3")
            disabled_protocols |= Context::PROTO_TLSV1_3;
    }

    extended_verification = config.getBool(
        prefix + SSLManager::CFG_EXTENDED_VERIFICATION, config.getBool(settings_prefix + SSLManager::CFG_EXTENDED_VERIFICATION, false));
    prefer_server_ciphers = config.getBool(settings_prefix + SSLManager::CFG_PREFER_SERVER_CIPHERS, false);
#endif
}


void DB::TLSHandler::run()
{
#if USE_SSL
    bool keys_are_explicitly_set = !params.privateKeyFile.empty() && !params.certificateFile.empty();

    Context::Ptr ctx;

    if (keys_are_explicitly_set || uses_server_certificate)
    {
        ctx = SSLManager::instance().getCustomServerContext(prefix);
        if (!ctx)
        {
            static std::mutex mutex;
            std::lock_guard lock(mutex);
            ctx = SSLManager::instance().getCustomServerContext(prefix);
            if (!ctx)
            {
                auto make_context = [&](const Context::Params & context_params)
                {
                    Context::Ptr result = new Context(usage, context_params);
                    result->disableProtocols(disabled_protocols);
                    result->enableExtendedCertificateVerification(extended_verification);
                    if (prefer_server_ciphers)
                        result->preferServerCiphers();
                    return result;
                };

                ctx = make_context(params);
                if (uses_server_certificate
                    && !CertificateReloader::instance().registerAdditionalContext(
                        ctx->sslContext(), SSLManager::CFG_SERVER_PREFIX, SSLManager::VAL_ENABLE_DEFAULT_CA))
                {
                    if (config.has("acme"))
                        throw Exception(
                            DB::ErrorCodes::OPENSSL_ERROR,
                            "Cannot serve TLS in '{}': the certificate of '{}' is not loaded yet",
                            prefix, SSLManager::CFG_SERVER_PREFIX);

                    LOG_DEBUG(
                        &Poco::Logger::get("TLSHandler"),
                        "Loading the certificate of '{}' statically for TLS in '{}'",
                        SSLManager::CFG_SERVER_PREFIX, prefix);
                    Context::Params static_params = params;
                    static_params.privateKeyFile = static_private_key_file;
                    static_params.certificateFile = static_certificate_file;
                    ctx = make_context(static_params);
                    /// Shares the reloadable CA certificates of `openSSL.server`; the key pair stays the one loaded here.
                    CertificateReloader::instance().registerAdditionalContext(
                        ctx->sslContext(), SSLManager::CFG_SERVER_PREFIX, SSLManager::VAL_ENABLE_DEFAULT_CA);
                }
                CertificateReloader::instance().tryLoad(config, ctx->sslContext(), prefix);
                ctx = SSLManager::instance().setCustomServerContext(prefix, ctx);
            }
        }
    }
    else
    {
        ctx = SSLManager::instance().defaultServerContext();
    }

    socket() = SecureStreamSocket::attach(socket(), ctx);
    stack_data.socket = socket();
    stack_data.certificate = params.certificateFile;
#else
    throw Exception(::ErrorCodes::SUPPORT_IS_DISABLED, "SSL support for TCP protocol is disabled because Poco library was built without NetSSL support.");
#endif
}
