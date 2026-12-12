#pragma once

#include "config.h"

#include <Common/SSHWrapper.h>

#if USE_SSL
#    include <Common/Crypto/X509Certificate.h>
#endif

#include <base/types.h>

#include <chrono>
#include <optional>
#include <set>

namespace Poco::Net
{
    class HTTPRequest;
    class SocketAddress;
}

namespace DB
{

class Credentials
{
public:
    explicit Credentials() = default;
    explicit Credentials(const String & user_name_);

    Credentials(const Credentials &) = default;
    Credentials(Credentials &&) = default;

    virtual ~Credentials() = default;

    [[nodiscard]] const String & getUserName() const;
    [[nodiscard]] bool isReady() const;
    [[nodiscard]] virtual bool allowInteractiveBasicAuthenticationInTheBrowser() const { return false; }

protected:
    [[noreturn]] static void throwNotReady();

    bool is_ready = false;
    String user_name;
};

/// Does not check the password/credentials and that the specified host is allowed.
/// (Used only internally in cluster, if the secret matches)
class AlwaysAllowCredentials
    : public Credentials
{
public:
    explicit AlwaysAllowCredentials();
    explicit AlwaysAllowCredentials(const String & user_name_);

    void setUserName(const String & user_name_);
};

#if USE_SSL
class SSLCertificateCredentials
    : public Credentials
{
public:
    explicit SSLCertificateCredentials(const String & user_name_, X509Certificate::Subjects && subjects_);
    [[nodiscard]] const X509Certificate::Subjects & getSSLCertificateSubjects() const;

private:
    X509Certificate::Subjects certificate_subjects;
};
#endif

class BasicCredentials
    : public Credentials
{
public:
    explicit BasicCredentials();
    explicit BasicCredentials(const String & user_name_);
    explicit BasicCredentials(const String & user_name_, const String & password_);

    void setUserName(const String & user_name_);
    void setPassword(const String & password_);
    [[nodiscard]] const String & getPassword() const;
    [[nodiscard]] bool allowInteractiveBasicAuthenticationInTheBrowser() const override { return allow_interactive_basic_authentication_in_the_browser; }
    void enableInteractiveBasicAuthenticationInTheBrowser() { allow_interactive_basic_authentication_in_the_browser = true; }

private:
    String password;
    bool allow_interactive_basic_authentication_in_the_browser = false;
};

class CredentialsWithScramble : public Credentials
{
public:
    explicit CredentialsWithScramble(const String & user_name_, const String & scramble_, const String & scrambled_password_)
        : Credentials(user_name_), scramble(scramble_), scrambled_password(scrambled_password_)
    {
        is_ready = true;
    }

    [[nodiscard]] const String & getScramble() const { return scramble; }
    [[nodiscard]] const String & getScrambledPassword() const { return scrambled_password; }

private:
    String scramble;
    String scrambled_password;
};

class ScramSHA256Credentials : public Credentials
{
public:
    explicit ScramSHA256Credentials(const String& user_name_, const String& client_proof_, const String& auth_message_, int iterations_)
        : Credentials(user_name_), client_proof(client_proof_), auth_message(auth_message_), iterations(iterations_)
    {
        is_ready = true;
    }

    [[nodiscard]] const String& getClientProof() const
    {
        return client_proof;
    }

    [[nodiscard]] const String& getAuthMessage() const
    {
        return auth_message;
    }

    [[nodiscard]] int getIterations() const
    {
        return iterations;
    }

private:
    String client_proof;
    String auth_message;
    int iterations;
};

class MySQLNative41Credentials : public CredentialsWithScramble
{
    using CredentialsWithScramble::CredentialsWithScramble;
};

#if USE_SSH
class SshCredentials : public Credentials
{
public:
    SshCredentials(const String & user_name_, const String & signature_, const String & original_)
        : Credentials(user_name_), signature(signature_), original(original_)
    {
        is_ready = true;
    }

    [[nodiscard]] const String & getSignature() const
    {
        if (!isReady())
        {
            throwNotReady();
        }
        return signature;
    }

    [[nodiscard]] const String & getOriginal() const
    {
        if (!isReady())
        {
            throwNotReady();
        }
        return original;
    }

private:
    String signature;
    String original;
};

/// Credentials used only for logging in with PTY.
class SSHPTYCredentials : public Credentials
{
public:
    explicit SSHPTYCredentials(const String & user_name_, const SSHKey & key_)
        : Credentials(user_name_), key(key_)
    {
        is_ready = true;
    }

    const SSHKey & getKey() const
    {
        if (!isReady())
        {
            throwNotReady();
        }
        return key;
    }

private:
    SSHKey key;
};
#endif


class TokenCredentials : public Credentials
{
public:
    explicit TokenCredentials(const String & token_);

    const String & getToken() const
    {
        if (token.empty())
        {
            throwNotReady();
        }
        return token;
    }
    void setUserName(const String & user_name_)
    {
        user_name = user_name_;
        if (!user_name.empty())
        {
            is_ready = true;
        }
    }
    std::set<String> getGroups() const
    {
        return groups;
    }
    void setGroups(const std::set<String> & groups_)
    {
        groups = groups_;
    }
    std::optional<std::chrono::system_clock::time_point> getExpiresAt() const
    {
        return expires_at;
    }
    void setExpiresAt(std::chrono::system_clock::time_point expires_at_)
    {
        expires_at = expires_at_;
    }
    const String & getProcessorName() const
    {
        return processor_name;
    }
    void setProcessorName(const String & processor_name_)
    {
        processor_name = processor_name_;
    }
private:
    String token;
    std::set<String> groups;
    std::optional<std::chrono::system_clock::time_point> expires_at;
    String processor_name;
};

}
