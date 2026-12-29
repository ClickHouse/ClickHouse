#pragma once
#include <Core/Types.h>
#include <Common/SecretString.h>
#include <Parsers/IAST_fwd.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/ObjectStorage/S3/S3PositionalArguments.h>
#include <fmt/format.h>

#include <chrono>
#include <optional>

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace DataLake
{

class IStorageCredentials
{
public:
    virtual ~IStorageCredentials() = default;

    virtual void addCredentialsToEngineArgs(DB::ASTs & engine_args) const = 0;
};

class S3Credentials final : public IStorageCredentials
{
public:
    S3Credentials(
        std::string_view access_key_id_,
        std::string_view secret_access_key_,
        std::string_view session_token_,
        std::optional<std::chrono::system_clock::time_point> expiration_ = {})
        : access_key_id(access_key_id_)
        , secret_access_key(secret_access_key_)
        , session_token(session_token_)
        , expiration(expiration_)
    {}

    [[nodiscard]] bool isEmpty() const { return access_key_id.empty() || secret_access_key.empty(); }

    void addCredentialsToEngineArgs(DB::ASTs & engine_args) const override
    {
        DB::addS3CredentialArguments(engine_args, access_key_id, String(secret_access_key), String(session_token), /* with_structure= */ false);
    }

    [[nodiscard]] const String & getAccessKeyId() const
    {
        return access_key_id;
    }

    [[nodiscard]] std::string_view getSecretAccessKey() const
    {
        return secret_access_key;
    }

    [[nodiscard]] std::string_view getSessionToken() const
    {
        return session_token;
    }

    /// `std::nullopt` if the catalog did not say when the credentials expire.
    [[nodiscard]] std::optional<std::chrono::system_clock::time_point> getExpiration() const { return expiration; }

private:
    std::string access_key_id;
    DB::SecretString secret_access_key;
    DB::SecretString session_token;
    std::optional<std::chrono::system_clock::time_point> expiration;
};

class GCSCredentials final : public IStorageCredentials
{
public:
    explicit GCSCredentials(std::string_view oauth_token_, std::optional<std::chrono::system_clock::time_point> expiration_ = {})
        : oauth_token(oauth_token_)
        , expiration(expiration_)
    {}

    void addCredentialsToEngineArgs(DB::ASTs & engine_args) const override
    {
        if (engine_args.size() != 1)
            throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Storage credentials specified in AST already");

        /// Disable AWS HMAC signing; GCS Bearer token auth is used instead.
        engine_args.push_back(DB::make_intrusive<DB::ASTLiteral>("NOSIGN"));

        /// Inject the Authorization header: headers('Authorization'='Bearer <token>')
        engine_args.push_back(
            DB::makeASTFunction("headers",
                DB::makeASTFunction("equals",
                    DB::make_intrusive<DB::ASTLiteral>("Authorization"),
                    DB::make_intrusive<DB::ASTLiteral>(fmt::format("Bearer {}", oauth_token)))));
    }

    [[nodiscard]] std::string_view getToken() const { return oauth_token; }

    /// `std::nullopt` if the catalog did not say when the token expires.
    [[nodiscard]] std::optional<std::chrono::system_clock::time_point> getExpiration() const { return expiration; }

private:
    DB::SecretString oauth_token;
    std::optional<std::chrono::system_clock::time_point> expiration;
};

class AzureCredentials final : public IStorageCredentials
{
public:
    explicit AzureCredentials(
        std::string_view sas_token_)
        : sas_token(sas_token_)
    {}

    void addCredentialsToEngineArgs(DB::ASTs & engine_args) const override
    {
        if (engine_args.size() != 1)
            throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Storage credentials specified in AST already");

        engine_args.push_back(DB::make_intrusive<DB::ASTLiteral>(String(sas_token)));
    }

private:
    DB::SecretString sas_token;
};

}
