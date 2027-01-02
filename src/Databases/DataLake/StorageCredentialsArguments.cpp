#include <Databases/DataLake/StorageCredentialsArguments.h>

#include <Common/Exception.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/ObjectStorage/S3/S3PositionalArguments.h>
#include <fmt/format.h>

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace DataLake
{

namespace
{

void addArguments(DB::ASTs & engine_args, const DB::AWSKeys & keys)
{
    DB::addS3CredentialArguments(
        engine_args, keys.access_key_id, String(keys.secret_access_key), String(keys.session_token), /* with_structure= */ false);
}

void addArguments(DB::ASTs & engine_args, const DB::BearerToken & token)
{
    /// The token is used instead of a signature.
    engine_args.push_back(DB::make_intrusive<DB::ASTLiteral>("NOSIGN"));

    /// headers('Authorization' = 'Bearer <token>')
    engine_args.push_back(
        DB::makeASTFunction("headers",
            DB::makeASTFunction("equals",
                DB::make_intrusive<DB::ASTLiteral>("Authorization"),
                DB::make_intrusive<DB::ASTLiteral>(fmt::format("Bearer {}", token.token)))));
}

void addArguments(DB::ASTs & engine_args, const DB::AzureSASToken & token)
{
    engine_args.push_back(DB::make_intrusive<DB::ASTLiteral>(String(token.token)));
}

}

void addCredentialsToEngineArgs(DB::ASTs & engine_args, const DB::StorageCredentials & credentials)
{
    if (engine_args.size() != 1)
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Storage credentials specified in AST already");

    std::visit([&](const auto & value) { addArguments(engine_args, value); }, credentials.value);
}

}
