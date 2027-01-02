#include <Storages/ObjectStorage/S3/S3PositionalArguments.h>

#include <Formats/FormatFactory.h>
#include <Parsers/ASTLiteral.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

bool isS3NoSignArgument(const String & value)
{
    return equalsCaseInsensitive(value, "NOSIGN");
}

bool isS3FormatArgument(const String & value)
{
    return value == "auto" || FormatFactory::instance().exists(value);
}

void addS3CredentialArguments(
    ASTs & args, const String & access_key_id, const String & secret_access_key, const String & session_token, bool with_structure)
{
    if (args.size() != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Storage credentials specified in AST already");

    const bool is_misread = isS3NoSignArgument(access_key_id) || isS3FormatArgument(access_key_id) || isS3FormatArgument(session_token);

    args.push_back(make_intrusive<ASTLiteral>(access_key_id));
    args.push_back(make_intrusive<ASTLiteral>(secret_access_key));
    if (!session_token.empty() || is_misread)
        args.push_back(make_intrusive<ASTLiteral>(session_token));
    if (is_misread)
    {
        /// The format and the compression method, or the format, the structure and the compression method.
        args.push_back(make_intrusive<ASTLiteral>("auto"));
        args.push_back(make_intrusive<ASTLiteral>("auto"));
        if (with_structure)
            args.push_back(make_intrusive<ASTLiteral>("auto"));
    }
}

}
