#include <Server/HTTP/exceptionCodeToHTTPStatus.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_PARSE_TEXT;
    extern const int CANNOT_PARSE_ESCAPE_SEQUENCE;
    extern const int CANNOT_PARSE_QUOTED_STRING;
    extern const int CANNOT_PARSE_DATE;
    extern const int CANNOT_PARSE_DATETIME;
    extern const int CANNOT_PARSE_NUMBER;
    extern const int CANNOT_PARSE_DOMAIN_VALUE_FROM_STRING;
    extern const int CANNOT_PARSE_IPV4;
    extern const int CANNOT_PARSE_IPV6;
    extern const int CANNOT_PARSE_UUID;
    extern const int CANNOT_PARSE_INPUT_ASSERTION_FAILED;
    extern const int CANNOT_PARSE_BOOL;
    extern const int CANNOT_SCHEDULE_TASK;
    extern const int SERVER_OVERLOADED;
    extern const int TOO_MANY_SIMULTANEOUS_QUERIES;
    extern const int CANNOT_OPEN_FILE;
    extern const int CANNOT_COMPILE_REGEXP;
    extern const int DUPLICATE_COLUMN;
    extern const int ILLEGAL_COLUMN;
    extern const int THERE_IS_NO_COLUMN;
    extern const int UNKNOWN_ELEMENT_IN_AST;
    extern const int UNKNOWN_TYPE_OF_AST_NODE;
    extern const int TOO_DEEP_AST;
    extern const int TOO_BIG_AST;
    extern const int UNEXPECTED_AST_STRUCTURE;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;

    extern const int SYNTAX_ERROR;

    extern const int INCORRECT_DATA;
    extern const int ILLEGAL_TIME_SERIES_TAGS;
    extern const int TYPE_MISMATCH;

    extern const int UNKNOWN_TABLE;
    extern const int UNKNOWN_FUNCTION;
    extern const int UNKNOWN_IDENTIFIER;
    extern const int UNKNOWN_TYPE;
    extern const int UNKNOWN_STORAGE;
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_SETTING;
    extern const int UNKNOWN_DIRECTION_OF_SORTING;
    extern const int UNKNOWN_AGGREGATE_FUNCTION;
    extern const int UNKNOWN_FORMAT;
    extern const int UNKNOWN_DATABASE_ENGINE;
    extern const int UNKNOWN_TYPE_OF_QUERY;
    extern const int UNKNOWN_ROLE;

    extern const int QUERY_IS_TOO_LARGE;

    extern const int NOT_IMPLEMENTED;
    extern const int SOCKET_TIMEOUT;

    extern const int UNKNOWN_USER;
    extern const int WRONG_PASSWORD;
    extern const int REQUIRED_PASSWORD;
    extern const int AUTHENTICATION_FAILED;
    extern const int REQUIRED_SECOND_FACTOR;
    extern const int SET_NON_GRANTED_ROLE;

    extern const int HTTP_LENGTH_REQUIRED;

    extern const int TIMEOUT_EXCEEDED;
    extern const int ASYNC_INSERT_FLUSH_TIMEOUT;
    extern const int PROMETHEUS_REMOTE_WRITE_TIMEOUT;

    extern const int UNSUPPORTED_MEDIA_TYPE;

    extern const int TOO_MANY_ARGUMENTS_FOR_FUNCTION;
    extern const int TOO_FEW_ARGUMENTS_FOR_FUNCTION;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER;
    extern const int INCORRECT_QUERY;
    extern const int AGGREGATE_FUNCTION_DOESNT_ALLOW_PARAMETERS;
    extern const int PARAMETERS_TO_AGGREGATE_FUNCTIONS_MUST_BE_LITERALS;
    extern const int CYCLIC_ALIASES;
    extern const int MULTIPLE_EXPRESSIONS_FOR_ALIAS;
    extern const int ILLEGAL_FINAL;
    extern const int ILLEGAL_PREWHERE;
    extern const int UNEXPECTED_EXPRESSION;
    extern const int ILLEGAL_AGGREGATION;
    extern const int ALIAS_REQUIRED;
    extern const int AMBIGUOUS_IDENTIFIER;
    extern const int NOT_AN_AGGREGATE;
    extern const int UNION_ALL_RESULT_STRUCTURES_MISMATCH;
    extern const int INCOMPATIBLE_TYPE_OF_JOIN;
    extern const int FUNCTION_CANNOT_HAVE_PARAMETERS;
    extern const int INDEX_OF_POSITIONAL_ARGUMENT_IS_OUT_OF_RANGE;
    extern const int NO_COMMON_TYPE;
    extern const int INVALID_JOIN_ON_EXPRESSION;
    extern const int TOP_AND_LIMIT_TOGETHER;
    extern const int EXPECTED_ALL_OR_ANY;
    extern const int INVALID_LIMIT_EXPRESSION;
    extern const int UNKNOWN_QUERY_PARAMETER;
    extern const int BAD_QUERY_PARAMETER;
    extern const int INVALID_WITH_FILL_EXPRESSION;
    extern const int WITH_TIES_WITHOUT_ORDER_BY;
    extern const int LIMIT_BY_WITH_TIES_IS_NOT_SUPPORTED;
    extern const int ROW_AND_ROWS_TOGETHER;
    extern const int FIRST_AND_NEXT_TOGETHER;
    extern const int EXPECTED_ALL_OR_DISTINCT;
    extern const int INTERSECT_OR_EXCEPT_RESULT_STRUCTURES_MISMATCH;
    extern const int INVALID_IDENTIFIER;
    extern const int EMPTY_LIST_OF_COLUMNS_QUERIED;
    extern const int COLUMN_QUERIED_MORE_THAN_ONCE;
    extern const int FUNCTION_IS_SPECIAL;
    extern const int UNSUPPORTED_JOIN_KEYS;
    extern const int DATA_TYPE_CANNOT_HAVE_ARGUMENTS;
    extern const int ILLEGAL_SYNTAX_FOR_DATA_TYPE;
    extern const int INVALID_USAGE_OF_INPUT;
    extern const int DEPRECATED_FUNCTION;
    extern const int ACCESS_ENTITY_NOT_FOUND;
    extern const int SESSION_NOT_FOUND;
    extern const int SETTING_CONSTRAINT_VIOLATION;
    extern const int INVALID_SETTING_VALUE;
    extern const int ILLEGAL_DIVISION;
    extern const int DECIMAL_OVERFLOW;
    extern const int CANNOT_CONVERT_TYPE;
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;

    extern const int TABLE_ALREADY_EXISTS;
    extern const int DATABASE_ALREADY_EXISTS;
    extern const int DICTIONARY_ALREADY_EXISTS;
    extern const int ACCESS_ENTITY_ALREADY_EXISTS;
    extern const int HANDLER_ALREADY_EXISTS;
}


Poco::Net::HTTPResponse::HTTPStatus exceptionCodeToHTTPStatus(int exception_code)
{
    using namespace Poco::Net;

    if (exception_code == ErrorCodes::REQUIRED_PASSWORD)
    {
        return HTTPResponse::HTTP_UNAUTHORIZED;
    }
    if (exception_code == ErrorCodes::UNKNOWN_USER || exception_code == ErrorCodes::WRONG_PASSWORD
        || exception_code == ErrorCodes::AUTHENTICATION_FAILED || exception_code == ErrorCodes::SET_NON_GRANTED_ROLE
        || exception_code == ErrorCodes::ACCESS_DENIED || exception_code == ErrorCodes::REQUIRED_SECOND_FACTOR)
    {
        return HTTPResponse::HTTP_FORBIDDEN;
    }
    if (exception_code == ErrorCodes::BAD_ARGUMENTS || exception_code == ErrorCodes::CANNOT_COMPILE_REGEXP
        || exception_code == ErrorCodes::CANNOT_PARSE_TEXT || exception_code == ErrorCodes::CANNOT_PARSE_ESCAPE_SEQUENCE
        || exception_code == ErrorCodes::CANNOT_PARSE_QUOTED_STRING || exception_code == ErrorCodes::CANNOT_PARSE_DATE
        || exception_code == ErrorCodes::CANNOT_PARSE_DATETIME || exception_code == ErrorCodes::CANNOT_PARSE_NUMBER
        || exception_code == ErrorCodes::CANNOT_PARSE_DOMAIN_VALUE_FROM_STRING || exception_code == ErrorCodes::CANNOT_PARSE_IPV4
        || exception_code == ErrorCodes::CANNOT_PARSE_IPV6 || exception_code == ErrorCodes::CANNOT_PARSE_INPUT_ASSERTION_FAILED
        || exception_code == ErrorCodes::CANNOT_PARSE_UUID || exception_code == ErrorCodes::CANNOT_PARSE_BOOL
        || exception_code == ErrorCodes::DUPLICATE_COLUMN
        || exception_code == ErrorCodes::ILLEGAL_COLUMN || exception_code == ErrorCodes::UNKNOWN_ELEMENT_IN_AST
        || exception_code == ErrorCodes::UNKNOWN_TYPE_OF_AST_NODE || exception_code == ErrorCodes::THERE_IS_NO_COLUMN
        || exception_code == ErrorCodes::TOO_DEEP_AST || exception_code == ErrorCodes::TOO_BIG_AST
        || exception_code == ErrorCodes::UNEXPECTED_AST_STRUCTURE || exception_code == ErrorCodes::SYNTAX_ERROR
        || exception_code == ErrorCodes::INCORRECT_DATA || exception_code == ErrorCodes::TYPE_MISMATCH
        || exception_code == ErrorCodes::ILLEGAL_TIME_SERIES_TAGS
        || exception_code == ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE
        || exception_code == ErrorCodes::TOO_MANY_ARGUMENTS_FOR_FUNCTION || exception_code == ErrorCodes::TOO_FEW_ARGUMENTS_FOR_FUNCTION
        || exception_code == ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH || exception_code == ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT
        || exception_code == ErrorCodes::ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER || exception_code == ErrorCodes::INCORRECT_QUERY
        || exception_code == ErrorCodes::AGGREGATE_FUNCTION_DOESNT_ALLOW_PARAMETERS
        || exception_code == ErrorCodes::PARAMETERS_TO_AGGREGATE_FUNCTIONS_MUST_BE_LITERALS
        || exception_code == ErrorCodes::CYCLIC_ALIASES || exception_code == ErrorCodes::MULTIPLE_EXPRESSIONS_FOR_ALIAS
        || exception_code == ErrorCodes::ILLEGAL_FINAL || exception_code == ErrorCodes::ILLEGAL_PREWHERE
        || exception_code == ErrorCodes::UNEXPECTED_EXPRESSION || exception_code == ErrorCodes::ILLEGAL_AGGREGATION
        || exception_code == ErrorCodes::ALIAS_REQUIRED || exception_code == ErrorCodes::AMBIGUOUS_IDENTIFIER
        || exception_code == ErrorCodes::NOT_AN_AGGREGATE || exception_code == ErrorCodes::UNION_ALL_RESULT_STRUCTURES_MISMATCH
        || exception_code == ErrorCodes::INCOMPATIBLE_TYPE_OF_JOIN || exception_code == ErrorCodes::FUNCTION_CANNOT_HAVE_PARAMETERS
        || exception_code == ErrorCodes::INDEX_OF_POSITIONAL_ARGUMENT_IS_OUT_OF_RANGE || exception_code == ErrorCodes::NO_COMMON_TYPE
        || exception_code == ErrorCodes::INVALID_JOIN_ON_EXPRESSION || exception_code == ErrorCodes::TOP_AND_LIMIT_TOGETHER
        || exception_code == ErrorCodes::EXPECTED_ALL_OR_ANY || exception_code == ErrorCodes::INVALID_LIMIT_EXPRESSION
        || exception_code == ErrorCodes::UNKNOWN_QUERY_PARAMETER || exception_code == ErrorCodes::BAD_QUERY_PARAMETER
        || exception_code == ErrorCodes::INVALID_WITH_FILL_EXPRESSION || exception_code == ErrorCodes::WITH_TIES_WITHOUT_ORDER_BY
        || exception_code == ErrorCodes::LIMIT_BY_WITH_TIES_IS_NOT_SUPPORTED || exception_code == ErrorCodes::ROW_AND_ROWS_TOGETHER
        || exception_code == ErrorCodes::FIRST_AND_NEXT_TOGETHER || exception_code == ErrorCodes::EXPECTED_ALL_OR_DISTINCT
        || exception_code == ErrorCodes::INTERSECT_OR_EXCEPT_RESULT_STRUCTURES_MISMATCH || exception_code == ErrorCodes::INVALID_IDENTIFIER
        || exception_code == ErrorCodes::EMPTY_LIST_OF_COLUMNS_QUERIED || exception_code == ErrorCodes::COLUMN_QUERIED_MORE_THAN_ONCE
        || exception_code == ErrorCodes::FUNCTION_IS_SPECIAL || exception_code == ErrorCodes::UNSUPPORTED_JOIN_KEYS
        || exception_code == ErrorCodes::DATA_TYPE_CANNOT_HAVE_ARGUMENTS || exception_code == ErrorCodes::ILLEGAL_SYNTAX_FOR_DATA_TYPE
        || exception_code == ErrorCodes::INVALID_USAGE_OF_INPUT || exception_code == ErrorCodes::DEPRECATED_FUNCTION
        /// 400 rather than 404: a glob in url() skips the URLs that answer 404 (http_skip_not_found_url_for_globs).
        || exception_code == ErrorCodes::ACCESS_ENTITY_NOT_FOUND || exception_code == ErrorCodes::SESSION_NOT_FOUND
        || exception_code == ErrorCodes::SETTING_CONSTRAINT_VIOLATION || exception_code == ErrorCodes::INVALID_SETTING_VALUE
        || exception_code == ErrorCodes::ILLEGAL_DIVISION || exception_code == ErrorCodes::DECIMAL_OVERFLOW
        || exception_code == ErrorCodes::CANNOT_CONVERT_TYPE || exception_code == ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH)
    {
        return HTTPResponse::HTTP_BAD_REQUEST;
    }
    if (exception_code == ErrorCodes::UNKNOWN_TABLE || exception_code == ErrorCodes::UNKNOWN_FUNCTION
        || exception_code == ErrorCodes::UNKNOWN_IDENTIFIER || exception_code == ErrorCodes::UNKNOWN_TYPE
        || exception_code == ErrorCodes::UNKNOWN_STORAGE || exception_code == ErrorCodes::UNKNOWN_DATABASE
        || exception_code == ErrorCodes::UNKNOWN_SETTING || exception_code == ErrorCodes::UNKNOWN_DIRECTION_OF_SORTING
        || exception_code == ErrorCodes::UNKNOWN_AGGREGATE_FUNCTION || exception_code == ErrorCodes::UNKNOWN_FORMAT
        || exception_code == ErrorCodes::UNKNOWN_DATABASE_ENGINE || exception_code == ErrorCodes::UNKNOWN_TYPE_OF_QUERY
        || exception_code == ErrorCodes::UNKNOWN_ROLE)
    {
        return HTTPResponse::HTTP_NOT_FOUND;
    }
    if (exception_code == ErrorCodes::TABLE_ALREADY_EXISTS || exception_code == ErrorCodes::DATABASE_ALREADY_EXISTS
        || exception_code == ErrorCodes::DICTIONARY_ALREADY_EXISTS || exception_code == ErrorCodes::ACCESS_ENTITY_ALREADY_EXISTS
        || exception_code == ErrorCodes::HANDLER_ALREADY_EXISTS)
    {
        return HTTPResponse::HTTP_CONFLICT;
    }
    if (exception_code == ErrorCodes::QUERY_IS_TOO_LARGE)
    {
        return HTTPResponse::HTTP_REQUESTENTITYTOOLARGE;
    }
    if (exception_code == ErrorCodes::NOT_IMPLEMENTED)
    {
        return HTTPResponse::HTTP_NOT_IMPLEMENTED;
    }
    if (exception_code == ErrorCodes::SOCKET_TIMEOUT || exception_code == ErrorCodes::CANNOT_OPEN_FILE)
    {
        return HTTPResponse::HTTP_SERVICE_UNAVAILABLE;
    }
    if (exception_code == ErrorCodes::HTTP_LENGTH_REQUIRED)
    {
        return HTTPResponse::HTTP_LENGTH_REQUIRED;
    }
    if (exception_code == ErrorCodes::TIMEOUT_EXCEEDED)
    {
        return HTTPResponse::HTTP_REQUEST_TIMEOUT;
    }
    if (exception_code == ErrorCodes::ASYNC_INSERT_FLUSH_TIMEOUT || exception_code == ErrorCodes::PROMETHEUS_REMOTE_WRITE_TIMEOUT)
    {
        return HTTPResponse::HTTP_SERVICE_UNAVAILABLE;
    }
    if (exception_code == ErrorCodes::CANNOT_SCHEDULE_TASK || exception_code == ErrorCodes::SERVER_OVERLOADED
        || exception_code == ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES)
    {
        return HTTPResponse::HTTP_SERVICE_UNAVAILABLE;
    }
    if (exception_code == ErrorCodes::UNSUPPORTED_MEDIA_TYPE)
    {
        return HTTPResponse::HTTP_UNSUPPORTED_MEDIA_TYPE;
    }

    return HTTPResponse::HTTP_INTERNAL_SERVER_ERROR;
}

}
