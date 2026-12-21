#pragma once

#include <Common/Exception.h>
#include <Poco/Net/HTTPResponse.h>

#include <cstdint>
#include <string_view>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCOMPATIBLE_SCHEMA;
    extern const int TIMEOUT_EXCEEDED;
}

enum class PrometheusAPIErrorType : uint8_t
{
    BadData,
    Execution,
    Internal,
};

class PrometheusAPIException final : public Exception
{
public:
    using Type = PrometheusAPIErrorType;

    template <typename... Args>
    PrometheusAPIException(Type type_, int code_, FormatStringHelper<Args...> fmt, Args &&... args)
        : Exception(code_, std::move(fmt), std::forward<Args>(args)...), type(type_)
    {
    }

    /// Copy the original exception so system.errors records the failure only once, under its original code.
    PrometheusAPIException(Type type_, const Exception & e) : Exception(e), type(type_) {}

    static PrometheusAPIException fromException(const Exception & e, Type fallback)
    {
        if (const auto * api_error = dynamic_cast<const PrometheusAPIException *>(&e))
            return *api_error;
        if (e.code() == ErrorCodes::INCOMPATIBLE_SCHEMA)
            return {Type::Internal, e};
        /// Keep the existing timeout response until the API supports a separate timeout kind.
        if (e.code() == ErrorCodes::TIMEOUT_EXCEEDED)
            return {Type::BadData, e};
        return {fallback, e};
    }

    Type getErrorType() const { return type; }

    Poco::Net::HTTPResponse::HTTPStatus getHTTPStatus() const
    {
        using Response = Poco::Net::HTTPResponse;
        switch (type)
        {
            case Type::BadData: return Response::HTTP_BAD_REQUEST;
            case Type::Execution: return Response::HTTP_UNPROCESSABLE_ENTITY;
            case Type::Internal: return Response::HTTP_INTERNAL_SERVER_ERROR;
        }
        std::unreachable();
    }

    std::string_view getErrorTypeName() const
    {
        switch (type)
        {
            case Type::BadData: return "bad_data";
            case Type::Execution: return "execution";
            case Type::Internal: return "internal";
        }
        std::unreachable();
    }

    PrometheusAPIException * clone() const override { return new PrometheusAPIException(*this); }
    void rethrow() const override { throw *this; } // NOLINT

private:
    Type type;
};

}
