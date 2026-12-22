#pragma once

#include "config.h"

#if USE_AZURE_BLOB_STORAGE

#include <azure/core/http/policies/policy.hpp>

#include <functional>
#include <memory>
#include <string_view>

namespace DB::AzureBlobStorage
{

class RefusedTokenPolicy : public Azure::Core::Http::Policies::HttpPolicy
{
public:
    using RefusedTokenHandler = std::function<void(std::string_view refused_token)>;

    explicit RefusedTokenPolicy(RefusedTokenHandler handler_)
        : handler(std::move(handler_))
    {}

    std::unique_ptr<Azure::Core::Http::RawResponse> Send(
        Azure::Core::Http::Request & request,
        Azure::Core::Http::Policies::NextHttpPolicy next_policy,
        Azure::Core::Context const & context) const override
    {
        static constexpr std::string_view bearer_prefix = "Bearer ";
        auto response = next_policy.Send(request, context);
        const auto status = response->GetStatusCode();
        const bool is_refused = status == Azure::Core::Http::HttpStatusCode::Unauthorized
            || status == Azure::Core::Http::HttpStatusCode::Forbidden;
        if (!is_refused)
            return response;
        const auto authorization = request.GetHeader("authorization");
        if (authorization.HasValue() && authorization.Value().starts_with(bearer_prefix))
            handler(std::string_view(authorization.Value()).substr(bearer_prefix.size()));
        return response;
    }

    std::unique_ptr<Azure::Core::Http::Policies::HttpPolicy> Clone() const override
    {
        return std::make_unique<RefusedTokenPolicy>(*this);
    }

private:
    RefusedTokenHandler handler;
};

}

#endif
