#pragma once
#include <Core/Types.h>
#include <Core/Field.h>
#include <Common/HiddenSecret.h>
#include <Common/quoteString.h>
#include <optional>

namespace RabbitMQ
{

static constexpr auto TABLE_ENGINE_NAME = "RabbitMQ";

using ValueMaskingFunc = std::function<std::optional<std::string>(const DB::Field &)>;
/// Masks the `SETTINGS` clause of the `RabbitMQ` engine, as its `SecretArgumentsSpec::secret_settings`, and the same
/// settings given as overrides of a named collection among the engine arguments.
/// A function rather than a global map: a `static inline` map in a header is constructed by a static
/// initializer in every translation unit that includes it.
inline std::unordered_map<String, ValueMaskingFunc> settingsToHide()
{
    return
    {
        {"rabbitmq_password", DB::hideSecretValue},
        {"rabbitmq_ca_pem", DB::hideSecretValue},
        {"rabbitmq_client_cert_pem", DB::hideSecretValue},
        {"rabbitmq_client_key_pem", DB::hideSecretValue},
        {"rabbitmq_address", [](const DB::Field & value) -> std::optional<std::string>
        {
            /// Not a String means there is nothing to mask; see the `nats_url` rule for why a rule
            /// must not throw.
            std::string masked_value;
            if (!value.tryGet<std::string>(masked_value))
                return {};
            /// `AMQP::Address::parse` ends the login at the FIRST '@' after the scheme, unbounded by the `/?#` that closes
            /// an RFC 3986 authority, so no URI masker bounds it.
            if (masked_value.contains('@'))
                masked_value = DB::HIDDEN_SECRET;
            return DB::quoteString(masked_value);
        }}
    };
}

}
