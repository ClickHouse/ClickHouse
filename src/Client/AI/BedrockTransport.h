#pragma once

#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/Credentials.h>
#include <base/types.h>

/// The interface is the one that the Bedrock provider of the AI SDK sends its requests through:
/// the provider makes and reads the JSON of Amazon Bedrock, and what sends it is given to it.
#include <providers/bedrock/bedrock_transport.h>

#include <chrono>


namespace DB
{

struct BedrockTransportSettings
{
    /// The name of the Region of AWS, such as `us-east-1`.
    String region;

    /// The endpoint of the Bedrock runtime (`Converse`), if it is not the one of the Region:
    /// a VPC endpoint, or a local one in a test. The control plane of Bedrock, which lists the models,
    /// is another service at another address, and this is not its endpoint.
    String runtime_endpoint;

    /// The API key of Amazon Bedrock. If it is not empty, the requests carry it as a bearer token,
    /// and they are not signed.
    SecretString api_key;

    /// Gives the credentials of AWS that sign a request. It is not asked if there is an API key.
    /// A request is never sent without a signature: if it gives no credentials, it has to throw.
    AWS::CredentialsProviderPtr credentials_provider;

    std::chrono::milliseconds connection_timeout{5000};
    /// A model can take long to answer: this is how long an answer, or the next part of it, is waited for.
    std::chrono::milliseconds request_timeout{120000};
};

/// The two services of Amazon Bedrock for the Bedrock provider of the AI SDK, asked with the HTTP client
/// and with the Signature Version 4 of ClickHouse.
ai::bedrock::BedrockTransports makeBedrockTransports(const BedrockTransportSettings & settings);

/// The endpoint that the environment (`AWS_ENDPOINT_URL_BEDROCK`, `AWS_ENDPOINT_URL`) or the profile of the
/// shared configuration file of AWS (`endpoint_url`, also of the `bedrock` service of its `services` section)
/// names for Amazon Bedrock, as the AWS SDKs take it. The requests to both services of Bedrock go there,
/// unless the settings name an endpoint for the runtime. Empty if there is none.
String getConfiguredBedrockEndpoint();

}

#endif
