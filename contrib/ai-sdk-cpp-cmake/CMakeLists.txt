option(ENABLE_CLIENT_AI "Enable AI SDK for SQL generation" ${ENABLE_LIBRARIES})

if (NOT ENABLE_CLIENT_AI)
    message(STATUS "Not using ai-sdk-cpp")
    return()
endif()

set(AI_SDK_SOURCE_DIR "${ClickHouse_SOURCE_DIR}/contrib/ai-sdk-cpp")
set(AI_SDK_THIRD_PARTY_DIR "${AI_SDK_SOURCE_DIR}/third_party")

# Core library sources
set(AI_SDK_CORE_SOURCES
    "${AI_SDK_SOURCE_DIR}/src/types/generate_options.cpp"
    "${AI_SDK_SOURCE_DIR}/src/types/stream_options.cpp"
    "${AI_SDK_SOURCE_DIR}/src/types/stream_result.cpp"
    "${AI_SDK_SOURCE_DIR}/src/types/message.cpp"
    "${AI_SDK_SOURCE_DIR}/src/http/http_request_handler.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/base_provider_client.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/http_sse_stream.cpp"
    "${AI_SDK_SOURCE_DIR}/src/tools/tool_executor.cpp"
    "${AI_SDK_SOURCE_DIR}/src/tools/multi_step_coordinator.cpp"
)

# OpenAI provider sources
set(AI_SDK_OPENAI_SOURCES
    "${AI_SDK_SOURCE_DIR}/src/providers/openai/openai_client.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/openai/openai_request_builder.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/openai/openai_response_parser.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/openai/openai_stream.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/openai/openai_factory.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/openai/openai_model_traits.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/openai/openai_responses_client.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/openai/openai_responses_request_builder.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/openai/openai_responses_response_parser.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/openai/openai_responses_stream.cpp"
)

# Anthropic provider sources
set(AI_SDK_ANTHROPIC_SOURCES
    "${AI_SDK_SOURCE_DIR}/src/providers/anthropic/anthropic_client.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/anthropic/anthropic_request_builder.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/anthropic/anthropic_response_parser.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/anthropic/anthropic_stream.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/anthropic/anthropic_factory.cpp"
)

# Google (Gemini API) provider sources
set(AI_SDK_GOOGLE_SOURCES
    "${AI_SDK_SOURCE_DIR}/src/providers/google/google_client.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/google/google_request_builder.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/google/google_response_parser.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/google/google_stream.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/google/google_factory.cpp"
)

# `nlohmann::json` comes from `contrib/nlohmann-json`, not from the `third_party/nlohmann_json_patched`
# copy this library vendors. Both are version 3.12.0, so both define the same
# `nlohmann::json_abi_v3_12_0` symbols - and the two definitions differ: the `contrib` copy is the
# ClickHouse fork that reads numbers without consulting the locale, whose `lexer` holds a
# `number_buffer` member that the vendored copy has no field for. Linking both is an ODR violation
# that the linker resolves by keeping one definition of each symbol, so a `parser` laid out by one
# header ends up in a `parse` compiled from the other, which reads and destroys members past the
# end of it: `AddressSanitizer` reports a stack-buffer-overflow and the client aborts on the first
# response of the model. The vendored copy exists to keep the number parsing away from the locale,
# which the fork does properly, so there is nothing left to keep it for.

# Add httplib from submodule (header-only)
set(HTTPLIB_SOURCE_DIR "${AI_SDK_THIRD_PARTY_DIR}/httplib-header-only")
add_library(_httplib INTERFACE)
target_include_directories(_httplib SYSTEM INTERFACE
    "${HTTPLIB_SOURCE_DIR}"
)
target_link_libraries(_httplib INTERFACE
    OpenSSL::SSL
    OpenSSL::Crypto
    ch_contrib::brotli
)
add_library(httplib::httplib ALIAS _httplib)

# Add concurrentqueue from submodule (header-only)
set(CONCURRENTQUEUE_SOURCE_DIR "${AI_SDK_THIRD_PARTY_DIR}/concurrentqueue-header-only")
add_library(_concurrentqueue INTERFACE)
target_include_directories(_concurrentqueue SYSTEM INTERFACE
    "${CONCURRENTQUEUE_SOURCE_DIR}"
)
add_library(concurrentqueue ALIAS _concurrentqueue)

# Create core library
add_library(_ai-sdk-cpp-core ${AI_SDK_CORE_SOURCES})

target_include_directories(_ai-sdk-cpp-core SYSTEM
    PUBLIC
        "${AI_SDK_SOURCE_DIR}/include"
    PRIVATE
        "${AI_SDK_SOURCE_DIR}/src"
)

target_link_libraries(_ai-sdk-cpp-core
    PUBLIC
        ch_contrib::nlohmann_json
    PRIVATE
        httplib::httplib
        concurrentqueue
)

target_compile_definitions(_ai-sdk-cpp-core
    PRIVATE
        CPPHTTPLIB_OPENSSL_SUPPORT=1
        CPPHTTPLIB_BROTLI_SUPPORT=1
        CPPHTTPLIB_THREAD_POOL_COUNT=8
)

# Create OpenAI provider library
add_library(_ai-sdk-cpp-openai ${AI_SDK_OPENAI_SOURCES})

target_include_directories(_ai-sdk-cpp-openai SYSTEM
    PUBLIC
        "${AI_SDK_SOURCE_DIR}/include"
    PRIVATE
        "${AI_SDK_SOURCE_DIR}/src"
)

target_link_libraries(_ai-sdk-cpp-openai
    PUBLIC
        _ai-sdk-cpp-core
        ch_contrib::nlohmann_json
    PRIVATE
        httplib::httplib
        concurrentqueue
)

target_compile_definitions(_ai-sdk-cpp-openai
    PUBLIC
        AI_SDK_HAS_OPENAI=1
    PRIVATE
        CPPHTTPLIB_OPENSSL_SUPPORT=1
        CPPHTTPLIB_BROTLI_SUPPORT=1
        CPPHTTPLIB_THREAD_POOL_COUNT=8
)

# Create Anthropic provider library
add_library(_ai-sdk-cpp-anthropic ${AI_SDK_ANTHROPIC_SOURCES})

target_include_directories(_ai-sdk-cpp-anthropic SYSTEM
    PUBLIC
        "${AI_SDK_SOURCE_DIR}/include"
    PRIVATE
        "${AI_SDK_SOURCE_DIR}/src"
)

target_link_libraries(_ai-sdk-cpp-anthropic
    PUBLIC
        _ai-sdk-cpp-core
        ch_contrib::nlohmann_json
    PRIVATE
        httplib::httplib
        concurrentqueue
)

target_compile_definitions(_ai-sdk-cpp-anthropic
    PUBLIC
        AI_SDK_HAS_ANTHROPIC=1
    PRIVATE
        CPPHTTPLIB_OPENSSL_SUPPORT=1
        CPPHTTPLIB_BROTLI_SUPPORT=1
        CPPHTTPLIB_THREAD_POOL_COUNT=8
)

# Create Google provider library
add_library(_ai-sdk-cpp-google ${AI_SDK_GOOGLE_SOURCES})

target_include_directories(_ai-sdk-cpp-google SYSTEM
    PUBLIC
        "${AI_SDK_SOURCE_DIR}/include"
    PRIVATE
        "${AI_SDK_SOURCE_DIR}/src"
)

target_link_libraries(_ai-sdk-cpp-google
    PUBLIC
        _ai-sdk-cpp-core
        ch_contrib::nlohmann_json
    PRIVATE
        httplib::httplib
        concurrentqueue
)

target_compile_definitions(_ai-sdk-cpp-google
    PUBLIC
        AI_SDK_HAS_GOOGLE=1
    PRIVATE
        CPPHTTPLIB_OPENSSL_SUPPORT=1
        CPPHTTPLIB_BROTLI_SUPPORT=1
        CPPHTTPLIB_THREAD_POOL_COUNT=8
)

# Create Amazon Bedrock provider library. Only the part of the provider that makes and reads the JSON
# of Amazon Bedrock is built: it sends its requests through an interface (`bedrock_transport.h`), and
# an application may give it an implementation. ClickHouse gives its own (`src/Client/AI/BedrockTransport.cpp`):
# its HTTP client, its Signature Version 4 and its sources of the credentials of AWS. The sources of the
# provider that send the requests with the AWS SDK for C++ (`aws_api_client.cpp`, `aws_sdk_manager.cpp`,
# `bedrock_credentials.cpp`, `bedrock_transport.cpp`, `sts_endpoint.cpp`) are not built, and neither is
# `bedrock_factory.cpp`, which makes a client over them. So nothing here needs a library of AWS, and the
# library is built whenever the others are. Whether the `bedrock` provider is available is decided
# by ClickHouse (`USE_AWS_S3`), which is configured after this directory.
set(AI_SDK_BEDROCK_SOURCES
    "${AI_SDK_SOURCE_DIR}/src/providers/bedrock/bedrock_client.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/bedrock/bedrock_request_mapper.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/bedrock/bedrock_response_parser.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/bedrock/bedrock_stream.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/bedrock/credential_redactor.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/bedrock/input_validator.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/bedrock/model_discovery.cpp"
    "${AI_SDK_SOURCE_DIR}/src/providers/bedrock/secure_logger.cpp"
)

add_library(_ai-sdk-cpp-bedrock ${AI_SDK_BEDROCK_SOURCES})

# The directory of the sources is public here, unlike for the other providers: the interface of the
# transport and the class of the client, which takes the transports, are in it
# (`providers/bedrock/bedrock_transport.h`, `providers/bedrock/bedrock_client.h`).
target_include_directories(_ai-sdk-cpp-bedrock SYSTEM
    PUBLIC
        "${AI_SDK_SOURCE_DIR}/include"
        "${AI_SDK_SOURCE_DIR}/src"
)

target_link_libraries(_ai-sdk-cpp-bedrock
    PUBLIC
        _ai-sdk-cpp-core
        ch_contrib::nlohmann_json
)

target_compile_definitions(_ai-sdk-cpp-bedrock PUBLIC AI_SDK_HAS_BEDROCK=1)

# Create main interface library
add_library(_ai-sdk-cpp INTERFACE)

target_include_directories(_ai-sdk-cpp SYSTEM INTERFACE
    "${AI_SDK_SOURCE_DIR}/include"
)

target_link_libraries(_ai-sdk-cpp
    INTERFACE
        _ai-sdk-cpp-core
        _ai-sdk-cpp-openai
        _ai-sdk-cpp-anthropic
        _ai-sdk-cpp-google
        _ai-sdk-cpp-bedrock
)

target_compile_definitions(_ai-sdk-cpp
    INTERFACE
        AI_SDK_HAS_OPENAI=1
        AI_SDK_HAS_ANTHROPIC=1
        AI_SDK_HAS_GOOGLE=1
        AI_SDK_HAS_BEDROCK=1
)

# Create main alias for ClickHouse usage
add_library(ch_contrib::ai-sdk-cpp ALIAS _ai-sdk-cpp)

# Create ai:: namespace alias for compatibility with SDK examples
add_library(ai::sdk ALIAS _ai-sdk-cpp)

# Apply C++20 standard
set_target_properties(_ai-sdk-cpp-core _ai-sdk-cpp-openai _ai-sdk-cpp-anthropic _ai-sdk-cpp-google _ai-sdk-cpp-bedrock
    PROPERTIES
        CXX_STANDARD 20
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF
)

# Third party library may have substandard code
target_compile_options(_ai-sdk-cpp-core PRIVATE -w)
target_compile_options(_ai-sdk-cpp-openai PRIVATE -w)
target_compile_options(_ai-sdk-cpp-anthropic PRIVATE -w)
target_compile_options(_ai-sdk-cpp-google PRIVATE -w)
target_compile_options(_ai-sdk-cpp-bedrock PRIVATE -w)

message(STATUS "Using ai-sdk-cpp with OpenAI, Anthropic, Google and Amazon Bedrock support")
