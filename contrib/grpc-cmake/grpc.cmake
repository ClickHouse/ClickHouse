# This file was edited for ClickHouse.

# GRPC global cmake file
# This currently builds C and C++ code.
# This file has been automatically generated from a template file.
# Please look at the templates directory instead.
# This file can be regenerated from the template by running
# tools/buildgen/generate_projects.sh
#
# Copyright 2015 gRPC authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# We want to use C++23, but GRPC is not ready
set (CMAKE_CXX_STANDARD 17)

set(_gRPC_ZLIB_INCLUDE_DIR "")
set(_gRPC_ZLIB_LIBRARIES ch_contrib::zlib)

set(_gRPC_CARES_LIBRARIES ch_contrib::c-ares)

set(_gRPC_RE2_INCLUDE_DIR "")
set(_gRPC_RE2_LIBRARIES ch_contrib::re2)

set(_gRPC_SSL_INCLUDE_DIR "")
set(_gRPC_SSL_LIBRARIES OpenSSL::Crypto OpenSSL::SSL)

set(_gRPC_PROTOBUF_LIBRARIES ch_contrib::protobuf)
set(_gRPC_PROTOBUF_PROTOC "protoc")
set(_gRPC_PROTOBUF_PROTOC_EXECUTABLE $<TARGET_FILE:protoc>)
set(_gRPC_PROTOBUF_PROTOC_LIBRARIES ch_contrib::protoc)


if(UNIX)
  if(${CMAKE_SYSTEM_NAME} MATCHES "Linux")
    set(_gRPC_PLATFORM_LINUX ON)
  elseif(${CMAKE_SYSTEM_NAME} MATCHES "Darwin")
    set(_gRPC_PLATFORM_MAC ON)
  elseif(${CMAKE_SYSTEM_NAME} MATCHES "iOS")
    set(_gRPC_PLATFORM_IOS ON)
  elseif(${CMAKE_SYSTEM_NAME} MATCHES "Android")
    set(_gRPC_PLATFORM_ANDROID ON)
  else()
    set(_gRPC_PLATFORM_POSIX ON)
  endif()
endif()

set(_gRPC_ADDRESS_SORTING_INCLUDE_DIR "${_gRPC_SOURCE_DIR}/third_party/address_sorting/include")
set(_gRPC_ADDRESS_SORTING_LIBRARIES address_sorting)

set(UPB_ROOT_DIR ${_gRPC_SOURCE_DIR}/third_party/upb)

set(_gRPC_UPB_INCLUDE_DIR "${UPB_ROOT_DIR}" "${_gRPC_SOURCE_DIR}/third_party/utf8_range")
set(_gRPC_UPB_GRPC_GENERATED_DIR "${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen" "${_gRPC_SOURCE_DIR}/src/core/ext/upbdefs-gen")

set(_gRPC_UPB_LIBRARIES upb)

set(_gRPC_XXHASH_INCLUDE_DIR "${_gRPC_SOURCE_DIR}/third_party/xxhash")

add_library(address_sorting
  ${_gRPC_SOURCE_DIR}/third_party/address_sorting/address_sorting.c
  ${_gRPC_SOURCE_DIR}/third_party/address_sorting/address_sorting_posix.c
  ${_gRPC_SOURCE_DIR}/third_party/address_sorting/address_sorting_windows.c
)

target_compile_features(address_sorting PUBLIC cxx_std_17)

target_include_directories(address_sorting
  PUBLIC ${_gRPC_SOURCE_DIR}/include
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)
target_link_libraries(address_sorting
  ${_gRPC_ALLTARGETS_LIBRARIES}
)

add_library(gpr
  ${_gRPC_SOURCE_DIR}/src/core/config/config_vars.cc
  ${_gRPC_SOURCE_DIR}/src/core/config/config_vars_non_generated.cc
  ${_gRPC_SOURCE_DIR}/src/core/config/load_config.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/thread_local.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/alloc.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/log.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/string.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/sync.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/sync_abseil.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/time.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/gpr_time.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/time_precise.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/crash.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/examine_stack.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/fork.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/host_port.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/mpscq.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/strerror.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/tchar.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/time_util.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/linux/cpu.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/linux/env.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/posix/cpu.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/posix/string.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/posix/sync.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/posix/time.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/posix/tmpfile.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/posix/env.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/posix/stat.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/posix/thd.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/windows/cpu.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/windows/env.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/windows/stat.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/windows/string.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/windows/string_util.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/windows/sync.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/windows/thd.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/windows/time.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/windows/tmpfile.cc
)

target_compile_features(gpr PUBLIC cxx_std_17)

target_include_directories(gpr
  PUBLIC ${_gRPC_SOURCE_DIR}/include
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)
target_link_libraries(gpr
  ${_gRPC_ALLTARGETS_LIBRARIES}
  absl::base
  absl::core_headers
  absl::flags
  absl::flags_marshalling
  absl::any_invocable
  absl::memory
  absl::random_random
  absl::status
  absl::cord
  absl::str_format
  absl::strings
  absl::synchronization
  absl::time
  absl::optional
  absl::variant
)
if(_gRPC_PLATFORM_ANDROID)
  target_link_libraries(gpr
    android
    log
  )
endif()

add_library(grpc
  ${_gRPC_SOURCE_DIR}/src/core/call/call_arena_allocator.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/call_filters.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/call_spine.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/call_state.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/client_call.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/evaluate_args.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/interception_chain.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/message.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/metadata.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/metadata_batch.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/metadata_info.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/parsed_metadata.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/request_buffer.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/security_context.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/server_call.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/status_util.cc
  ${_gRPC_SOURCE_DIR}/src/core/channelz/channel_trace.cc
  ${_gRPC_SOURCE_DIR}/src/core/channelz/property_list.cc
  ${_gRPC_SOURCE_DIR}/src/core/channelz/channelz.cc
  ${_gRPC_SOURCE_DIR}/src/core/channelz/channelz_registry.cc
  ${_gRPC_SOURCE_DIR}/src/core/channelz/text_encode.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/backup_poller.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/buffered_call.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/client_channel.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/client_channel_factory.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/client_channel_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/client_channel_plugin.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/client_channel_service_config.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/direct_channel.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/dynamic_filters.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/global_subchannel_pool.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/lb_metadata.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/load_balanced_call_destination.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/local_subchannel_pool.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/retry_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/retry_filter_legacy_call_data.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/retry_interceptor.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/retry_service_config.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/retry_throttle.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/subchannel.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/subchannel_metrics.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/subchannel_pool_interface.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/subchannel_stream_client.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/subchannel_stream_limiter.cc
  ${_gRPC_SOURCE_DIR}/src/core/config/core_configuration.cc
  ${_gRPC_SOURCE_DIR}/src/core/config/experiment_env_var.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/call_creds_util.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/composite/composite_call_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/external/aws_external_account_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/external/aws_request_signer.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/external/external_account_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/external/file_external_account_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/external/url_external_account_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/gdch_service_account/gdch_service_account_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/iam/iam_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/json_util.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/jwt/json_token.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/jwt/jwt_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/oauth2/oauth2_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/plugin/plugin_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/regional_access_boundary_fetcher.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/token_fetcher/token_fetcher_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/alts/alts_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/alts/alts_security_connector.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/alts/check_gcp_environment.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/alts/check_gcp_environment_linux.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/alts/check_gcp_environment_no_op.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/alts/check_gcp_environment_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/alts/grpc_alts_credentials_client_options.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/alts/grpc_alts_credentials_options.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/alts/grpc_alts_credentials_server_options.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/composite/composite_channel_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/google_default/credentials_generic.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/google_default/google_default_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/insecure/insecure_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/insecure/insecure_security_connector.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/local/local_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/local/local_security_connector.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/security_connector.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/ssl/ssl_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/ssl/ssl_security_connector.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/certificate_provider_registry.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/grpc_tls_certificate_distributor.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/grpc_tls_certificate_selector.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/grpc_tls_certificate_verifier.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/grpc_tls_credentials_options.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/load_system_roots_fallback.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/load_system_roots_supported.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/load_system_roots_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/spiffe_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/ssl_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/tls_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/tls_security_connector.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/tls_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/transport_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/backend_metrics/backend_metric_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/census/grpc_context.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/channel_idle/idle_filter_state.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/channel_idle/legacy_channel_idle_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/http/client/http_client_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/http/client_authority_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/http/http_filters_plugin.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/http/message_compress/compression_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/http/server/http_server_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/message_size/message_size_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/alpn/alpn.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/chttp2_plugin.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/client/chttp2_connector.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/server/chttp2_server.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/bin_encoder.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/call_tracer_wrapper.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/chttp2_transport.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/decode_huff.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/flow_control.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/frame.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/frame_data.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/frame_goaway.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/frame_ping.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/frame_rst_stream.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/frame_security.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/frame_settings.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/frame_window_update.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/goaway.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/hpack_encoder.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/hpack_encoder_table.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/hpack_parse_result.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/hpack_parser.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/hpack_parser_table.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/http2_client_transport.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/http2_server_transport.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/http2_settings.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/http2_settings_manager.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/http2_stats_collector.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/http2_transport.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/huffsyms.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/keepalive.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/parsing.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/ping_abuse_policy.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/ping_callbacks.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/ping_promise.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/ping_rate_policy.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/stream_lists.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/transport_common.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/varint.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/write_cycle.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/write_size_policy.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/writing.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/inproc/inproc_transport.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/inproc/legacy_inproc_transport.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/grpc/gcp/altscontext.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/grpc/gcp/handshaker.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/grpc/gcp/transport_security_common.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/grpc/health/v1/health.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/grpc/lb/v1/load_balancer.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/src/proto/grpc/channelz/v2/channelz.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/src/proto/grpc/channelz/v2/service.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/src/proto/grpc/channelz/v2/property_list.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/src/proto/grpc/channelz/v2/promise.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/google/protobuf/any.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/google/protobuf/duration.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/google/protobuf/empty.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/google/protobuf/timestamp.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/google/rpc/status.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/xds/data/orca/v3/orca_load_report.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/xds/service/orca/v3/orca.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upbdefs-gen/google/protobuf/any.upbdefs.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upbdefs-gen/google/protobuf/duration.upbdefs.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upbdefs-gen/google/protobuf/empty.upbdefs.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upbdefs-gen/google/protobuf/timestamp.upbdefs.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upbdefs-gen/src/proto/grpc/channelz/v2/channelz.upbdefs.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upbdefs-gen/src/proto/grpc/channelz/v2/promise.upbdefs.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upbdefs-gen/src/proto/grpc/channelz/v2/property_list.upbdefs.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upbdefs-gen/src/proto/grpc/channelz/v2/service.upbdefs.c
  ${_gRPC_SOURCE_DIR}/src/core/filter/auth/client_auth_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/filter/auth/server_auth_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/filter/fused_filters.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/http_connect/http_connect_client_handshaker.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/security/pipelined_secure_endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/cf_engine/cfsocket_listener.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/endpoint_channel_arg_wrapper.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/file_descriptor_collection.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/posix_interface_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/posix_interface_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/posix_write_event_sink.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/promise/mpsc.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/promise/wait_set.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/stream_quota.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/telemetry.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_tracker/resource_tracker.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/promise_endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/autosharding/autosharding.cc
  ${_gRPC_SOURCE_DIR}/src/core/net/socket_mutator.cc
  ${_gRPC_SOURCE_DIR}/src/core/resolver/dns/dns_resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/resolver/dns/service_config_helper.cc
  ${_gRPC_SOURCE_DIR}/src/core/telemetry/context_list_entry.cc
  ${_gRPC_SOURCE_DIR}/src/core/telemetry/instrument.cc
  ${_gRPC_SOURCE_DIR}/src/core/transport/message_size_service_config.cc
  ${_gRPC_SOURCE_DIR}/src/core/transport/session_endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/ssl_telemetry_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/tls_telemetry.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/address_sorting_init.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/wait_for_single_owner.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/endpoint_info/endpoint_info_handshaker.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/handshaker.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/handshaker_registry.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/http_connect/http_connect_client_handshaker.cc  ${_gRPC_SOURCE_DIR}/src/core/handshaker/http_connect/http_proxy_mapper.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/proxy_mapper_registry.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/security/pipelined_secure_endpoint.cc  ${_gRPC_SOURCE_DIR}/src/core/handshaker/security/secure_endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/security/security_handshaker.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/tcp_connect/tcp_connect_handshaker.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/address_utils/parse_address.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/address_utils/sockaddr_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/channel/channel_args.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/channel/channel_args_preconditioning.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/channel/channel_stack.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/channel/channel_stack_builder.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/channel/channel_stack_builder_impl.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/channel/connected_channel.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/channel/promise_based_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/compression/compression.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/compression/compression_internal.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/compression/message_compress.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/debug/trace.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/debug/trace_flags.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/ares_resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/cf_engine/cf_engine.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/cf_engine/cfstream_endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/cf_engine/dns_service_resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/channel_args_endpoint_config.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/default_event_engine.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/default_event_engine_factory.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/event_engine.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/ev_epoll1_linux.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/ev_poll_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/event_poller_posix_default.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/internal_errqueue.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/lockfree_event.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/native_posix_dns_resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/posix_endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/posix_engine.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/posix_engine_listener.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/posix_engine_listener_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/set_socket_dualstack.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/tcp_socket_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/traced_buffer_list.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/timer.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/timer_heap.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/timer_manager.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/wakeup_fd_eventfd.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/wakeup_fd_pipe.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/wakeup_fd_posix_default.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/resolved_address.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/shim.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/slice.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/slice_buffer.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/tcp_socket_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/thread_pool/thread_count.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/thread_pool/thread_pool_factory.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/thread_pool/work_stealing_thread_pool.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/time_util.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/windows/grpc_polled_fd_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/windows/iocp.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/windows/native_windows_dns_resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/windows/win_socket.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/windows/windows_endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/windows/windows_engine.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/windows/windows_listener.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/work_queue/basic_work_queue.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/experiments/config.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/experiments/experiments.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/buffer_list.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/call_combiner.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/closure.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/combiner.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/dualstack_socket_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/endpoint_cfstream.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/endpoint_pair_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/error.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/error_cfstream.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/ev_apple.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/ev_epoll1_linux.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/ev_poll_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/ev_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/event_engine_shims/closure.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/event_engine_shims/endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/event_engine_shims/tcp_client.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/exec_ctx.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/fork_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/fork_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/internal_errqueue.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/iocp_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/iomgr.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/iomgr_internal.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/iomgr_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/iomgr_posix_cfstream.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/iomgr_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/lockfree_event.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/polling_entity.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/pollset.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/pollset_set.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/pollset_set_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/pollset_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/sockaddr_utils_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/socket_factory_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/socket_mutator.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/socket_utils_common_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/socket_utils_linux.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/socket_utils_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/socket_utils_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/socket_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/systemd_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_client.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_client_cfstream.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_client_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_client_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_server.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_server_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_server_utils_posix_common.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_server_utils_posix_ifaddrs.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_server_utils_posix_noifaddrs.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_server_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/timer.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/timer_generic.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/timer_heap.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/timer_manager.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/unix_sockets_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/unix_sockets_posix_noop.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/vsock.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/wakeup_fd_eventfd.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/wakeup_fd_nospecial.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/wakeup_fd_pipe.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/wakeup_fd_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/promise/activity.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/promise/party.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/promise/sleep.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/api.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/arena.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/connection_quota.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/memory_quota.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/periodic_update.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/resource_quota.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/thread_quota.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/security/authorization/authorization_policy_provider_vtable.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/security/authorization/grpc_server_authz_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/slice/percent_encoding.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/slice/slice.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/slice/slice_buffer.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/slice/slice_string_helpers.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/byte_buffer.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/byte_buffer_reader.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/call.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/call_details.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/call_log_batch.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/call_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/channel.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/channel_create.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/channel_init.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/channel_stack_type.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/completion_queue.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/completion_queue_factory.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/connection_context.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/event_string.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/filter_stack_call.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/init.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/init_internally.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/lame_client.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/legacy_channel.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/metadata_array.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/validate_metadata.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/version.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/bdp_estimator.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/call_final_info.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/connectivity_state.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/error_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/status_conversion.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/timeout_encoding.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/transport.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/transport_op_string.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/address_filtering.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/backend_metric_parser.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/child_policy_handler.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/endpoint_list.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/grpclb/client_load_reporting_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/grpclb/grpclb.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/grpclb/grpclb_balancer_addresses.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/grpclb/grpclb_client_stats.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/grpclb/load_balancer_api.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/health_check_client.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/lb_policy.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/lb_policy_registry.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/oob_backend_metric.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/outlier_detection/outlier_detection.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/pick_first/pick_first.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/priority/priority.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/ring_hash/ring_hash.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/round_robin/round_robin.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/weighted_round_robin/static_stride_scheduler.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/weighted_round_robin/weighted_round_robin.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/weighted_target/weighted_target.cc
  ${_gRPC_SOURCE_DIR}/src/core/plugin_registry/grpc_plugin_registry.cc
  ${_gRPC_SOURCE_DIR}/src/core/plugin_registry/grpc_plugin_registry_extra.cc
  ${_gRPC_SOURCE_DIR}/src/core/resolver/endpoint_addresses.cc
  ${_gRPC_SOURCE_DIR}/src/core/resolver/fake/fake_resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/resolver/polling_resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/resolver/resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/resolver/resolver_registry.cc
  ${_gRPC_SOURCE_DIR}/src/core/resolver/sockaddr/sockaddr_resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/server/add_port.cc
  ${_gRPC_SOURCE_DIR}/src/core/server/server.cc
  ${_gRPC_SOURCE_DIR}/src/core/server/server_call_tracer_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/server/server_config_selector_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/service_config/service_config_channel_arg_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/service_config/service_config_impl.cc
  ${_gRPC_SOURCE_DIR}/src/core/service_config/service_config_parser.cc
  ${_gRPC_SOURCE_DIR}/src/core/telemetry/call_tracer.cc
  ${_gRPC_SOURCE_DIR}/src/core/telemetry/default_tcp_tracer.cc
  ${_gRPC_SOURCE_DIR}/src/core/telemetry/metrics.cc
  ${_gRPC_SOURCE_DIR}/src/core/telemetry/stats_data.cc
  ${_gRPC_SOURCE_DIR}/src/core/transport/auth_context.cc
  ${_gRPC_SOURCE_DIR}/src/core/transport/endpoint_transport_client_channel_factory.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/crypt/aes_gcm.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/crypt/gsec.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/frame_protector/alts_counter.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/frame_protector/alts_crypter.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/frame_protector/alts_frame_protector.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/frame_protector/alts_record_protocol_crypter_common.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/frame_protector/alts_seal_privacy_integrity_crypter.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/frame_protector/alts_unseal_privacy_integrity_crypter.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/frame_protector/frame_handler.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/handshaker/alts_handshaker_client.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/handshaker/alts_shared_resource.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/handshaker/alts_tsi_handshaker.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/handshaker/alts_tsi_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/handshaker/transport_security_common_api.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/zero_copy_frame_protector/alts_grpc_integrity_only_record_protocol.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/zero_copy_frame_protector/alts_grpc_privacy_integrity_record_protocol.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/zero_copy_frame_protector/alts_grpc_record_protocol_common.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/zero_copy_frame_protector/alts_iovec_record_protocol.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/zero_copy_frame_protector/alts_zero_copy_grpc_protector.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/local_transport_security.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/ssl/key_logging/ssl_key_logging.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/ssl/session_cache/ssl_session_boringssl.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/ssl/session_cache/ssl_session_cache.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/ssl/session_cache/ssl_session_openssl.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/ssl_transport_security.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/ssl_transport_security_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/transport_security.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/transport_security_grpc.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/backoff.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/dump_args.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/event_log.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/gethostname_fallback.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/gethostname_host_name_max.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/gethostname_sysconf.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/glob.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/grpc_if_nametoindex_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/grpc_if_nametoindex_unsupported.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/http_client/format_request.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/http_client/httpcli.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/http_client/httpcli_security_connector.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/http_client/parser.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/json/json_object_loader.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/json/json_reader.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/json/json_writer.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/latent_see.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/load_file.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/per_cpu.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/posix/directory_reader.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/random_early_detection.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/ref_counted_string.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/shared_bit_gen.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/status_helper.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/time.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/time_averaged_stats.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/uri.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/validation_errors.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/windows/directory_reader.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/work_serializer.cc
)

target_compile_features(grpc PUBLIC cxx_std_17)

target_include_directories(grpc
  PUBLIC ${_gRPC_SOURCE_DIR}/include
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)
target_link_libraries(grpc
  ${_gRPC_ALLTARGETS_LIBRARIES}
  ${_gRPC_RE2_LIBRARIES}
  upb_json_lib
  upb_textformat_lib
  ${_gRPC_ZLIB_LIBRARIES}
  absl::algorithm_container
  absl::cleanup
  absl::flat_hash_map
  absl::flat_hash_set
  absl::inlined_vector
  absl::bind_front
  absl::function_ref
  absl::hash
  absl::type_traits
  absl::random_bit_gen_ref
  absl::random_distributions
  absl::statusor
  absl::span
  absl::utility
  ${_gRPC_CARES_LIBRARIES}
  gpr
  ${_gRPC_SSL_LIBRARIES}
  ${_gRPC_ADDRESS_SORTING_LIBRARIES}
)
if(_gRPC_PLATFORM_IOS OR _gRPC_PLATFORM_MAC)
  target_link_libraries(grpc "-framework CoreFoundation")
endif()

add_library(grpc_unsecure
  ${_gRPC_SOURCE_DIR}/src/core/call/call_arena_allocator.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/call_filters.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/call_spine.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/call_state.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/client_call.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/evaluate_args.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/interception_chain.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/message.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/metadata.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/metadata_batch.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/metadata_info.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/parsed_metadata.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/request_buffer.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/security_context.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/server_call.cc
  ${_gRPC_SOURCE_DIR}/src/core/call/status_util.cc
  ${_gRPC_SOURCE_DIR}/src/core/channelz/channel_trace.cc
  ${_gRPC_SOURCE_DIR}/src/core/channelz/property_list.cc
  ${_gRPC_SOURCE_DIR}/src/core/channelz/channelz.cc
  ${_gRPC_SOURCE_DIR}/src/core/channelz/channelz_registry.cc
  ${_gRPC_SOURCE_DIR}/src/core/channelz/text_encode.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/backup_poller.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/buffered_call.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/client_channel.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/client_channel_factory.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/client_channel_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/client_channel_plugin.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/client_channel_service_config.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/direct_channel.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/dynamic_filters.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/global_subchannel_pool.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/lb_metadata.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/load_balanced_call_destination.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/local_subchannel_pool.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/retry_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/retry_filter_legacy_call_data.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/retry_interceptor.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/retry_service_config.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/retry_throttle.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/subchannel.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/subchannel_metrics.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/subchannel_pool_interface.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/subchannel_stream_client.cc
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/subchannel_stream_limiter.cc
  ${_gRPC_SOURCE_DIR}/src/core/config/core_configuration.cc
  ${_gRPC_SOURCE_DIR}/src/core/config/experiment_env_var.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/call_creds_util.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/composite/composite_call_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/json_util.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/call/plugin/plugin_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/alts/check_gcp_environment.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/alts/check_gcp_environment_linux.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/alts/check_gcp_environment_no_op.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/alts/check_gcp_environment_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/alts/grpc_alts_credentials_client_options.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/alts/grpc_alts_credentials_options.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/alts/grpc_alts_credentials_server_options.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/composite/composite_channel_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/fake/fake_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/fake/fake_security_connector.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/insecure/insecure_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/insecure/insecure_security_connector.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/security_connector.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/certificate_provider_registry.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/load_system_roots_fallback.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/load_system_roots_supported.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/load_system_roots_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/tls/tls_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/credentials/transport/transport_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/backend_metrics/backend_metric_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/census/grpc_context.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/channel_idle/idle_filter_state.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/channel_idle/legacy_channel_idle_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/fault_injection/fault_injection_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/http/client/http_client_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/http/client_authority_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/http/http_filters_plugin.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/http/message_compress/compression_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/http/server/http_server_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/filters/message_size/message_size_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/chttp2_plugin.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/client/chttp2_connector.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/server/chttp2_server.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/bin_encoder.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/call_tracer_wrapper.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/chttp2_transport.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/decode_huff.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/flow_control.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/frame.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/frame_data.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/frame_goaway.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/frame_ping.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/frame_rst_stream.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/frame_security.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/frame_settings.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/frame_window_update.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/goaway.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/hpack_encoder.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/hpack_encoder_table.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/hpack_parse_result.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/hpack_parser.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/hpack_parser_table.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/http2_client_transport.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/http2_server_transport.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/http2_settings.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/http2_settings_manager.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/http2_stats_collector.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/http2_transport.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/huffsyms.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/keepalive.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/parsing.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/ping_abuse_policy.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/ping_callbacks.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/ping_promise.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/ping_rate_policy.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/reclaimer.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/stream_lists.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/transport_common.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/varint.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/write_cycle.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/write_size_policy.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/chttp2/transport/writing.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/inproc/inproc_transport.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/transport/inproc/legacy_inproc_transport.cc
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/google/api/annotations.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/google/api/http.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/google/protobuf/any.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/google/protobuf/duration.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/google/protobuf/empty.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/google/protobuf/struct.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/google/protobuf/timestamp.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/google/protobuf/wrappers.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/google/rpc/status.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/grpc/gcp/altscontext.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/grpc/gcp/handshaker.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/grpc/gcp/transport_security_common.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/grpc/health/v1/health.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/grpc/lb/v1/load_balancer.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/grpc/lookup/v1/rls.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/src/proto/grpc/channelz/v2/channelz.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/src/proto/grpc/channelz/v2/promise.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/src/proto/grpc/channelz/v2/property_list.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/src/proto/grpc/channelz/v2/service.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/validate/validate.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/xds/data/orca/v3/orca_load_report.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/xds/service/orca/v3/orca.upb_minitable.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upbdefs-gen/google/protobuf/any.upbdefs.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upbdefs-gen/google/protobuf/duration.upbdefs.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upbdefs-gen/google/protobuf/empty.upbdefs.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upbdefs-gen/google/protobuf/timestamp.upbdefs.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upbdefs-gen/src/proto/grpc/channelz/v2/channelz.upbdefs.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upbdefs-gen/src/proto/grpc/channelz/v2/promise.upbdefs.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upbdefs-gen/src/proto/grpc/channelz/v2/property_list.upbdefs.c
  ${_gRPC_SOURCE_DIR}/src/core/ext/upbdefs-gen/src/proto/grpc/channelz/v2/service.upbdefs.c
  ${_gRPC_SOURCE_DIR}/src/core/filter/auth/client_auth_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/filter/auth/server_auth_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/filter/fused_filters.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/http_connect/http_connect_client_handshaker.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/security/pipelined_secure_endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/cf_engine/cfsocket_listener.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/endpoint_channel_arg_wrapper.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/file_descriptor_collection.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/posix_interface_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/posix_interface_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/posix_write_event_sink.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/promise/mpsc.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/promise/wait_set.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/stream_quota.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/telemetry.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_tracker/resource_tracker.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/promise_endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/autosharding/autosharding.cc
  ${_gRPC_SOURCE_DIR}/src/core/net/socket_mutator.cc
  ${_gRPC_SOURCE_DIR}/src/core/resolver/dns/dns_resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/resolver/dns/service_config_helper.cc
  ${_gRPC_SOURCE_DIR}/src/core/server/server_config_selector_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/telemetry/context_list_entry.cc
  ${_gRPC_SOURCE_DIR}/src/core/telemetry/instrument.cc
  ${_gRPC_SOURCE_DIR}/src/core/transport/message_size_service_config.cc
  ${_gRPC_SOURCE_DIR}/src/core/transport/session_endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/address_sorting_init.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/grpc_check.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/postmortem_emit.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/wait_for_single_owner.cc
  ${_gRPC_SOURCE_DIR}/src/core/xds/grpc/blackboard.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/endpoint_info/endpoint_info_handshaker.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/handshaker.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/handshaker_registry.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/http_connect/http_connect_client_handshaker.cc  ${_gRPC_SOURCE_DIR}/src/core/handshaker/http_connect/http_proxy_mapper.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/proxy_mapper_registry.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/security/pipelined_secure_endpoint.cc  ${_gRPC_SOURCE_DIR}/src/core/handshaker/security/secure_endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/security/security_handshaker.cc
  ${_gRPC_SOURCE_DIR}/src/core/handshaker/tcp_connect/tcp_connect_handshaker.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/address_utils/parse_address.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/address_utils/sockaddr_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/channel/channel_args.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/channel/channel_args_preconditioning.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/channel/channel_stack.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/channel/channel_stack_builder.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/channel/channel_stack_builder_impl.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/channel/connected_channel.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/channel/promise_based_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/compression/compression.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/compression/compression_internal.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/compression/message_compress.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/debug/trace.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/debug/trace_flags.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/ares_resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/cf_engine/cf_engine.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/cf_engine/cfstream_endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/cf_engine/dns_service_resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/channel_args_endpoint_config.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/default_event_engine.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/default_event_engine_factory.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/event_engine.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/ev_epoll1_linux.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/ev_poll_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/event_poller_posix_default.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/internal_errqueue.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/lockfree_event.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/native_posix_dns_resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/posix_endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/posix_engine.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/posix_engine_listener.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/posix_engine_listener_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/set_socket_dualstack.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/tcp_socket_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/timer.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/timer_heap.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/timer_manager.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/traced_buffer_list.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/wakeup_fd_eventfd.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/wakeup_fd_pipe.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/posix_engine/wakeup_fd_posix_default.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/resolved_address.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/shim.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/slice.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/slice_buffer.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/tcp_socket_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/thread_pool/thread_count.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/thread_pool/thread_pool_factory.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/thread_pool/work_stealing_thread_pool.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/thready_event_engine/thready_event_engine.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/time_util.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/windows/grpc_polled_fd_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/windows/iocp.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/windows/native_windows_dns_resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/windows/win_socket.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/windows/windows_endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/windows/windows_engine.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/windows/windows_listener.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/event_engine/work_queue/basic_work_queue.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/experiments/config.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/experiments/experiments.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/buffer_list.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/call_combiner.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/cfstream_handle.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/closure.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/combiner.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/dualstack_socket_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/endpoint_cfstream.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/endpoint_pair_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/endpoint_pair_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/error.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/error_cfstream.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/ev_apple.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/ev_epoll1_linux.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/ev_poll_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/ev_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/event_engine_shims/closure.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/event_engine_shims/endpoint.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/event_engine_shims/tcp_client.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/exec_ctx.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/fork_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/fork_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/internal_errqueue.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/iocp_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/iomgr.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/iomgr_internal.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/iomgr_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/iomgr_posix_cfstream.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/iomgr_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/lockfree_event.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/polling_entity.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/pollset.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/pollset_set.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/pollset_set_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/pollset_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/sockaddr_utils_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/socket_factory_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/socket_mutator.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/socket_utils_common_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/socket_utils_linux.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/socket_utils_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/socket_utils_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/socket_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/systemd_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_client.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_client_cfstream.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_client_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_client_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_server.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_server_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_server_utils_posix_common.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_server_utils_posix_ifaddrs.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_server_utils_posix_noifaddrs.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_server_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/tcp_windows.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/timer.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/timer_generic.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/timer_heap.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/timer_manager.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/unix_sockets_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/unix_sockets_posix_noop.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/vsock.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/wakeup_fd_eventfd.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/wakeup_fd_nospecial.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/wakeup_fd_pipe.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/iomgr/wakeup_fd_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/promise/activity.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/promise/party.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/promise/sleep.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/api.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/arena.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/connection_quota.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/memory_quota.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/periodic_update.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/resource_quota.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/resource_quota/thread_quota.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/security/authorization/authorization_policy_provider_vtable.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/security/authorization/grpc_server_authz_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/slice/percent_encoding.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/slice/slice.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/slice/slice_buffer.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/slice/slice_string_helpers.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/byte_buffer.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/byte_buffer_reader.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/call.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/call_details.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/call_log_batch.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/call_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/channel.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/channel_create.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/channel_init.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/channel_stack_type.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/completion_queue.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/completion_queue_factory.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/connection_context.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/event_string.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/filter_stack_call.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/init.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/init_internally.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/lame_client.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/legacy_channel.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/metadata_array.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/validate_metadata.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/surface/version.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/bdp_estimator.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/call_final_info.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/connectivity_state.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/error_utils.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/status_conversion.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/timeout_encoding.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/transport.cc
  ${_gRPC_SOURCE_DIR}/src/core/lib/transport/transport_op_string.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/address_filtering.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/backend_metric_parser.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/child_policy_handler.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/endpoint_list.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/grpclb/client_load_reporting_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/grpclb/grpclb.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/grpclb/grpclb_balancer_addresses.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/grpclb/grpclb_client_stats.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/grpclb/load_balancer_api.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/health_check_client.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/lb_policy.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/lb_policy_registry.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/oob_backend_metric.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/outlier_detection/outlier_detection.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/pick_first/pick_first.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/priority/priority.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/ring_hash/ring_hash.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/rls/rls.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/round_robin/round_robin.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/weighted_round_robin/static_stride_scheduler.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/weighted_round_robin/weighted_round_robin.cc
  ${_gRPC_SOURCE_DIR}/src/core/load_balancing/weighted_target/weighted_target.cc
  ${_gRPC_SOURCE_DIR}/src/core/plugin_registry/grpc_plugin_registry.cc
  ${_gRPC_SOURCE_DIR}/src/core/plugin_registry/grpc_plugin_registry_noextra.cc
  ${_gRPC_SOURCE_DIR}/src/core/resolver/endpoint_addresses.cc
  ${_gRPC_SOURCE_DIR}/src/core/resolver/fake/fake_resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/resolver/polling_resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/resolver/resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/resolver/resolver_registry.cc
  ${_gRPC_SOURCE_DIR}/src/core/resolver/sockaddr/sockaddr_resolver.cc
  ${_gRPC_SOURCE_DIR}/src/core/server/add_port.cc
  ${_gRPC_SOURCE_DIR}/src/core/server/server.cc
  ${_gRPC_SOURCE_DIR}/src/core/server/server_call_tracer_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/service_config/service_config_channel_arg_filter.cc
  ${_gRPC_SOURCE_DIR}/src/core/service_config/service_config_impl.cc
  ${_gRPC_SOURCE_DIR}/src/core/service_config/service_config_parser.cc
  ${_gRPC_SOURCE_DIR}/src/core/telemetry/call_tracer.cc
  ${_gRPC_SOURCE_DIR}/src/core/telemetry/default_tcp_tracer.cc
  ${_gRPC_SOURCE_DIR}/src/core/telemetry/histogram_view.cc
  ${_gRPC_SOURCE_DIR}/src/core/telemetry/metrics.cc
  ${_gRPC_SOURCE_DIR}/src/core/telemetry/stats.cc
  ${_gRPC_SOURCE_DIR}/src/core/telemetry/stats_data.cc
  ${_gRPC_SOURCE_DIR}/src/core/telemetry/tcp_tracer.cc
  ${_gRPC_SOURCE_DIR}/src/core/transport/auth_context.cc
  ${_gRPC_SOURCE_DIR}/src/core/transport/endpoint_transport_client_channel_factory.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/alts/handshaker/transport_security_common_api.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/fake_transport_security.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/local_transport_security.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/transport_security.cc
  ${_gRPC_SOURCE_DIR}/src/core/tsi/transport_security_grpc.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/backoff.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/dump_args.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/event_log.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/gethostname_fallback.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/gethostname_host_name_max.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/gethostname_sysconf.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/glob.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/grpc_if_nametoindex_posix.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/grpc_if_nametoindex_unsupported.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/http_client/format_request.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/http_client/httpcli.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/http_client/parser.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/json/json_object_loader.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/json/json_reader.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/json/json_writer.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/latent_see.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/load_file.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/per_cpu.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/random_early_detection.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/ref_counted_string.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/shared_bit_gen.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/status_helper.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/time.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/time_averaged_stats.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/uri.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/uuid_v4.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/validation_errors.cc
  ${_gRPC_SOURCE_DIR}/src/core/util/work_serializer.cc
  ${gRPC_ADDITIONAL_DLL_SRC}
)

target_compile_features(grpc_unsecure PUBLIC cxx_std_17)

target_include_directories(grpc_unsecure
  PUBLIC ${_gRPC_SOURCE_DIR}/include
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)
target_link_libraries(grpc_unsecure
  ${_gRPC_ALLTARGETS_LIBRARIES}
  upb
  ${_gRPC_ZLIB_LIBRARIES}
  absl::algorithm_container
  absl::cleanup
  absl::flat_hash_map
  absl::flat_hash_set
  absl::inlined_vector
  absl::bind_front
  absl::function_ref
  absl::hash
  absl::type_traits
  absl::random_bit_gen_ref
  absl::random_distributions
  absl::statusor
  absl::span
  absl::utility
  ${_gRPC_CARES_LIBRARIES}
  gpr
  ${_gRPC_ADDRESS_SORTING_LIBRARIES}
)
if(_gRPC_PLATFORM_IOS OR _gRPC_PLATFORM_MAC)
  target_link_libraries(grpc_unsecure "-framework CoreFoundation")
endif()

add_library(upb
   ${_gRPC_SOURCE_DIR}/third_party/upb/upb/base/status.c
   ${_gRPC_SOURCE_DIR}/third_party/upb/upb/hash/common.c
   ${_gRPC_SOURCE_DIR}/third_party/upb/upb/lex/atoi.c
   ${_gRPC_SOURCE_DIR}/third_party/upb/upb/lex/round_trip.c
   ${_gRPC_SOURCE_DIR}/third_party/upb/upb/lex/strtod.c
   ${_gRPC_SOURCE_DIR}/third_party/upb/upb/lex/unicode.c
   ${_gRPC_SOURCE_DIR}/third_party/upb/upb/mem/alloc.c
   ${_gRPC_SOURCE_DIR}/third_party/upb/upb/mem/arena.c
   ${_gRPC_SOURCE_DIR}/third_party/upb/upb/message/message.c
   ${_gRPC_SOURCE_DIR}/third_party/upb/upb/mini_table/generated_registry.c
   ${_gRPC_SOURCE_DIR}/third_party/upb/upb/mini_table/extension_registry.c
   ${_gRPC_SOURCE_DIR}/third_party/upb/upb/mini_table/internal/message.c
   ${_gRPC_SOURCE_DIR}/third_party/upb/upb/mini_table/message.c
   ${_gRPC_SOURCE_DIR}/third_party/upb/upb/wire/decode.c
   ${_gRPC_SOURCE_DIR}/third_party/upb/upb/wire/encode.c
   ${_gRPC_SOURCE_DIR}/third_party/upb/upb/wire/eps_copy_input_stream.c
   ${_gRPC_SOURCE_DIR}/third_party/upb/upb/wire/reader.c
)

target_compile_features(upb PUBLIC cxx_std_17)

target_include_directories(upb
  PUBLIC ${_gRPC_SOURCE_DIR}/include
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)
target_link_libraries(upb
  ${_gRPC_ALLTARGETS_LIBRARIES}
  utf8_range_lib
)

add_library(upb_mini_descriptor_lib
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/mini_descriptor/build_enum.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/mini_descriptor/decode.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/mini_descriptor/internal/base92.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/mini_descriptor/internal/encode.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/mini_descriptor/link.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/wire/decode_fast/select.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/wire/eps_copy_input_stream.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/wire/reader.c
)

target_compile_features(upb_mini_descriptor_lib PUBLIC cxx_std_17)

set_target_properties(upb_mini_descriptor_lib PROPERTIES
  VERSION ${gRPC_CORE_VERSION}
  SOVERSION ${gRPC_CORE_SOVERSION}
)

target_include_directories(upb_mini_descriptor_lib
  PUBLIC ${_gRPC_SOURCE_DIR}/include
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)
target_link_libraries(upb_mini_descriptor_lib
  ${_gRPC_ALLTARGETS_LIBRARIES}
  upb_mini_table_lib
)

add_library(upb_descriptor_lib
  ${_gRPC_SOURCE_DIR}/src/core/ext/upb-gen/google/protobuf/descriptor.upb_minitable.c
)

target_compile_features(upb_descriptor_lib PUBLIC cxx_std_17)

target_include_directories(upb_descriptor_lib
  PUBLIC ${_gRPC_SOURCE_DIR}/include
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)
target_link_libraries(upb_descriptor_lib
  ${_gRPC_ALLTARGETS_LIBRARIES}
)

add_library(upb_reflection_lib
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/message/copy.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/message/merge.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/reflection/def_pool.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/reflection/def_type.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/reflection/desc_state.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/reflection/enum_def.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/reflection/enum_reserved_range.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/reflection/enum_value_def.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/reflection/extension_range.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/reflection/field_def.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/reflection/file_def.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/reflection/internal/def_builder.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/reflection/internal/strdup2.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/reflection/message.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/reflection/message_def.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/reflection/message_reserved_range.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/reflection/method_def.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/reflection/oneof_def.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/reflection/service_def.c
)

target_compile_features(upb_reflection_lib PUBLIC cxx_std_17)

target_include_directories(upb_reflection_lib
  PUBLIC ${_gRPC_SOURCE_DIR}/include
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)
target_link_libraries(upb_reflection_lib
  ${_gRPC_ALLTARGETS_LIBRARIES}
  upb_descriptor_lib
  upb_mini_descriptor_lib
  upb_wire_lib
)

add_library(upb_wire_lib
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/message/internal/iterator.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/wire/decode.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/wire/encode.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/wire/eps_copy_input_stream.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/wire/internal/decoder.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/wire/reader.c
)

target_compile_features(upb_wire_lib PUBLIC cxx_std_17)

set_target_properties(upb_wire_lib PROPERTIES
  VERSION ${gRPC_CORE_VERSION}
  SOVERSION ${gRPC_CORE_SOVERSION}
)

target_include_directories(upb_wire_lib
  PUBLIC ${_gRPC_SOURCE_DIR}/include
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)
target_link_libraries(upb_wire_lib
  ${_gRPC_ALLTARGETS_LIBRARIES}
  utf8_range_lib
  upb_message_lib
)

add_library(upb_mini_table_lib
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/mini_table/generated_registry.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/mini_table/extension_registry.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/mini_table/internal/message.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/mini_table/message.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/hash/common.c
)

target_compile_features(upb_mini_table_lib PUBLIC cxx_std_17)

set_target_properties(upb_mini_table_lib PROPERTIES
  VERSION ${gRPC_CORE_VERSION}
  SOVERSION ${gRPC_CORE_SOVERSION}
)

target_include_directories(upb_mini_table_lib
  PUBLIC ${_gRPC_SOURCE_DIR}/include
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)
target_link_libraries(upb_mini_table_lib
  ${_gRPC_ALLTARGETS_LIBRARIES}
)

add_library(upb_message_lib
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/message/accessors.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/message/array.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/message/compat.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/message/internal/extension.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/message/internal/message.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/message/map.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/message/map_sorter.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/message/message.c
)

target_compile_features(upb_message_lib PUBLIC cxx_std_17)

set_target_properties(upb_message_lib PROPERTIES
  VERSION ${gRPC_CORE_VERSION}
  SOVERSION ${gRPC_CORE_SOVERSION}
)

target_include_directories(upb_message_lib
  PUBLIC ${_gRPC_SOURCE_DIR}/include
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)
target_link_libraries(upb_message_lib
  ${_gRPC_ALLTARGETS_LIBRARIES}
  upb_mini_table_lib
)

add_library(upb_json_lib
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/json/decode.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/json/encode.c
)

target_compile_features(upb_json_lib PUBLIC cxx_std_17)

target_include_directories(upb_json_lib
  PUBLIC ${_gRPC_SOURCE_DIR}/include
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)
target_link_libraries(upb_json_lib
  ${_gRPC_ALLTARGETS_LIBRARIES}
  upb
  upb_reflection_lib
)


add_library(upb_textformat_lib
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/text/encode.c
  ${_gRPC_SOURCE_DIR}/third_party/upb/upb/text/internal/encode.c
)

target_compile_features(upb_textformat_lib PUBLIC cxx_std_17)

target_include_directories(upb_textformat_lib
  PUBLIC ${_gRPC_SOURCE_DIR}/include
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)
target_link_libraries(upb_textformat_lib
  ${_gRPC_ALLTARGETS_LIBRARIES}
  upb
  upb_reflection_lib
)


add_library(utf8_range_lib
  ${_gRPC_SOURCE_DIR}/third_party/utf8_range/utf8_range.c
  ${_gRPC_SOURCE_DIR}/third_party/utf8_range/naive.c
  ${_gRPC_SOURCE_DIR}/third_party/utf8_range/range2-neon.c
  ${_gRPC_SOURCE_DIR}/third_party/utf8_range/range2-sse.c
)

target_compile_features(utf8_range_lib PUBLIC cxx_std_17)

target_include_directories(utf8_range_lib
  PUBLIC ${_gRPC_SOURCE_DIR}/include
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)
target_link_libraries(utf8_range_lib
  ${_gRPC_ALLTARGETS_LIBRARIES}
)

add_library(grpc++
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/virtual_channel.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/call_context_registry.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/call_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/channel_cc.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/channel_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/client_context.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/client_interceptor.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/client_stats_interceptor.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/create_channel.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/create_channel_internal.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/global_callback_hook.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/insecure_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/secure_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/common/alarm.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/common/auth_property_iterator.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/common/channel_arguments.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/common/completion_queue_cc.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/common/rpc_method.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/common/secure_auth_context.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/common/tls_credentials_options.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/common/version_cc.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/backend_metric_recorder.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/channel_argument_option.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/create_default_thread_pool.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/external_connection_acceptor_impl.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/health/default_health_check_service.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/health/health_check_service.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/insecure_server_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/secure_server_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/server_builder.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/server_callback.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/server_cc.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/server_context.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/server_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/thread_manager/thread_manager.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/util/byte_buffer_cc.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/util/status.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/util/time_cc.cc
  ${gRPC_UPB_GEN_DUPL_SRC}
)

target_compile_features(grpc++ PUBLIC cxx_std_17)

target_include_directories(grpc++
  PUBLIC ${_gRPC_SOURCE_DIR}/include
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)
target_link_libraries(grpc++
  ${_gRPC_ALLTARGETS_LIBRARIES}
  grpc
  ${_gRPC_PROTOBUF_LIBRARIES}
)

add_library(grpc++_unsecure
  ${_gRPC_SOURCE_DIR}/src/core/client_channel/virtual_channel.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/call_context_registry.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/call_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/channel_cc.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/channel_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/client_callback.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/client_context.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/client_interceptor.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/client_stats_interceptor.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/create_channel.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/create_channel_internal.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/create_channel_posix.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/global_callback_hook.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/client/insecure_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/common/alarm.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/common/channel_arguments.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/common/completion_queue_cc.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/common/insecure_create_auth_context.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/common/resource_quota_cc.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/common/rpc_method.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/common/validate_service_config.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/common/version_cc.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/async_generic_service.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/backend_metric_recorder.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/channel_argument_option.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/create_default_thread_pool.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/external_connection_acceptor_impl.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/health/default_health_check_service.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/health/health_check_service.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/health/health_check_service_server_builder_option.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/insecure_server_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/server_builder.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/server_callback.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/server_cc.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/server_context.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/server_credentials.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/server/server_posix.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/thread_manager/thread_manager.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/util/byte_buffer_cc.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/util/status.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/util/string_ref.cc
  ${_gRPC_SOURCE_DIR}/src/cpp/util/time_cc.cc
  ${gRPC_UPB_GEN_DUPL_SRC}
)

target_compile_features(grpc++_unsecure PUBLIC cxx_std_17)

target_include_directories(grpc++_unsecure
  PUBLIC ${_gRPC_SOURCE_DIR}/include
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)
target_link_libraries(grpc++_unsecure
  ${_gRPC_ALLTARGETS_LIBRARIES}
  grpc_unsecure
  ${_gRPC_PROTOBUF_LIBRARIES}
)

add_library(grpc_plugin_support
  ${_gRPC_SOURCE_DIR}/src/compiler/cpp_generator.cc
  ${_gRPC_SOURCE_DIR}/src/compiler/csharp_generator.cc
  ${_gRPC_SOURCE_DIR}/src/compiler/node_generator.cc
  ${_gRPC_SOURCE_DIR}/src/compiler/objective_c_generator.cc
  ${_gRPC_SOURCE_DIR}/src/compiler/php_generator.cc
  ${_gRPC_SOURCE_DIR}/src/compiler/proto_parser_helper.cc
  ${_gRPC_SOURCE_DIR}/src/compiler/python_generator.cc
  ${_gRPC_SOURCE_DIR}/src/compiler/ruby_generator.cc
)

target_compile_features(grpc_plugin_support PUBLIC cxx_std_17)

target_include_directories(grpc_plugin_support
  PUBLIC ${_gRPC_SOURCE_DIR}/include
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)
target_link_libraries(grpc_plugin_support
  ${_gRPC_ALLTARGETS_LIBRARIES}
  ${_gRPC_PROTOBUF_LIBRARIES}
  ${_gRPC_PROTOBUF_PROTOC_LIBRARIES}
)


add_executable(grpc_cpp_plugin
  ${_gRPC_SOURCE_DIR}/src/compiler/cpp_plugin.cc
)
target_compile_features(grpc_cpp_plugin PUBLIC cxx_std_17)
target_include_directories(grpc_cpp_plugin
  PRIVATE
    ${_gRPC_SOURCE_DIR}
    ${_gRPC_SOURCE_DIR}/include
    ${_gRPC_ADDRESS_SORTING_INCLUDE_DIR}
    ${_gRPC_RE2_INCLUDE_DIR}
    ${_gRPC_SSL_INCLUDE_DIR}
    ${_gRPC_UPB_GENERATED_DIR}
    ${_gRPC_UPB_GRPC_GENERATED_DIR}
    ${_gRPC_UPB_INCLUDE_DIR}
    ${_gRPC_XXHASH_INCLUDE_DIR}
    ${_gRPC_ZLIB_INCLUDE_DIR}
)

target_link_libraries(grpc_cpp_plugin
  ${_gRPC_ALLTARGETS_LIBRARIES}
  grpc_plugin_support
)

add_native_target (grpc_cpp_plugin)
