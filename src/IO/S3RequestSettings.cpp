#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <IO/S3Common.h>
#include <IO/S3Defines.h>
#include <IO/S3/ChecksumAlgorithm.h>
#include <IO/S3RequestSettings.h>
#include <Interpreters/Context.h>
#include <Common/Exception.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Common/Throttler.h>
#include <Common/formatReadable.h>
#include <Common/ProfileEvents.h>

#include <Poco/String.h>
#include <Poco/Util/AbstractConfiguration.h>


namespace ProfileEvents
{
    extern const Event S3GetRequestThrottlerCount;
    extern const Event S3GetRequestThrottlerBlocked;
    extern const Event S3GetRequestThrottlerSleepMicroseconds;
    extern const Event S3PutRequestThrottlerCount;
    extern const Event S3PutRequestThrottlerBlocked;
    extern const Event S3PutRequestThrottlerSleepMicroseconds;
    extern const Event S3DeleteObjectThrottlerCount;
    extern const Event S3DeleteObjectThrottlerBlocked;
    extern const Event S3DeleteObjectThrottlerSleepMicroseconds;
}

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 s3_max_get_burst;
    extern const SettingsUInt64 s3_max_get_rps;
    extern const SettingsUInt64 s3_max_put_burst;
    extern const SettingsUInt64 s3_max_put_rps;
}

namespace ServerSetting
{
    extern const ServerSettingsUInt64 s3_max_delete_objects_per_second;
    extern const ServerSettingsUInt64 s3_max_delete_objects_burst;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INVALID_SETTING_VALUE;
}

/// Settings marked with `AFFECTS_CLIENT` are baked into the S3 client when it is created (see `getClient` in
/// `diskSettings.cpp`), so a change of such a setting requires rebuilding the client, which
/// `S3ObjectStorage::applyNewSettings` does via `S3Settings::hasChangesAffectingClient`. Every request setting read
/// by `getClient`, directly or through a derived object like `request_throttler`, must carry the flag.
#define REQUEST_SETTINGS(DECLARE, ALIAS) \
    DECLARE(UInt64, max_single_read_retries, 4, "", 0) \
    DECLARE(UInt64, request_timeout_ms, S3::DEFAULT_REQUEST_TIMEOUT_MS, "", 0) \
    DECLARE(UInt64, list_object_keys_size, S3::DEFAULT_LIST_OBJECT_KEYS_SIZE, "", 0) \
    DECLARE(Bool, allow_native_copy, S3::DEFAULT_ALLOW_NATIVE_COPY, "", 0) \
    DECLARE(Bool, check_objects_after_upload, S3::DEFAULT_CHECK_OBJECTS_AFTER_UPLOAD, "", 0) \
    DECLARE(Bool, use_idempotency_id, true, "", 0) \
    DECLARE(Bool, throw_on_zero_files_match, false, "", 0) \
    DECLARE(Bool, allow_multipart_copy, true, "", 0) \
    DECLARE(UInt64, max_single_operation_copy_size, S3::DEFAULT_MAX_SINGLE_OPERATION_COPY_SIZE, "", 0) \
    DECLARE(String, storage_class_name, "", "", 0) \
    DECLARE(String, upload_checksum_algorithm, "", "", 0) \
    DECLARE(String, delete_checksum_algorithm, "", "Checksum algorithm for `DeleteObjects` requests: `MD5`, `CRC32` or `SHA256`. Empty selects automatically.", 0) \
    DECLARE(UInt64, http_max_fields, 1000000, "", 0) \
    DECLARE(UInt64, http_max_field_name_size, 128 * 1024, "", 0) \
    DECLARE(UInt64, http_max_field_value_size, 128 * 1024, "", 0) \
    DECLARE(UInt64, min_bytes_for_seek, S3::DEFAULT_MIN_BYTES_FOR_SEEK, "", 0) \
    DECLARE(UInt64, objects_chunk_size_to_delete, S3::DEFAULT_OBJECTS_CHUNK_SIZE_TO_DELETE, "", 0) \
    DECLARE(Bool, read_only, false, "", 0) \
    DECLARE(UInt64, max_get_rps, 0, "", AFFECTS_CLIENT) \
    DECLARE(UInt64, max_get_burst, 0, "", AFFECTS_CLIENT) \
    DECLARE(UInt64, max_put_rps, 0, "", AFFECTS_CLIENT) \
    DECLARE(UInt64, max_put_burst, 0, "", AFFECTS_CLIENT) \
    DECLARE(UInt64, max_delete_objects_per_second, S3::DEFAULT_MAX_DELETE_OBJECTS_PER_SECOND, "", AFFECTS_CLIENT) \
    DECLARE(UInt64, max_delete_objects_burst, S3::DEFAULT_MAX_DELETE_OBJECTS_BURST, "", AFFECTS_CLIENT) \
    DECLARE(UInt64, delete_objects_partial_retry_attempts, S3::DEFAULT_DELETE_OBJECTS_PARTIAL_RETRY_ATTEMPTS, "", 0) \
    DECLARE(UInt64, delete_objects_partial_retry_initial_delay_ms, S3::DEFAULT_DELETE_OBJECTS_PARTIAL_RETRY_INITIAL_DELAY_MS, "", 0) \
    DECLARE(UInt64, delete_objects_partial_retry_max_delay_ms, S3::DEFAULT_DELETE_OBJECTS_PARTIAL_RETRY_MAX_DELAY_MS, "", 0) \
    DECLARE(UInt64, max_redirects, S3::DEFAULT_MAX_REDIRECTS, "", AFFECTS_CLIENT) \
    DECLARE(UInt64, retry_attempts, S3::DEFAULT_RETRY_ATTEMPTS, "", AFFECTS_CLIENT) \
    DECLARE(UInt64, retry_initial_delay_ms, S3::DEFAULT_RETRY_INITIAL_DELAY_MS, "", AFFECTS_CLIENT) \
    DECLARE(UInt64, retry_max_delay_ms, S3::DEFAULT_RETRY_MAX_DELAY_MS, "", AFFECTS_CLIENT) \
    DECLARE(Double, retry_jitter_factor, S3::DEFAULT_RETRY_JITTER_FACTOR, "", AFFECTS_CLIENT) \
    DECLARE(Bool, slow_all_threads_after_network_error, true, "", AFFECTS_CLIENT) \
    DECLARE(Bool, enable_request_logging, false, "", AFFECTS_CLIENT)

#define PART_UPLOAD_SETTINGS(DECLARE, ALIAS) \
    DECLARE(UInt64, strict_upload_part_size, 0, "", 0) \
    DECLARE(UInt64, min_upload_part_size, S3::DEFAULT_MIN_UPLOAD_PART_SIZE, "", 0) \
    DECLARE(UInt64, max_upload_part_size, S3::DEFAULT_MAX_UPLOAD_PART_SIZE, "", 0) \
    DECLARE(UInt64, upload_part_size_multiply_factor, S3::DEFAULT_UPLOAD_PART_SIZE_MULTIPLY_FACTOR, "", 0) \
    DECLARE(UInt64, upload_part_size_multiply_parts_count_threshold, S3::DEFAULT_UPLOAD_PART_SIZE_MULTIPLY_PARTS_COUNT_THRESHOLD, "", 0) \
    DECLARE(UInt64, max_inflight_parts_for_one_file, S3::DEFAULT_MAX_INFLIGHT_PARTS_FOR_ONE_FILE, "", 0) \
    DECLARE(UInt64, max_part_number, S3::DEFAULT_MAX_PART_NUMBER, "", 0) \
    DECLARE(UInt64, max_single_part_upload_size, S3::DEFAULT_MAX_SINGLE_PART_UPLOAD_SIZE, "", 0) \
    DECLARE(UInt64, max_unexpected_write_error_retries, 4, "", 0)

#define REQUEST_SETTINGS_LIST(M, ALIAS) \
    REQUEST_SETTINGS(M, ALIAS) \
    PART_UPLOAD_SETTINGS(M, ALIAS)

DECLARE_SETTINGS_TRAITS(S3RequestSettingsTraits, REQUEST_SETTINGS_LIST, S3REQUEST_SETTINGS_SUPPORTED_TYPES)
IMPLEMENT_SETTINGS_TRAITS(S3RequestSettingsTraits, REQUEST_SETTINGS_LIST, S3RequestSettings, S3RequestSetting)

/// The settings are serialized with `writeChangedBinary` (see `serialize`), including by code outside of this repository.
REQUEST_SETTINGS_LIST(ASSERT_SETTING_SUPPORTS_BINARY_SERIALIZATION, ASSERT_SETTING_SUPPORTS_BINARY_SERIALIZATION)

namespace S3
{


S3RequestSettings::S3RequestSettings() : impl(std::make_unique<S3RequestSettingsImpl>())
{
}

S3RequestSettings::S3RequestSettings(const S3RequestSettings & settings)
    : request_throttler(settings.request_throttler)
    , proxy_resolver(settings.proxy_resolver)
    , impl(std::make_unique<S3RequestSettingsImpl>(*settings.impl))
{
}

S3RequestSettings::S3RequestSettings(S3RequestSettings && settings) noexcept = default;

S3RequestSettings::S3RequestSettings(
    const Poco::Util::AbstractConfiguration & config,
    const DB::Settings & settings,
    const std::string & config_prefix,
    const std::string & setting_name_prefix,
    bool validate_settings)
    : S3RequestSettings()
{
    for (auto & field : impl->allMutable())
    {
        auto path = fmt::format("{}.{}{}", config_prefix, setting_name_prefix, field.getName());

        bool updated = S3::setValueFromConfig(config, path, field);

        /// The storage class option has two interchangeable names: `storage_class_name` (the canonical
        /// request setting) and `storage_class` (used by the BACKUP command and historical disk configs,
        /// e.g. `s3_storage_class`). Accept both so configurations are interchangeable. See issue #68551.
        if (!updated && field.getName() == "storage_class_name")
        {
            auto legacy_path = fmt::format("{}.{}storage_class", config_prefix, setting_name_prefix);
            updated = S3::setValueFromConfig(config, legacy_path, field);
        }

        if (!updated)
        {
            auto setting_name = "s3_" + field.getName();
            if (settings.has(setting_name) && settings.isChanged(setting_name))
                field.setValue(settings.get(setting_name));
        }
    }
    finishInit(settings, validate_settings);
}

S3RequestSettings::S3RequestSettings(const NamedCollection & collection, const DB::Settings & settings, bool validate_settings)
    : S3RequestSettings()
{
    auto values = impl->allMutable();
    for (auto & field : values)
    {
        auto path = field.getName();

        /// `storage_class` is an interchangeable alias for `storage_class_name` (see issue #68551).
        if (!collection.has(path) && field.getName() == "storage_class_name" && collection.has("storage_class"))
            path = "storage_class";

        if (collection.has(path))
        {
            auto which = field.getValue().getType();
            if (isInt64OrUInt64FieldType(which))
                field.setValue(collection.get<UInt64>(path));
            else if (which == Field::Types::Float64)
                field.setValue(collection.get<Float64>(path));
            else if (which == Field::Types::String)
                field.setValue(collection.get<String>(path));
            else if (which == Field::Types::Bool)
                field.setValue(collection.get<bool>(path));
            else
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected type: {}", field.getTypeName());
        }
    }
    finishInit(settings, validate_settings);
}

S3RequestSettings::~S3RequestSettings() = default;

S3REQUEST_SETTINGS_SUPPORTED_TYPES(S3RequestSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)

S3RequestSettings & S3RequestSettings::operator=(S3RequestSettings && settings) noexcept = default;

void S3RequestSettings::updateFromSettings(const DB::Settings & settings, bool if_changed, bool validate_settings)
{
    for (auto & field : impl->allMutable())
    {
        const auto setting_name = "s3_" + field.getName();
        if (settings.has(setting_name) && (!if_changed || settings.isChanged(setting_name)))
        {
            impl->set(field.getName(), settings.get(setting_name));
        }
    }

    normalizeSettings();
    if (validate_settings)
        validateUploadSettings();
}

void S3RequestSettings::updateIfChanged(const S3RequestSettings & settings)
{
    for (auto & setting : settings.impl->all())
    {
        if (setting.isValueChanged())
            impl->set(setting.getName(), setting.getValue());
    }
    auto global_context = Context::getGlobalContextInstance();
    updateDeleteObjectThrottler(global_context ? &global_context->getServerSettings() : nullptr);
}

void S3RequestSettings::updateDeleteObjectThrottler(const ServerSettings * server_settings)
{
    UInt64 max_delete_objects_per_second = ((*this)[S3RequestSetting::max_delete_objects_per_second].changed || !server_settings)
        ? (*this)[S3RequestSetting::max_delete_objects_per_second].value
        : (*server_settings)[ServerSetting::s3_max_delete_objects_per_second].value;

    if (max_delete_objects_per_second == 0)
    {
        request_throttler.delete_object_throttler.reset();
        return;
    }

    size_t chunk_size = std::max<size_t>(1, (*this)[S3RequestSetting::objects_chunk_size_to_delete].value);
    size_t auto_burst = std::clamp<size_t>(
        max_delete_objects_per_second / 5,
        std::min<size_t>(chunk_size, max_delete_objects_per_second),
        max_delete_objects_per_second);

    size_t default_burst = (server_settings
        && (*server_settings)[ServerSetting::s3_max_delete_objects_burst].changed
        && (*server_settings)[ServerSetting::s3_max_delete_objects_burst].value > 0)
        ? (*server_settings)[ServerSetting::s3_max_delete_objects_burst].value
        : auto_burst;

    size_t max_delete_objects_burst = (*this)[S3RequestSetting::max_delete_objects_burst].changed
        ? ((*this)[S3RequestSetting::max_delete_objects_burst].value > 0
            ? (*this)[S3RequestSetting::max_delete_objects_burst].value
            : auto_burst)
        : default_burst;

    if (!request_throttler.delete_object_throttler
        || request_throttler.delete_object_throttler->getMaxSpeed() != max_delete_objects_per_second
        || request_throttler.delete_object_throttler->getMaxBurst() != max_delete_objects_burst)
    {
        request_throttler.delete_object_throttler = std::make_shared<Throttler>(
            max_delete_objects_per_second,
            max_delete_objects_burst,
            ProfileEvents::S3DeleteObjectThrottlerCount,
            ProfileEvents::S3DeleteObjectThrottlerSleepMicroseconds);
    }
    request_throttler.delete_object_blocked = ProfileEvents::S3DeleteObjectThrottlerBlocked;
}

void S3RequestSettings::setByName(const String & name, const String & value)
{
    impl->set(name, value);
    normalizeSettings();
}

bool S3RequestSettings::hasChangesAffectingClient(const S3RequestSettings & settings) const
{
    return impl->hasChangesAffectingClient(*settings.impl);
}

void S3RequestSettings::validateUploadPartSizes() const
{
    /// `copyS3File` splits by min and max even when a strict size is set.
    if (!(*this)[S3RequestSetting::min_upload_part_size])
        throw Exception(
            ErrorCodes::INVALID_SETTING_VALUE,
            "Setting min_upload_part_size ({}) cannot be zero",
            ReadableSize((*this)[S3RequestSetting::min_upload_part_size].value));

    if ((*this)[S3RequestSetting::max_upload_part_size] < (*this)[S3RequestSetting::min_upload_part_size])
        throw Exception(
            ErrorCodes::INVALID_SETTING_VALUE,
            "Setting max_upload_part_size ({}) can't be less than setting min_upload_part_size ({})",
            ReadableSize((*this)[S3RequestSetting::max_upload_part_size].value), ReadableSize((*this)[S3RequestSetting::min_upload_part_size].value));

    if (!(*this)[S3RequestSetting::strict_upload_part_size])
    {
        if (!(*this)[S3RequestSetting::upload_part_size_multiply_factor])
            throw Exception(
                ErrorCodes::INVALID_SETTING_VALUE,
                "Setting upload_part_size_multiply_factor cannot be zero");

        if (!(*this)[S3RequestSetting::upload_part_size_multiply_parts_count_threshold])
            throw Exception(
                ErrorCodes::INVALID_SETTING_VALUE,
                "Setting upload_part_size_multiply_parts_count_threshold cannot be zero");
    }
}

void S3RequestSettings::validateUploadSettings()
{
    if (!(*this)[S3RequestSetting::max_part_number])
        throw Exception(
            ErrorCodes::INVALID_SETTING_VALUE,
            "Setting max_part_number cannot be zero");

    if ((*this)[S3RequestSetting::strict_upload_part_size] > (*this)[S3RequestSetting::max_upload_part_size])
        throw Exception(
            ErrorCodes::INVALID_SETTING_VALUE,
            "Setting strict_upload_part_size ({}) can't be greater than setting max_upload_part_size ({})",
            ReadableSize((*this)[S3RequestSetting::strict_upload_part_size].value),
            ReadableSize((*this)[S3RequestSetting::max_upload_part_size].value));

    validateUploadPartSizes();

    if (!(*this)[S3RequestSetting::strict_upload_part_size])
    {
        size_t maybe_overflow = 0;
        if (common::mulOverflow((*this)[S3RequestSetting::max_upload_part_size].value, (*this)[S3RequestSetting::upload_part_size_multiply_factor].value, maybe_overflow))
            throw Exception(
                            ErrorCodes::INVALID_SETTING_VALUE,
                            "Setting upload_part_size_multiply_factor is too big ({}). "
                            "Multiplication to max_upload_part_size ({}) will cause integer overflow",
                            (*this)[S3RequestSetting::upload_part_size_multiply_factor].value, ReadableSize((*this)[S3RequestSetting::max_upload_part_size].value));
    }

    NameSet storage_class_names {"STANDARD", "REDUCED_REDUNDANCY", "STANDARD_IA", "ONEZONE_IA", "INTELLIGENT_TIERING", "GLACIER_IR", "EXPRESS_ONEZONE"};
    if (!(*this)[S3RequestSetting::storage_class_name].value.empty() && !storage_class_names.contains((*this)[S3RequestSetting::storage_class_name]))
        throw Exception(
            ErrorCodes::INVALID_SETTING_VALUE,
            "Setting storage_class has invalid value {}: this storage class is not supported for ClickHouse S3 disks",
            (*this)[S3RequestSetting::storage_class_name].value);

    const auto & upload_checksum_algorithm = (*this)[S3RequestSetting::upload_checksum_algorithm].value;
    /// An empty value means "use the environment default"; any other value must name an `Algorithm`.
    if (!upload_checksum_algorithm.empty() && !S3::RequestChecksum::tryParse(upload_checksum_algorithm))
        throw Exception(
            ErrorCodes::INVALID_SETTING_VALUE,
            "Setting upload_checksum_algorithm has invalid value {} which only supports {}",
            upload_checksum_algorithm, S3::RequestChecksum::supportedAlgorithms());

    const auto & delete_checksum_algorithm = (*this)[S3RequestSetting::delete_checksum_algorithm].value;
    if (!delete_checksum_algorithm.empty() && !S3::RequestChecksum::tryParse(delete_checksum_algorithm))
        throw Exception(
            ErrorCodes::INVALID_SETTING_VALUE,
            "Setting delete_checksum_algorithm has invalid value {} which only supports {}",
            delete_checksum_algorithm, S3::RequestChecksum::supportedAlgorithms());

    /// Only the name is validated: usability depends on the client (`GCS` sends no flexible checksum at all),
    /// so the FIPS `MD5` rejection lives in `RequestChecksum::getUploadChecksumAlgorithm`.

    /// TODO: it's possible to set too small limits.
    /// We can check that max possible object size is not too small.
}

void S3RequestSettings::finishInit(const DB::Settings & settings, bool validate_settings)
{
    normalizeSettings();
    if (validate_settings)
        validateUploadSettings();

    /// NOTE: it would be better to reuse old throttlers
    /// to avoid losing token bucket state on every config reload,
    /// which could lead to exceeding limit for short time.
    /// But it is good enough unless very high `burst` values are used.
    if (UInt64 max_get_rps = (*this)[S3RequestSetting::max_get_rps].changed
        ? (*this)[S3RequestSetting::max_get_rps].value
        : settings[Setting::s3_max_get_rps])
    {
        size_t default_max_get_burst = settings[Setting::s3_max_get_burst]
            ? settings[Setting::s3_max_get_burst]
            : (Throttler::default_burst_seconds * max_get_rps);

        size_t max_get_burst = (*this)[S3RequestSetting::max_get_burst].changed
            ? (*this)[S3RequestSetting::max_get_burst].value
            : default_max_get_burst;

        request_throttler.get_throttler = std::make_shared<Throttler>(
            max_get_rps,
            max_get_burst,
            ProfileEvents::S3GetRequestThrottlerCount,
            ProfileEvents::S3GetRequestThrottlerSleepMicroseconds);
        request_throttler.get_blocked = ProfileEvents::S3GetRequestThrottlerBlocked;
    }

    if (UInt64 max_put_rps = (*this)[S3RequestSetting::max_put_rps].changed
        ? (*this)[S3RequestSetting::max_put_rps].value
        : settings[Setting::s3_max_put_rps])
    {
        size_t default_max_put_burst = settings[Setting::s3_max_put_burst]
            ? settings[Setting::s3_max_put_burst]
            : (Throttler::default_burst_seconds * max_put_rps);

        size_t max_put_burst = (*this)[S3RequestSetting::max_put_burst].changed
            ? (*this)[S3RequestSetting::max_put_burst].value
            : default_max_put_burst;

        request_throttler.put_throttler = std::make_shared<Throttler>(
            max_put_rps,
            max_put_burst,
            ProfileEvents::S3PutRequestThrottlerCount,
            ProfileEvents::S3PutRequestThrottlerSleepMicroseconds);
        request_throttler.put_blocked = ProfileEvents::S3PutRequestThrottlerBlocked;
    }

    auto global_context = Context::getGlobalContextInstance();
    updateDeleteObjectThrottler(global_context ? &global_context->getServerSettings() : nullptr);
}

void S3RequestSettings::normalizeSettings()
{
    if (!(*this)[S3RequestSetting::storage_class_name].value.empty() && (*this)[S3RequestSetting::storage_class_name].changed)
        (*this)[S3RequestSetting::storage_class_name] = Poco::toUpperInPlace((*this)[S3RequestSetting::storage_class_name].value);

    if (!(*this)[S3RequestSetting::upload_checksum_algorithm].value.empty() && (*this)[S3RequestSetting::upload_checksum_algorithm].changed)
        (*this)[S3RequestSetting::upload_checksum_algorithm] = Poco::toUpperInPlace((*this)[S3RequestSetting::upload_checksum_algorithm].value);

    if (!(*this)[S3RequestSetting::delete_checksum_algorithm].value.empty() && (*this)[S3RequestSetting::delete_checksum_algorithm].changed)
        (*this)[S3RequestSetting::delete_checksum_algorithm] = Poco::toUpperInPlace((*this)[S3RequestSetting::delete_checksum_algorithm].value);
}

void S3RequestSettings::serialize(WriteBuffer & out, ContextPtr) const
{
    impl->writeChangedBinary(out);
}

S3RequestSettings S3RequestSettings::deserialize(ReadBuffer & in, ContextPtr context)
{
    S3RequestSettings result;
    result.impl = std::make_unique<S3RequestSettingsImpl>();
    result.impl->readBinary(in);
    result.finishInit(context->getSettingsRef(), false);
    /// TODO Proxy Configuration
    return result;
}

std::map<String, String> S3RequestSettings::getSettingsRepresentation() const // STYLE_CHECK_ALLOW_STD_CONTAINERS
{
    std::map<String, String> res; // STYLE_CHECK_ALLOW_STD_CONTAINERS
    for (const auto & field : impl->all())
        res[String{field.getName()}] = field.getValueString(/* show_secrets */ true);
    return res;
}

}

}
