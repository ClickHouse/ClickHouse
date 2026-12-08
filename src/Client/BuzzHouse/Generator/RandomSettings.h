#pragma once

#include "config.h"

#if USE_BUZZHOUSE

#include <Client/BuzzHouse/AST/SQLProtoStr.h>
#include <Client/BuzzHouse/Generator/FuzzConfig.h>
#include <Client/BuzzHouse/Generator/RandomGenerator.h>
#include <Client/BuzzHouse/Generator/SQLTypes.h>

#include <cstdint>
#include <functional>
#include <thread>

namespace BuzzHouse
{

extern const std::unordered_set<String> blockSizes;

const auto trueOrFalse = [](RandomGenerator & rg, FuzzConfig &) { return rg.nextBool() ? "1" : "0"; };

const auto zeroOneTwo = [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 2)); };

const auto zeroToThree = [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, 3)); };

const auto probRange = [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 0.0, 1.0)); };

const auto probRangeNoZero
    = [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<double>(0.2, 0.2, 0.001, 0.999)); };

const auto highRange = [](RandomGenerator & rg, FuzzConfig &)
{
    const auto val = rg.randomInt<uint32_t>(0, 25);
    return std::to_string(val == UINT32_C(0) ? UINT32_C(0) : (UINT32_C(1) << (val - UINT32_C(1))));
};

/// Like highRange but never produces 0 — for NonZeroUInt64 settings
const auto highRangeNonZero = [](RandomGenerator & rg, FuzzConfig &)
{
    const auto val = rg.randomInt<uint32_t>(1, 25);
    return std::to_string(UINT32_C(1) << (val - UINT32_C(1)));
};

const auto columnsRange
    = [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, UINT32_C(10))); };

const auto rowsRange
    = [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, UINT32_C(8192))); };

/// Like rowsRange but never produces 0 — for NonZeroUInt64 settings
const auto rowsRangeNonZero
    = [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, UINT32_C(8192))); };

const auto bytesRange = [](RandomGenerator & rg, FuzzConfig &)
{ return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 0, UINT32_C(10) * UINT32_C(1024) * UINT32_C(1024))); };

/// Like bytesRange but never produces 0 — for NonZeroUInt64 settings
const auto bytesRangeNonZero = [](RandomGenerator & rg, FuzzConfig &)
{ return std::to_string(rg.thresholdGenerator<uint64_t>(0.2, 0.2, 1, UINT32_C(10) * UINT32_C(1024) * UINT32_C(1024))); };

const auto threadSetting = CHSetting(
    [](RandomGenerator & rg, FuzzConfig &) { return std::to_string(rg.randomInt<uint32_t>(0, std::thread::hardware_concurrency())); },
    {"0", "1", "2", std::to_string(std::thread::hardware_concurrency())},
    false);

const auto inline probRangeSetting = CHSetting(probRange, {"0", "0.001", "0.01", "0.1", "0.5", "0.9", "0.99", "0.999", "1.0"}, false);

const auto inline probRangeNoZeroSetting = CHSetting(probRangeNoZero, {"0.001", "0.01", "0.1", "0.5", "0.9", "0.99", "0.999"}, false);

const auto inline trueOrFalseSetting = CHSetting(trueOrFalse, {"0", "1"}, false);

const auto inline trueOrFalseSettingNoOracle = CHSetting(trueOrFalse, {}, false);

extern std::unordered_map<String, CHSetting> hotSettings;

extern std::unordered_map<String, CHSetting> serverSettings;

extern std::unordered_map<String, CHSetting> performanceSettings;

extern std::unordered_map<String, CHSetting> queryOracleSettings;

extern std::unordered_map<String, CHSetting> formatSettings;

extern std::unordered_map<String, CHSetting> allDatabaseSettings;

extern std::unordered_map<String, CHSetting> replicatedDatabaseSettings;

extern std::unordered_map<String, CHSetting> dataLakeCatalogSettings;

extern std::unordered_map<TableEngineValues, std::unordered_map<String, CHSetting>> allTableSettings;

/// `allTableSettings` without the settings that break result oracles
extern std::unordered_map<TableEngineValues, std::unordered_map<String, CHSetting>> oracleTableSettings;

extern std::unordered_map<TableEngineValues, std::unordered_map<String, CHSetting>> allColumnSettings;

extern std::unordered_map<String, CHSetting> backupSettings;

extern std::unordered_map<String, CHSetting> restoreSettings;

extern std::unordered_map<String, CHSetting> projectionSettings;

extern std::unordered_map<String, CHSetting> refreshSettings;

extern std::unique_ptr<SQLType> size_tp;

extern std::unique_ptr<SQLType> null_tp;

extern std::unique_ptr<SQLType> string_tp;

extern std::unique_ptr<SQLType> uint8_tp;

extern std::vector<SystemTable> systemTables;

extern std::unordered_map<DictionaryLayouts, std::unordered_map<String, CHSetting>> allDictionaryLayoutSettings;

String settingCombinations(RandomGenerator & rg, DB::Strings && choices);
String formatFirstApplicable(RandomGenerator & rg, bool bad_args = false);
/// With `bad_args`, codec arguments are sometimes out of range: only where a rejected codec costs one query
String generateNextCodecString(RandomGenerator & rg, bool bad_args = false);
/// `lossy` allows `SZ3` and `Quantized`, whose values a merge may change; exact-content oracles need it off
String generateNextCodecStringForType(RandomGenerator & rg, const SQLType * tp, bool lossy);
String getNextIcebergTimestamp(RandomGenerator & rg, FuzzConfig & fc);
String getNextIcebergExpireTimestamp(RandomGenerator & rg, FuzzConfig & fc);
void loadFuzzerServerSettings(const FuzzConfig & fc);
void loadFuzzerTableSettings(const FuzzConfig & fc, bool has_cloud_features);
void loadSystemTables(FuzzConfig & fc);

}

#endif
