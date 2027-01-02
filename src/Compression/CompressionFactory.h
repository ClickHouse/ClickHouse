#pragma once

#include <Columns/IColumn_fwd.h>
#include <Core/SettingsTierType.h>
#include <Core/Types.h>
#include <DataTypes/DataTypePtr_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Common/Documentation.h>
#include <Common/IFactoryWithAliases.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <bitset>
#include <functional>
#include <memory>
#include <optional>
#include <source_location>
#include <utility>

#include <boost/noncopyable.hpp>

namespace DB
{

static constexpr auto DEFAULT_CODEC_NAME = "Default";

class ICompressionCodec;
class IDataType;
struct Settings;

using CompressionCodecPtr = std::shared_ptr<ICompressionCodec>;

using CodecNameWithLevel = std::pair<String, std::optional<int>>;

/// Properties of a codec family, declared by the codec at registration.
struct CompressionCodecFamilyProperties
{
    /// The codec is declarative: it only takes effect through the serialization that a column-level `CODEC`
    /// attaches to the column, and compresses nothing by itself (e.g. `Quantized`). Such a codec cannot be
    /// given as a string (a table-level, network or temporary files setting, a server config), because there is
    /// no column there, and cannot be applied directly to bytes, e.g. by `estimateCompressionRatio`.
    bool is_declarative = false;

    /// Whether the codec can be applied to a column of the given data type. Empty for a codec that does not
    /// interpret the values and so applies to any type (e.g. `ZSTD`). Used by `FirstApplicable` to choose among
    /// alternatives: the choice must not depend on catching the exception the creator throws for a wrong type.
    std::function<bool(const IDataType & type)> is_applicable_to_type = {};

    /// The codec encrypts the data (e.g. `AES_128_GCM_SIV`), so the codecs made by the family are `isEncryption`.
    /// It tells that a codec description may encrypt without resolving `FirstApplicable` in it for a data type.
    bool is_encryption = false;

    /// With `is_applicable_to_type`: the codec takes the width of its values from its argument, and from the data type only
    /// when there is none, e.g. `Delta(1)` compresses data of any type as values of one byte. Created without a data type it
    /// takes one byte and keeps the width in its description, so it can be used where the data type is not known.
    bool fixes_width_without_type = false;

    /// The settings that enable particular variants of the family in addition to the setting of the family itself, see
    /// `ICompressionCodec::getVariantGateSettingName`. Declared here so that `getGateSettingNames` lists them.
    Strings variant_gate_setting_names = {};
};

struct CodecValidationSettings
{
    explicit CodecValidationSettings(const Settings & settings_)
        : settings(&settings_)
    {
    }

    /// The stored pointer would dangle when constructed from a temporary.
    explicit CodecValidationSettings(Settings &&) = delete;

    /// An already accepted codec must not be re-judged by the current session, or existing tables could fail to load.
    static CodecValidationSettings trusted() { return {}; }

    /// nullptr on trusted paths (every gated / suspicious codec is accepted).
    /// Otherwise a gated codec must be enabled by its dedicated setting.
    const Settings * settings = nullptr;

private:
    CodecValidationSettings() = default;
};

/** Creates a codec object by name of compression algorithm family and parameters.
 */
class CompressionCodecFactory final : private boost::noncopyable
{
protected:
    using Creator = std::function<CompressionCodecPtr(const ASTPtr & parameters)>;
    using CreatorWithType = std::function<CompressionCodecPtr(const ASTPtr & parameters, const IDataType * column_type)>;
    using SimpleCreator = std::function<CompressionCodecPtr()>;

    using CompressionCodecsDictionary = UnorderedMapWithMemoryTracking<String, CreatorWithType>;
    using CompressionCodecsCodeDictionary = UnorderedMapWithMemoryTracking<uint8_t, CreatorWithType>;

public:
    static CompressionCodecFactory & instance();

    /// Return default codec (currently ZSTD(3))
    [[nodiscard]] CompressionCodecPtr getDefaultCodec() const;

    /// True if `codec` is the default codec: no CODEC clause (null), or a lone CODEC(Default).
    /// A compound such as CODEC(Delta, Default) would return false.
    static bool isDefaultCodec(const ASTPtr & codec);

    /// The family name and the arguments of an element of a codec chain. Throws if it is malformed.
    static std::pair<String, ASTPtr> getCodecNameAndArguments(const ASTPtr & element);

    /// The properties of the codec family `family_name`, matched case-insensitively. Throws if it is unknown.
    [[nodiscard]] const CompressionCodecFamilyProperties & getFamilyProperties(const String & family_name) const;

    /// Validate codecs AST specified by user and parses codecs description (substitute default parameters)
    ASTPtr validateCodecAndGetPreprocessedAST( /// NOLINT(modernize-use-nodiscard): often called only for its side effect
        const ASTPtr & ast, const DataTypePtr & column_type, const CodecValidationSettings & validation_settings) const;

    /// For a column whose values get their data types at insert (`Dynamic`, `JSON`), throws if `codec`, the chain as
    /// stored, has a codec applicable only to some data types. Does nothing for other column types.
    void checkCodecIsApplicableToDataTypesKnownAtInsert(const ASTPtr & codec, const IDataType & column_type) const;

    /// Validate codecs AST specified by user
    void validateCodec(const String & family_name, std::optional<int> level, const CodecValidationSettings & validation_settings) const;

    /// Validate a full codec expression given as a string, e.g. "ZSTD(3)" or "Delta, LZ4", without a column
    /// data type. This is the form stored in the codec-valued MergeTree settings (`marks_compression_codec`,
    /// `primary_key_compression_codec`, `default_compression_codec`). The suspicious-codec sanity checks do not apply to this form.
    /// With `reject_type_specific_codecs`, a codec applicable only to some data types is rejected unless `allow_suspicious_codecs` is set.
    void validateCodecString(
        const String & compression_codec, const CodecValidationSettings & validation_settings, bool reject_type_specific_codecs) const;

    /// Get codec by AST and possible column_type. Some codecs can use
    /// information about type to improve inner settings, but every codec should
    /// be able to work without information about type. Also AST can contain
    /// codec, which can be alias to current default codec, which can be changed
    /// in runtime. If `only_generic` is true, only the codecs that do not interpret the values
    /// are kept: generic compression (`isGenericCompression`) and encryption (`isEncryption`); `NONE`
    /// if nothing remains. `column_type` then only selects `FirstApplicable` alternatives and a type-dependent default.
    CompressionCodecPtr get(const ASTPtr & ast, const IDataType * column_type, CompressionCodecPtr current_default = nullptr, bool only_generic = false) const;

    /// Just wrapper for previous method.
    [[nodiscard]] CompressionCodecPtr get(const ASTPtr & ast, const DataTypePtr & column_type, CompressionCodecPtr current_default = nullptr, bool only_generic = false) const
    {
        return get(ast, column_type.get(), current_default, only_generic);
    }

    /// Get codec by method byte (no params available)
    [[nodiscard]] CompressionCodecPtr get(uint8_t byte_code) const;

    /// For backward compatibility with config settings
    [[nodiscard]] CompressionCodecPtr get(const String & family_name, std::optional<int> level) const;

    /// The argument of a codec for a level that is given as a number (in the `compression` section of the server
    /// configuration, in a setting) and not parsed from a codec expression. The literal has the type that the parser
    /// gives it, `Int64` for a negative number and `UInt64` for the others, so that a codec with negative levels,
    /// such as `MinLZ(-1)`, reads them the same way from both.
    [[nodiscard]] static ASTPtr makeLevelLiteral(int level);

    /// Get codec by name with optional params. Example: LZ4, ZSTD(3)
    [[nodiscard]] CompressionCodecPtr get(const String & compression_codec) const;

    /// Throws if any codec of the chain in `ast` is declarative (see `CompressionCodecFamilyProperties`).
    /// For a caller that applies a codec chain directly to bytes, e.g. `estimateCompressionRatio`.
    void checkCodecChainIsNotDeclarative(const ASTPtr & ast) const;

    /// True if the codec chain `ast` (a `CODEC(...)` function) has an encryption codec, including in any alternative
    /// of `FirstApplicable`, whichever data type it is selected for. So it is true if the data of at least one
    /// substream of a column with this codec may be encrypted. `Default` in the chain is not looked into.
    [[nodiscard]] bool hasEncryptionCodecInAnyAlternative(const ASTPtr & ast) const;

    /// Throws if any codec of the chain in `ast`, or the variant of it selected by its arguments, is gated by a setting
    /// that is disabled in `validation_settings`.
    /// For a caller that creates a codec chain without the full validation, e.g. `estimateCompressionRatio`.
    void checkCodecChainIsEnabled(const ASTPtr & ast, const CodecValidationSettings & validation_settings) const;

    /// Throws `SUPPORT_IS_DISABLED` if `byte_code` is the method byte of a codec family gated by a setting (experimental
    /// or beta), unless `allow_gated` is true. For compressed data received from a client or another server, whose
    /// decoder is selected by the method byte of the data: ClickHouse sends only generally available codecs.
    void checkMethodByteIsNotGated(uint8_t byte_code, bool allow_gated) const;

    /// Names of the dedicated settings gating registered codec families and their variants.
    [[nodiscard]] Strings getGateSettingNames() const;

    /// Insert codec information into MutableColumns to show in the system table
    void fillCodecDescriptions(MutableColumns & res_columns) const;

    /// The embedded documentation of every registered codec, as a (family name, documentation) pair. The
    /// description is the codec's `getDescription` and the `source` is the file where the codec was registered.
    /// Used by `system.documentation`.
    [[nodiscard]] VectorWithMemoryTracking<std::pair<String, Documentation>> getCodecDocumentations() const;

    /// Register codec with parameters and column type. The `source` is captured automatically at the call site
    /// (the codec's registration), so it points to the source file that defines the codec; do not pass it explicitly.
    /// A codec family name is matched case-insensitively, the way the `CODEC` keyword itself is, so `CODEC(zstd)`,
    /// `CODEC(ZSTD)` and `CODEC(ZStd)` all name the same codec. The spelling used at registration is the canonical
    /// name, the one `system.codecs` reports.
    void registerCompressionCodecWithType(
        const String & family_name,
        std::optional<uint8_t> byte_code,
        CreatorWithType creator,
        CompressionCodecFamilyProperties properties = {},
        std::source_location source = std::source_location::current());
    /// Register codec with parameters
    void registerCompressionCodec(
        const String & family_name,
        std::optional<uint8_t> byte_code,
        Creator creator,
        CompressionCodecFamilyProperties properties = {},
        std::source_location source = std::source_location::current());

    /// Register codec without parameters
    void registerSimpleCompressionCodec(const String & family_name, std::optional<uint8_t> byte_code, SimpleCreator creator, std::source_location source = std::source_location::current());

    [[nodiscard]] Strings getAllRegisteredNames() const;

protected:
    CompressionCodecPtr getImpl(const String & family_name, const ASTPtr & arguments, const IDataType * column_type) const;

private:
    /// The canonical (registered) spelling of a codec family name matched case-insensitively, or nullptr if no such
    /// codec family is registered.
    [[nodiscard]] const String * tryGetCanonicalFamilyName(const String & family_name) const;

    /// True if `family_name` names a registered declarative codec (see `CompressionCodecFamilyProperties`).
    [[nodiscard]] bool isDeclarativeCodec(const String & family_name) const;

    /// A declarative codec given as a string (a table-level, network or temporary files setting, a server config)
    /// has no column, so accepting it there would silently do nothing. `Default` stands for the codec that encloses
    /// a column-level `CODEC`; a codec given as a string has no such enclosing default, so it would silently resolve
    /// to the factory default instead of the table or server default selection.
    /// Throws if `family_name` names such a codec.
    void checkCodecIsNotColumnLevelOnly(const String & family_name) const;

    /// The same check for every codec of a chain parsed from a string, e.g. "Delta, Quantized('int8', 64)".
    void checkCodecChainIsNotColumnLevelOnly(const ASTPtr & ast) const;

    ASTPtr validateCodecAndGetPreprocessedASTImpl(
        const ASTPtr & ast, const DataTypePtr & column_type, const Settings * settings, bool sanity_check,
        bool reject_type_specific_codecs) const;

    /// Validates `FirstApplicable` in the codec chain `ast`: every alternative must be a valid codec by itself, and
    /// the chain resolved for every substream of `column_type` (or for no type) must pass the usual validation.
    void validateCodecWithFirstApplicable(
        const ASTPtr & ast, const DataTypePtr & column_type, const Settings * settings, bool sanity_check,
        bool reject_type_specific_codecs) const;

    /// Validates an alternative of `FirstApplicable` by itself, without a data type. With `reject_lossy`, throws if it
    /// has a lossy codec: where the data type is unknown, the combinator is selected again for the type of every column,
    /// so a lossy alternative would bypass the checks that keep lossy codecs away from a sorting key, a Map or a LowCardinality.
    void validateFirstApplicableAlternative(const ASTPtr & element, const Settings * settings, bool reject_lossy) const;

    /// Throws if the codec family, or the variant of it that `codec` is, is gated by a setting that is disabled in
    /// `settings` (nullptr: accepts every codec).
    static void checkCodecIsEnabled(const String & family_name, const ICompressionCodec & codec, const Settings * settings);

    /// Name of the gate setting: `enable_<lowercase family>_codec`.
    static String getGateSettingName(const String & family_name);

    /// Get setting tier of a codec. nullopt when the codec is ungated or the setting is obsolete (-> codec is GA)
    static std::optional<SettingsTierType> getGateTier(const String & gate_setting_name);

    CompressionCodecsDictionary family_name_with_codec;
    CompressionCodecsCodeDictionary family_code_with_codec;
    /// The family name of each method byte, and the method bytes of the families gated by a setting. See `checkMethodByteIsNotGated`.
    UnorderedMapWithMemoryTracking<uint8_t, String> family_code_with_name;
    std::bitset<256> gated_family_codes;
    /// The source file where each codec family was registered, keyed by family name. See `getCodecDocumentations`.
    UnorderedMapWithMemoryTracking<String, const char *> family_name_with_source;
    /// The properties declared by each codec family at registration, keyed by family name.
    UnorderedMapWithMemoryTracking<String, CompressionCodecFamilyProperties> family_name_with_properties;
    /// The lower-cased family name to the canonical family name, for the case-insensitive lookup.
    UnorderedMapWithMemoryTracking<String, String> lowercase_family_name_to_canonical;
    CompressionCodecPtr default_codec;

    CompressionCodecFactory();
};

/// Type-specific codecs read a compressed block as a sequence of values, so a block must not end or begin in the middle of a value.
/// Rounds the block size down to a multiple of the value size, but not below one value.
size_t roundCompressBlockSizeToWholeValues(size_t block_size, const IDataType & type);

}
