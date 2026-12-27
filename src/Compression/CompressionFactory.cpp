#include <span>
#include <Compression/CompressionCodecFirstApplicable.h>
#include <Compression/CompressionCodecMultiple.h>
#include <Compression/CompressionCodecNone.h>
#include <Compression/CompressionFactory.h>
#include <Compression/registerCompressionCodecs.h>
#include <Core/Settings.h>
#include <DataTypes/IDataType.h>
#include <IO/WriteHelpers.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/parseQuery.h>
#include <Common/Hex.h>
#include <Common/StringUtils.h>
#include <Poco/String.h>
#include <Common/typeid_cast.h>

#include <Columns/IColumn.h>

#include <algorithm>

#include "config.h"

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_CODEC;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNEXPECTED_AST_STRUCTURE;
    extern const int DATA_TYPE_CANNOT_HAVE_ARGUMENTS;
    extern const int BAD_ARGUMENTS;
    extern const int OPENSSL_ERROR;
}

namespace
{

bool hasFloatingPointCodec(const CompressionCodecPtr & codec)
{
    if (const auto * multiple = typeid_cast<const CompressionCodecMultiple *>(codec.get()))
        return std::ranges::any_of(multiple->getCodecs(), hasFloatingPointCodec);
    return codec->isFloatingPointTimeSeriesCodec();
}

}

std::pair<String, ASTPtr> CompressionCodecFactory::getCodecNameAndArguments(const ASTPtr & element)
{
    if (const auto * identifier = element->as<ASTIdentifier>())
        return {identifier->name(), nullptr};
    if (const auto * function = element->as<ASTFunction>())
        return {function->name, function->arguments};
    throw Exception(ErrorCodes::UNEXPECTED_AST_STRUCTURE, "Unexpected AST element for compression codec: {}", element->formatForErrorMessage());
}

const CompressionCodecFamilyProperties & CompressionCodecFactory::getFamilyProperties(const String & family_name) const
{
    const String * canonical_family_name = tryGetCanonicalFamilyName(family_name);
    if (!canonical_family_name)
        throw Exception(ErrorCodes::UNKNOWN_CODEC, "Unknown codec family: {}", family_name);
    return family_name_with_properties.at(*canonical_family_name);
}

CompressionCodecPtr CompressionCodecFactory::getDefaultCodec() const
{
    return default_codec;
}

bool CompressionCodecFactory::isDefaultCodec(const ASTPtr & codec)
{
    /// No CODEC(...) clause: the default codec.
    if (codec == nullptr)
        return true;
    /// CODEC(Default)
    const auto * func = codec->as<ASTFunction>();
    if (!func || func->name != "CODEC" || !func->arguments || func->arguments->children.size() != 1)
        return false;
    const auto * ident = func->arguments->children[0]->as<ASTIdentifier>();
    return ident && equalsCaseInsensitive(ident->name(), DEFAULT_CODEC_NAME);
}


ASTPtr CompressionCodecFactory::makeLevelLiteral(int level)
{
    if (level < 0)
        return make_intrusive<ASTLiteral>(static_cast<Int64>(level));
    return make_intrusive<ASTLiteral>(static_cast<UInt64>(level));
}

CompressionCodecPtr CompressionCodecFactory::get(const String & family_name, std::optional<int> level) const
{
    checkCodecIsNotColumnLevelOnly(family_name);

    if (level)
        return get(makeASTFunction("CODEC", makeASTFunction(family_name, makeLevelLiteral(*level))), {});

    auto identifier = make_intrusive<ASTIdentifier>(family_name);
    return get(makeASTFunction("CODEC", identifier), {});
}

CompressionCodecPtr CompressionCodecFactory::get(const String & compression_codec) const
{
    ParserCodec codec_parser;
    auto ast = parseQuery(codec_parser, "(" + compression_codec + ")", 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    checkCodecChainIsNotColumnLevelOnly(ast);
    /// A codec given as a string (e.g. `default_compression_codec`) has no data type, and `FirstApplicable` in it is
    /// selected again for the type of every column, where the restrictions of lossy codecs are not checked.
    if (CompressionCodecFirstApplicable::isInChain(ast))
        for (const auto & element : ast->as<const ASTFunction &>().arguments->children)
            if (CompressionCodecFirstApplicable::isFirstApplicable(element))
                validateFirstApplicableAlternative(element, /*settings=*/ nullptr, /*reject_lossy=*/ true);
    return CompressionCodecFactory::instance().get(ast, nullptr);
}

CompressionCodecPtr CompressionCodecFactory::get(
    const ASTPtr & ast, const IDataType * column_type, CompressionCodecPtr current_default, bool only_generic) const
{
    if (current_default == nullptr)
        current_default = default_codec;

    if (const auto * func = ast->as<ASTFunction>())
    {
        Codecs codecs;
        codecs.reserve(func->arguments->children.size());
        for (const auto & inner_codec_ast : func->arguments->children)
        {
            const auto [codec_family_name, codec_arguments] = getCodecNameAndArguments(inner_codec_ast);

            CompressionCodecPtr codec;
            if (equalsCaseInsensitive(codec_family_name, DEFAULT_CODEC_NAME))
            {
                codec = current_default;
                /// E.g. `default_compression_codec = 'FirstApplicable(PCO, ZSTD(3))'`: select for the data type.
                if (column_type && codec->dependsOnDataType())
                {
                    const ASTPtr default_description = codec->getFullCodecDescription();
                    codec = get(default_description, column_type);
                    /// A floating-point codec needs the values of the column, not the output of a previous codec (`ALP` refuses it).
                    if (!codecs.empty() && hasFloatingPointCodec(codec))
                    {
                        codec = get(default_description, column_type, nullptr, /*only_generic=*/ true);
                        if (codec->isNone())
                            codec = get(default_description, nullptr, nullptr, /*only_generic=*/ true);
                    }
                }
            }
            else if (CompressionCodecFirstApplicable::isFirstApplicable(inner_codec_ast))
            {
                codec = CompressionCodecFirstApplicable::create(inner_codec_ast, column_type, current_default, only_generic);
                /// No generic codec to keep for a structural substream.
                if (!codec)
                    continue;
            }
            else
                codec = getImpl(codec_family_name, codec_arguments, column_type);

            std::span<const CompressionCodecPtr> expanded_codecs(&codec, 1);

            /// `CODEC(ALP, Default)` with `default_compression_codec = 'LZ4, AES_128_GCM_SIV'` must become `ALP, LZ4, AES_128_GCM_SIV`.
            /// Not a chain within a chain.
            if (const auto * multiple = typeid_cast<const CompressionCodecMultiple *>(codec.get()))
                expanded_codecs = multiple->getCodecs();

            for (const auto & expanded_codec : expanded_codecs)
            {
                if (only_generic && !expanded_codec->isGenericCompression() && !expanded_codec->isEncryption())
                    continue;

                if (!column_type && expanded_codec->isLossyCompression())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Codec {} is lossy and can only be applied to Float32/Float64 columns (or arrays/tuples/nullables "
                        "of them); it can not be used as a marks, primary key or default compression codec, or in any "
                        "other context where the column data type is unknown",
                        codec_family_name);

                codecs.emplace_back(expanded_codec);
            }
        }

        if (codecs.size() == 1)
            return codecs.back();
        if (codecs.size() > 1)
            return std::make_shared<CompressionCodecMultiple>(std::move(codecs));
        return std::make_shared<CompressionCodecNone>();
    }

    throw Exception(ErrorCodes::UNEXPECTED_AST_STRUCTURE, "Unexpected AST structure for compression codec: {}", ast->formatForErrorMessage());
}


CompressionCodecPtr CompressionCodecFactory::get(uint8_t byte_code) const
{
    const auto family_code_and_creator = family_code_with_codec.find(byte_code);

    if (family_code_and_creator == family_code_with_codec.end())
        throw Exception(ErrorCodes::UNKNOWN_CODEC, "Unknown codec family code: {}", toString(byte_code));

    return family_code_and_creator->second({}, nullptr);
}

void CompressionCodecFactory::checkMethodByteIsNotGated(uint8_t byte_code, bool allow_gated) const
{
    if (allow_gated || !gated_family_codes.test(byte_code))
        return;

    const String & family_name = family_code_with_name.at(byte_code);
    throw Exception(
        ErrorCodes::SUPPORT_IS_DISABLED,
        "Codec {} (method byte 0x{}) is not accepted in compressed data received from a client or another server, because it is "
        "gated by the '{}' setting. You can allow it with the 'allow_experimental_codecs_in_received_data' setting",
        family_name,
        getHexUIntLowercase(byte_code),
        getGateSettingName(family_name));
}

String CompressionCodecFactory::getGateSettingName(const String & family_name)
{
    return fmt::format("enable_{}_codec", Poco::toLower(family_name));
}

std::optional<SettingsTierType> CompressionCodecFactory::getGateTier(const String & gate_setting_name)
{
    const std::optional<SettingsTierType> tier = Settings::tryGetTierOfBuiltin(gate_setting_name);
    if (tier == SettingsTierType::OBSOLETE)
        return std::nullopt;
    return tier;
}

Strings CompressionCodecFactory::getGateSettingNames() const
{
    Strings result;
    for (const auto & family : family_name_with_codec)
    {
        if (String gate_setting_name = getGateSettingName(family.first); getGateTier(gate_setting_name))
            result.push_back(std::move(gate_setting_name));
    }
    for (const auto & [_, properties] : family_name_with_properties)
    {
        for (const auto & gate_setting_name : properties.variant_gate_setting_names)
            if (getGateTier(gate_setting_name))
                result.push_back(gate_setting_name);
    }
    return result;
}

void CompressionCodecFactory::fillCodecDescriptions(MutableColumns & res_columns) const
{
    std::for_each(
        family_name_with_codec.begin(),
        family_name_with_codec.end(),
        [&](const auto &it)
        {
            const std::string &name = it.first;
            CompressionCodecPtr tmp;
            try
            {
                tmp = it.second({}, nullptr);
            }
            catch (const Exception & e)
            {
                /// Ok: the encryption codecs register a creator that throws `OPENSSL_ERROR` when the server is built
                /// without SSL support. They cannot expose a description, so skip them rather than failing the whole
                /// `system.codecs` query. Any other failure is unexpected and must propagate.
                if (e.code() == ErrorCodes::OPENSSL_ERROR)
                    return;
                throw;
            }

            const SettingsTierType tier = getGateTier(getGateSettingName(name)).value_or(SettingsTierType::PRODUCTION);

            res_columns[0]->insert(name);
            res_columns[1]->insert(tmp->getMethodByte());
            res_columns[2]->insert(tmp->isCompression());
            res_columns[3]->insert(tmp->isGenericCompression());
            res_columns[4]->insert(tmp->isEncryption());
            res_columns[5]->insert(tmp->isFloatingPointTimeSeriesCodec());
            res_columns[6]->insert(tier);
            res_columns[7]->insert(tmp->getDescription());
        }
    );
}

VectorWithMemoryTracking<std::pair<String, Documentation>> CompressionCodecFactory::getCodecDocumentations() const
{
    VectorWithMemoryTracking<std::pair<String, Documentation>> result;
    result.reserve(family_name_with_codec.size());
    for (const auto & [name, creator] : family_name_with_codec)
    {
        CompressionCodecPtr codec;
        try
        {
            codec = creator({}, nullptr);
        }
        catch (const Exception & e)
        {
            /// Ok: the encryption codecs register a creator that throws `OPENSSL_ERROR` when the server is built
            /// without SSL support. They have no documentation to expose, so skip them rather than failing the whole
            /// `system.documentation` query. Any other failure is unexpected and must propagate.
            if (e.code() == ErrorCodes::OPENSSL_ERROR)
                continue;
            throw;
        }

        Documentation documentation;
        documentation.description = codec->getDescription();
        /// The codec carries its description through `getDescription` rather than a `Documentation` object, so the
        /// source is not captured automatically; use the registration site recorded in `registerCompressionCodec*`.
        if (auto it = family_name_with_source.find(name); it != family_name_with_source.end())
            documentation.source = it->second;
        result.emplace_back(name, std::move(documentation));
    }
    return result;
}

CompressionCodecPtr CompressionCodecFactory::getImpl(const String & family_name, const ASTPtr & arguments, const IDataType * column_type) const
{
    if (equalsCaseInsensitive(family_name, "Multiple"))
        throw Exception(ErrorCodes::UNKNOWN_CODEC, "Codec Multiple cannot be specified directly");

    const String * canonical_family_name = tryGetCanonicalFamilyName(family_name);
    if (!canonical_family_name)
        throw Exception(ErrorCodes::UNKNOWN_CODEC, "Unknown codec family: {}", family_name);

    const auto family_and_creator = family_name_with_codec.find(*canonical_family_name);

    return family_and_creator->second(arguments, column_type);
}

const String * CompressionCodecFactory::tryGetCanonicalFamilyName(const String & family_name) const
{
    if (const auto exact = family_name_with_codec.find(family_name); exact != family_name_with_codec.end())
        return &exact->first;

    const auto it = lowercase_family_name_to_canonical.find(Poco::toLower(family_name));
    if (it == lowercase_family_name_to_canonical.end())
        return nullptr;
    return &it->second;
}

bool CompressionCodecFactory::isDeclarativeCodec(const String & family_name) const
{
    const String * canonical_family_name = tryGetCanonicalFamilyName(family_name);
    if (!canonical_family_name)
        return false;
    return family_name_with_properties.at(*canonical_family_name).is_declarative;
}

void CompressionCodecFactory::registerCompressionCodecWithType(
    const String & family_name,
    std::optional<uint8_t> byte_code,
    CreatorWithType creator,
    CompressionCodecFamilyProperties properties,
    std::source_location source)
{
    if (creator == nullptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "CompressionCodecFactory: "
                        "the codec family {} has been provided a null constructor", family_name);

    if (!family_name_with_codec.emplace(family_name, creator).second)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "CompressionCodecFactory: the codec family name '{}' is not unique", family_name);

    if (!lowercase_family_name_to_canonical.emplace(Poco::toLower(family_name), family_name).second)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "CompressionCodecFactory: the codec family name '{}' differs only in case from another one", family_name);

    family_name_with_source.emplace(family_name, source.file_name());
    family_name_with_properties.emplace(family_name, properties);

    if (byte_code)
    {
        if (!family_code_with_codec.emplace(*byte_code, creator).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "CompressionCodecFactory: the codec family code '{}' is not unique",
                            std::to_string(*byte_code));
        family_code_with_name.emplace(*byte_code, family_name);
        if (getGateTier(getGateSettingName(family_name)))
            gated_family_codes.set(*byte_code);
    }
}

void CompressionCodecFactory::registerCompressionCodec(
    const String & family_name,
    std::optional<uint8_t> byte_code,
    Creator creator,
    CompressionCodecFamilyProperties properties,
    std::source_location source)
{
    registerCompressionCodecWithType(family_name, byte_code, [family_name, creator](const ASTPtr & ast, const IDataType * /* data_type */)
    {
        return creator(ast);
    }, properties, source);
}

void CompressionCodecFactory::registerSimpleCompressionCodec(
    const String & family_name,
    std::optional<uint8_t> byte_code,
    SimpleCreator creator,
    std::source_location source)
{
    registerCompressionCodec(family_name, byte_code, [family_name, creator](const ASTPtr & ast)
    {
        if (ast)
            throw Exception(ErrorCodes::DATA_TYPE_CANNOT_HAVE_ARGUMENTS, "Compression codec {} cannot have arguments", family_name);
        return creator();
    }, {}, source);
}


Strings CompressionCodecFactory::getAllRegisteredNames() const
{
    Strings result;
    result.reserve(family_name_with_codec.size());
    for (const auto & pair : family_name_with_codec)
        result.push_back(pair.first);
    return result;
}


/// Defined in individual CompressionCodec*.cpp files
/// and declared in registerCompressionCodecs.h

CompressionCodecFactory::CompressionCodecFactory()
{
    registerCodecNone(*this);
    registerCodecLZ4(*this);
    registerCodecZSTD(*this);
    registerCodecLZ4HC(*this);
    registerCodecMultiple(*this);
    registerCodecDelta(*this);
    registerCodecT64(*this);
    registerCodecDoubleDelta(*this);
    registerCodecGorilla(*this);
    registerCodecEncrypted(*this);
    registerCodecFPC(*this);
    registerCodecGCD(*this);
    registerCodecALP(*this);
    registerCodecQuantized(*this);
#if USE_SZ3
    registerCodecSZ3(*this);
#endif
    registerCodecZXC(*this);
    registerCodecGDeflate(*this);
#if USE_PCO
    registerCodecPco(*this);
#endif
    registerCodecWallaby(*this);
    registerCodecMinLZ(*this);
#if USE_MISA77
    registerCodecMISA77(*this);
#endif

    default_codec = get("ZSTD", 3);
}

CompressionCodecFactory & CompressionCodecFactory::instance()
{
    static CompressionCodecFactory ret;
    return ret;
}

size_t roundCompressBlockSizeToWholeValues(size_t block_size, const IDataType & type)
{
    if (!type.isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion())
        return block_size;
    const size_t value_size = type.getSizeOfValueInMemory();
    return std::max(value_size, block_size - block_size % value_size);
}

}
