/**
 * This file contains a part of CompressionCodecFactory methods definitions and
 * is needed only because they have dependencies on DataTypes.
 * They are not useful for fuzzers, so we leave them in other translation unit.
 */

#include <Compression/CompressionFactory.h>

#include <Compression/CompressionCodecFirstApplicable.h>
#include <Compression/ICompressionCodec.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/parseQuery.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNested.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/TypeTree.h>
#include <Common/Exception.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Settings.h>

#include <limits>


namespace DB
{

namespace ErrorCodes
{
extern const int UNEXPECTED_AST_STRUCTURE;
extern const int UNKNOWN_CODEC;
extern const int BAD_ARGUMENTS;
extern const int LOGICAL_ERROR;
}

namespace Setting
{
extern const SettingsBool allow_suspicious_codecs;
}


void CompressionCodecFactory::checkCodecIsNotColumnLevelOnly(const String & family_name) const
{
    if (equalsCaseInsensitive(family_name, DEFAULT_CODEC_NAME) || isDeclarativeCodec(family_name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Codec {} can only be specified in the column definition", family_name);
}

namespace
{

bool isCodecCombinator(const String & name)
{
    return equalsCaseInsensitive(name, FIRST_APPLICABLE_CODEC_NAME) || equalsCaseInsensitive(name, "Multiple");
}

/// Calls `check` with the family name and the arguments (nullptr if none) of every codec in the list of codecs
/// `codecs`, including the alternatives of `FirstApplicable` and the codecs of `Multiple`.
template <typename Check>
void forEachCodecInList(const ASTs & codecs, Check && check)
{
    for (const auto & inner_codec_ast : codecs)
    {
        if (const auto * identifier = inner_codec_ast->as<ASTIdentifier>())
            check(identifier->name(), ASTPtr{});
        else if (const auto * inner_func = inner_codec_ast->as<ASTFunction>())
        {
            if (isCodecCombinator(inner_func->name) && inner_func->arguments)
                forEachCodecInList(inner_func->arguments->children, check);
            else
                check(inner_func->name, inner_func->arguments);
        }
    }
}

/// Calls `check` with the family name and the arguments (nullptr if none) of every codec of the chain in `ast`.
template <typename Check>
void forEachCodecInChain(const ASTPtr & ast, Check && check)
{
    const auto * func = ast->as<ASTFunction>();
    if (!func || !func->arguments)
        return;

    forEachCodecInList(func->arguments->children, check);
}

/// Calls `check` with the family name of every codec of the chain in `ast`.
template <typename Check>
void forEachCodecFamilyNameInChain(const ASTPtr & ast, Check && check)
{
    forEachCodecInChain(ast, [&](const String & family_name, const ASTPtr &) { check(family_name); });
}

}

void CompressionCodecFactory::checkCodecChainIsNotColumnLevelOnly(const ASTPtr & ast) const
{
    forEachCodecFamilyNameInChain(ast, [this](const String & family_name) { checkCodecIsNotColumnLevelOnly(family_name); });
}

void CompressionCodecFactory::checkCodecChainIsNotDeclarative(const ASTPtr & ast) const
{
    forEachCodecFamilyNameInChain(ast, [this](const String & family_name)
    {
        if (isDeclarativeCodec(family_name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Codec {} can only be specified in the column definition", family_name);
    });
}

void CompressionCodecFactory::checkCodecChainIsEnabled(const ASTPtr & ast, const CodecValidationSettings & validation_settings) const
{
    if (!validation_settings.settings)
        return;

    forEachCodecInChain(ast, [&](const String & family_name, const ASTPtr & arguments)
    {
        /// `Default` is an alias of the codec from the server configuration, not a codec family with a setting.
        if (equalsCaseInsensitive(family_name, DEFAULT_CODEC_NAME))
            return;

        /// The arguments decide if the codec is a variant with a setting of its own, e.g. `T64('bit_mask')`, so the
        /// codec is created, without a data type: the settings that gate a codec do not depend on it.
        checkCodecIsEnabled(family_name, *getImpl(family_name, arguments, nullptr), validation_settings.settings);
    });
}

void CompressionCodecFactory::validateCodec(
    const String & family_name, std::optional<int> level, const CodecValidationSettings & validation_settings) const
{
    if (family_name.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Compression codec name cannot be empty");

    checkCodecIsNotColumnLevelOnly(family_name);

    if (level)
    {
        validateCodecAndGetPreprocessedAST(
            makeASTFunction("CODEC", makeASTFunction(family_name, makeLevelLiteral(*level))), {}, validation_settings);
    }
    else
    {
        auto identifier = make_intrusive<ASTIdentifier>(family_name);
        validateCodecAndGetPreprocessedAST(makeASTFunction("CODEC", identifier), {}, validation_settings);
    }
}

void CompressionCodecFactory::validateCodecString(
    const String & compression_codec, const CodecValidationSettings & validation_settings, bool reject_type_specific_codecs,
    bool reject_codecs_requiring_column_type) const
{
    ParserCodec codec_parser;
    auto ast = parseQuery(codec_parser, "(" + compression_codec + ")", 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    checkCodecChainIsNotColumnLevelOnly(ast);

    validateCodecAndGetPreprocessedASTImpl(
        ast, {}, validation_settings.settings, /*sanity_check=*/ false, reject_type_specific_codecs, reject_codecs_requiring_column_type);
}

namespace
{

bool innerDataTypeIsFloat(const DataTypePtr & type)
{
    if (isFloat(type))
        return true;
    if (const DataTypeNullable * type_nullable = typeid_cast<const DataTypeNullable *>(type.get()))
        return innerDataTypeIsFloat(type_nullable->getNestedType());
    if (const DataTypeArray * type_array = typeid_cast<const DataTypeArray *>(type.get()))
        return innerDataTypeIsFloat(type_array->getNestedType());
    if (const DataTypeTuple * type_tuple = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        for (const auto & subtype : type_tuple->getElements())
            if (innerDataTypeIsFloat(subtype))
                return true;
        return false;
    }
    return false;
}

/// Whether a value of the type contains, or may contain, a `Map`. All the statically nested types are traversed
/// (including the alternatives of a `Variant`), and a type with dynamic subcolumns (`Dynamic`, `JSON`) may hold a
/// `Map` whose streams become known only at insertion time, after the metadata has been validated.
bool typeContainsMap(const DataTypePtr & type)
{
    if (typeid_cast<const DataTypeMap *>(type.get()))
        return true;
    if (type->hasDynamicSubcolumnsData())
        return true;
    const size_t num_children = type->getNumberOfChildren();
    for (size_t i = 0; i < num_children; ++i)
        if (typeContainsMap(type->getChild(i)))
            return true;
    return false;
}

/// Whether the values of the type get their data types at insert (`Dynamic`, `JSON`), after the codec is validated.
bool typeHasDataTypesKnownAtInsert(const IDataType & type)
{
    return anyInTypeTree(type, [](const IDataType & t) { return isDynamic(t) || isObject(t); });
}

}

void CompressionCodecFactory::checkCodecIsApplicableToDataTypesKnownAtInsert(const ASTPtr & codec, const IDataType & column_type) const
{
    if (!typeHasDataTypesKnownAtInsert(column_type))
        return;

    /// At insert, the codec of the column is created from `codec`, the chain as stored, for each of those data types.
    for (const auto & element : codec->as<const ASTFunction &>().arguments->children)
    {
        /// `FirstApplicable` selects an alternative for each data type, and `Default` is resolved for it.
        if (CompressionCodecFirstApplicable::isFirstApplicable(element))
            continue;
        const auto [name, arguments] = CompressionCodecFactory::getCodecNameAndArguments(element);
        if (equalsCaseInsensitive(name, DEFAULT_CODEC_NAME))
            continue;
        const auto & properties = getFamilyProperties(name);
        const bool with_width = properties.fixes_width_without_type && arguments && !arguments->children.empty();
        if (properties.is_applicable_to_type && !with_width)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Codec {} is applicable only to some data types, so it cannot be used for a column of type {}, whose values "
                "get their data types at insert. Use it inside {} to apply it only to the data types it supports, e.g. "
                "{}({}, ZSTD). (Note: you can enable setting 'allow_suspicious_codecs' to skip this check).",
                name, column_type.getName(), FIRST_APPLICABLE_CODEC_NAME, FIRST_APPLICABLE_CODEC_NAME, name);
    }
}

void CompressionCodecFactory::checkCodecIsEnabled(const String & family_name, const ICompressionCodec & codec, const Settings * settings)
{
    if (!settings)
        return;

    /// `codec_name` is what the setting gates: the family, or a variant of it written with its arguments.
    auto check_gate = [&](const String & gate_setting_name, const String & codec_name)
    {
        const std::optional<SettingsTierType> tier = getGateTier(gate_setting_name);
        if (!tier || settings->get(gate_setting_name).safeGet<bool>())
            return;

        std::string_view reason;
        /// `getGateTier` maps OBSOLETE to nullopt (the codec is GA). Included for switch exhaustiveness.
        switch (*tier)
        {
            case SettingsTierType::EXPERIMENTAL: reason = "is experimental and not meant to be used in production"; break;
            case SettingsTierType::BETA: reason = "is in beta and not yet recommended for production use"; break;
            case SettingsTierType::PRODUCTION:
            case SettingsTierType::PRIVATE_PREVIEW:
            case SettingsTierType::OBSOLETE: reason = "is disabled"; break;
        }
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Codec {} {}. You can enable it with the '{}' setting",
            codec_name,
            reason,
            gate_setting_name);
    };

    check_gate(getGateSettingName(family_name), family_name);

    if (const std::string_view variant_gate_setting_name = codec.getVariantGateSettingName(); !variant_gate_setting_name.empty())
        check_gate(String(variant_gate_setting_name), codec.getCodecDescription()->formatForErrorMessage());
}

void CompressionCodecFactory::validateFirstApplicableAlternative(const ASTPtr & element, const Settings * settings, bool reject_lossy) const
{
    const auto [name, arguments] = getCodecNameAndArguments(element);

    if (isCodecCombinator(name))
    {
        if (!arguments || arguments->children.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Codec {} requires at least one codec as an argument", name);
        for (const auto & codec : arguments->children)
            validateFirstApplicableAlternative(codec, settings, reject_lossy);
        return;
    }

    if (equalsCaseInsensitive(name, DEFAULT_CODEC_NAME))
    {
        if (arguments)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "{} codec cannot have any arguments, it's just an alias for codec specified in config.xml", DEFAULT_CODEC_NAME);
        return;
    }

    if (isDeclarativeCodec(name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Codec {} cannot be used inside {}", name, FIRST_APPLICABLE_CODEC_NAME);

    /// Only the codec name, its arguments and its gate setting. The checks that depend on the data type, or on the
    /// other codecs of a chain, apply to the chains resolved for the data types.
    const CompressionCodecPtr codec = getImpl(name, arguments, nullptr);
    checkCodecIsEnabled(name, *codec, settings);

    if (reject_lossy && codec->isLossyCompression())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Codec {} is lossy and cannot be an alternative of {} where the data type is unknown, e.g. as a default or "
            "TTL recompression codec, or for a column with dynamic subcolumns (Dynamic, JSON): it would be selected for the type of every column, including the ones where lossy "
            "compression is not allowed (a sorting key, the keys of a Map or a LowCardinality dictionary)",
            name, FIRST_APPLICABLE_CODEC_NAME);
}

void CompressionCodecFactory::validateCodecWithFirstApplicable(
    const ASTPtr & ast, const DataTypePtr & column_type, const Settings * settings, bool sanity_check,
    bool reject_type_specific_codecs, bool reject_codecs_requiring_column_type) const
{
    /// The combinator itself is validated as an alternative, so that all of its alternatives are.
    for (const auto & element : ast->as<const ASTFunction &>().arguments->children)
    {
        /// The streams of the dynamic subcolumns (of `Dynamic` or `JSON`) and their types become known only at
        /// insertion time, after this validation, and may include a `Map` or a sorting key: the same as without a type.
        if (CompressionCodecFirstApplicable::isFirstApplicable(element))
            validateFirstApplicableAlternative(element, settings, /*reject_lossy=*/ !column_type || column_type->hasDynamicSubcolumns());
    }

    if (!column_type)
    {
        validateCodecAndGetPreprocessedASTImpl(
            CompressionCodecFirstApplicable::resolveInChain(ast, nullptr), {}, settings, sanity_check, reject_type_specific_codecs,
            reject_codecs_requiring_column_type);
        return;
    }

    /// Every substream is compressed with the chain resolved for its own data type.
    bool has_substreams = false;
    ISerialization::StreamCallback callback = [&](const auto & substream_path)
    {
        if (!ISerialization::isSpecialCompressionAllowed(substream_path))
            return;
        has_substreams = true;

        const auto & substream_type = substream_path.back().data.type;
        const ASTPtr resolved = CompressionCodecFirstApplicable::resolveInChain(ast, substream_type.get());
        validateCodecAndGetPreprocessedASTImpl(
            resolved, substream_type, settings, sanity_check, reject_type_specific_codecs, reject_codecs_requiring_column_type);

        /// See the same check in `validateCodecAndGetPreprocessedASTImpl`, which does not see the whole column here.
        if (typeContainsMap(column_type) && get(resolved, substream_type.get())->isLossyCompression())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Codec {} selects a lossy codec, which cannot be applied to a column of type {} because it contains (or may contain) a Map, "
                "whose keys would be corrupted by lossy compression",
                ast->formatForErrorMessage(), column_type->getName());
    };
    column_type->getDefaultSerialization()->enumerateStreams(callback, column_type);

    if (!has_substreams)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find any substream with data type for type {}. It's a bug", column_type->getName());
}

ASTPtr CompressionCodecFactory::validateCodecAndGetPreprocessedAST(
    const ASTPtr & ast, const DataTypePtr & column_type, const CodecValidationSettings & validation_settings) const
{
    const Settings * settings = validation_settings.settings;
    const bool sanity_check = settings && !(*settings)[Setting::allow_suspicious_codecs];
    ASTPtr result = validateCodecAndGetPreprocessedASTImpl(
        ast, column_type, settings, sanity_check, /*reject_type_specific_codecs=*/ !column_type,
        /*reject_codecs_requiring_column_type=*/ settings != nullptr);
    if (column_type && sanity_check)
        checkCodecIsApplicableToDataTypesKnownAtInsert(result, *column_type);
    return result;
}

ASTPtr CompressionCodecFactory::validateCodecAndGetPreprocessedASTImpl(
    const ASTPtr & ast, const DataTypePtr & column_type, const Settings * settings, bool sanity_check,
    bool reject_type_specific_codecs, bool reject_codecs_requiring_column_type) const
{
    /// `FirstApplicable` is kept as written, to be resolved for the data type of every substream when compressing,
    /// so that it follows a change of the type of the column.
    if (CompressionCodecFirstApplicable::isInChain(ast))
    {
        validateCodecWithFirstApplicable(
            ast, column_type, settings, sanity_check, reject_type_specific_codecs, reject_codecs_requiring_column_type);
        return ast;
    }

    if (const auto * func = ast->as<ASTFunction>())
    {
        ASTPtr codecs_descriptions = make_intrusive<ASTExpressionList>();

        /// A codec that depends on the data type resolves differently per substream, and every
        /// substream is compressed with its own chain, so there is one chain per substream.
        size_t num_substreams = 0;
        if (column_type)
        {
            ISerialization::StreamCallback count_callback = [&](const auto & substream_path)
            {
                if (ISerialization::isSpecialCompressionAllowed(substream_path))
                    ++num_substreams;
            };
            column_type->getDefaultSerialization()->enumerateStreams(count_callback, column_type);
        }
        /// A codec resolved without a data type is one chain, and so is a type whose substreams all
        /// refuse a special codec.
        VectorWithMemoryTracking<Codecs> codec_chains(num_substreams ? num_substreams : 1);

        bool with_compression_codec = false;
        bool with_none_codec = false;
        std::optional<size_t> first_generic_compression_codec_pos;
        std::optional<size_t> first_delta_codec_pos;
        std::optional<size_t> last_floating_point_time_series_codec_pos;
        SetWithMemoryTracking<size_t> encryption_codecs_pos;

        bool can_substitute_codec_arguments = true;
        for (size_t i = 0, size = func->arguments->children.size(); i < size; ++i)
        {
            const ASTPtr & inner_codec_ast = func->arguments->children[i];
            String codec_family_name;
            ASTPtr codec_arguments;
            if (const auto * family_name = inner_codec_ast->as<ASTIdentifier>())
            {
                codec_family_name = family_name->name();
                codec_arguments = {};
            }
            else if (const auto * ast_func = inner_codec_ast->as<ASTFunction>())
            {
                codec_family_name = ast_func->name;
                codec_arguments = ast_func->arguments;
            }
            else
                throw Exception(ErrorCodes::UNEXPECTED_AST_STRUCTURE, "Unexpected AST element for compression codec");

            /// Default codec replaced with current default codec which may depend on different
            /// settings (and properties of data) in runtime.
            CompressionCodecPtr result_codec;
            if (equalsCaseInsensitive(codec_family_name, DEFAULT_CODEC_NAME))
            {
                if (codec_arguments != nullptr)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "{} codec cannot have any arguments, it's just an alias for codec specified in config.xml", DEFAULT_CODEC_NAME);

                result_codec = default_codec;
                codecs_descriptions->children.emplace_back(make_intrusive<ASTIdentifier>(DEFAULT_CODEC_NAME));
            }
            else
            {
                if (column_type)
                {
                    CompressionCodecPtr prev_codec;
                    size_t substream_index = 0;
                    ISerialization::StreamCallback callback = [&](const auto & substream_path)
                    {
                        chassert(!substream_path.empty());
                        if (ISerialization::isSpecialCompressionAllowed(substream_path))
                        {
                            const auto & last_type = substream_path.back().data.type;
                            result_codec = getImpl(codec_family_name, codec_arguments, last_type.get());

                            /// Enumeration order is the same for every codec of the chain, so the
                            /// index identifies the substream.
                            if (substream_index < codec_chains.size())
                                codec_chains[substream_index].push_back(result_codec);
                            ++substream_index;

                            /// Case for column Tuple, which compressed with codec which depends on data type, like Delta.
                            /// We cannot substitute parameters for such codecs.
                            if (prev_codec && prev_codec->getHash() != result_codec->getHash())
                                can_substitute_codec_arguments = false;
                            prev_codec = result_codec;
                        }
                    };

                    auto serialization = column_type->getDefaultSerialization();
                    serialization->enumerateStreams(callback, column_type);

                    if (!result_codec)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find any substream with data type for type {}. It's a bug", column_type->getName());
                }
                else
                {
                    result_codec = getImpl(codec_family_name, codec_arguments, nullptr);
                }

                checkCodecIsEnabled(codec_family_name, *result_codec, settings);

                /// Lossy codecs must not be applied to Map columns: a Map exposes its keys as a substream
                /// (a float key would be accepted by a float-only codec like SZ3), and lossily compressing
                /// the keys would round them on disk and break lookups, grouping and ordering. SZ3 (the only
                /// lossy codec) is documented for Float*/Array(Float*) columns only, so reject Map entirely.
                if (result_codec->isLossyCompression() && column_type && typeContainsMap(column_type))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Codec {} is lossy and cannot be applied to a column of type {} because it contains (or may contain) a Map, "
                        "whose keys would be corrupted by lossy compression",
                        codec_family_name, column_type->getName());

                /// Lossy codecs (e.g. SZ3) reinterpret the raw bytes as floating-point values, so they can only
                /// be applied to a known floating-point column. The marks, primary key, default and TTL
                /// recompression codec settings all validate with a null data type; reject a lossy codec here so
                /// the misconfiguration is reported when the metadata is created, instead of being accepted and
                /// then failing later in a background merge or part write.
                /// This is a sanity check, so it is not enforced when `allow_suspicious_codecs` is set, nor on the
                /// metadata-load path (`ATTACH`), where `sanity_check` is disabled so that a table stored on an
                /// earlier version does not become unloadable after an upgrade.
                if (sanity_check && result_codec->isLossyCompression() && !column_type)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Codec {} is lossy and can only be applied to Float32/Float64 columns (or arrays/tuples/"
                        "nullables of them); it cannot be used as a marks, primary key, default or TTL recompression "
                        "codec, or in any other context where the column data type is unknown",
                        codec_family_name);

                /// A codec that needs the column type to compress (e.g. `PCO`, `T64`) cannot be used where the codec is
                /// resolved without one: the marks, primary key, default and TTL recompression codecs.
                if (!column_type && reject_codecs_requiring_column_type && result_codec->requiresColumnTypeToCompress())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Codec {} requires the column type to compress, so it cannot be used where the column data type is "
                        "unknown: as a marks, primary key, default or TTL recompression codec. Use it inside {} to apply it "
                        "only to the data types it supports, e.g. {}({}, ZSTD)",
                        codec_family_name, FIRST_APPLICABLE_CODEC_NAME, FIRST_APPLICABLE_CODEC_NAME, codec_family_name);

                /// Without a data type, the codec is created again for the data type of every column. A lossy codec has
                /// its own rejection, which `allow_suspicious_codecs` does not lift.
                if (!column_type && reject_type_specific_codecs && !result_codec->isLossyCompression() && settings
                    && !(*settings)[Setting::allow_suspicious_codecs])
                {
                    const auto & properties = getFamilyProperties(codec_family_name);
                    if (properties.is_applicable_to_type && !properties.fixes_width_without_type)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Codec {} is applicable only to some data types, so it cannot be used where the column data type "
                            "is unknown: as a default or TTL recompression codec. Use it inside {} to apply it only to the "
                            "data types it supports, e.g. {}({}, ZSTD). "
                            "(Note: you can enable setting 'allow_suspicious_codecs' to skip this check).",
                            codec_family_name, FIRST_APPLICABLE_CODEC_NAME, FIRST_APPLICABLE_CODEC_NAME, codec_family_name);
                }

                codecs_descriptions->children.emplace_back(result_codec->getCodecDescription());
            }

            /// A codec that was not resolved per substream is the same one for all of them.
            for (auto & chain : codec_chains)
                if (chain.size() == i)
                    chain.push_back(result_codec);

            with_compression_codec |= result_codec->isCompression();
            with_none_codec |= result_codec->isNone();

            if (result_codec->isGenericCompression() && !first_generic_compression_codec_pos.has_value())
                first_generic_compression_codec_pos = i;

            if (result_codec->isDeltaCompression() && !first_delta_codec_pos.has_value())
                first_delta_codec_pos = i;

            if (result_codec->isFloatingPointTimeSeriesCodec())
                last_floating_point_time_series_codec_pos = i;

            if (result_codec->isEncryption())
                encryption_codecs_pos.insert(i);
        }

        String codec_description = codecs_descriptions->formatWithSecretsOneLine();

        if (sanity_check)
        {
            /// CompressionCodecMultiple stores the number of codecs in a single byte, so a longer chain
            /// describes a part that cannot be read back. Being a sanity check, this is not enforced on
            /// the metadata-load path, where an already stored table must stay loadable.
            if (codecs_descriptions->children.size() > std::numeric_limits<UInt8>::max())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Too many codecs in the codec chain: {}. The number of codecs is stored in one byte, "
                    "so at most {} are supported.",
                    codecs_descriptions->children.size(), static_cast<size_t>(std::numeric_limits<UInt8>::max()));

            /// A codec never reserves less than its input, so a reserve below the input means the
            /// UInt32 compounding wrapped. One byte is the weakest block there is: a chain that
            /// wraps on it cannot compress a block of any size.
            for (const auto & chain : codec_chains)
            {
                UInt32 reserve_size = 1;
                for (size_t i = 0; i < chain.size(); ++i)
                {
                    const UInt32 next_reserve_size = chain[i]->getCompressedReserveSize(reserve_size);
                    if (next_reserve_size < reserve_size)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Too many codecs in the codec chain: {}. The size they reserve for compressing a block "
                            "overflows 4 GiB at codec {} ({}), so no block could be compressed. Use fewer codecs.",
                            chain.size(), i + 1, chain[i]->getCodecDescription()->formatForErrorMessage());
                    reserve_size = next_reserve_size;
                }
            }

            if (codecs_descriptions->children.size() > 1 && with_none_codec)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "It does not make sense to have codec NONE along with other compression codecs: {}. "
                    "(Note: you can enable setting 'allow_suspicious_codecs' to skip this check).",
                    codec_description);

            /// Allow to explicitly specify single NONE codec if user don't want any compression.
            /// But applying other transformations solely without compression (e.g. Delta) does not make sense.
            /// It's okay to apply encryption codecs solely without anything else.
            if (!with_compression_codec && !with_none_codec && encryption_codecs_pos.size() != codecs_descriptions->children.size())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Compression codec {} does not compress anything. "
                    "You may want to add generic compression algorithm after other transformations, like: {}, LZ4. "
                    "(Note: you can enable setting 'allow_suspicious_codecs' to skip this check).",
                    codec_description, codec_description);

            /// It does not make sense to apply any non-encryption codecs after encryption one.
            if (!encryption_codecs_pos.empty() &&
                *encryption_codecs_pos.begin() != codecs_descriptions->children.size() - encryption_codecs_pos.size())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The combination of compression codecs {} is meaningless, "
                    "because it does not make sense to apply any non-post-processing codecs after "
                    "post-processing ones. (Note: you can enable setting 'allow_suspicious_codecs' "
                    "to skip this check).", codec_description);

            /// Floating-point time series codecs are not supposed to compress non-floating-point data
            if (last_floating_point_time_series_codec_pos.has_value()
                    && column_type && !innerDataTypeIsFloat(column_type))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The combination of compression codecs {} is meaningless,"
                    " because it does not make sense to apply a floating-point time series codec to non-floating-point columns"
                    " (Note: you can enable setting 'allow_suspicious_codecs' to skip this check).", codec_description);

            /// Floating-point time series codecs usually do implicit delta compression (or something equivalent), and makes no sense to run
            /// delta compression manually.
            if (first_delta_codec_pos.has_value() && last_floating_point_time_series_codec_pos.has_value()
                && (*first_delta_codec_pos < *last_floating_point_time_series_codec_pos))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The combination of compression codecs {} is meaningless,"
                    " because floating point time series codecs do delta compression implicitly by themselves."
                    " (Note: you can enable setting 'allow_suspicious_codecs' to skip this check).", codec_description);

            /// It does not make sense to apply any transformations after generic compression algorithm
            /// So, generic compression can be only one and only at the end.
            if (first_generic_compression_codec_pos &&
                *first_generic_compression_codec_pos != codecs_descriptions->children.size() - 1 - encryption_codecs_pos.size())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The combination of compression codecs {} is meaningless, "
                    "because it does not make sense to apply any transformations after generic "
                    "compression algorithm. (Note: you can enable setting 'allow_suspicious_codecs' "
                    "to skip this check).", codec_description);

        }

        /// For columns with nested types like Tuple(UInt32, UInt64) we
        /// obviously cannot substitute parameters for codecs which depend on
        /// data type, because for the first column Delta(4) is suitable and
        /// Delta(8) for the second. So we should leave codec description as is
        /// and deduce them in get method for each subtype separately. For all
        /// other types it's better to substitute parameters, for better
        /// readability and backward compatibility.
        if (can_substitute_codec_arguments)
        {
            boost::intrusive_ptr<ASTFunction> result = make_intrusive<ASTFunction>();
            result->name = "CODEC";
            result->arguments = codecs_descriptions;
            return result;
        }

        return ast;
    }

    throw Exception(ErrorCodes::UNKNOWN_CODEC, "Unknown codec family: {}", ast->formatForErrorMessage());
}


}
