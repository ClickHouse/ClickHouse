#pragma once

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Compression/CompressionCodecFirstApplicable.h>
#include <Compression/CompressionFactory.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_ELEMENT_IN_CONFIG;
}


/** Allows you to select the compression settings for the conditions specified in the configuration file.
  * The config looks like this

    <compression>

        <!-- Set of options. Options are checked in a row. The last worked option wins.
             If none has worked, the size-aware built-in default is used (see below). -->
        <case>

            <!-- Conditions. All must be satisfied simultaneously. Some conditions may not be specified. -->
            <min_part_size>10000000000</min_part_size>         <!-- The minimum size of a part in bytes. -->
            <min_part_size_ratio>0.01</min_part_size_ratio>    <!-- The minimum size of the part relative to all the data in the table. -->

            <!-- Which compression method to choose. A method for some data types only is used for the columns of those
                 types, the other columns keep the choice of the previous options. -->
            <method>zstd</method>
            <level>2</level>
        </case>

        <case>
                ...
        </case>
    </compression>

  * The built-in default (used when no `<case>` matched, including when there is no `<compression>`
  * configuration at all) is size-aware: below `min_part_size_for_default_codec` the faster `LZ4` is
  * used, at or above it the default codec (`ZSTD(3)`). This keeps compression cheap for small,
  * frequently rewritten data while getting the better ratio for the bulk of the data.
  *
  * The threshold is applied to the size `choose` is called with, which is the size known when the codec
  * has to be picked - before the data is written - exactly like the `min_part_size` conditions above.
  * A freshly inserted part has no size yet and is passed the uncompressed size of the inserted block,
  * so small inserts start as `LZ4`, and large inserts get `ZSTD(3)` right away; a merge or a
  * mutation passes the size of its source parts, so the bigger parts produced by background merges
  * cross the threshold and switch to `ZSTD(3)`. It is therefore an estimate, not the size of the
  * resulting part: a rewrite that shrinks its input - a `TTL DELETE`, deduplicating or collapsing
  * merge, or a full-rewrite mutation - is classified by the input size and can emit a part below the
  * threshold that is still `ZSTD(3)`. Basing it on the output size is not possible here, because the
  * codec has to be chosen before the first block is compressed.
  */
class CompressionCodecSelector
{
private:
    /// The built-in default uses `LZ4` below this size and the default codec (`ZSTD(3)`) at or above it.
    /// Matched against the size known at write time (see above), not against the resulting part size.
    static constexpr size_t min_part_size_for_default_codec = 100 * 1024 * 1024;

    struct Element
    {
        size_t min_part_size = 0;
        double min_part_size_ratio = 0;
        std::string family_name;
        std::optional<int> level;


        Element(const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix)
        {
            min_part_size = config.getUInt64(config_prefix + ".min_part_size", 0);
            min_part_size_ratio = config.getDouble(config_prefix + ".min_part_size_ratio", 0);

            family_name = config.getString(config_prefix + ".method", "lz4");
            if (config.has(config_prefix + ".level"))
                level = config.getInt64(config_prefix + ".level");
        }

        [[nodiscard]] bool check(size_t part_size, double part_size_ratio) const
        {
            return part_size >= min_part_size
                && part_size_ratio >= min_part_size_ratio;
        }

        /// Throws for an unknown, column-level only or lossy method and for a wrong level.
        [[nodiscard]] CompressionCodecPtr getCodec() const { return CompressionCodecFactory::instance().get(family_name, level); }

        [[nodiscard]] bool isTypeSpecific() const
        {
            return static_cast<bool>(CompressionCodecFactory::instance().getFamilyProperties(family_name).is_applicable_to_type);
        }

        [[nodiscard]] ASTPtr getMethod() const
        {
            return level ? ASTPtr(makeASTFunction(family_name, CompressionCodecFactory::makeLevelLiteral(*level)))
                         : ASTPtr(make_intrusive<ASTIdentifier>(family_name));
        }
    };

    std::vector<Element> elements;

public:
    CompressionCodecSelector() = default;    /// Always returns the default method.

    CompressionCodecSelector(const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix)
    {
        Poco::Util::AbstractConfiguration::Keys keys;
        config.keys(config_prefix, keys);

        for (const auto & name : keys)
        {
            if (!startsWith(name, "case"))
                throw Exception(ErrorCodes::UNKNOWN_ELEMENT_IN_CONFIG, "Unknown element in config: {}.{}, must be 'case'", config_prefix, name);

            elements.emplace_back(config, config_prefix + "." + name);
        }
    }

    [[nodiscard]] CompressionCodecPtr choose(size_t part_size, double part_size_ratio) const
    {
        const auto & factory = CompressionCodecFactory::instance();

        /// Size-aware built-in default: use the faster `LZ4` for small parts (where the ratio matters
        /// less and the data is frequently merged and read), and the default codec (`ZSTD(3)`) for larger
        /// parts (where the better ratio pays off). Explicit `<case>` rules below still take precedence.
        CompressionCodecPtr res = part_size < min_part_size_for_default_codec
            ? factory.get("LZ4", {})
            : factory.getDefaultCodec();

        /// The type-specific methods of the matching cases after the last other matching case. The columns of other
        /// types and the streams without a data type (statistics, skip indices) use `res`.
        ASTs type_specific_methods;
        for (const auto & element : elements)
        {
            if (!element.check(part_size, part_size_ratio))
                continue;

            CompressionCodecPtr codec = element.getCodec();
            if (element.isTypeSpecific())
            {
                type_specific_methods.push_back(element.getMethod());
            }
            else
            {
                res = std::move(codec);
                type_specific_methods.clear();
            }
        }

        if (type_specific_methods.empty())
            return res;

        std::ranges::reverse(type_specific_methods);
        type_specific_methods.push_back(make_intrusive<ASTIdentifier>(DEFAULT_CODEC_NAME));
        ASTPtr first_applicable = makeASTFunction(FIRST_APPLICABLE_CODEC_NAME, std::move(type_specific_methods));
        return factory.get(makeASTFunction("CODEC", std::move(first_applicable)), static_cast<const IDataType *>(nullptr), res);
    }

    /// All codecs that `choose` may return, for any size of a part.
    [[nodiscard]] std::vector<CompressionCodecPtr> getAllCodecs() const
    {
        const auto & factory = CompressionCodecFactory::instance();

        std::vector<CompressionCodecPtr> res{factory.get("LZ4", {}), factory.getDefaultCodec()};
        for (const auto & element : elements)
            res.push_back(factory.get(element.family_name, element.level));

        return res;
    }
};

}
