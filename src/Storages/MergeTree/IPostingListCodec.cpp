#include <Storages/MergeTree/IPostingListCodec.h>
#include <Storages/MergeTree/MergeTreeIndexTextPostingListCodec.h>
#include <Common/StringUtils.h>
#include <IO/Operators.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

std::unique_ptr<IPostingListCodec> PostingListCodecFactory::createPostingListCodec(IPostingListCodec::Type type)
{
    switch (type)
    {
        case IPostingListCodec::Type::None:
            return std::make_unique<PostingListCodecNone>();
        case IPostingListCodec::Type::Bitpacking:
            return std::make_unique<PostingListCodecBitpacking>();
        case IPostingListCodec::Type::PFor:
            return std::make_unique<PostingListCodecPFor>();
    }

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown posting list codec type: {}", static_cast<int>(type));
}

std::unique_ptr<IPostingListCodec> PostingListCodecFactory::createPostingListCodec(std::string_view codec_name, const String & caller_name)
{
    if (codec_name == "none")
        return createPostingListCodec(IPostingListCodec::Type::None);

    if (codec_name == PostingListCodecBitpacking::getName())
        return createPostingListCodec(IPostingListCodec::Type::Bitpacking);

    if (equalsCaseInsensitive(codec_name, PostingListCodecPFor::getName()))
        return createPostingListCodec(IPostingListCodec::Type::PFor);

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown posting list codec: '{}' for index '{}'", codec_name, caller_name);
}

}
