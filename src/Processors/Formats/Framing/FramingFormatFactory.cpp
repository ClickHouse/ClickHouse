#include <Processors/Formats/Framing/FramingFormatFactory.h>

#include <Core/SettingsEnums.h>
#include <Processors/Formats/Framing/FramingFormatEventStream.h>
#include <Processors/Formats/Framing/FramingFormatJSONEachPacket.h>
#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

FramingFormatPtr createFramingFormat(
    FramingOutputFormat format,
    WriteBuffer & out,
    const FormatSettings & format_settings,
    const FramingFormatParameters & parameters)
{
    switch (format)
    {
        case FramingOutputFormat::None:
            return nullptr;
        case FramingOutputFormat::EventStream:
            if (!parameters.is_http)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The EventStream framing format integrates with the HTTP protocol and is not applicable here");
            return std::make_shared<FramingFormatEventStream>(out, format_settings);
        case FramingOutputFormat::JSONEachPacketBase64:
            return std::make_shared<FramingFormatJSONEachPacket>(out, format_settings, /*base64_=*/ true);
        case FramingOutputFormat::JSONEachPacketString:
            return std::make_shared<FramingFormatJSONEachPacket>(out, format_settings, /*base64_=*/ false);
    }
    UNREACHABLE();
}

}
