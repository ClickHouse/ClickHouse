#include <Storages/Kafka/Clients/Protocol/Messages/APIVersions.h>

namespace DB::Kafka::Protocol
{

void APIVersionsRequest::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, min_version, max_version, "APIVersions");
    /// v0-v2: empty body.
    if (version < 3)
        return;
    w.writeCompactString(client_software_name);
    w.writeCompactString(client_software_version);
    w.writeEmptyTaggedFields();
}

APIVersionsRequest APIVersionsRequest::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, min_version, max_version, "APIVersions");
    APIVersionsRequest req;
    if (version < 3)
        return req;
    req.client_software_name = r.readCompactString();
    req.client_software_version = r.readCompactString();
    r.skipTaggedFields();
    return req;
}

void APIVersionsResponse::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, APIVersionsRequest::min_version, APIVersionsRequest::max_version, "APIVersions");
    const bool flex = APIVersionsRequest::flexible(version);
    w.writeInt16(error_code);
    w.writeArr(api_keys, flex, [flex](Writer & wr, const APIVersionRange & range)
    {
        wr.writeInt16(range.api_key);
        wr.writeInt16(range.min_version);
        wr.writeInt16(range.max_version);
        wr.writeTags(flex);
    });
    if (version >= 1)
        w.writeInt32(throttle_time_ms);
    w.writeTags(flex);
}

APIVersionsResponse APIVersionsResponse::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, APIVersionsRequest::min_version, APIVersionsRequest::max_version, "APIVersions");
    const bool flex = APIVersionsRequest::flexible(version);
    APIVersionsResponse resp;
    resp.error_code = r.readInt16();
    resp.api_keys = r.readArr<APIVersionRange>(flex, [flex](Reader & rd)
    {
        APIVersionRange range;
        range.api_key = rd.readInt16();
        range.min_version = rd.readInt16();
        range.max_version = rd.readInt16();
        rd.readTags(flex);
        return range;
    });
    if (version >= 1)
        resp.throttle_time_ms = r.readInt32();
    r.readTags(flex);
    return resp;
}

Int16 APIVersionsResponse::peekErrorCode(std::string_view body)
{
    Reader r(body);
    return r.readInt16();
}

APIVersionsResponse APIVersionsResponse::decodeUnsupportedVersion(Reader & r)
{
    APIVersionsResponse resp = decode(r, 0);
    /// Nothing follows the v0 layout on the brokers we know of. Be lenient to
    /// trailing bytes all the same: the only thing needed from this answer is
    /// the range of the `APIVersions` key itself.
    r.skip(r.remaining());
    return resp;
}

}
