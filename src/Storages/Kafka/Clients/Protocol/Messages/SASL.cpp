#include <Storages/Kafka/Clients/Protocol/Messages/SASL.h>

namespace DB::Kafka::Protocol
{

void SASLHandshakeRequest::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, min_version, max_version, "SASLHandshake");
    w.writeString(mechanism);
}

SASLHandshakeRequest SASLHandshakeRequest::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, min_version, max_version, "SASLHandshake");
    SASLHandshakeRequest req;
    req.mechanism = r.readString();
    return req;
}

void SASLHandshakeResponse::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, SASLHandshakeRequest::min_version, SASLHandshakeRequest::max_version, "SASLHandshake");
    w.writeInt16(error_code);
    w.writeArray(mechanisms, [](Writer & wr, const String & mechanism) { wr.writeString(mechanism); });
}

SASLHandshakeResponse SASLHandshakeResponse::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, SASLHandshakeRequest::min_version, SASLHandshakeRequest::max_version, "SASLHandshake");
    SASLHandshakeResponse resp;
    resp.error_code = r.readInt16();
    resp.mechanisms = r.readArray<String>([](Reader & rd) { return rd.readString(); });
    return resp;
}

void SASLAuthenticateRequest::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, min_version, max_version, "SASLAuthenticate");
    const bool flex = flexible(version);
    w.writeBytesField(auth_bytes, flex);
    w.writeTags(flex);
}

SASLAuthenticateRequest SASLAuthenticateRequest::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, min_version, max_version, "SASLAuthenticate");
    const bool flex = flexible(version);
    SASLAuthenticateRequest req;
    req.auth_bytes = r.readBytesField(flex);
    r.readTags(flex);
    return req;
}

void SASLAuthenticateResponse::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, SASLAuthenticateRequest::min_version, SASLAuthenticateRequest::max_version, "SASLAuthenticate");
    const bool flex = SASLAuthenticateRequest::flexible(version);
    w.writeInt16(error_code);
    w.writeNullableStr(error_message, flex);
    w.writeBytesField(auth_bytes, flex);
    if (version >= 1)
        w.writeInt64(session_lifetime_ms);
    w.writeTags(flex);
}

SASLAuthenticateResponse SASLAuthenticateResponse::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, SASLAuthenticateRequest::min_version, SASLAuthenticateRequest::max_version, "SASLAuthenticate");
    const bool flex = SASLAuthenticateRequest::flexible(version);
    SASLAuthenticateResponse resp;
    resp.error_code = r.readInt16();
    resp.error_message = r.readNullableStr(flex);
    resp.auth_bytes = r.readBytesField(flex);
    if (version >= 1)
        resp.session_lifetime_ms = r.readInt64();
    r.readTags(flex);
    return resp;
}

}
