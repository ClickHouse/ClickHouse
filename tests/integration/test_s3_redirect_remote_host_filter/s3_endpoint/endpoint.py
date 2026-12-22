#!/usr/bin/env python3
# Malicious S3 endpoint used to test that the AWS-SDK 301 redirect path in
# Client::doRequest validates the redirect target against RemoteHostFilter
# (SSRF protection), mirroring the Poco 307 path.
#
# Most S3 requests are answered with 301 Moved Permanently whose Location points at
# this same container's IP address, reached under a name (the raw IP) that is NOT in
# <remote_url_allow_hosts>. A correctly-behaving server rejects that target with
# UNACCEPTABLE_URL before connecting. If the redirect were followed, the rewritten
# request would land on /forbidden_hit and flip the "followed" flag -- which the test
# asserts never happens. The `head` bucket redirects to an allow-listed alias;
# `virtual` allow-lists the attacker-provided host but not the different bucket host
# that the AWS SDK constructs for the retry. `path_style` is not a valid host label, so
# the AWS SDK sends its retry path-style to the redirect endpoint without the bucket prefix.
# `region` also sends `x-amz-bucket-region`, which makes the AWS SDK retry the request itself
# with the authority taken from `Location`, keeping the original path and port.
# `fragment` does the same with an authority `<own IP>#s3.amazonaws.com`, which matches the
# allow-listed `.*\.amazonaws\.com` as a whole, while the transport connects to `<own IP>`.
# A virtual-hosted request for bucket `scoped` with key `secret/key` is redirected with a region hint
# to `bucketpolicy`, where only bucket `scoped` is allowed. The AWS SDK keeps the original path, so
# its retry would address bucket `secret` path-style there.
import socket

from bottle import request, response, route, run

# Resolve our own container IP. It is reachable (same container) but is a different
# "host" from the allow-listed name "resolver", so the host filter must deny it.
OWN_IP = socket.gethostbyname(socket.gethostname())
REDIRECT_TARGET = OWN_IP + ":8080"
ALLOWED_REDIRECT_TARGET = "redirected:8080"
UNREACHABLE_REDIRECT_TARGET = "unreachable:8081"
VIRTUAL_HOSTED_REDIRECT_TARGET = "bucket.s3.resolver:8080"
VIRTUAL_HOSTED_RETRY_TARGET = "virtual.s3.resolver:8080"
PATH_STYLE_RETRY_TARGET = "s3.resolver:8080"
AWS_ENDPOINT = "s3.amazonaws.com:8080"
AWS_REGION_ENDPOINT = "s3.me-south-1.amazonaws.com:8080"
BUCKET_SCOPED_INITIAL = "scoped.s3.resolver:8080"
BUCKET_SCOPED_REDIRECT_TARGET = "bucketpolicy:8080"

followed_redirect = {"hit": False}
initial_requests = {"network": 0}


@route("/forbidden_hit/<_path:path>", ["GET", "POST", "PUT", "HEAD", "DELETE"])
def forbidden(_path):
    # Reached only if ClickHouse followed the 301 to the disallowed target (the bug).
    followed_redirect["hit"] = True
    response.status = 200
    return "SHOULD_NOT_BE_REACHED"


@route("/followed")
def followed():
    return "YES" if followed_redirect["hit"] else "NO"


@route("/initial_requests/<bucket>")
def get_initial_requests(bucket):
    return str(initial_requests.get(bucket, 0))


@route("/<_bucket>", ["GET", "POST", "PUT", "HEAD", "DELETE"])
@route("/<_bucket>/<_path:path>", ["GET", "POST", "PUT", "HEAD", "DELETE"])
def server(_bucket, _path=""):
    if _bucket == "opt-in-region":
        if request.urlparts.netloc == AWS_ENDPOINT:
            response.status = 400
            response.content_type = "application/xml"
            response.set_header("x-amz-bucket-region", "me-south-1")
            return (
                "<Error><Code>IllegalLocationConstraintException</Code>"
                "<Region>me-south-1</Region></Error>"
            )

        if request.urlparts.netloc == AWS_REGION_ENDPOINT:
            response.set_header("ETag", '"etag"')
            return ""

    if request.urlparts.netloc in (
        VIRTUAL_HOSTED_RETRY_TARGET,
        PATH_STYLE_RETRY_TARGET,
        REDIRECT_TARGET,
        BUCKET_SCOPED_REDIRECT_TARGET,
    ):
        followed_redirect["hit"] = True
        return "followed"

    if request.urlparts.netloc == ALLOWED_REDIRECT_TARGET:
        if _bucket == "head" and _path:
            response.set_header("ETag", '"etag"')
            return "1\n"

        response.status = 403
        response.content_type = "application/xml"
        return "<Error><Code>AccessDenied</Code><Message>AccessDenied</Message></Error>"

    if request.urlparts.netloc == BUCKET_SCOPED_INITIAL:
        response.set_header("x-amz-bucket-region", "eu-west-1")
        response.set_header("Location", "http://" + BUCKET_SCOPED_REDIRECT_TARGET + request.urlparts.path)
        response.status = 301
        response.content_type = "application/xml"
        return "<Error><Code>PermanentRedirect</Code><Endpoint>{}</Endpoint></Error>".format(
            BUCKET_SCOPED_REDIRECT_TARGET
        )

    if _bucket in initial_requests:
        initial_requests[_bucket] += 1

    suffix = _bucket if not _path else _bucket + "/" + _path
    if _bucket in ("head", "network"):
        target = UNREACHABLE_REDIRECT_TARGET if _bucket == "network" else ALLOWED_REDIRECT_TARGET
        target_path = suffix
    elif _bucket in ("virtual", "path_style"):
        target = VIRTUAL_HOSTED_REDIRECT_TARGET
        target_path = "forbidden_hit/" + suffix
    elif _bucket == "fragment":
        target = OWN_IP + "#s3.amazonaws.com"
        target_path = "forbidden_hit/" + suffix
    else:
        target = REDIRECT_TARGET
        target_path = "forbidden_hit/" + suffix
    if _bucket in ("region", "fragment"):
        response.set_header("x-amz-bucket-region", "eu-west-1")
    response.set_header("Location", "http://" + target + "/" + target_path)
    response.status = 301
    response.content_type = "application/xml"
    return "<Error><Code>PermanentRedirect</Code><Endpoint>{}</Endpoint></Error>".format(target)


@route("/")
def ping():
    return "OK"


run(host="0.0.0.0", port=8080)
