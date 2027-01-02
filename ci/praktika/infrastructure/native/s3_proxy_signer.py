#!/usr/bin/env python3
"""Minimal SigV4 signing proxy for the Praktika S3 report proxy.

Caddy fronts this process for TLS + Tailscale; this process signs every
request with the EC2 instance role (resolved from IMDS by the standard AWS
credential chain) and streams the object back from S3. The proxied buckets
stay fully private — no anonymous access, no static credentials on disk.

Listens on 127.0.0.1:<port> and serves GET/HEAD for objects under the buckets
named in PRAKTIKA_S3_PROXY_BUCKETS (space-separated allowlist). Listing (an S3
ListObjectsV2 request) is off by default and, when enabled via
PRAKTIKA_S3_PROXY_LIST_PREFIXES, is confined to those key prefixes — so the
tailnet can enumerate the component-logs datalake (to glob it with
clickhouse-local / chDB, no AWS login) without being able to enumerate the rest
of a private bucket (reports, PR data, ...).
"""
import os
import sys
from datetime import timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote
from xml.sax.saxutils import escape

import boto3
from botocore.exceptions import ClientError

_ALLOWED = set(
    b for b in os.environ.get("PRAKTIKA_S3_PROXY_BUCKETS", "").split() if b
)
# Key prefixes a list request may be confined to (space-separated, each
# normalized to end with "/"). Empty => listing stays fully disabled, matching
# the proxy's object-only default.
_LIST_PREFIXES = tuple(
    (p if p.endswith("/") else p + "/")
    for p in os.environ.get("PRAKTIKA_S3_PROXY_LIST_PREFIXES", "").split()
    if p
)
_REGION = os.environ.get("AWS_DEFAULT_REGION") or os.environ.get("AWS_REGION") or None
_S3 = boto3.client("s3", region_name=_REGION)


def _list_xml(resp, bucket, prefix, delimiter):
    """Serialize a boto3 ``list_objects_v2`` response as the S3-native
    ``ListBucketResult`` XML an S3 client (clickhouse-local, chDB, the AWS CLI)
    expects — so globbing through the proxy behaves exactly like globbing S3
    directly, continuation tokens and all."""
    parts = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">',
        f"<Name>{escape(bucket)}</Name>",
        f"<Prefix>{escape(prefix)}</Prefix>",
        f"<KeyCount>{int(resp.get('KeyCount', 0))}</KeyCount>",
        f"<MaxKeys>{int(resp.get('MaxKeys', 0))}</MaxKeys>",
        f"<IsTruncated>{'true' if resp.get('IsTruncated') else 'false'}</IsTruncated>",
    ]
    if delimiter:
        parts.append(f"<Delimiter>{escape(delimiter)}</Delimiter>")
    token = resp.get("NextContinuationToken")
    if token:
        parts.append(f"<NextContinuationToken>{escape(token)}</NextContinuationToken>")
    for obj in resp.get("Contents", []) or []:
        lm = obj.get("LastModified")
        lm_s = (
            lm.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z") if lm else ""
        )
        parts.append(
            "<Contents>"
            f"<Key>{escape(obj.get('Key', ''))}</Key>"
            f"<LastModified>{lm_s}</LastModified>"
            f"<ETag>{escape(obj.get('ETag', ''))}</ETag>"
            f"<Size>{int(obj.get('Size', 0))}</Size>"
            f"<StorageClass>{escape(obj.get('StorageClass', 'STANDARD'))}</StorageClass>"
            "</Contents>"
        )
    for cp in resp.get("CommonPrefixes", []) or []:
        parts.append(
            f"<CommonPrefixes><Prefix>{escape(cp.get('Prefix', ''))}</Prefix></CommonPrefixes>"
        )
    parts.append("</ListBucketResult>")
    return "".join(parts)


# S3 response attribute -> HTTP header. Only response metadata that a browser
# or curl needs to render/resume a download is forwarded.
_PASS_THROUGH = [
    ("ContentType", "Content-Type"),
    ("ContentLength", "Content-Length"),
    ("ETag", "ETag"),
    ("ContentRange", "Content-Range"),
    ("AcceptRanges", "Accept-Ranges"),
    ("CacheControl", "Cache-Control"),
    ("ContentEncoding", "Content-Encoding"),
    ("ContentDisposition", "Content-Disposition"),
]


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _target(self):
        path = self.path.split("?", 1)[0].lstrip("/")
        bucket, _, key = path.partition("/")
        # The request path is percent-encoded; the frontend runs each path
        # segment through encodeURIComponent, so a REF/branch with a slash
        # (e.g. ci/nightly-fuzz-job) arrives as %2F. Decode it back into the
        # real S3 key, or boto3 signs a literal "%2F" and S3 404s.
        return bucket, unquote(key)

    def _s3_kwargs(self, bucket, key):
        kwargs = {"Bucket": bucket, "Key": key}
        rng = self.headers.get("Range")
        if rng:
            kwargs["Range"] = rng
        return kwargs

    def _empty(self, code):
        self.send_response(code)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _send_metadata(self, resp, status):
        self.send_response(status)
        for attr, header in _PASS_THROUGH:
            value = resp.get(attr)
            if value is not None:
                self.send_header(header, str(value))
        self.end_headers()

    def _query(self):
        _, _, q = self.path.partition("?")
        return parse_qs(q, keep_blank_values=True)

    def _guard(self, bucket, key):
        if not bucket or not key or bucket not in _ALLOWED:
            self._empty(403)
            return False
        return True

    def _do_list(self, bucket, query):
        prefix = query.get("prefix", [""])[0]
        # Confine listing to an allowlisted prefix: a non-empty prefix under one
        # of _LIST_PREFIXES. An empty / unlisted prefix never matches, so the
        # bucket as a whole (and prefixes like reports/, PRs/) stays unlistable.
        if (
            bucket not in _ALLOWED
            or not prefix
            or not prefix.startswith(_LIST_PREFIXES)
        ):
            return self._empty(403)
        params = {"Bucket": bucket, "Prefix": prefix}
        token = query.get("continuation-token", [""])[0]
        if token:
            params["ContinuationToken"] = token
        start_after = query.get("start-after", [""])[0]
        if start_after:
            params["StartAfter"] = start_after
        delimiter = query.get("delimiter", [""])[0]
        if delimiter:
            params["Delimiter"] = delimiter
        max_keys = query.get("max-keys", [""])[0]
        if max_keys:
            try:
                params["MaxKeys"] = int(max_keys)
            except ValueError:
                return self._empty(400)
        try:
            resp = _S3.list_objects_v2(**params)
        except ClientError as e:
            return self._empty(_status_of(e))
        body = _list_xml(resp, bucket, prefix, delimiter).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/xml")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_HEAD(self):
        bucket, key = self._target()
        if not self._guard(bucket, key):
            return
        try:
            resp = _S3.head_object(**self._s3_kwargs(bucket, key))
        except ClientError as e:
            return self._empty(_status_of(e))
        self._send_metadata(resp, 200)

    def do_GET(self):
        bucket, key = self._target()
        query = self._query()
        # A keyless GET with list-type=2 is an S3 ListObjectsV2 call (how
        # clickhouse-local / the AWS CLI enumerate a glob); route it to the
        # prefix-scoped list path instead of the object guard.
        if not key and query.get("list-type", [""])[0] == "2":
            return self._do_list(bucket, query)
        if not self._guard(bucket, key):
            return
        try:
            resp = _S3.get_object(**self._s3_kwargs(bucket, key))
        except ClientError as e:
            return self._empty(_status_of(e))
        status = 206 if resp.get("ContentRange") else 200
        self._send_metadata(resp, status)
        body = resp["Body"]
        try:
            for chunk in body.iter_chunks(256 * 1024):
                self.wfile.write(chunk)
        finally:
            body.close()

    def log_message(self, *args):
        # Silence per-request logging; systemd/journald captures start/stop.
        pass


def _status_of(error):
    meta = getattr(error, "response", {}).get("ResponseMetadata", {})
    return int(meta.get("HTTPStatusCode") or 502)


def main():
    host = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 8081
    ThreadingHTTPServer((host, port), _Handler).serve_forever()


if __name__ == "__main__":
    main()
