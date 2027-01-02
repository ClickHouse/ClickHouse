import sys
import json
import os
import re
import io
import time
import zipfile
from urllib.parse import parse_qs, unquote, urlparse
from http.server import BaseHTTPRequestHandler, HTTPServer


def make_zip_file(entries):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_STORED) as archive:
        for name, data in entries:
            archive.writestr(name, data)
    return buffer.getvalue()


DATA_PARTS = {
    "/data/2025/part1.tsv": "1\n2\n",
    "/data/2025/part2.tsv": "4\n5\n",
    "/data/no_extension/part1": "1\n2\n",
    "/data/head_fallback/part1.tsv": "3\n",
    "/data/head_fallback/part2.tsv": "4\n",
    "/data/invalid_href_fallback/part1.tsv": "1\n2\n",
    "/data/invalid_href_fallback/part2.tsv": "4\n5\n",
    "/data/query/part3.tsv": "1\n",
    "/data/query/part4.tsv": "2\n",
    "/data/query/part5.tsv": "3\n",
    "/data/glob/parta.tsv": "1\n",
    "/data/glob/partb.tsv": "2\n",
    "/data/glob/partc.tsv": "3\n",
    "/data/glob/part1.tsv": "4\n",
    "/data/glob/part2.tsv": "5\n",
    "/data/order/a/part1.tsv": "10\n",
    "/data/order/b/part1.tsv": "20\n",
    "/data/duplicates/part1.tsv": "9\n",
    "/data/query_override/part1.tsv": "6\n",
    "/data/query_directory/subdir/part1.tsv": "11\n",
    "/data/source_query/subdir/part1.tsv": "13\n",
    "/data/source_query_duplicate/subdir/part1.tsv": "17\n",
    "/data/range/subdir/part1.tsv": "10\n",
    "/data/range/subdir/part2.tsv": "20\n",
    "/data/recursive_glob/a/parta.tsv": "1\n",
    "/data/recursive_glob/a/part1.tsv": "10\n",
    "/data/recursive_glob/b/partb.tsv": "2\n",
    "/data/recursive_glob/b/part2.tsv": "20\n",
    "/data/headers/2025/part1.tsv": "7\n",
    "/data/headers/2025/part2.tsv": "8\n",
    "/data/mixed_headers/part1.tsv": "1\n",
    "/data/mixed_headers/part2.tsv": "2\n",
    "/data/no_content_length_get/subdir/part1.tsv": "29\n",
    "/data/unknown_size/subdir/part1.tsv": "31\n",
    "/data/redirect_target/part1.tsv": "19\n",
    "/data/index_redirect/part1.tsv": "41\n",
    "/data/recursive_redirect_target/subdir/part1.tsv": "43\n",
    "/data/cross_origin_target/part1.tsv": "37\n",
    "/data/auth_failover/part1.tsv": "23\n",
    "/data/apache_sort/subdir/part1.tsv": "7\n",
    "/data/apache_sort/subdir/part2.tsv": "11\n",
    "/data/dictionary/data.tsv": "1\tone\n",
    "/data/hive_glob/date=2025-01-01/part.tsv": "1\n",
    "/data/hive_glob/date=2025-01-02/part.tsv": "2\n",
    "/data/web_hold/data/held.tsv": "1\n2\n",
}

SHARD_0_ARCHIVE = make_zip_file([("value.tsv", "101\n")])
SHARD_1_ARCHIVE = make_zip_file([("value.tsv", "202\n"), ("padding.txt", "x" * 1024)])
UNKNOWN_SIZE_ARCHIVE = make_zip_file([("value.tsv", "47\n")])

REDIRECT_HOLD_ARRIVED = "/tmp/redirect_hold.arrived"
REDIRECT_HOLD_RELEASE = "/tmp/redirect_hold.release"
S3_REDIRECT_HOLD_ARMED = "/tmp/s3_redirect_hold.armed"
S3_REDIRECT_HOLD_ARRIVED = "/tmp/s3_redirect_hold.arrived"
S3_REDIRECT_HOLD_RELEASE = "/tmp/s3_redirect_hold.release"
# Answered with a same-origin redirect only after the test creates the release file.
HELD_REDIRECTS = {
    ("GET", "/data/redirect_hold/part.tsv"): "/data/2025/part1.tsv",
    ("GET", "/data/web_hold/listing/"): "/data/2025/",
    ("HEAD", "/data/web_hold/probe/held.tsv"): "/data/2025/part1.tsv",
    ("GET", "/data/web_hold/data/held.tsv"): "/data/2025/part1.tsv",
}


class RequestHandler(BaseHTTPRequestHandler):
    request_counts = {}

    def log_message(self, format, *args):
        pass

    def _record_request(self, method, path):
        key = f"{method} {path}"
        self.request_counts[key] = self.request_counts.get(key, 0) + 1
        # The requests that carry the header, for the tests of `http_forbid_headers`.
        for header in ("Authorization", "x-amz-request-payer"):
            if header in self.headers:
                self.request_counts[header] = self.request_counts.get(header, 0) + 1

    def _hold_and_redirect(self, method, path):
        # This server is single-threaded, so no other request is served meanwhile.
        target = HELD_REDIRECTS.get((method, path))
        if target is None:
            return False
        open(REDIRECT_HOLD_ARRIVED, "w").close()
        for _ in range(1200):
            if os.path.exists(REDIRECT_HOLD_RELEASE):
                break
            time.sleep(0.05)
        for marker in (REDIRECT_HOLD_ARRIVED, REDIRECT_HOLD_RELEASE):
            if os.path.exists(marker):
                os.remove(marker)
        self.send_response(302)
        self.send_header("Location", target)
        self.send_header("Content-Length", "0")
        self.end_headers()
        return True

    def _handle_control(self):
        if self.path == "/__stats__":
            body = json.dumps(self.request_counts, sort_keys=True)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body.encode("utf-8"))))
            self.end_headers()
            self.wfile.write(body.encode("utf-8"))
            return True

        if self.path == "/__reset__":
            self.request_counts.clear()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"OK")
            return True

        return False

    def _s3_redirect_hold(self):
        # An S3 client follows only `307`, to an absolute `Location`. When armed, the first request is answered
        # after the release file appears, or after 20 s, before the client's 30 s request timeout.
        if os.path.exists(S3_REDIRECT_HOLD_ARMED):
            os.remove(S3_REDIRECT_HOLD_ARMED)
            open(S3_REDIRECT_HOLD_ARRIVED, "w").close()
            for _ in range(400):
                if os.path.exists(S3_REDIRECT_HOLD_RELEASE):
                    break
                time.sleep(0.05)
            for marker in (S3_REDIRECT_HOLD_ARRIVED, S3_REDIRECT_HOLD_RELEASE):
                if os.path.exists(marker):
                    os.remove(marker)
        host = self.headers.get("Host", "resolver").split(":", 1)[0]
        self.send_response(307)
        self.send_header("Location", f"http://{host}:8088/data/2025/part1.tsv")
        self.send_header("Content-Length", "0")
        self.end_headers()

    @staticmethod
    def _deep_directory_response(path):
        if path == "/data/deep/":
            return "<a href=\"0/\">0/</a>\n"

        if not re.fullmatch(r"/data/deep/(?:\d+/)+", path):
            return None

        levels = [level for level in path.removeprefix("/data/deep/").split("/") if level]
        if len(levels) >= 10:
            return ""
        next_level = len(levels)
        return f"<a href=\"{next_level}/\">{next_level}/</a>\n"

    def _list_objects_response(self, parsed_url):
        # An S3 `ListObjectsV2` of the bucket `data`, for the `S3` tables with a glob.
        query = parse_qs(parsed_url.query)
        if parsed_url.path.rstrip("/") != "/data" or query.get("list-type") != ["2"]:
            return None
        prefix = query.get("prefix", [""])[0]
        self.request_counts[f"LIST {prefix}"] = self.request_counts.get(f"LIST {prefix}", 0) + 1
        keys = [path[len("/data/") :] for path in sorted(DATA_PARTS) if path.startswith("/data/" + prefix)]
        contents = "".join(
            f"<Contents><Key>{key}</Key><Size>{len(DATA_PARTS['/data/' + key])}</Size>"
            '<LastModified>2025-01-01T00:00:00.000Z</LastModified><ETag>"0"</ETag></Contents>'
            for key in keys
        )
        return (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            f"<Name>data</Name><Prefix>{prefix}</Prefix><KeyCount>{len(keys)}</KeyCount><MaxKeys>1000</MaxKeys>"
            f"<IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"
        ).encode("utf-8")

    def _archive_data_for_request(self, parsed_url):
        if parsed_url.path != "/data/archive_identity/archive.zip":
            return None

        if parsed_url.query == "shard=0":
            return SHARD_0_ARCHIVE
        if parsed_url.query == "shard=1":
            return SHARD_1_ARCHIVE
        return None

    def _page_cache_identity_tsv_for_request(self, parsed_url):
        # Two web sources (`?shard=0` / `?shard=1`) expose the same object path with the same ETag
        # but different contents, so the page cache must key on the web source identity (the shard
        # base URL and its query) rather than on the path and ETag alone.
        if parsed_url.path != "/data/page_cache_identity/part.tsv":
            return None
        if parsed_url.query == "shard=0":
            return b"101\n"
        if parsed_url.query == "shard=1":
            return b"202\n"
        return None

    def do_HEAD(self):
        if self._handle_control():
            return

        parsed = urlparse(self.path)
        path = parsed.path
        if path.startswith("/data/hive_glob/"):
            # An S3 client encodes the `=` of a hive partition.
            path = unquote(path)
        self._record_request("HEAD", path)
        if path == "/data/s3_redirect_hold/part1.tsv":
            self._s3_redirect_hold()
            return
        if self._hold_and_redirect("HEAD", path):
            return
        page_cache_identity_tsv = self._page_cache_identity_tsv_for_request(parsed)
        if page_cache_identity_tsv is not None:
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(page_cache_identity_tsv)))
            self.send_header("ETag", "page-cache-identity")
            self.end_headers()
            return
        if path == "/data/unknown_size_archive/archive.zip":
            self.send_response(200)
            self.send_header("Content-Type", "application/zip")
            self.end_headers()
            return

        archive_data = self._archive_data_for_request(parsed)
        if archive_data is not None:
            self.send_response(200)
            self.send_header("Content-Type", "application/zip")
            self.send_header("Content-Length", str(len(archive_data)))
            self.end_headers()
            return

        if path.startswith("/data/head_fallback/part"):
            self.send_response(405)
            self.end_headers()
            return
        if path in (
            "/data/auth_failover/",
            "/data/auth_failover/part1.tsv",
        ):
            if self.headers.get("Authorization"):
                self.send_response(403)
            else:
                self.send_response(200)
                if path == "/data/auth_failover/part1.tsv":
                    data = DATA_PARTS[path].encode("utf-8")
                    self.send_header("Content-Type", "text/plain")
                    self.send_header("Content-Length", str(len(data)))
                else:
                    self.send_header("Content-Type", "text/html")
            self.end_headers()
            return
        if path in DATA_PARTS:
            if path.startswith("/data/unknown_size/"):
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.end_headers()
                return

            data = DATA_PARTS[path].encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(data)))
            if path.startswith("/data/mixed_headers/"):
                self.send_header("ETag", f"mixed-{path.rsplit('/', 1)[-1]}")
                self.send_header("X-Probe-Method", "HEAD")
            self.end_headers()
            return
        if path in (
            "/data/",
            "/data/2025/",
            "/data/deep/",
            "/data/empty/",
            "/data/head_fallback/",
            "/data/query/",
            "/data/invalid_href_fallback/",
            "/data/oversize/",
            "/data/glob/",
            "/data/order/",
            "/data/order/a/",
            "/data/order/b/",
            "/data/duplicates/",
            "/data/query_override/",
            "/data/query_directory/",
            "/data/query_directory/subdir/",
            "/data/source_query/",
            "/data/source_query/subdir/",
            "/data/source_query_duplicate/",
            "/data/source_query_duplicate/subdir/",
            "/data/range/",
            "/data/range/subdir/",
            "/data/recursive_glob/",
            "/data/recursive_glob/a/",
            "/data/recursive_glob/b/",
            "/data/headers/",
            "/data/headers/2025/",
            "/data/mixed_headers/",
            "/data/page_cache_identity/",
            "/data/no_content_length_get/",
            "/data/no_content_length_get/subdir/",
            "/data/unknown_size/",
            "/data/unknown_size/subdir/",
            "/data/redirect/",
            "/data/redirect_target/",
            "/data/index_redirect/",
            "/data/index_redirect/index.html",
            "/data/recursive_redirect/",
            "/data/recursive_redirect_target/",
            "/data/recursive_redirect_target/subdir/",
            "/data/cross_origin_redirect/",
            "/data/cross_origin_target/",
            "/data/archive_identity/",
            "/data/unknown_size_archive/",
            "/data/apache_sort/",
            "/data/apache_sort/subdir/",
        ):
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.end_headers()
            return
        if re.fullmatch(r"/data/deep/(?:\d+/)+", path):
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.end_headers()
            return
        self.send_response(404)
        self.end_headers()

    def do_GET(self):
        if self._handle_control():
            return

        parsed = urlparse(self.path)
        path = parsed.path
        if path.startswith("/data/hive_glob/"):
            # An S3 client encodes the `=` of a hive partition.
            path = unquote(path)
        self._record_request("GET", path)
        if path == "/data/s3_redirect_hold/part1.tsv":
            self._s3_redirect_hold()
            return
        listing = self._list_objects_response(parsed)
        if listing is not None:
            self.send_response(200)
            self.send_header("Content-Type", "application/xml")
            self.send_header("Content-Length", str(len(listing)))
            self.end_headers()
            self.wfile.write(listing)
            return
        if path == "/data/retry_503/part.tsv":
            # A retriable status: the read tries again.
            self.send_response(503)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if self._hold_and_redirect("GET", path):
            return
        page_cache_identity_tsv = self._page_cache_identity_tsv_for_request(parsed)
        if page_cache_identity_tsv is not None:
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(page_cache_identity_tsv)))
            self.send_header("ETag", "page-cache-identity")
            self.end_headers()
            self.wfile.write(page_cache_identity_tsv)
            return
        if self.path == "/":
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"OK")
            return

        if path == "/data/":
            body = "<a href=\"2025/\">2025/</a>\n"
            self._send_html(body)
            return

        if path == "/data/2025/":
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n<a href=\"part2.tsv\">part2.tsv</a>\n"
            self._send_html(body)
            return

        if path in ("/data/web_hold/probe/", "/data/web_hold/data/"):
            self._send_html("<a href=\"held.tsv\">held.tsv</a>\n")
            return

        if path == "/data/apache_sort/":
            # Mimic an Apache `mod_autoindex` page: ordering anchors that resolve to the current
            # directory with only a different query string, alongside a real child directory. The
            # ordering anchors must not be expanded as child directories (which would re-fetch this
            # same page recursively), while the real `subdir/` must still be traversed.
            body = (
                "<a href=\"?C=N;O=D\">Name</a>\n"
                "<a href=\"?C=M;O=A\">Last modified</a>\n"
                "<a href=\"?C=S;O=A\">Size</a>\n"
                "<a href=\"subdir/\">subdir/</a>\n"
            )
            self._send_html(body)
            return

        if path == "/data/apache_sort/subdir/":
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n<a href=\"part2.tsv\">part2.tsv</a>\n"
            self._send_html(body)
            return
        deep_body = self._deep_directory_response(path)
        if deep_body is not None:
            self._send_html(deep_body)
            return
        if path == "/data/headers/":
            body = "<a href=\"2025/\">2025/</a>\n"
            self._send_html(body)
            return
        if path == "/data/headers/2025/":
            if self.headers.get("X-Test-Header") != "1":
                self.send_response(403)
                self.end_headers()
                return
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n<a href=\"part2.tsv\">part2.tsv</a>\n"
            self._send_html(body)
            return
        if path == "/data/mixed_headers/":
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n<a href=\"part2.tsv\">part2.tsv</a>\n"
            self._send_html(body)
            return
        if path == "/data/page_cache_identity/":
            body = "<a href=\"part.tsv\">part.tsv</a>\n"
            self._send_html(body)
            return
        if path == "/data/no_content_length_get/":
            body = "<a href=\"subdir/\">subdir/</a>\n"
            self._send_html(body)
            return
        if path == "/data/no_content_length_get/subdir/":
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n"
            self._send_html(body)
            return
        if path == "/data/unknown_size/":
            body = "<a href=\"subdir/\">subdir/</a>\n"
            self._send_html(body)
            return
        if path == "/data/unknown_size/subdir/":
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n"
            self._send_html(body)
            return
        if path == "/data/redirect/":
            self.send_response(302)
            self.send_header("Location", "/data/redirect_target/")
            self.end_headers()
            return
        if path == "/data/index_redirect/":
            self.send_response(302)
            self.send_header("Location", "/data/index_redirect/index.html")
            self.end_headers()
            return
        if path == "/data/recursive_redirect/":
            self.send_response(302)
            self.send_header("Location", "/data/recursive_redirect_target/")
            self.end_headers()
            return
        if path == "/data/cross_origin_redirect/":
            host = self.headers.get("Host", "resolver:8087").split(":", 1)[0]
            self.send_response(302)
            self.send_header(
                "Location",
                f"http://redirect_user:redirect_pass@{host}:8088/data/cross_origin_target/",
            )
            self.end_headers()
            return
        if path == "/data/redirect_target/":
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n"
            self._send_html(body)
            return
        if path == "/data/index_redirect/index.html":
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n"
            self._send_html(body)
            return
        if path == "/data/recursive_redirect_target/":
            body = "<a href=\"subdir/\">subdir/</a>\n"
            self._send_html(body)
            return
        if path == "/data/recursive_redirect_target/subdir/":
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n"
            self._send_html(body)
            return
        if path == "/data/cross_origin_target/":
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n"
            self._send_html(body)
            return
        if path == "/data/auth_failover/":
            if self.headers.get("Authorization"):
                self.send_response(403)
                self.end_headers()
                return
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n"
            self._send_html(body)
            return
        if path == "/data/archive_identity/":
            body = "<a href=\"archive.zip\">archive.zip</a>\n"
            self._send_html(body)
            return
        if path == "/data/unknown_size_archive/":
            body = "<a href=\"archive.zip\">archive.zip</a>\n"
            self._send_html(body)
            return
        if path == "/data/order/":
            body = "<a href=\"a/\">a/</a>\n<a href=\"b/\">b/</a>\n"
            self._send_html(body)
            return
        if path == "/data/order/a/":
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n"
            self._send_html(body)
            return
        if path == "/data/order/b/":
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n"
            self._send_html(body)
            return
        if path == "/data/duplicates/":
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n<a href=\"./part1.tsv\">./part1.tsv</a>\n"
            self._send_html(body)
            return
        if path == "/data/query_override/":
            body = "<a href=\"part1.tsv?download=1\">part1.tsv?download=1</a>\n"
            self._send_html(body)
            return
        if path == "/data/query_directory/":
            body = "<a href=\"subdir/?token=abc\">subdir/?token=abc</a>\n"
            self._send_html(body)
            return
        if path == "/data/query_directory/subdir/":
            if parsed.query != "token=abc":
                self.send_response(404)
                self.end_headers()
                return
            body = "<a href=\"part1.tsv?token=abc\">part1.tsv?token=abc</a>\n"
            self._send_html(body)
            return
        if path == "/data/source_query/":
            if parsed.query == "token=fail":
                self.send_response(403)
                self.end_headers()
                return
            if parsed.query != "token=abc":
                self.send_response(404)
                self.end_headers()
                return
            body = "<a href=\"subdir/\">subdir/</a>\n"
            self._send_html(body)
            return
        if path == "/data/source_query/subdir/":
            if parsed.query == "token=fail":
                self.send_response(403)
                self.end_headers()
                return
            if parsed.query != "token=abc":
                self.send_response(404)
                self.end_headers()
                return
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n"
            self._send_html(body)
            return
        if path == "/data/source_query_duplicate/":
            if parsed.query != "token=abc":
                self.send_response(404)
                self.end_headers()
                return
            body = "<a href=\"subdir/\">subdir/</a>\n"
            self._send_html(body)
            return
        if path == "/data/source_query_duplicate/subdir/":
            if parsed.query != "token=abc":
                self.send_response(404)
                self.end_headers()
                return
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n<a href=\"part1.tsv?token=abc\">part1.tsv?token=abc</a>\n"
            self._send_html(body)
            return
        if path == "/data/range/":
            body = "<a href=\"subdir/\">subdir/</a>\n"
            self._send_html(body)
            return
        if path == "/data/range/subdir/":
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n<a href=\"part2.tsv\">part2.tsv</a>\n"
            self._send_html(body)
            return
        if path == "/data/recursive_glob/":
            body = "<a href=\"a/\">a/</a>\n<a href=\"b/\">b/</a>\n"
            self._send_html(body)
            return
        if path == "/data/recursive_glob/a/":
            body = "<a href=\"parta.tsv\">parta.tsv</a>\n<a href=\"part1.tsv\">part1.tsv</a>\n"
            self._send_html(body)
            return
        if path == "/data/recursive_glob/b/":
            body = "<a href=\"partb.tsv\">partb.tsv</a>\n<a href=\"part2.tsv\">part2.tsv</a>\n"
            self._send_html(body)
            return
        if path == "/data/glob/":
            body = (
                "<a href=\"parta.tsv\">parta.tsv</a>\n"
                "<a href=\"partb.tsv\">partb.tsv</a>\n"
                "<a href=\"partc.tsv\">partc.tsv</a>\n"
                "<a href=\"part1.tsv\">part1.tsv</a>\n"
                "<a href=\"part2.tsv\">part2.tsv</a>\n"
            )
            self._send_html(body)
            return
        if path == "/data/empty/":
            self._send_html("")
            return
        if path == "/data/head_fallback/":
            body = "<a href=\"part1.tsv\">part1.tsv</a>\n<a href=\"part2.tsv\">part2.tsv</a>\n"
            self._send_html(body)
            return

        if path == "/data/query/":
            body = (
                "<a href=\"part3.tsv?download=1\">part3.tsv?download=1</a>\n"
                "<a href=\"part4.tsv#frag\">part4.tsv#frag</a>\n"
                "<a href=\"part5.tsv\">part5.tsv</a>\n"
            )
            self._send_html(body)
            return
        if path == "/data/invalid_href_fallback/":
            host = self.headers.get("Host", "resolver:8087")
            body = (
                "<a href=\"#\">top</a>\n"
                "<a href=\"javascript:void(0)\">noop</a>\n"
                f"http://{host}/data/invalid_href_fallback/part1.tsv\n"
                f"http://{host}/data/invalid_href_fallback/part2.tsv\n"
            )
            self._send_html(body)
            return
        if path == "/data/oversize/":
            body = "a" * (10 * 1024 * 1024 + 1)
            self._send_html(body)
            return

        if path in DATA_PARTS:
            if path.startswith("/data/auth_failover/") and self.headers.get("Authorization"):
                self.send_response(403)
                self.end_headers()
                return
            if path.startswith("/data/headers/") and self.headers.get("X-Test-Header") != "1":
                self.send_response(403)
                self.end_headers()
                return
            if path == "/data/query_override/part1.tsv" and parsed.query != "download=1":
                self.send_response(404)
                self.end_headers()
                return
            if path == "/data/query_directory/subdir/part1.tsv" and parsed.query != "token=abc":
                self.send_response(404)
                self.end_headers()
                return
            if path == "/data/source_query/subdir/part1.tsv" and parsed.query != "token=abc":
                self.send_response(404)
                self.end_headers()
                return
            if path == "/data/source_query_duplicate/subdir/part1.tsv" and parsed.query != "token=abc":
                self.send_response(404)
                self.end_headers()
                return
            data = DATA_PARTS[path].encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            if not path.startswith("/data/no_content_length_get/"):
                self.send_header("Content-Length", str(len(data)))
            if path.startswith("/data/mixed_headers/"):
                self.send_header("ETag", f"mixed-{path.rsplit('/', 1)[-1]}")
                self.send_header("X-Source-File", path.rsplit("/", 1)[-1])
                self.send_header("X-Probe-Method", "GET")
            self.end_headers()
            self.wfile.write(data)
            return

        archive_data = self._archive_data_for_request(parsed)
        if archive_data is not None:
            self.send_response(200)
            self.send_header("Content-Type", "application/zip")
            self.send_header("Content-Length", str(len(archive_data)))
            self.end_headers()
            self.wfile.write(archive_data)
            return
        if path == "/data/unknown_size_archive/archive.zip":
            self.send_response(200)
            self.send_header("Content-Type", "application/zip")
            self.end_headers()
            self.wfile.write(UNKNOWN_SIZE_ARCHIVE)
            return

        self.send_response(404)
        self.end_headers()

    def do_POST(self):
        # The `DIRECT` and `CACHE` layouts of an `HTTP` dictionary send the requested keys in the request body.
        self._read_body()
        path = urlparse(self.path).path
        self._record_request("POST", path)
        if path != "/data/dictionary/data.tsv":
            self.send_response(404)
            self.end_headers()
            return
        body = DATA_PARTS[path].encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_body(self):
        # ClickHouse sends the body with chunked transfer encoding (`ReadWriteBufferFromHTTP::prepareRequest`).
        if self.headers.get("Transfer-Encoding", "").lower() == "chunked":
            while True:
                size = int(self.rfile.readline().split(b";")[0].strip(), 16)
                self.rfile.read(size + 2)
                if size == 0:
                    return
        self.rfile.read(int(self.headers.get("Content-Length", 0)))

    def _send_html(self, body):
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.end_headers()
        self.wfile.write(body.encode("utf-8"))


if __name__ == "__main__":
    port = int(sys.argv[1])
    httpd = HTTPServer(("0.0.0.0", port), RequestHandler)
    httpd.serve_forever()
