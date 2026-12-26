"""On-box component log shipper: tail -> parse -> Parquet -> datalake (S3).

Runs as ``python3 -m praktika.infrastructure.native.log_exporter`` from the same
praktika wheel the component already installs, driven by a systemd timer (see
``LogExport._chdb_block``). Each invocation:

  1. reads new bytes/records since a persisted per-source offset (files) or
     journald cursor (units),
  2. parses each record into a fixed row shape,
  3. writes one Parquet object with the chosen ``--writer`` tool (chDB default),
  4. uploads it to
     ``s3://<bucket>/<prefix>/component=<c>/date=<d>/hour=<h>/<instance>-<ms>.parquet``,
  5. persists the new offsets/cursors **only after** a successful upload.

Semantics are deliberately best-effort, which keeps the shipper trivial and is
fine for operational logs (dedupe/accept-gaps at query time):
  * duplicates — a crash between upload and offset-write re-ships a window;
  * small gaps — the offset is a byte position, so if a file rotates between
    ticks faster than one window, unread tail of the rotated file is skipped;
    and a line still being written at EOF is read as a truncated fragment.
These are accepted; closing them would mean inode-tracking + newline-boundary
bookkeeping not worth it for logs. See ``log_export.py`` for the other limitations.

The Parquet row schema (all plain strings except ts; promote to
``LowCardinality`` at query time on the datalake side):

    ts DateTime64(3,'UTC'), component String, instance_id String,
    source String, level String, message String, fields String

``fields`` is the original record (raw line or journald JSON), so nothing the
parser did not lift into a typed column is ever lost.
"""

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.request


# --- instance metadata -----------------------------------------------------

def _imds_token() -> str:
    return urllib.request.urlopen(
        urllib.request.Request(
            "http://169.254.169.254/latest/api/token",
            method="PUT",
            headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"},
        ),
        timeout=2,
    ).read().decode()


def _imds(path: str) -> str:
    token = _imds_token()
    return urllib.request.urlopen(
        urllib.request.Request(
            f"http://169.254.169.254/latest/meta-data/{path}",
            headers={"X-aws-ec2-metadata-token": token},
        ),
        timeout=2,
    ).read().decode().strip()


def _imds_instance_id() -> str:
    try:
        return _imds("instance-id")
    except Exception:
        return "unknown"


def _resolve_region(explicit: str) -> str:
    """Region for the S3 upload: --region, else env, else the instance's own
    region from IMDS. Baked systemd units may carry none of the first two."""
    if explicit:
        return explicit
    for var in ("AWS_DEFAULT_REGION", "AWS_REGION"):
        if os.environ.get(var):
            return os.environ[var]
    try:
        return _imds("placement/region")
    except Exception:
        return ""


# --- state (offsets / cursors) ---------------------------------------------

def _state_path(state_dir: str, source: str) -> str:
    safe = "".join(c if c.isalnum() else "_" for c in source).strip("_")
    return os.path.join(state_dir, f"{safe}.state")


def _read_state(path: str) -> dict:
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return {}


def _write_state(path: str, state: dict) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f)
    os.replace(tmp, path)


# --- parsing ---------------------------------------------------------------

def _row(ts, source, level, message, raw):
    # ts is an epoch number for our sources (Caddy `ts`, journald micros); a
    # missing or non-numeric value falls back to ingestion time rather than
    # aborting the batch (which would wedge the shipper on that record forever).
    try:
        ts = float(ts)
    except (TypeError, ValueError):
        ts = time.time()
    return {
        "ts": ts,
        "component": "",  # filled by caller
        "instance_id": "",  # filled by caller
        "source": source,
        "level": str(level or ""),
        "message": str(message or ""),
        "fields": raw if isinstance(raw, str) else json.dumps(raw, default=str),
    }


def _parse_file_line(line: str, source: str):
    line = line.rstrip("\n")
    if not line:
        return None
    try:
        obj = json.loads(line)
    except Exception:
        return _row(None, source, "", line, line)
    if not isinstance(obj, dict):
        return _row(None, source, "", line, line)
    # Caddy JSON: {"ts": <epoch float>, "level": "...", "msg": "...", ...}
    ts = obj.get("ts")
    level = obj.get("level") or obj.get("lvl") or ""
    msg = obj.get("msg") or obj.get("message") or ""
    return _row(ts, source, level, msg, line)


def _collect_file(path: str, state: dict):
    """Return (rows, new_state) for new bytes in `path` since `state['offset']`.
    Handles rotation (file shrank -> re-read from 0)."""
    rows = []
    try:
        size = os.path.getsize(path)
    except OSError:
        return rows, state
    offset = int(state.get("offset", 0))
    if offset > size:  # rotated/truncated
        offset = 0
    if offset == size:
        return rows, {"offset": size}
    with open(path, "r", errors="replace") as f:
        f.seek(offset)
        data = f.read()
        new_offset = f.tell()
    for line in data.splitlines():
        r = _parse_file_line(line, path)
        if r:
            rows.append(r)
    return rows, {"offset": new_offset}


def _collect_unit(unit: str, state: dict):
    """Return (rows, new_state) for new journald records of `unit` since the
    stored cursor."""
    rows = []
    cmd = ["journalctl", "-u", unit, "-o", "json", "--no-pager", "--show-cursor"]
    cursor = state.get("cursor")
    if cursor:
        cmd += ["--after-cursor", cursor]
    try:
        out = subprocess.run(
            cmd, capture_output=True, text=True, timeout=30, check=False
        ).stdout
    except Exception:
        return rows, state
    new_cursor = cursor
    for line in out.splitlines():
        line = line.strip()
        if not line:
            continue
        # journalctl emits a trailing "-- cursor: <c> --" style line only with
        # some versions; the JSON path carries __CURSOR on every record.
        try:
            obj = json.loads(line)
        except Exception:
            continue
        if "__CURSOR" not in obj:
            continue
        new_cursor = obj.get("__CURSOR", new_cursor)
        rt = obj.get("__REALTIME_TIMESTAMP")
        ts = (int(rt) / 1_000_000) if rt else None
        pri = obj.get("PRIORITY", "")
        rows.append(_row(ts, f"journald:{unit}", pri, obj.get("MESSAGE", ""), obj))
    new_state = {"cursor": new_cursor} if new_cursor else state
    return rows, new_state


# --- writers (pluggable runtime tool) --------------------------------------

_PARQUET_SCHEMA = (
    "ts Float64, component String, instance_id String, "
    "source String, level String, message String, fields String"
)


def _write_parquet_chdb(rows, out_path: str) -> None:
    import chdb  # installed on the box by LogExport._chdb_block

    ndjson_path = out_path + ".ndjson"
    with open(ndjson_path, "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")
    # Read the NDJSON (clickhouse-local, which chDB embeds, allows absolute
    # paths in file()) and ask chDB for Parquet output, then write the bytes.
    # This avoids relying on the INSERT INTO FUNCTION file() write path.
    sql = (
        "SELECT toDateTime64(ts, 3, 'UTC') AS ts, component, instance_id, "
        "source, level, message, fields "
        f"FROM file('{ndjson_path}', 'JSONEachRow', '{_PARQUET_SCHEMA}')"
    )
    try:
        result = chdb.query(sql, "Parquet")
        # chDB result objects expose their payload via bytes(); older builds
        # via .bytes(). Handle both.
        data = result.bytes() if hasattr(result, "bytes") else bytes(result)
        with open(out_path, "wb") as f:
            f.write(data)
    finally:
        try:
            os.remove(ndjson_path)
        except OSError:
            pass


# writer name -> implementation. The seam that lets the shipping tool swap
# without touching the provisioning side (LogExport).
_WRITERS = {"chdb": _write_parquet_chdb}


# --- upload ----------------------------------------------------------------

def _upload(out_path: str, bucket: str, key: str, region: str) -> None:
    import boto3  # part of praktika[infrastructure]

    kwargs = {"region_name": region} if region else {}
    boto3.client("s3", **kwargs).upload_file(out_path, bucket, key)


def _insert_cidb(rows, secret_name, database, table, region) -> None:
    """Insert rows into the CIDB ClickHouse cluster over its HTTP interface,
    mirroring praktika.cidb.CIDB.insert_rows (which this box can't import —
    stdlib only here). The connection blob lives in SSM: {"url": "http://ip:8123",
    "user": .., "password": ..}; null user/password => no auth header (the server
    gates by VPC-CIDR network ACL)."""
    import urllib.parse
    import urllib.request

    import boto3

    kwargs = {"region_name": region} if region else {}
    blob = boto3.client("ssm", **kwargs).get_parameter(
        Name=secret_name, WithDecryption=True
    )["Parameter"]["Value"]
    conn = json.loads(blob)

    lines = []
    for r in rows:
        rr = dict(r)
        # DateTime64(3, 'UTC') from a "YYYY-MM-DD HH:MM:SS.mmm" string (best_effort).
        t = r["ts"]
        rr["ts"] = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(t)) + (
            ".%03d" % int((t % 1) * 1000)
        )
        lines.append(json.dumps(rr))

    params = {
        "database": database,
        "query": f"INSERT INTO {table} FORMAT JSONEachRow",
        "date_time_input_format": "best_effort",
    }
    req = urllib.request.Request(
        conn["url"] + "?" + urllib.parse.urlencode(params),
        data="\n".join(lines).encode("utf-8"),
        method="POST",
    )
    if conn.get("user"):
        req.add_header("X-ClickHouse-User", conn["user"])
    if conn.get("password"):
        req.add_header("X-ClickHouse-Key", conn["password"])
    with urllib.request.urlopen(req, timeout=30) as resp:
        resp.read()


# --- main ------------------------------------------------------------------

def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="praktika component log exporter")
    ap.add_argument("--component", required=True)
    # One or more destinations, comma-separated (e.g. "s3_parquet,cidb") — the
    # rows are collected once and written to each.
    ap.add_argument("--destinations", default="s3_parquet")
    ap.add_argument("--state-dir", required=True)
    ap.add_argument("--region", default="")
    ap.add_argument("--file", dest="files", action="append", default=[])
    ap.add_argument("--unit", dest="units", action="append", default=[])
    # s3_parquet destination
    ap.add_argument("--bucket", default="")
    ap.add_argument("--prefix", default="component-logs")
    ap.add_argument("--writer", default="chdb", choices=sorted(_WRITERS))
    # cidb destination
    ap.add_argument("--cidb-secret", default="")  # SSM param with the connection blob
    ap.add_argument("--cidb-database", default="default")
    ap.add_argument("--cidb-table", default="component_logs")
    args = ap.parse_args(argv)

    os.makedirs(args.state_dir, exist_ok=True)
    instance_id = _imds_instance_id()
    region = _resolve_region(args.region)

    # Collect new records per source, remembering the candidate next state so we
    # only persist it after the upload lands (at-least-once).
    rows = []
    pending_state = {}  # state_path -> new_state
    for path in args.files:
        sp = _state_path(args.state_dir, path)
        got, new_state = _collect_file(path, _read_state(sp))
        rows.extend(got)
        pending_state[sp] = new_state
    for unit in args.units:
        sp = _state_path(args.state_dir, f"unit:{unit}")
        got, new_state = _collect_unit(unit, _read_state(sp))
        rows.extend(got)
        pending_state[sp] = new_state

    if not rows:
        # Nothing new: still persist advanced file offsets so a future rotation
        # is handled from the right place.
        for sp, st in pending_state.items():
            _write_state(sp, st)
        return 0

    for r in rows:
        r["component"] = args.component
        r["instance_id"] = instance_id

    destinations = [d.strip() for d in args.destinations.split(",") if d.strip()]
    written = []
    for dest in destinations:
        if dest == "cidb":
            if not args.cidb_secret:
                raise SystemExit("cidb destination needs --cidb-secret")
            _insert_cidb(
                rows, args.cidb_secret, args.cidb_database, args.cidb_table, region
            )
            written.append(f"cidb:{args.cidb_database}.{args.cidb_table}")
        elif dest == "s3_parquet":
            if not args.bucket:
                raise SystemExit("s3_parquet destination needs --bucket")
            ms = int(time.time() * 1000)
            now = time.gmtime(ms / 1000)
            key = (
                f"{args.prefix.strip('/')}/component={args.component}/"
                f"date={time.strftime('%Y-%m-%d', now)}/hour={time.strftime('%H', now)}/"
                f"{instance_id}-{ms}.parquet"
            )
            out_path = os.path.join(args.state_dir, f"batch-{ms}.parquet")
            try:
                _WRITERS[args.writer](rows, out_path)
                _upload(out_path, args.bucket, key, region)
            finally:
                try:
                    os.remove(out_path)
                except OSError:
                    pass
            written.append(f"s3://{args.bucket}/{key}")
        else:
            raise SystemExit(f"unknown destination {dest!r}")

    # Persist offsets only after ALL destinations wrote (at-least-once for each;
    # a failure on any destination re-ships the window to all next time).
    for sp, st in pending_state.items():
        _write_state(sp, st)
    print(f"exported {len(rows)} rows -> {', '.join(written)}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
