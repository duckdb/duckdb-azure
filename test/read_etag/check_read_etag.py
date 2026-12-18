#!/usr/bin/env python3
"""Range reads are pinned to the ETag seen at open: a file replaced between two reads of one handle fails the read.

Usage: check_read_etag.py <azure.duckdb_extension> [--azurite <connection string> <container>]

A query reads a file in several ranges on one handle. Each range read checks the ETag the server returns against the
one seen at open, so if the file is replaced in between, the next read fails with "ETag ... changed after it was
opened" instead of returning a mix of the two versions. SQL cannot replace a file between two reads of one query, so
a small C++ driver (read_driver.cpp) is built against the libduckdb.so next to the extension and reads files through
DuckDB's file system. Both file systems run against an in-process mock over plain HTTP (which, like Azure, gives each
write a new ETag and honours If-Match on downloads): abfss:// (DFS) and az:// (Blob). With --azurite, the az:// cases also run against Azurite, including a file opened from a
glob (its ETag then comes from the listing). Needs the Python standard library and a C++ compiler ($CXX, else the
one in the build's CMakeCache.txt, else c++).
"""

import email.utils
import http.server
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import threading
import urllib.parse
import uuid

ACCT = "acct"


class Store:
    def __init__(self):
        self.lock = threading.Lock()
        self.files = {}  # path -> (bytes, etag)
        self.staged = {}  # DFS: path -> {position: bytes}; Blob: path -> {block id: bytes}
        self.etag = 0
        self.replace_after = {}  # path -> (offset, bytes): replace path after serving a range read starting at offset

    def put(self, path, data):
        self.etag += 1
        self.files[path] = (data, f'"0x{self.etag:x}"')
        return self.files[path][1]


STORE = Store()


class Mock(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def handle_expect_100(self):
        # As in test/null_if_exists: with an empty body, answer with the final status only
        if int(self.headers.get("Content-Length") or 0) == 0:
            return True
        return super().handle_expect_100()

    def log_message(self, *args):
        if os.environ.get("MOCK_LOG"):
            sys.stderr.write("mock: " + (args[0] % args[1:]) + "\n")

    def parse(self):
        url = urllib.parse.urlsplit(self.path)
        query = {k: v[0] for k, v in urllib.parse.parse_qs(url.query, keep_blank_values=True).items()}
        parts = urllib.parse.unquote(url.path).lstrip("/").split("/", 2)  # account, container, path
        return (parts[2] if len(parts) > 2 else ""), query

    def body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(n) if n else b""

    def reply(self, code, body=b"", headers=None, head=False, error=None):
        self.send_response(code)
        headers = dict(headers or {})
        headers.setdefault("Last-Modified", email.utils.formatdate(usegmt=True))
        headers.setdefault("x-ms-request-server-encrypted", "true")
        if error:
            headers["x-ms-error-code"] = error
            if not head:
                body = f'<?xml version="1.0" encoding="utf-8"?><Error><Code>{error}</Code><Message>{error}</Message></Error>'
                body, headers["Content-Type"] = body.encode(), "application/xml"
        if "Content-Length" not in headers:
            self.send_header("Content-Length", str(0 if head else len(body)))
        for k, v in headers.items():
            self.send_header(k, v)
        self.end_headers()
        if not head:
            self.wfile.write(body)

    def blob_headers(self, path):
        return {
            "ETag": STORE.files[path][1],
            "x-ms-blob-type": "BlockBlob",
            "x-ms-creation-time": email.utils.formatdate(usegmt=True),
            "x-ms-lease-state": "available",
            "x-ms-lease-status": "unlocked",
            "x-ms-server-encrypted": "true",
            "Content-Type": "application/octet-stream",
        }

    def do_HEAD(self):
        path, _ = self.parse()
        with STORE.lock:
            if path not in STORE.files:
                return self.reply(404, head=True, error="BlobNotFound")
            headers = dict(self.blob_headers(path), **{"Content-Length": str(len(STORE.files[path][0]))})
        self.reply(200, headers=headers, head=True)

    def do_GET(self):
        path, _ = self.parse()
        with STORE.lock:
            if path not in STORE.files:
                return self.reply(404, error="BlobNotFound")
            (data, etag), headers = STORE.files[path], self.blob_headers(path)
        if_match = self.headers.get("If-Match")
        if if_match is not None and if_match != "*" and if_match != etag:
            return self.reply(412, error="ConditionNotMet")
        code = 200
        rng = self.headers.get("x-ms-range") or self.headers.get("Range")
        if rng:
            lo, hi = rng.split("=")[1].split("-")
            lo, hi = int(lo), min(int(hi) if hi else len(data) - 1, len(data) - 1)
            headers["Content-Range"] = f"bytes {lo}-{hi}/{len(data)}"
            data, code = data[lo : hi + 1], 206
            with STORE.lock:
                if STORE.replace_after.get(path, (None,))[0] == lo:
                    STORE.put(path, STORE.replace_after.pop(path)[1])
        self.reply(code, data, headers)

    def do_PUT(self):
        path, query = self.parse()
        data = self.body()
        with STORE.lock:
            if query.get("resource") == "file":  # DFS Path - Create
                STORE.staged[path] = {}
                return self.reply(201, headers={"ETag": STORE.put(path, b"")})
            if query.get("comp") == "block":  # Blob Put Block
                STORE.staged.setdefault(path, {})[query["blockid"]] = data
                return self.reply(201)
            if query.get("comp") == "blocklist":  # Blob Put Block List
                ids = re.findall(rb"<(?:Latest|Uncommitted|Committed)>([^<]*)</", data)
                staged = STORE.staged.get(path, {})
                return self.reply(201, headers={"ETag": STORE.put(path, b"".join(staged[i.decode()] for i in ids))})
        self.reply(400, error="UnsupportedOperation")

    def do_PATCH(self):  # DFS Path - Update (append, flush)
        path, query = self.parse()
        data = self.body()
        with STORE.lock:
            if path not in STORE.files:
                return self.reply(404, error="PathNotFound")
            position = int(query.get("position", "0"))
            if query.get("action") == "append":
                STORE.staged.setdefault(path, {})[position] = data
                return self.reply(202)
            if query.get("action") == "flush":
                content = STORE.files[path][0]
                for pos, chunk in sorted(STORE.staged.get(path, {}).items()):
                    content = content[:pos] + chunk
                STORE.staged[path] = {}
                return self.reply(200, headers={"ETag": STORE.put(path, content[:position])})
        self.reply(400, error="UnsupportedOperation")


def compiler(build_dir):
    if os.environ.get("CXX"):
        return os.environ["CXX"]
    cache = build_dir / "CMakeCache.txt"
    if cache.exists():
        m = re.search(r"^CMAKE_CXX_COMPILER:\w+=(.+)$", cache.read_text(errors="replace"), re.M)
        if m and m.group(1).strip():
            return m.group(1).strip()
    return "c++"


def build_driver(extension, out_dir):
    here = pathlib.Path(__file__).resolve().parent
    root = here.parent.parent
    build_dir = pathlib.Path(extension).resolve().parent.parent.parent
    libdir = build_dir / "src"
    driver = pathlib.Path(out_dir) / "read_driver"
    cmd = [compiler(build_dir), "-std=c++17", "-O1", f"-I{root / 'duckdb' / 'src' / 'include'}"]
    cmd += [str(here / "read_driver.cpp"), f"-L{libdir}", "-lduckdb", f"-Wl,-rpath,{libdir}", "-pthread"]
    subprocess.run(cmd + ["-o", str(driver)], check=True)
    return str(driver)


class Runner:
    def __init__(self, driver, extension, connection_string, tmp, extra_setup=""):
        self.driver, self.extension = driver, extension
        self.setup = pathlib.Path(tmp) / f"setup-{uuid.uuid4().hex[:8]}.sql"
        self.setup.write_text(
            "SET azure_transport_option_type = 'curl';\n"
            f"CREATE SECRET s (TYPE azure, CONNECTION_STRING '{connection_string}');\n" + extra_setup
        )

    def __call__(self, *args):
        proc = subprocess.run(
            [self.driver, self.extension, str(self.setup), *args], capture_output=True, text=True, timeout=120
        )
        out = proc.stdout.strip()
        if proc.returncode != 0:
            out += f" | exit={proc.returncode}"
        if proc.stderr.strip():
            out += " | stderr: " + proc.stderr.strip().replace("\n", " / ")
        return out


def cases(run, run_unsafe, run_chunked, base, glob):
    """(name, got, ok) for one backend; base is a fresh directory URL ending in '/'.

    run_chunked reads in 2-byte chunks; it is given only for the mock, which can replace a file between two chunks.
    """
    out = []

    def check(name, got, want):
        ok = want(got) if callable(want) else got == want
        out.append((name, got, ok))

    def key(url):  # the mock's path for url (the container is the URL's host in every base used here)
        return urllib.parse.unquote(urllib.parse.urlsplit(url).path).lstrip("/")

    def changed(url):
        return lambda got: got.startswith(f"first=AAAA error: ETag on reading file '{url}' changed after it was opened")

    # unchanged file: both ranges come from the version that was opened
    url = base + "unchanged.txt"
    check("unchanged: written", run("write", url, "AAAABBBB"), "written")
    check("unchanged: read", run("read", url, "-"), "first=AAAA second=BBBB")

    # file replaced between two range reads of one handle: the second read fails instead of returning "DDDD"
    url = base + "replaced.txt"
    run("write", url, "AAAABBBB")
    check("replaced: read fails", run("read", url, "CCCCDDDD"), changed(url))
    check("replaced: new version readable", run("read", url, "-"), "first=CCCC second=DDDD")

    # the same, for a file opened from a glob: the ETag comes from the listing, not from a HEAD
    if glob:
        url = base + "globbed.txt"
        run("write", url, "AAAABBBB")
        check("glob unchanged: read", run("glob", url, "-"), "first=AAAA second=BBBB")
        check("glob replaced: read fails", run("glob", url, "CCCCDDDD"), changed(url))

    # file replaced between the chunks of one read: the SDK pins later chunks to the first one's ETag (412)
    if run_chunked:
        url = base + "chunked.txt"
        run("write", url, "AAAABBBB")
        with STORE.lock:
            STORE.replace_after[key(url)] = (4, b"CCCCDDDD")
        check("replaced between chunks: read fails", run_chunked("read", url, "-"), changed(url))

    # unsafe_disable_etag_checks (httpfs's setting) turns the check off: the read mixes the two versions
    url = base + "unsafe.txt"
    run("write", url, "AAAABBBB")
    check(
        "unsafe_disable_etag_checks: read mixes versions", run_unsafe("read", url, "CCCCDDDD"), "first=AAAA second=DDDD"
    )
    return out


def main():
    args = sys.argv[1:]
    if not args:
        print(__doc__)
        return 2
    extension, azurite = args[0], None
    if len(args) >= 4 and args[1] == "--azurite":
        azurite = (args[2], args[3])

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Mock)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    endpoint = f"http://127.0.0.1:{server.server_address[1]}/{ACCT}"
    mock_cs = (
        f"DefaultEndpointsProtocol=http;AccountName={ACCT};AccountKey=a2V5;"
        f"BlobEndpoint={endpoint};DfsEndpoint={endpoint}"
    )
    unsafe = "SET unsafe_disable_etag_checks = true;\n"
    chunked = "SET azure_read_transfer_chunk_size = 2;\n"

    results = []
    with tempfile.TemporaryDirectory() as tmp:
        driver = build_driver(extension, tmp)
        run, run_unsafe = Runner(driver, extension, mock_cs, tmp), Runner(driver, extension, mock_cs, tmp, unsafe)
        run_chunked = Runner(driver, extension, mock_cs, tmp, chunked)
        for prefix in ("abfss://fs/", "az://fs/"):
            base = prefix + f"t-{uuid.uuid4().hex[:8]}/"
            got = cases(run, run_unsafe, run_chunked, base, glob=False)
            results += [(f"mock {prefix}: {n}", g, ok) for n, g, ok in got]
        if azurite:
            connection_string, container = azurite
            run = Runner(driver, extension, connection_string, tmp)
            run_unsafe = Runner(driver, extension, connection_string, tmp, unsafe)
            base = f"az://{container}/read-etag-{uuid.uuid4().hex[:8]}/"
            results += [(f"azurite az://: {n}", g, ok) for n, g, ok in cases(run, run_unsafe, None, base, glob=True)]
    server.shutdown()

    failures = 0
    for name, got, ok in results:
        print(f"{'ok  ' if ok else 'FAIL'} {name}" + ("" if ok else f"\n  got: {got!r}"))
        failures += not ok
    print(f"{len(results) - failures}/{len(results)} passed" + ("" if azurite else "; Azurite not run (no --azurite)"))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
