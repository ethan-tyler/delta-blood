"""S3-compatible and Azure Blob stores on 127.0.0.1 that keeps objects in memory, notes every request and can misbehave on purpose.

The fixtures check synthetic credentials and request shapes. They do not verify signatures or contact live providers.
"""
from base64 import urlsafe_b64decode, urlsafe_b64encode
from dataclasses import dataclass
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import re
import socket
import sys
from threading import Lock, Thread
from urllib.parse import parse_qsl, unquote
from xml.sax.saxutils import escape


@dataclass
class Asked:
    """A request. `kind` is list, probe (the last byte) or read."""
    kind: str
    target: str
    key: str
    range: str
    query: dict


@dataclass
class Answer:
    """What to send for an object. A fault changes it: `total` is the size claimed, `cut` the bytes sent before hanging up,
    `place` another Content-Range."""
    body: bytes
    total: int
    tag: str
    status: int = 206
    cut: int | None = None
    place: str | None = None


def tag_of(data):
    return f'"{sha256(data).hexdigest()[:32]}"'


class Store:
    def __init__(self, access_key):
        self.access_key = access_key
        self.lock = Lock()
        self.reset()
        store = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_HEAD(self):
                store.head(self)

            def do_GET(self):
                store.serve(self)

            def __getattr__(self, name):
                # Any other method would be a write, or a request that the reader has no reason to make.
                if name.startswith("do_"):
                    return lambda: store.refuse(self)
                raise AttributeError(name)

            def log_message(self, *args):
                pass

        class Server(ThreadingHTTPServer):
            def handle_error(self, request, client_address):
                # The reader hangs up on an answer that it refuses.
                if not isinstance(sys.exc_info()[1], ConnectionError):
                    super().handle_error(request, client_address)

        self.server = Server(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.address = f"http://127.0.0.1:{self.server.server_port}"
        Thread(target=self.server.serve_forever, daemon=True).start()

    def reset(self):
        self.objects = {}
        self.asked = []
        self.wrong = []
        self.page_size = 1000
        self.flat = False
        # Called with the number of the page and its text, for another text or a status.
        self.on_page = lambda number, text: text
        # The size that a page claims, if not its own. No more than the page is sent, and the connection stays open.
        self.page_claim = None
        # Called with the request and the answer, which it may change.
        self.on_object = lambda asked, answer: None
        self.pages = 0

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def put(self, key, data):
        """`key` starts with the bucket."""
        self.objects[key] = data

    def put_tree(self, at, directory):
        for path in sorted(directory.rglob("*")):
            if path.is_file():
                self.put(f"{at}/{path.relative_to(directory).as_posix()}", path.read_bytes())

    # ---- Requests

    def head(self, http):
        self.refuse(http)

    def refuse(self, http):
        with self.lock:
            self.wrong.append(f"{http.command} {http.path}")
        self.send(http, 501, b"")

    def serve(self, http):
        raw, _, text = http.path.partition("?")
        query = dict(parse_qsl(text, keep_blank_values=True))
        path = unquote(raw)[1:]
        with self.lock:
            if f"Credential={self.access_key}/" not in http.headers.get("Authorization", ""):
                self.wrong.append(f"not signed with {self.access_key}: {http.path}")
            if "list-type" in query:
                self.list(http, path.rstrip("/"), query)
            else:
                self.read(http, path, query)

    def list(self, http, bucket, query):
        self.asked.append(Asked("list", http.path, bucket, "", query))
        self.pages += 1
        prefix, token = query.get("prefix", ""), query.get("continuation-token")
        after = urlsafe_b64decode(token[2:]).decode() if token else ""
        names = [k[len(bucket) + 1:] for k in self.objects if k.startswith(f"{bucket}/{prefix}")]
        if query.get("delimiter") and not self.flat:
            cut = len(prefix)
            names = {n[:cut] + n[cut:].split("/")[0] + ("/" if "/" in n[cut:] else "") for n in names}
        names = sorted(n for n in names if n > after)
        size = min(self.page_size, int(query.get("max-keys", 1000)))
        page, more = names[:size], len(names) > size
        body = []
        for name in page:
            data = self.objects.get(f"{bucket}/{name}")
            if data is None:
                body.append(f"<CommonPrefixes><Prefix>{escape(name)}</Prefix></CommonPrefixes>")
            else:
                body.append(f"<Contents><Key>{escape(name)}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified>"
                            f"<ETag>{escape(tag_of(data), {chr(34): '&quot;'})}</ETag><Size>{len(data)}</Size></Contents>")
        # A token is opaque, and has characters that have to be escaped in XML and in a URL.
        follow = f"<NextContinuationToken>&amp;+{urlsafe_b64encode(page[-1].encode()).decode()}</NextContinuationToken>" if more else ""
        sent = f"<ContinuationToken>{escape(token)}</ContinuationToken>" if token else ""
        text = ('<?xml version="1.0" encoding="UTF-8"?>\n<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                f"<Name>{bucket}</Name><Prefix>{escape(prefix)}</Prefix>{sent}<KeyCount>{len(page)}</KeyCount><MaxKeys>{size}</MaxKeys>"
                f"<Delimiter>/</Delimiter><IsTruncated>{str(more).lower()}</IsTruncated>{''.join(body)}{follow}</ListBucketResult>")
        text = self.on_page(self.pages, text)
        if isinstance(text, int):
            return self.send(http, text, b"")
        self.send(http, 200, text if isinstance(text, bytes) else text.encode(), {"Content-Type": "application/xml"}, claim=self.page_claim)

    def read(self, http, key, query):
        asked = http.headers.get("Range", "")
        note = Asked("probe" if asked == "bytes=-1" else "read", http.path, key, asked, query)
        self.asked.append(note)
        data = self.objects.get(key)
        if data is None or query:
            return self.send(http, 404, b"")
        found = re.fullmatch(r"bytes=(\d*)-(\d*)", asked)
        if not found:
            return self.send(http, 200, data, {"ETag": tag_of(data)})
        first, last = found.groups()
        start = int(first) if first else max(0, len(data) - int(last))
        end = min(len(data), int(last) + 1) if first and last else len(data)
        if start >= end:
            return self.send(http, 416, b"", {"Content-Range": f"bytes */{len(data)}"})
        a = Answer(data[start:end], len(data), tag_of(data))
        self.on_object(note, a)
        headers = {"Content-Range": f"bytes {a.total - len(a.body) if not first else start}-{a.total - 1 if not first else end - 1}/{a.total}"}
        if a.place is not None:
            headers["Content-Range"] = a.place
        if a.status == 200:
            del headers["Content-Range"]
        if a.tag:
            headers["ETag"] = a.tag
        self.send(http, a.status, a.body, headers, a.cut)

    def send(self, http, status, body, headers=None, cut=None, claim=None):
        http.send_response(status)
        for name, value in (headers or {}).items():
            http.send_header(name, value)
        http.send_header("Content-Length", str(len(body) if claim is None else claim))
        http.end_headers()
        http.wfile.write(body if cut is None else body[:cut])
        if cut is not None:
            http.wfile.flush()
            http.close_connection = True
            http.connection.shutdown(socket.SHUT_RDWR)


class AzureStore(Store):
    """Azure Blob List Blobs, HEAD and GET through a scoped test secret."""

    def serve(self, http):
        raw, _, text = http.path.partition("?")
        query = dict(parse_qsl(text, keep_blank_values=True))
        path = unquote(raw)[1:]
        with self.lock:
            if http.headers.get("Authorization") != f"Bearer {self.access_key}":
                self.wrong.append(f"missing test bearer: {http.path}")
            if query.get("comp") == "list":
                return self.list(http, path, query)
            if http.headers.get("Range"):
                return self.read(http, path, query)
            head = http.command == "HEAD"
            note = Asked("probe" if head else "read", http.path, path, "", query)
            self.asked.append(note)
            if path not in self.objects or query:
                return self.send(http, 404, b"")
            data = self.objects[path]
            answer = Answer(b"" if head else data, len(data), tag_of(data), 200)
            self.on_object(note, answer)
            self.send(http, answer.status, answer.body, {"ETag": answer.tag} if answer.tag else {},
                      claim=answer.total if head else None)

    head = serve

    def list(self, http, bucket, query):
        self.asked.append(Asked("list", http.path, bucket, "", query))
        self.pages += 1
        prefix, marker = query.get("prefix", ""), query.get("marker", "")
        if query.get("restype") != "container" or query.get("delimiter") != "/" or not prefix.endswith("/_delta_log/"):
            self.wrong.append(http.path)
        keys = sorted(k[len(bucket) + 1:] for k in self.objects if k.startswith(f"{bucket}/{prefix}"))
        start = int(marker[2:]) if marker.startswith("&+") else 0
        end = start + self.page_size
        next_marker = f"&amp;+{end}" if end < len(keys) else ""
        blobs = "".join(f"<Blob><Name>{escape(k)}</Name><Properties><Content-Length>1</Content-Length></Properties></Blob>"
                        for k in keys[start:end])
        text = (f'<EnumerationResults ServiceEndpoint="https://onelake.blob.fabric.microsoft.com/" ContainerName="{bucket}">'
                f'<Prefix>{escape(prefix)}</Prefix><Marker>{escape(marker)}</Marker><Delimiter>/</Delimiter>'
                f'<Blobs>{blobs}<BlobPrefix><Name>{escape(prefix)}_sidecars/</Name></BlobPrefix></Blobs>'
                f'<NextMarker>{next_marker}</NextMarker></EnumerationResults>')
        self.send(http, 200, self.on_page(self.pages, text).encode(), {"Content-Type": "application/xml"})
