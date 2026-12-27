"""A very small web server: a function gets the method, the path, the query and the body, and returns a status and a value."""
import json
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit


def serve(answer):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def handle_any(self):
            url = urlsplit(self.path)
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            kind = "application/json"
            try:
                if url.path == "/health":
                    status, value = 200, {"ok": True}
                else:
                    status, value, *more = answer(self.command, url.path, parse_qs(url.query), body)
                    kind = more[0] if more else kind
            except Exception as problem:
                traceback.print_exc()
                status, value = 503, {"error": str(problem)}
            data = value if isinstance(value, bytes) else json.dumps(value).encode()
            self.send_response(status)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        do_GET = do_POST = handle_any

        def log_message(self, form, *args):
            if self.path != "/health":
                print(form % args)

    ThreadingHTTPServer(("", 8000), Handler).serve_forever()
