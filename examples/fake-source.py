#!/usr/bin/env python3
"""Fake chapter source and webhook receiver for trying Affinity locally.

  GET  /<target>   chapter list for SOURCE_URL='http://127.0.0.1:9100/{target}'
  POST /publish    release the next chapter for every target
  POST /hook       WEBHOOK_URL target; prints each delivery to stdout

Usage: python3 examples/fake-source.py [port]   (default 9100)
"""
import json
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer

latest = 2  # chapters 1..latest exist; a worker's first poll only baselines these


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, code, body=b"", ctype="application/json"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        target = self.path.rstrip("/").split("/")[-1]
        chapters = [
            {"number": n, "title": f"Chapter {n}", "url": f"https://example.com/{target}/{n}"}
            for n in range(1, latest + 1)
        ]
        self.reply(200, json.dumps(chapters).encode())

    def do_POST(self):
        global latest
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if self.path == "/publish":
            latest += 1
            self.reply(200, f"latest chapter is now {latest}\n".encode(), "text/plain")
        elif self.path == "/hook":
            print(self.headers.get("Idempotency-Key", ""), body.decode(), flush=True)
            self.reply(204)
        else:
            self.reply(404)


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 9100
    HTTPServer(("127.0.0.1", port), Handler).serve_forever()
