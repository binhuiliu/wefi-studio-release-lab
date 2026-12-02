"""In-memory lab service. Run a separate instance per service and environment."""

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from hmac import compare_digest
from threading import Lock
from uuid import UUID


class Handler(BaseHTTPRequestHandler):
    def operation(self):
        if not compare_digest(self.headers.get("Authorization", ""), f"Bearer {self.server.token}"):
            self.reply(401, {})
            return None
        try:
            prefix, resource, identifier = self.path.split("/")
            if prefix or resource != "operations" or str(UUID(identifier)) != identifier:
                raise ValueError
        except ValueError:
            self.reply(404, {})
            return None
        return identifier

    def reply(self, status, payload):
        data = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        identifier = self.operation()
        if identifier:
            with self.server.lock:
                receipt = self.server.operations.get(identifier)
            self.reply(200 if receipt else 404, receipt or {})

    def do_POST(self):
        identifier = self.operation()
        if not identifier:
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 2048:
                raise ValueError
            payload = json.loads(self.rfile.read(length))
            if set(payload) != {"step", "business_date"} or not all(
                isinstance(value, str) for value in payload.values()
            ):
                raise ValueError
        except (ValueError, TypeError):
            self.reply(400, {})
            return
        with self.server.lock:
            receipt = self.server.operations.get(identifier)
            if receipt:
                code = 409 if any(receipt[key] != value for key, value in payload.items()) else 200
            else:
                status = "failed" if self.server.fail_step == payload["step"] else "success"
                receipt = {"id": identifier, "status": status, **payload}
                self.server.operations[identifier] = receipt
                self.server.started.append(payload["step"])
                code = 201
        if code == 201 and self.server.drop_receipt_step == payload["step"]:
            self.close_connection = True
            return
        self.reply(code, receipt)


def server(address, token, *, fail_step=None, drop_receipt_step=None):
    if not token:
        raise ValueError("Missing lab token")
    http = ThreadingHTTPServer(address, Handler)
    http.token = token
    http.operations = {}
    http.started = []
    http.lock = Lock()
    http.fail_step = fail_step
    http.drop_receipt_step = drop_receipt_step
    return http


if __name__ == "__main__":
    with server(("", 8080), os.environ["LAB_TOKEN"]) as http:
        http.serve_forever()
