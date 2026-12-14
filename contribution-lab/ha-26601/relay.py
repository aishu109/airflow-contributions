"""Forward real scheduler UDP datagrams unchanged, plus an experimental mirror.

The two ports identify the sending scheduler independently of the actual metric.
No scheduler code is patched. The mirror is only a proof of the proposed metric
identity and expiry mechanism; it is not an upstream fix.
"""
import json
import re
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

lock = threading.Lock()
state = {}
pattern = re.compile(rb'^airflow\.executor\.running_tasks:([0-9]+(?:\.[0-9]+)?)\|g(?:\|.*)?$')
dest = ("exporter", 9125)


def receive(port, name):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as listener, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
        listener.bind(("0.0.0.0", port))
        while True:
            packet, _ = listener.recvfrom(65535)
            sender.sendto(packet, dest)
            for line in packet.splitlines():
                match = pattern.fullmatch(line)
                if match:
                    value = float(match.group(1))
                    with lock:
                        state[name] = {"value": value, "time": time.time(), "line": line.decode()}
                    mirror = f"airflow.repro.running_tasks_by_scheduler.{name}:{value}|g"
                    sender.sendto(mirror.encode(), dest)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        with lock:
            body = json.dumps(state).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)


for port, name in [(8125, "a"), (8126, "b")]:
    threading.Thread(target=receive, args=(port, name), daemon=True).start()
ThreadingHTTPServer(("0.0.0.0", 8765), Handler).serve_forever()
