import json
import os
import platform
import time
from http.server import HTTPServer, BaseHTTPRequestHandler
from pathlib import Path

import psutil

START = time.time()
psutil.cpu_percent(interval=None) 
DISK = "C:\\" if os.name == "nt" else "/"
PAGE = (Path(__file__).parent / "index.html").read_text(encoding="utf-8")

def stats():
    vm = psutil.virtual_memory()
    du = psutil.disk_usage(DISK)
    procs = []
    for p in psutil.process_iter(["name", "memory_info"]):
        try:
            procs.append((p.info["name"] or "?", p.info["memory_info"].rss))
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    top = sorted(procs, key=lambda x: x[1], reverse=True)[:5]
    return {
        "host": platform.node(),
        "cpu": psutil.cpu_percent(interval=None),
        "cores": psutil.cpu_count(),
        "ram_used": vm.used, "ram_total": vm.total,
        "disk_used": du.used, "disk_total": du.total,
        "uptime": int(time.time() - START),
        "top": [{"name": n, "mb": round(m / 1048576)} for n, m in top],
    }

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/api/stats":
            body, ctype = json.dumps(stats()).encode(), "application/json"
        else:
            body, ctype = PAGE.encode(), "text/html; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass

print("http://localhost:8080")
HTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
