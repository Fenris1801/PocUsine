from __future__ import annotations

import json
import logging
import time
from asyncio import Queue
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.parse import parse_qs, urlsplit

from ingestion import CloudMessage
from jumeauxNumerique import JumeauxNumerique

log = logging.getLogger("cloud.web")
_INDEX = Path(__file__).with_name("static") / "index.html"


class MonitoringServer:
    def __init__(
        self,
        twin: JumeauxNumerique,
        queue: Queue[CloudMessage],
        host: str,
        port: int,
    ):
        index_html = _INDEX.read_bytes()

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                parsed = urlsplit(self.path)
                path = parsed.path
                if path == "/":
                    self._respond(200, "text/html; charset=utf-8", index_html)
                elif path == "/api/monitoring":
                    try:
                        body = self._monitoring_json()
                    except Exception:
                        log.exception("Erreur de lecture du monitoring")
                        body = json.dumps(
                            {"error": "Erreur de lecture du monitoring"}
                        ).encode("utf-8")
                        self._respond(500, "application/json; charset=utf-8", body)
                    else:
                        self._respond(200, "application/json; charset=utf-8", body)
                elif path == "/api/history":
                    query = parse_qs(parsed.query)
                    machine = query.get("machine", [""])[0]
                    if not machine:
                        self._respond(400, "text/plain; charset=utf-8", b"machine is required")
                        return
                    try:
                        body = json.dumps(
                            {
                                "machine": machine,
                                "points": twin.machine_history(machine),
                            },
                            ensure_ascii=False,
                        ).encode("utf-8")
                    except Exception:
                        log.exception("Erreur de lecture de l'historique %s", machine)
                        self._respond(
                            500,
                            "application/json; charset=utf-8",
                            b'{"error":"Erreur de lecture de l historique"}',
                        )
                    else:
                        self._respond(200, "application/json; charset=utf-8", body)
                else:
                    self._respond(404, "text/plain; charset=utf-8", b"Not found")

            def _monitoring_json(self) -> bytes:
                payload = {
                    "timestamp": time.time(),
                    "queue": {"size": queue.qsize(), "max": queue.maxsize},
                    "machines": twin.dashboard_snapshot(),
                }
                return json.dumps(payload, ensure_ascii=False).encode("utf-8")

            def _respond(self, status: int, content_type: str, body: bytes) -> None:
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args) -> None:
                log.info("%s - %s", self.address_string(), format % args)

        self._server = ThreadingHTTPServer((host, port), Handler)
        self._thread = Thread(
            target=self._server.serve_forever,
            name="cloud-monitoring-http",
            daemon=True,
        )
        self._started = False

    def start(self) -> None:
        self._thread.start()
        self._started = True
        host, port = self._server.server_address[:2]
        log.info("interface de monitoring disponible sur http://%s:%d", host, port)

    def close(self) -> None:
        if self._started:
            self._server.shutdown()
            self._thread.join()
        self._server.server_close()
