"""Récepteur d'alertes (alerting simulé) : reçoit les webhooks Grafana, les affiche et les archive.

En production : Slack / PagerDuty / mail. Ici : `docker compose logs alert-sink` et http://localhost:8099
(dernières notifications). Archive JSON lines : /data/alerts.jsonl (monté sur ./data/alerts, hors Git).
"""
import json
import os
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LOG = os.getenv("ALERT_LOG", "/data/alerts.jsonl")
os.makedirs(os.path.dirname(LOG), exist_ok=True)


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
        now = datetime.now(UTC).isoformat(timespec="seconds")
        for a in body.get("alerts", []):
            rec = {"received_at": now, "status": a.get("status"), "alertname": a["labels"].get("alertname"),
                   "severity": a["labels"].get("severity"), "slo": a["labels"].get("slo"),
                   "summary": a.get("annotations", {}).get("summary"), "startsAt": a.get("startsAt"),
                   "values": a.get("values")}
            icon = "🔥 FIRING " if rec["status"] == "firing" else "✅ RESOLVED"
            print(f"{now} {icon} [{rec['severity']}] {rec['alertname']} (SLO {rec['slo']}) — {rec['summary']}",
                  flush=True)
            with open(LOG, "a") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        self.send_response(200)
        self.end_headers()

    def do_GET(self):
        lines = open(LOG).read().splitlines()[-50:] if os.path.exists(LOG) else []
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.end_headers()
        self.wfile.write(json.dumps([json.loads(x) for x in reversed(lines)], ensure_ascii=False,
                                    indent=1).encode())

    def log_message(self, *args):  # pas de log d'accès HTTP
        pass


if __name__ == "__main__":
    print("alert-sink prêt sur :8080", flush=True)
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
