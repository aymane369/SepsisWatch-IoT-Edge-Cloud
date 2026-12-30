"""Exporteur Prometheus léger pour SepsisWatch (sans modifier les services P1/P2).

Lit périodiquement TimescaleDB (`mesures`, `predictions`) et l'état de l'API `labo`
pour exposer des métriques techniques et cliniques sur :9100/metrics.
"""
import os
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

import psycopg

PORT = int(os.environ.get("METRICS_PORT", "9100"))
LABO_URL = os.environ.get("LABO_URL", "http://labo:8000/sante")


def check_labo():
    try:
        with urllib.request.urlopen(LABO_URL, timeout=2) as resp:
            return 1 if resp.status == 200 else 0
    except Exception:
        return 0


def collect_metrics():
    lignes = [
        "# HELP sepsiswatch_labo_up Disponibilité de l'API labo (1 = ok, 0 = panne)",
        "# TYPE sepsiswatch_labo_up gauge",
        f"sepsiswatch_labo_up {check_labo()}",
    ]
    try:
        with psycopg.connect(
            host=os.environ.get("TIMESCALE_HOST", "timescaledb"),
            user=os.environ["TIMESCALE_USER"],
            password=os.environ["TIMESCALE_PASSWORD"],
            dbname=os.environ["TIMESCALE_DB"],
            connect_timeout=3,
        ) as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT
                        COUNT(*)::bigint,
                        COUNT(*) FILTER (WHERE ecrit_a > now() - interval '1 minute')::bigint,
                        COUNT(DISTINCT patient_id) FILTER (WHERE time > now() - interval '2 minutes')::bigint,
                        COUNT(DISTINCT service) FILTER (WHERE time > now() - interval '2 minutes')::bigint,
                        COALESCE(percentile_cont(0.5) WITHIN GROUP (
                            ORDER BY EXTRACT(EPOCH FROM (ecrit_a - time)) * 1000
                        ) FILTER (WHERE ecrit_a > now() - interval '5 minutes'), 0),
                        COALESCE(percentile_cont(0.95) WITHIN GROUP (
                            ORDER BY EXTRACT(EPOCH FROM (ecrit_a - time)) * 1000
                        ) FILTER (WHERE ecrit_a > now() - interval '5 minutes'), 0),
                        COALESCE(AVG(risque_edge) FILTER (WHERE ecrit_a > now() - interval '5 minutes'), 0)
                    FROM mesures""")
                m_tot, m_1m, p_act, s_act, lat_p50, lat_p95, edge_mean = cur.fetchone()

                cur.execute("""
                    SELECT
                        COUNT(*)::bigint,
                        COUNT(*) FILTER (WHERE alerte IS TRUE)::bigint,
                        COALESCE(percentile_cont(0.95) WITHIN GROUP (
                            ORDER BY EXTRACT(EPOCH FROM (recu_a - time))
                        ) FILTER (WHERE recu_a > now() - interval '1 hour'), 0),
                        COALESCE(AVG(risque) FILTER (WHERE recu_a > now() - interval '1 hour'), 0)
                    FROM predictions""")
                pr_tot, pr_alert, cloud_p95, cloud_mean = cur.fetchone()

        lignes += [
            "# HELP sepsiswatch_timescale_up Disponibilité de TimescaleDB",
            "# TYPE sepsiswatch_timescale_up gauge",
            "sepsiswatch_timescale_up 1",
            "# HELP sepsiswatch_mesures_total Nombre total de mesures dans TimescaleDB",
            "# TYPE sepsiswatch_mesures_total counter",
            f"sepsiswatch_mesures_total {m_tot}",
            "# HELP sepsiswatch_mesures_last_1m Mesures ingérées sur la dernière minute",
            "# TYPE sepsiswatch_mesures_last_1m gauge",
            f"sepsiswatch_mesures_last_1m {m_1m}",
            "# HELP sepsiswatch_active_patients Patients actifs (dernières 2 min)",
            "# TYPE sepsiswatch_active_patients gauge",
            f"sepsiswatch_active_patients {p_act}",
            "# HELP sepsiswatch_active_services Services actifs (dernières 2 min)",
            "# TYPE sepsiswatch_active_services gauge",
            f"sepsiswatch_active_services {s_act}",
            "# HELP sepsiswatch_edge_latency_ms_p50 Latence médiane simulateur -> TimescaleDB (ms, 5 min)",
            "# TYPE sepsiswatch_edge_latency_ms_p50 gauge",
            f"sepsiswatch_edge_latency_ms_p50 {float(lat_p50):.2f}",
            "# HELP sepsiswatch_edge_latency_ms_p95 Latence p95 simulateur -> TimescaleDB (ms, 5 min)",
            "# TYPE sepsiswatch_edge_latency_ms_p95 gauge",
            f"sepsiswatch_edge_latency_ms_p95 {float(lat_p95):.2f}",
            "# HELP sepsiswatch_edge_risk_mean Risque Edge moyen (5 min)",
            "# TYPE sepsiswatch_edge_risk_mean gauge",
            f"sepsiswatch_edge_risk_mean {float(edge_mean):.4f}",
            "# HELP sepsiswatch_predictions_total Nombre total de prédictions Cloud reçues",
            "# TYPE sepsiswatch_predictions_total counter",
            f"sepsiswatch_predictions_total {pr_tot}",
            "# HELP sepsiswatch_predictions_alerts_total Nombre total d'alertes Cloud reçues",
            "# TYPE sepsiswatch_predictions_alerts_total counter",
            f"sepsiswatch_predictions_alerts_total {pr_alert}",
            "# HELP sepsiswatch_cloud_lag_s_p95 Délai p95 mesure -> prédiction Cloud reçue (s, 1 h)",
            "# TYPE sepsiswatch_cloud_lag_s_p95 gauge",
            f"sepsiswatch_cloud_lag_s_p95 {float(cloud_p95):.2f}",
            "# HELP sepsiswatch_cloud_risk_mean Risque Cloud LightGBM moyen (1 h)",
            "# TYPE sepsiswatch_cloud_risk_mean gauge",
            f"sepsiswatch_cloud_risk_mean {float(cloud_mean):.4f}",
        ]
    except Exception:
        lignes += [
            "# HELP sepsiswatch_timescale_up Disponibilité de TimescaleDB",
            "# TYPE sepsiswatch_timescale_up gauge",
            "sepsiswatch_timescale_up 0",
        ]
    return "\n".join(lignes) + "\n"


class MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/metrics":
            body = collect_metrics().encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif self.path == "/health":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, format, *args):
        return  # silence les logs HTTP répétitifs


if __name__ == "__main__":
    print(f"[exporteur] métriques Prometheus sur :{PORT}/metrics (t={int(time.time())})")
    HTTPServer(("0.0.0.0", PORT), MetricsHandler).serve_forever()
