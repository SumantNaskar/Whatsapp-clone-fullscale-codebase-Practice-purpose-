"""Concept: configuration is code. A renamed metric would leave a panel empty, and nobody would notice."""
import json
import re
from pathlib import Path
from prometheus_client import REGISTRY
from app import metrics  # registers them
from app.monitor import Monitor

ROOT = Path(__file__).parent.parent
MONITORED = {"whatsapp_outbox_waiting", "whatsapp_outbox_oldest_seconds", "whatsapp_consumer_lag"}

def exported():
    names = {sample.name for family in REGISTRY.collect() for sample in family.samples}
    histograms = {family.name+"_bucket" for family in REGISTRY.collect() if family.type == "histogram"}
    return names | histograms | MONITORED

def test_every_panel_and_alert_asks_for_a_metric_that_exists():
    dashboard = json.loads((ROOT/"grafana/dashboards/whatsapp.json").read_text(encoding="utf-8"))
    queries = [target["expr"] for panel in dashboard["panels"] for target in panel["targets"]]
    used = {name for query in queries for name in re.findall(r"whatsapp_\w+", query)}
    rules = (ROOT/"prometheus/alerts.yml").read_text(encoding="utf-8")
    used |= set(re.findall(r"whatsapp_\w+", rules))
    assert len(queries) >= 12 and used <= exported(), used - exported()
