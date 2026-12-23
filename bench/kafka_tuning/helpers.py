"""Reuse the measured synthetic generator without modifying global module search paths."""
import importlib.util
from paths import ROOT
_spec = importlib.util.spec_from_file_location("_kafka_tuning_ingest_helpers", ROOT / "bench/ingest_tuning/load.py")
_module = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_module)
build_payload = _module.build_payload
parse = _module.parse
select = _module.select
percentile = _module.percentile
