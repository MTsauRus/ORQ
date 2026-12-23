"""Keep private payloads, diagnostics, and generated Compose outside version control."""
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "data" / "scratch" / "KAFKA-TUNING-1102"
