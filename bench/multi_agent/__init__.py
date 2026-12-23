"""QA-915 · two-PC multi-agent load-test harness (standard library only).

PC A runs the existing QA-911 simulator runner (unchanged) plus one Fluent Bit container per
vehicle, all reading the same run folder with the shared agent/fluent-bit/fluent-bit.conf.
PC B runs the existing infra/compose.lb.scale.yml server services (lb ingest-1 api kafka
clickhouse store) under a dedicated Compose project.

The package is a thin CLI over `docker compose` and the runner's HTTP API. It generates
per-namespace Compose files and an immutable manifest, checks readiness without writing data,
starts agents in serial batches with a namespace lock, runs the generator exactly once per
namespace, builds a streaming source manifest (identity + SHA-256 of every line) and compares
it against ClickHouse FINAL rows on PC B.

Entry point: `python -m bench.multi_agent <command> ...` from the repository root.
"""

__version__ = '0.1.0'
TOOL_NAME = 'bench.multi_agent'
