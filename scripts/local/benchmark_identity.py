"""Time the local Spark identity job at 1x, 5x and 10x Bronze.

Each scale is built in ``.local/benchmark`` by replicating the current Bronze
with remapped ids. The real ``.local/iceberg`` warehouse is not written.
Spark runs an isolated full rebuild against each copy without Kafka. The
image default of 1g completes 1x and 5x and runs out of heap at 10x, so the
benchmark defaults to 2g. It collects ``BENCHMARK_STAGE`` timing and input
bytes and counts identity rows from that attempt's export manifests. This
is a Spark scaling check, not a streaming throughput result.
"""

from __future__ import annotations

import argparse
import json
import re
import shlex
import subprocess
import threading
from pathlib import Path, PurePosixPath
from urllib.parse import unquote, urlsplit
from uuid import uuid4

REPO = Path(__file__).resolve().parents[2]
COMPOSE = REPO / "infra" / "docker" / "compose" / "docker-compose.yml"
SCALES = (1, 5, 10)
CONTAINER = "gra-benchmark-spark"
BENCHMARK_MOUNT = PurePosixPath("/tmp/benchmark")
# Flink records this absolute path in the local Iceberg metadata.
SOURCE_MOUNT = PurePosixPath("/tmp/iceberg")
SPARK_PY_FILES = (
    "graph_logic.py,canonical_events.py,consumer_exports.py,event_contract.py,"
    "kafka_frontier.py,pos_loyalty.py,execution_manifest.py,replay_inputs.py,snapshot_lineage.py,"
    "customer_keys.py,identity_link_events.py"
)

_MEM = re.compile(r"^([0-9]+(?:\.[0-9]+)?)([A-Za-z]+)")
_MEM_UNITS = {"b": 1 / 1024 / 1024, "kib": 1 / 1024, "kb": 1 / 1024,
              "mib": 1.0, "mb": 1.0, "gib": 1024.0, "gb": 1024.0}


def parse_mem_usage(text: str) -> float | None:
    """First token of ``docker stats`` MemUsage, in MiB."""
    token = text.strip().split()[0] if text.strip() else ""
    match = _MEM.match(token)
    if match is None:
        return None
    unit = _MEM_UNITS.get(match.group(2).lower())
    if unit is None:
        return None
    return float(match.group(1)) * unit


def parse_cpu_percent(text: str) -> float | None:
    """``docker stats`` CPUPerc, which can exceed 100 on more than one core."""
    token = text.strip().split()[0].rstrip("%") if text.strip() else ""
    try:
        return float(token)
    except ValueError:
        return None


def _docker_stats(name: str) -> tuple[float | None, float | None]:
    listed = subprocess.run(
        ["docker", "ps", "-q", "--filter", "label=gra-benchmark=identity"],
        capture_output=True, text=True, check=False,
    )
    target = listed.stdout.strip().split()[0] if listed.returncode == 0 and listed.stdout.strip() else name
    proc = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}\t{{.CPUPerc}}", target],
        capture_output=True, text=True, check=False,
    )
    if proc.returncode != 0 or not proc.stdout.strip():
        return None, None
    memory, _, cpu = proc.stdout.strip().partition("\t")
    return parse_mem_usage(memory), parse_cpu_percent(cpu or memory)


class _PeakMemory:
    def __init__(self, name: str) -> None:
        self.name = name
        self.peak_mib = 0.0
        self.peak_cpu_percent = 0.0
        self._cpu_total = 0.0
        self._cpu_samples = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def __enter__(self) -> _PeakMemory:
        self._thread.start()
        return self

    def __exit__(self, *_) -> None:
        self._stop.set()
        self._thread.join(timeout=5)

    @property
    def mean_cpu_percent(self) -> float:
        if self._cpu_samples == 0:
            return 0.0
        return self._cpu_total / self._cpu_samples

    def _run(self) -> None:
        while not self._stop.is_set():
            used, cpu = _docker_stats(self.name)
            if used is not None:
                self.peak_mib = max(self.peak_mib, used)
            if cpu is not None:
                self.peak_cpu_percent = max(self.peak_cpu_percent, cpu)
                self._cpu_total += cpu
                self._cpu_samples += 1
            self._stop.wait(1)


def _compose_script(body: str, benchmark_mount: Path, source: Path | None = None) -> list[str]:
    source_mount = ["-v", f"{source.resolve()}:{SOURCE_MOUNT}:ro"] if source is not None else []
    return [
        "docker", "compose", "-f", str(COMPOSE), "--profile", "spark",
        "run", "--rm", "--no-deps", "--name", CONTAINER,
        "--label", "gra-benchmark=identity",
        "-v", f"{benchmark_mount}:{BENCHMARK_MOUNT}",
        *source_mount,
        "spark-identity", body,
    ]


def _input_counts(log_text: str) -> dict:
    line = next(line for line in reversed(log_text.splitlines()) if line.startswith("BENCHMARK_INPUT "))
    return json.loads(line[len("BENCHMARK_INPUT "):])


def _manifest_files(exports: Path, container_exports: PurePosixPath, name: str) -> list[Path]:
    export_dir = exports / name
    manifest = export_dir / "manifest"
    files = []
    for entry in json.loads(manifest.read_text(encoding="utf-8"))["entries"]:
        url = urlsplit(entry["url"])
        path = PurePosixPath(unquote(url.path))
        if (url.scheme not in ("", "file") or url.netloc or ".." in path.parts
                or not path.is_relative_to(container_exports / name)):
            raise ValueError(f"{manifest}: entry outside this attempt's {name}: {entry['url']}")
        files.append(export_dir.joinpath(*path.relative_to(container_exports / name).parts))
    missing = [str(path) for path in files if not path.is_file()]
    if missing:
        raise FileNotFoundError(f"{manifest} lists missing files: {missing}")
    return files


def parse_stages(log_text: str) -> dict[str, dict]:
    """Stage lines the Spark job prints. A log prefix before the marker is ignored."""
    marker = "BENCHMARK_STAGE "
    stages = {}
    for line in log_text.splitlines():
        if marker not in line:
            continue
        stage = json.loads(line.split(marker, 1)[1])
        stages[stage["stage"]] = stage
    return stages


def _output_counts(exports: Path, container_exports: PurePosixPath) -> dict:
    import duckdb

    resolution = [str(path) for path in _manifest_files(exports, container_exports, "identity_resolution")]
    edges = [str(path) for path in _manifest_files(exports, container_exports, "identity_edges")]
    con = duckdb.connect()
    try:
        rows, components = con.execute(
            "select count(*), count(distinct component_rep_node) from read_parquet(?)",
            [resolution],
        ).fetchone()
        edge_rows = con.execute("select count(*) from read_parquet(?)", [edges]).fetchone()[0]
        component_sizes = dict(con.execute("""
            select members, count(*) from (
                select count(*) as members from read_parquet(?) group by component_rep_node
            ) group by members order by members
        """, [resolution]).fetchall())
    finally:
        con.close()
    return {"resolution_rows": int(rows), "edge_rows": int(edge_rows), "components": int(components),
            "component_size_distribution": component_sizes}


def _scale_dir(root: Path, copies: int) -> Path:
    return root / f"scale-{copies}"


def _identity_command(warehouse: PurePosixPath, driver_memory: str, execution_id: str) -> str:
    return (
        f"exec /opt/spark/bin/spark-submit --master 'local[*]' --driver-memory {shlex.quote(driver_memory)} "
        f"--py-files {SPARK_PY_FILES} identity_resolution_job.py --local "
        f"--mode all --run-mode full_rebuild --execution-id {shlex.quote(execution_id)} "
        f"--bronze-warehouse file://{warehouse} --silver-warehouse file://{warehouse} "
        f"--pos-loyalty-path {warehouse}/pos --simulated-login-links"
    )


def _commit_benchmark_manifest(pos: Path) -> None:
    """One manifest over the replicated POS files.

    The copy is not a ``pos_loyalty_ids`` tree, so the identity job skips the
    POS-date check and reads only the files named here.
    """
    files = sorted(
        path.relative_to(pos).as_posix()
        for path in pos.rglob("*.parquet")
        if path.is_file()
    )
    if not files:
        raise SystemExit(f"replicated POS has no parquet files: {pos}")
    payload = {
        "run_id": "benchmark",
        "dates": ["1970-01-01"],
        "files": [{"date": "1970-01-01", "relative_path": relative} for relative in files],
    }
    (pos / "manifest").write_text(json.dumps(payload), encoding="utf-8")


def run_scale(copies: int, source: Path, benchmark: Path, driver_memory: str, prepare: bool) -> dict:
    import time

    pos = source / "bronze" / "pos_transactions" / "data"
    if not pos.exists():
        raise SystemExit(f"POS Parquet not found: {pos}")
    dest = _scale_dir(benchmark, copies)
    dest.mkdir(parents=True, exist_ok=True)
    mount = benchmark.resolve()
    warehouse = BENCHMARK_MOUNT / dest.name
    replicate = (
        f"exec /opt/spark/bin/spark-submit --master 'local[*]' --driver-memory {shlex.quote(driver_memory)} "
        "--py-files scale_ids.py "
        "replicate_bronze.py "
        f"--source-warehouse file://{SOURCE_MOUNT} "
        f"--dest-warehouse file://{warehouse} "
        f"--copies {copies} "
        f"--pos-source {SOURCE_MOUNT}/bronze/pos_transactions/data "
        f"--pos-dest {warehouse}/pos"
    )
    execution_id = f"benchmark-{uuid4().hex}"
    export_subdir = PurePosixPath("historical_runs", f"run={execution_id}", "exports")
    identity = _identity_command(warehouse, driver_memory, execution_id)
    subprocess.run(["docker", "rm", "-f", CONTAINER], capture_output=True, check=False)
    replicate_log = dest / "replicate.log"
    started = time.perf_counter()
    if prepare or not replicate_log.is_file():
        with replicate_log.open("w", encoding="utf-8") as log:
            proc = subprocess.run(
                _compose_script(replicate, mount, source),
                cwd=REPO, stdout=log, stderr=subprocess.STDOUT, check=False,
            )
        if proc.returncode != 0:
            raise SystemExit(f"replicate {copies}x failed; see {replicate_log}")
    _commit_benchmark_manifest(dest / "pos")
    prepared = _input_counts(replicate_log.read_text(encoding="utf-8"))
    identity_log = dest / "identity.log"
    subprocess.run(["docker", "rm", "-f", CONTAINER], capture_output=True, check=False)
    measured_at = time.perf_counter()
    with _PeakMemory(CONTAINER) as peak, identity_log.open("w", encoding="utf-8") as log:
        proc = subprocess.run(
            _compose_script(identity, mount),
            cwd=REPO, stdout=log, stderr=subprocess.STDOUT, check=False,
        )
    if proc.returncode != 0:
        raise SystemExit(f"identity {copies}x failed; see {identity_log}")
    stages = parse_stages(identity_log.read_text(encoding="utf-8"))
    missing = [name for name in ("inventory_promote", "clickstream_promote", "identity") if name not in stages]
    if missing:
        raise SystemExit(f"identity {copies}x log has no stage line for {missing}; see {identity_log}")
    wall = time.perf_counter() - measured_at
    inventory_seconds = stages["inventory_promote"]["seconds"]
    result = {
        "scale": copies,
        "execution_id": execution_id,
        "driver_memory": driver_memory,
        "wall_seconds": round(wall, 1),
        "prepare_seconds": round(measured_at - started, 1),
        "peak_memory_mib": round(peak.peak_mib, 1),
        "peak_cpu_percent": round(peak.peak_cpu_percent, 1),
        "mean_cpu_percent": round(peak.mean_cpu_percent, 1),
        "inventory_seconds": inventory_seconds,
        "clickstream_seconds": stages["clickstream_promote"]["seconds"],
        "identity_seconds": stages["identity"]["seconds"],
        "inventory_hourly_seconds": stages.get("inventory_hourly", {}).get("seconds", 0),
        "inventory_share": round(inventory_seconds / wall, 4) if wall else 0,
        "inventory_input_rows": stages["inventory_promote"].get("input_rows"),
        "inventory_input_bytes": stages["inventory_promote"].get("input_bytes"),
        "clickstream_input_rows": stages["clickstream_promote"].get("input_rows"),
        "clickstream_input_bytes": stages["clickstream_promote"].get("input_bytes"),
        "clickstream_canonical_rows": stages["clickstream_promote"].get("canonical_rows"),
        "clickstream_duplicate_rows": stages["clickstream_promote"].get("duplicate_rows"),
        "clickstream_invalid_rows": stages["clickstream_promote"].get("invalid_rows"),
        "identity_input_bytes": stages["identity"].get("input_bytes"),
        "identity_connectivity_seconds": stages.get("identity_connectivity", {}).get("seconds"),
        **prepared,
        **_output_counts(dest.joinpath(*export_subdir.parts), warehouse / export_subdir),
    }
    print(json.dumps(result, sort_keys=True))
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=REPO / ".local" / "iceberg")
    parser.add_argument("--benchmark", type=Path, default=REPO / ".local" / "benchmark")
    parser.add_argument("--scale", type=int, action="append", choices=SCALES, dest="scales")
    parser.add_argument("--driver-memory", default="2g",
                        help="Spark driver heap. 1g is the image default and runs out at 10x.")
    parser.add_argument("--skip-prepare", action="store_true")
    args = parser.parse_args(argv)
    if not args.source.is_dir():
        raise SystemExit(f"Bronze warehouse not found: {args.source}")
    args.benchmark.mkdir(parents=True, exist_ok=True)
    results = [
        run_scale(copies, args.source, args.benchmark, args.driver_memory, not args.skip_prepare)
        for copies in (args.scales or list(SCALES))
    ]
    baseline = next((row for row in results if row["scale"] == 1), None)
    if baseline is not None:
        for row in results:
            factor = row["scale"]
            for key in ("clickstream_rows", "inventory_rows", "pos_rows",
                        "resolution_rows", "edge_rows", "components"):
                if row[key] != baseline[key] * factor:
                    raise SystemExit(
                        f"{factor}x {key} is {row[key]}, expected {baseline[key] * factor}"
                    )
    out = args.benchmark / "results.json"
    out.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(f"Wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
