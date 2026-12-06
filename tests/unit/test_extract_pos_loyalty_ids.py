"""Committed POS loyalty extracts, and the gap that blocks identity publication."""

from __future__ import annotations

import io
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion.batch import extract_pos_loyalty_ids as loyalty_writer
from ingestion.batch.extract_pos_loyalty_ids import (
    distinct_loyalty_table,
    extract_local,
    extract_s3,
    parse_dates,
)
from spark.identity_resolution.graph_logic import resolve_identity_graph
from spark.identity_resolution import pos_loyalty
from spark.identity_resolution.pos_loyalty import (
    delivery_sources,
    local_partition_dates,
    local_path,
    parse_manifest,
    pos_data_path_beside,
    require_committed_coverage,
    resolve_files,
    source_digest,
    validate_delivery,
    verify_committed_files,
)

pytestmark = pytest.mark.unit

_REPO = Path(__file__).resolve().parents[2]
_JOB = _REPO / "spark" / "identity_resolution" / "identity_resolution_job.py"


def _pos_file(directory: Path, txn_date: str, rows: list[dict], name: str = "part-00000.parquet") -> None:
    part = directory / "data" / f"dt={txn_date}"
    part.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), part / name)


def _empty_parquet(directory: Path, txn_date: str, column: str) -> None:
    partition = directory / "data" / f"dt={txn_date}"
    partition.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({column: pa.array([], type=pa.string())}), partition / "part-00000.parquet")


def _ids(path: Path) -> list[str]:
    return pq.read_table(path).column("loyalty_id").to_pylist()


def _manifest(root: Path) -> dict:
    return parse_manifest(json.loads((root / "manifest").read_text(encoding="utf-8")))


def _file_for(root: Path, day: str) -> Path:
    matches = [entry["relative_path"] for entry in _manifest(root)["files"] if entry["date"] == day]
    assert len(matches) == 1
    return root / matches[0]


def test_extract_keeps_distinct_non_blank_ids_from_every_file(tmp_path: Path) -> None:
    day = "2026-11-25"
    _pos_file(
        tmp_path / "pos",
        day,
        [
            {"loyalty_id": " L1 ", "gross_revenue": 10},
            {"loyalty_id": "L1", "gross_revenue": 4},
            {"loyalty_id": " ", "gross_revenue": 1},
            {"loyalty_id": None, "gross_revenue": 1},
        ],
    )
    _pos_file(tmp_path / "pos", day, [{"loyalty_id": "L9"}, {"loyalty_id": "L2"}], "part-identity-change.parquet")
    committed = extract_local(tmp_path / "pos", [day], tmp_path / "loyalty")
    path = _file_for(tmp_path / "loyalty", day)
    assert committed["dates"] == [day]
    assert _ids(path) == ["L1", "L2", "L9"]
    assert pq.read_schema(path).names == ["loyalty_id"]


def test_extract_matches_the_graph_built_from_the_full_pos_lines(tmp_path: Path) -> None:
    day = "2026-11-25"
    lines = [
        {"loyalty_id": " L1 ", "gross_revenue": 10},
        {"loyalty_id": "L1", "gross_revenue": 4},
        {"loyalty_id": " ", "gross_revenue": 1},
        {"loyalty_id": None, "gross_revenue": 1},
        {"loyalty_id": "L9", "gross_revenue": 3},
    ]
    _pos_file(tmp_path / "pos", day, lines)
    extract_local(tmp_path / "pos", [day], tmp_path / "loyalty")
    clickstream = [{
        "event_id": "e1",
        "event_type": "login",
        "event_time": "2026-11-25 00:00:00",
        "session_instance_id": "si-1",
        "client_id": "c-1",
        "customer_id": "C1",
        "properties": '{"loyalty_id": "L1", "loyalty_link_verified": true}',
    }]
    extracted = [{"loyalty_id": value} for value in _ids(_file_for(tmp_path / "loyalty", day))]
    full = resolve_identity_graph(clickstream, lines)[1]
    reduced = resolve_identity_graph(clickstream, extracted)[1]
    assert {(row.identifier_type, row.identifier_value, row.customer_key) for row in full} == {
        (row.identifier_type, row.identifier_value, row.customer_key) for row in reduced
    }


def test_restated_day_replaces_only_itself(tmp_path: Path) -> None:
    pos, loyalty = tmp_path / "pos", tmp_path / "loyalty"
    _pos_file(pos, "2026-11-24", [{"loyalty_id": "L1"}])
    _pos_file(pos, "2026-11-25", [{"loyalty_id": "L2"}, {"loyalty_id": "L2"}])
    extract_local(pos, ["2026-11-24", "2026-11-25"], loyalty)
    kept = _file_for(loyalty, "2026-11-24")
    kept_bytes = kept.read_bytes()
    _pos_file(pos, "2026-11-25", [{"loyalty_id": "L8"}])
    extract_local(pos, ["2026-11-25"], loyalty)
    assert _ids(_file_for(loyalty, "2026-11-25")) == ["L8"]
    assert kept.read_bytes() == kept_bytes
    assert _manifest(loyalty)["dates"] == ["2026-11-24", "2026-11-25"]


def test_missing_pos_partition_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="2026-11-25"):
        extract_local(tmp_path / "pos", ["2026-11-25"], tmp_path / "loyalty")


def test_empty_pos_file_writes_an_empty_loyalty_file(tmp_path: Path) -> None:
    day = "2026-11-25"
    part = tmp_path / "pos" / "data" / f"dt={day}"
    part.mkdir(parents=True)
    pq.write_table(pa.table({"loyalty_id": pa.array([], type=pa.string())}), part / "part-00000.parquet")
    committed = extract_local(tmp_path / "pos", [day], tmp_path / "loyalty")
    assert committed["dates"] == [day]
    assert _ids(_file_for(tmp_path / "loyalty", day)) == []


def test_dates_must_be_real_calendar_days() -> None:
    assert parse_dates("2026-11-25, 2026-11-25") == ["2026-11-25"]
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        parse_dates("20261125")
    with pytest.raises(ValueError, match="not a real date"):
        parse_dates("2026-02-30")
    with pytest.raises(ValueError, match="at least one"):
        parse_dates(" , ")


def test_distinct_table_rejects_a_file_without_loyalty_id() -> None:
    with pytest.raises(ValueError, match="loyalty_id"):
        distinct_loyalty_table(pa.table({"store_id": ["S1"]}))


class _FakeS3:
    class exceptions:
        class NoSuchKey(KeyError):
            pass

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.versions: dict[tuple[str, str], str] = {}

    def get_paginator(self, name: str):
        assert name == "list_objects_v2"
        store = self

        class _Pager:
            def paginate(self, Bucket: str, Prefix: str):
                contents = [
                    {"Key": key}
                    for (bucket, key) in store.objects
                    if bucket == Bucket and key.startswith(Prefix)
                ]
                return [{"Contents": contents}] if contents else [{}]

        return _Pager()

    def get_object(self, Bucket: str, Key: str):
        try:
            data = self.objects[(Bucket, Key)]
        except KeyError as exc:
            raise self.exceptions.NoSuchKey from exc
        return {"Body": io.BytesIO(data), **self.head_object(Bucket, Key)}

    def head_object(self, Bucket: str, Key: str):
        location = (Bucket, Key)
        return {"VersionId": self.versions.get(location, "1"), "ETag": "same"}

    def put_object(self, Bucket: str, Key: str, Body: bytes) -> None:
        self.objects[(Bucket, Key)] = Body

    def delete_object(self, Bucket: str, Key: str) -> None:
        self.objects.pop((Bucket, Key), None)


def _parquet_bytes(rows: list[dict]) -> bytes:
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows), buffer)
    return buffer.getvalue()


def test_s3_extract_commits_the_manifest_after_the_file() -> None:
    client = _FakeS3()
    day = "2026-11-25"
    prefix = "iceberg/bronze/pos_loyalty_ids/"
    source = ("bronze", f"iceberg/bronze/pos_transactions/data/dt={day}/part-00000.parquet")
    client.objects[source] = _parquet_bytes([{"loyalty_id": " L1 "}, {"loyalty_id": "L1"}, {"loyalty_id": " "}])
    previous = {
        "run_id": "old",
        "dates": ["2026-11-24"],
        "files": [{"date": "2026-11-24", "relative_path": "run=old/dt=2026-11-24/part-00000.parquet"}],
    }
    client.objects[("bronze", prefix + "manifest")] = json.dumps(previous).encode()
    client.objects[("bronze", prefix + previous["files"][0]["relative_path"])] = b"kept"
    committed = extract_s3(
        "s3://bronze/iceberg/bronze/pos_transactions/",
        "s3://bronze/iceberg/bronze/pos_loyalty_ids/",
        [day],
        client,
    )
    assert committed["dates"] == ["2026-11-24", day]
    assert committed["files"][0] == previous["files"][0]
    body = client.objects[("bronze", prefix + committed["files"][1]["relative_path"])]
    assert pq.read_table(io.BytesIO(body)).column("loyalty_id").to_pylist() == ["L1"]
    assert json.loads(client.objects[("bronze", prefix + "manifest")])["run_id"] == committed["run_id"]


def test_s3_extract_rejects_a_missing_partition() -> None:
    with pytest.raises(FileNotFoundError, match="2026-11-25"):
        extract_s3(
            "s3://bronze/iceberg/bronze/pos_transactions/",
            "s3://bronze/iceberg/bronze/pos_loyalty_ids/",
            ["2026-11-25"],
            _FakeS3(),
        )


def test_failed_date_leaves_the_committed_manifest(tmp_path: Path) -> None:
    pos, loyalty = tmp_path / "pos", tmp_path / "loyalty"
    _pos_file(pos, "2026-11-24", [{"loyalty_id": "L1"}])
    first = extract_local(pos, ["2026-11-24"], loyalty)
    with pytest.raises(FileNotFoundError, match="2026-11-26"):
        extract_local(pos, ["2026-11-24", "2026-11-26"], loyalty)
    assert _manifest(loyalty) == first
    assert [path.name for path in loyalty.iterdir() if path.name.startswith("run=")] == [
        f"run={first['run_id']}"
    ]


def test_uncovered_pos_date_blocks_identity_publication(tmp_path: Path) -> None:
    pos = tmp_path / "bronze" / "pos_transactions"
    loyalty = tmp_path / "bronze" / "pos_loyalty_ids"
    _pos_file(pos, "2026-11-24", [{"loyalty_id": "L1"}])
    _pos_file(pos, "2026-11-25", [{"loyalty_id": "L2"}])
    extract_local(pos, ["2026-11-24"], loyalty)
    manifest = _manifest(loyalty)
    pos_dates = local_partition_dates(str(pos / "data"))
    with pytest.raises(ValueError, match="identity publication blocked: 2026-11-25"):
        require_committed_coverage(pos_dates, manifest)
    require_committed_coverage(["2026-11-24"], manifest)
    assert resolve_files(str(loyalty), manifest) == [str(_file_for(loyalty, "2026-11-24"))]
    beside = pos_data_path_beside(str(loyalty))
    assert beside == str(pos).rstrip("/\\") + "/data"
    assert local_path("s3://bronze/iceberg/bronze/pos_loyalty_ids") is None
    assert local_partition_dates("s3://bronze/iceberg/bronze/pos_loyalty_ids/data") is None
    with pytest.raises(ValueError, match="escapes"):
        parse_manifest({
            "run_id": "r",
            "dates": ["2026-11-24"],
            "files": [{"date": "2026-11-24", "relative_path": "../secret.parquet"}],
        })


def test_s3_failure_deletes_the_new_run_and_keeps_the_manifest() -> None:
    client = _FakeS3()
    prefix = "iceberg/bronze/pos_loyalty_ids/"
    previous = {
        "run_id": "old",
        "dates": ["2026-11-24"],
        "files": [{"date": "2026-11-24", "relative_path": "run=old/dt=2026-11-24/part-00000.parquet"}],
    }
    client.objects[("bronze", prefix + "manifest")] = json.dumps(previous).encode()
    client.objects[(
        "bronze",
        "iceberg/bronze/pos_transactions/data/dt=2026-11-24/part-00000.parquet",
    )] = _parquet_bytes([{"loyalty_id": "L1"}])
    with pytest.raises(FileNotFoundError, match="2026-11-25"):
        extract_s3(
            "s3://bronze/iceberg/bronze/pos_transactions/",
            "s3://bronze/iceberg/bronze/pos_loyalty_ids/",
            ["2026-11-24", "2026-11-25"],
            client,
        )
    assert json.loads(client.objects[("bronze", prefix + "manifest")]) == previous
    uploaded = [key for _bucket, key in client.objects if key.startswith(prefix + "run=")]
    assert uploaded == []


def test_identity_job_pins_the_manifest_before_it_writes() -> None:
    src = _JOB.read_text(encoding="utf-8")
    main = src.split("def main()", 1)[1]
    assert '--pos-loyalty-path' in src
    assert "pos-parquet-path" not in src
    assert "rglob" not in src
    assert "missing_loyalty_message" not in src
    assert main.index("pin_loyalty(") < main.index("_run(")
    run = src.split("def _run(", 1)[1].split("def main()", 1)[0]
    assert run.index('registry.write(run_id, "inputs"') < run.index("promote_events(")
    pin = src.split("def pin_loyalty(", 1)[1].split("def _file_bytes(", 1)[0]
    assert pin.count("_read_manifest(") == 1
    assert "verify_committed_files" in pin
    assert "delivery_sources" not in pin
    assert "getFileStatus" in src


def test_local_delivery_rejects_a_same_date_replacement(tmp_path: Path) -> None:
    sales, returns, loyalty = (tmp_path / n for n in ("sales", "returns", "loyalty"))
    day = "2026-11-25"
    _pos_file(sales, day, [{"loyalty_id": "L1"}])
    with pytest.raises(FileNotFoundError, match="returns delivery missing"):
        extract_local(sales, [day], loyalty, returns_dir=returns)
    assert not (loyalty / "manifest").exists()
    _empty_parquet(returns, day, "return_id")
    first = extract_local(sales, [day], loyalty, returns_dir=returns)
    assert first["format_version"] == 2
    assert first["published_at"].endswith("Z")
    assert first["files"][0]["row_count"] == 1
    assert validate_delivery(first, delivery_sources(str(sales), str(returns))) == first["run_id"]
    _pos_file(sales, day, [{"loyalty_id": "L2"}])
    with pytest.raises(ValueError, match="sales changed since delivery"):
        validate_delivery(first, delivery_sources(str(sales), str(returns)))
    second = extract_local(sales, [day], loyalty, returns_dir=returns)
    assert second["source_batch_id"] != first["source_batch_id"]
    assert _ids(_file_for(loyalty, day)) == ["L2"]
    assert _ids(loyalty / first["files"][0]["relative_path"]) == ["L1"]
    assert _manifest(loyalty) == second


def test_empty_delivery_has_a_verified_zero_row_extract(tmp_path: Path) -> None:
    sales, returns, loyalty = (tmp_path / name for name in ("sales", "returns", "loyalty"))
    day = "2026-11-25"
    _empty_parquet(sales, day, "loyalty_id")
    _empty_parquet(returns, day, "return_id")
    committed = extract_local(sales, [day], loyalty, returns_dir=returns)
    assert committed["files"][0]["row_count"] == 0
    assert _ids(Path(verify_committed_files(str(loyalty), committed)[0])) == []


def test_restating_multiple_dates_keeps_a_reader_on_the_previous_committed_version(tmp_path, monkeypatch) -> None:
    sales, returns, loyalty = (tmp_path / name for name in ("sales", "returns", "loyalty"))
    days = ["2026-11-24", "2026-11-25"]
    for day, identity in zip(days, ["L1", "L2"]):
        _pos_file(sales, day, [{"loyalty_id": identity}])
        _empty_parquet(returns, day, "return_id")
    first = extract_local(sales, days, loyalty, returns_dir=returns)
    for day, identity in zip(days, ["L3", "L4"]):
        _pos_file(sales, day, [{"loyalty_id": identity}])

    def interrupt_before_pointer(*_):
        pinned = _manifest(loyalty)
        assert pinned == first
        paths = verify_committed_files(str(loyalty), pinned)
        assert [_ids(Path(path)) for path in paths] == [["L1"], ["L2"]]
        raise RuntimeError("interrupted before commit")

    with monkeypatch.context() as changes:
        changes.setattr(loyalty_writer, "_commit_local_manifest", interrupt_before_pointer)
        with pytest.raises(RuntimeError, match="interrupted before commit"):
            extract_local(sales, days, loyalty, returns_dir=returns)
    assert _manifest(loyalty) == first
    assert list(loyalty.glob("run=*")) == [loyalty / f"run={first['run_id']}"]
    second = extract_local(sales, days, loyalty, returns_dir=returns)
    assert [_ids(Path(path)) for path in verify_committed_files(str(loyalty), second)] == [["L3"], ["L4"]]
    assert [_ids(Path(path)) for path in verify_committed_files(str(loyalty), first)] == [["L1"], ["L2"]]


def test_committed_loyalty_file_corruption_or_loss_fails_validation(tmp_path: Path) -> None:
    sales, returns, loyalty = (tmp_path / name for name in ("sales", "returns", "loyalty"))
    day = "2026-11-25"
    _pos_file(sales, day, [{"loyalty_id": "L1"}])
    _empty_parquet(returns, day, "return_id")
    committed = extract_local(sales, [day], loyalty, returns_dir=returns)
    path = _file_for(loyalty, day)
    pq.write_table(pa.table({"loyalty_id": ["L2"]}), path)
    with pytest.raises(ValueError, match="checksum mismatch"):
        verify_committed_files(str(loyalty), committed)
    path.unlink()
    with pytest.raises(FileNotFoundError):
        verify_committed_files(str(loyalty), committed)


def test_s3_delivery_binds_the_versions_used_for_returns() -> None:
    client = _FakeS3()
    sales, returns, loyalty = "s3://bronze/sales", "s3://bronze/returns", "s3://bronze/loyalty"
    day = "2026-11-25"
    sale_key = ("bronze", f"sales/data/dt={day}/part.parquet")
    refund_key = ("bronze", f"returns/data/dt={day}/part.parquet")
    client.objects[sale_key] = _parquet_bytes([{"loyalty_id": "L1"}])
    client.objects[refund_key] = b"return-delivery"
    observed = delivery_sources(sales, returns, client)
    digest = source_digest(observed["sales"])
    manifest = extract_s3(sales, loyalty, [day], client, returns_s3=returns, expected_sales_digest=digest)
    assert validate_delivery(manifest, observed) == manifest["run_id"]
    client.versions[sale_key] = "2"  # Same ETag and key, different object version.
    with pytest.raises(ValueError, match="sales changed since returns generation"):
        extract_s3(sales, loyalty, [day], client, returns_s3=returns, expected_sales_digest=digest)
    assert json.loads(client.objects[("bronze", "loyalty/manifest")]) == manifest
    with pytest.raises(ValueError, match="sales changed since delivery"):
        validate_delivery(manifest, delivery_sources(sales, returns, client))
    client.versions[sale_key] = "1"
    client.versions[refund_key] = "2"
    with pytest.raises(ValueError, match="returns changed since delivery"):
        validate_delivery(manifest, delivery_sources(sales, returns, client))


def test_verified_manifest_cannot_omit_a_committed_sales_date(tmp_path: Path) -> None:
    sales, returns, loyalty = (tmp_path / name for name in ("sales", "returns", "loyalty"))
    day = "2026-11-25"
    _pos_file(sales, day, [{"loyalty_id": "L1"}])
    _empty_parquet(returns, day, "return_id")
    committed = extract_local(sales, [day], loyalty, returns_dir=returns)
    with pytest.raises(ValueError, match="do not cover the recorded POS sales dates"):
        parse_manifest({**committed, "dates": [], "files": []})


def test_reading_candidate_checks_the_s3_version_returned_by_get_object() -> None:
    class OverwrittenSource(_FakeS3):
        def get_object(self, Bucket: str, Key: str):
            response = super().get_object(Bucket, Key)
            if Key.startswith("sales/data/"):
                response["VersionId"] = "2"
            return response

    client = OverwrittenSource()
    day = "2026-11-25"
    client.objects[("bronze", f"sales/data/dt={day}/sales.parquet")] = _parquet_bytes([{"loyalty_id": "L1"}])
    client.objects[("bronze", f"returns/data/dt={day}/returns.parquet")] = b"zero-row"
    with pytest.raises(ValueError, match="POS source changed while extracting loyalty IDs"):
        extract_s3("s3://bronze/sales", "s3://bronze/loyalty", [day], client, returns_s3="s3://bronze/returns")
    assert ("bronze", "loyalty/manifest") not in client.objects


def test_cloud_delivery_cli_describes_empty_and_committed_coverage(monkeypatch, capsys) -> None:
    client = _FakeS3()
    sales, returns, loyalty = "s3://bronze/sales", "s3://bronze/returns", "s3://bronze/loyalty"
    monkeypatch.setitem(sys.modules, "boto3", SimpleNamespace(client=lambda _: client))
    argv = ["pos_loyalty", "--sales", sales, "--returns", returns, "--loyalty", loyalty]
    monkeypatch.setattr(sys, "argv", argv + ["--describe"])
    pos_loyalty._main()
    assert json.loads(capsys.readouterr().out) == {"run_id": "empty", "coverage_through_date_key": None}

    day = "2026-11-25"
    client.objects[("bronze", f"sales/data/dt={day}/sales.parquet")] = _parquet_bytes([{"loyalty_id": "L1"}])
    client.objects[("bronze", f"returns/data/dt={day}/returns.parquet")] = b"zero-row"
    committed = extract_s3(sales, loyalty, [day], client, returns_s3=returns)
    pos_loyalty._main()
    assert json.loads(capsys.readouterr().out) == {
        "run_id": committed["run_id"], "coverage_through_date_key": 20261125,
    }
    monkeypatch.setattr(sys, "argv", argv + ["--expected-run", committed["run_id"]])
    pos_loyalty._main()
    assert capsys.readouterr().out.strip() == committed["run_id"]
