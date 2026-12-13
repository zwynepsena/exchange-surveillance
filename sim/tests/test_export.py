import json

import pyarrow.parquet as pq

from marketsim import cli, export


def _generate(root):
    assert cli.main(["generate", "--seed", "3", "--days", "2,27", "--ticks", "400",
                     "--engine", "local", "--root", str(root)]) in (0, 1)   # 1 = AUC acceptance on a short day (irrelevant)


def test_generate_writes_raw_events_and_manifest_that_verify(tmp_path):
    _generate(tmp_path)
    manifest = json.loads((tmp_path / "raw" / "manifest.json").read_text())
    assert set(manifest["days"]) == {"002", "027"}
    assert manifest["git"]["commit"] and manifest["engine"] == "local"
    d = manifest["days"]["027"]
    assert d["config"]["symbol"] == "SIM-D027" and d["seed"] == 3
    table = pq.read_table(tmp_path / "raw" / "events" / "day=027" / "part-0.parquet")
    assert table.num_rows == d["events"] > 0
    assert export.verify(tmp_path) == []


def test_verify_detects_count_mismatch_and_broken_join(tmp_path):
    _generate(tmp_path)
    mpath = tmp_path / "raw" / "manifest.json"
    m = json.loads(mpath.read_text())
    m["days"]["002"]["events"] += 1
    mpath.write_text(json.dumps(m))
    # Delete one label: that order's result is left without a label
    lpath = tmp_path / "sim" / "labels" / "orders_labels" / "SIM-D027.parquet"
    t = pq.read_table(lpath)
    pq.write_table(t.slice(1), lpath)

    problems = export.verify(tmp_path)
    assert any("SIM-D002" in p and "events" in p for p in problems)
    assert any("SIM-D027" in p and "1:1" in p for p in problems)
