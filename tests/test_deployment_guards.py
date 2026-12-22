"""Exercise cloud and publish safeguards with fake CLIs; never contact the cloud."""
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
FAKE_CLI = r'''
import json, os, sys
from pathlib import Path
name = Path(sys.argv[0]).name
args = sys.argv[1:]
with open(os.environ["CLI_LOG"], "a") as out:
    out.write(json.dumps([name, args, sys.stdin.read() if name == "bq" and "query" in args else ""]) + "\n")
if name == "gcloud" and args[:2] == ["storage", "ls"]:
    table = args[-1].split("/")[-2]
    count = {"events": 83, "ip_geo": 7, "cart_items": 83, "event_money": 1, "cart_money": 1}[table]
    if table == "events" and os.environ.get("BAD_COUNT"):
        count -= 1
    print("\n".join(f"file-{i}.parquet" for i in range(count)))
elif name == "gcloud" and args[:2] == ["storage", "cat"]:
    print(json.dumps({"complete": not bool(os.environ.get("BAD_REPORT")),
                      "run_id": "v2", "silver_events": 41432473,
                      "daily_event_total": 41432473, "gold_sales_lines": 35065}))
elif name == "bq" and "show" in args:
    sys.exit(0 if os.environ.get("EXISTING_DATASET") else 1)
elif name == "bq" and "load" in args and os.environ.get("FAIL_LOAD"):
    sys.exit(1)
'''


@pytest.fixture
def cli(tmp_path):
    cfg = tmp_path / "pipeline.env"
    cfg.write_text(
        "PROJECT=demo-project\nREGION=us-central1\nBUCKET=gs://example-private-bucket\n"
        "RUN_ID=v2\nDATASET=glamira_gold_v2\nSA=test@example.invalid\n"
    )
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name in ("gcloud", "bq", "gh"):
        mock = bin_dir / name
        mock.write_text(f"#!{sys.executable}\n" + FAKE_CLI)
        mock.chmod(0o755)
    log = tmp_path / "commands"
    env = os.environ.copy()
    env.pop("CONFIRM_COST", None)
    env.pop("CONFIRM_PUBLISH", None)
    env.update(PATH=f"{bin_dir}:{env['PATH']}", CLI_LOG=str(log), ENV_FILE=str(cfg))

    def run(script, **overrides):
        if "/" not in script:
            script = f"scripts/gcp/{script}"
        result = subprocess.run(["bash", str(ROOT / script)], cwd=ROOT,
                                env={**env, **overrides}, capture_output=True, text=True)
        calls = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
        return result, calls

    return cfg, run


@pytest.mark.parametrize("bad", [False, True])
def test_bronze_file_count(cli, bad):
    _, run = cli
    result, calls = run("02_check_bronze.sh", **({"BAD_COUNT": "1"} if bad else {}))
    assert (result.returncode == 0) == (not bad)
    assert len(calls) == 5


@pytest.mark.parametrize("script", ["03_submit_dataproc.sh", "04_load_bigquery.sh"])
def test_cost_confirmation(cli, script):
    _, run = cli
    result, calls = run(script)
    assert result.returncode == 2 and calls == []


@pytest.mark.parametrize("script", ["03_submit_dataproc.sh", "04_load_bigquery.sh"])
def test_protect_v1(cli, script):
    cfg, run = cli
    cfg.write_text(cfg.read_text().replace("RUN_ID=v2", "RUN_ID=v1"))
    result, calls = run(script, CONFIRM_COST="yes")
    assert result.returncode != 0 and calls == []


def test_wrong_dataset(cli):
    cfg, run = cli
    cfg.write_text(cfg.read_text().replace("DATASET=glamira_gold_v2", "DATASET=glamira_gold"))
    result, calls = run("04_load_bigquery.sh", CONFIRM_COST="yes")
    assert result.returncode != 0 and calls == []


@pytest.mark.parametrize("mode", ["BAD_REPORT", "EXISTING_DATASET", "FAIL_LOAD", "SUCCESS"])
def test_bigquery_load_guards(cli, mode):
    _, run = cli
    result, calls = run("04_load_bigquery.sh", CONFIRM_COST="yes", **{mode: "1"})
    writes = [c for c in calls if c[0] == "bq" and ("mk" in c[1] or "load" in c[1])]
    if mode in ("BAD_REPORT", "EXISTING_DATASET"):
        assert result.returncode != 0 and writes == []
    elif mode == "FAIL_LOAD":
        assert result.returncode != 0 and len(writes) == 2
    else:
        assert result.returncode == 0, result.stderr
        assert len(writes) == 8
        assert all("glamira_gold_v2" in " ".join(c[1]) for c in writes)


def test_dry_run_all_nine_sql_queries(cli):
    _, run = cli
    result, calls = run("05_dry_run_sql.sh")
    assert result.returncode == 0, result.stderr
    assert len(calls) == 9
    for name, args, sql in calls:
        assert name == "bq" and "--dry_run" in args and "query" in args
        assert sql.upper().startswith(("SELECT", "WITH"))
        assert "YOUR_PROJECT" not in sql and "demo-project.glamira_gold_v2." in sql


def test_publish_requires_confirmation(cli):
    _, run = cli
    result, calls = run("./publish_to_github.sh")
    assert result.returncode == 2 and calls == []


@pytest.mark.parametrize("rows, existing, loads", [(19557, False, 1), (19556, False, 0), (19557, True, 0)])
def test_product_dimension_load_guards(cli, tmp_path, rows, existing, loads):
    _, run = cli
    (tmp_path / "dim_product_summary.json").write_text(json.dumps(
        {"complete": True, "dim_product_rows": rows, "sales_lines_after_join": 35065}))
    extra = {"EXISTING_DATASET": "1"} if existing else {}
    result, calls = run("06_load_dim_product_v2.sh", CONFIRM_COST="yes", DIM_DIR=str(tmp_path), **extra)
    writes = [c for c in calls if "mk" in c[1] or "load" in c[1]]
    assert (result.returncode == 0) == bool(loads) and len(writes) == 2 * loads
    assert not any("glamira_gold" in " ".join(c[1]) for c in writes)
