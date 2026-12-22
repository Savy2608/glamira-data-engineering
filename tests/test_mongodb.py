"""MongoDB IP step and VM script safeguards, using in-memory fakes and stubbed CLIs."""
import csv
import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

import process_ip_locations as ips

ROOT = Path(__file__).resolve().parents[1]


class FakeCollection:
    def __init__(self, db, name):
        self.db, self.name = db, name

    def aggregate(self, pipeline, allowDiskUse):
        assert allowDiskUse and pipeline[0]["$group"]["_id"] == "$ip"
        return iter(self.db.data[self.name])

    def insert_many(self, rows, ordered):
        self.db.data.setdefault(self.name, []).extend(rows)

    def count_documents(self, _):
        return len(self.db.data.get(self.name, []))

    def drop(self):
        self.db.data.pop(self.name, None)

    def rename(self, target):
        self.db.data[target] = self.db.data.pop(self.name)


class FakeDB:
    def __init__(self, data):
        self.data = data

    def __getitem__(self, name):
        return FakeCollection(self, name)

    def list_collection_names(self):
        return list(self.data)


class FakeGeo:
    def get_all(self, ip):
        return SimpleNamespace(country_short="US", country_long="United States of America",
                               region="California", city="Mountain View")


def test_ip_locations_are_unique_reconciled_and_written_to_both_targets(tmp_path):
    db = FakeDB({"summary": [{"_id": "8.8.8.8", "n": 3}, {"_id": "::ffff:8.8.8.8", "n": 2},
                             {"_id": "10.0.0.1", "n": 1}, {"_id": "bad", "n": 4}]})
    report = ips.run(db, FakeGeo(), tmp_path / "ip.csv", batch=1)
    assert report == {"unique_valid_ips": 2, "events_with_valid_ip": 6,
                      "events_by_geo_status": {"non_public_ip": 1, "matched": 5},
                      "events_with_rejected_ip": {"invalid_ip": 4}}
    assert {r["_id"] for r in db.data["ip_locations"]} == {"8.8.8.8", "10.0.0.1"}
    assert len(list(csv.DictReader((tmp_path / "ip.csv").open()))) == 2
    with pytest.raises(FileExistsError):
        ips.run(db, FakeGeo(), tmp_path / "again.csv")


@pytest.fixture
def vm(tmp_path):
    cfg, bin_dir, log = tmp_path / "vm.env", tmp_path / "bin", tmp_path / "log"
    archive = tmp_path / "a.tar.gz"
    archive.write_bytes(b"x")
    cfg.write_text("PROJECT=demo\nREGION=us-central1\nZONE=us-central1-a\nVM=demo-mongo\n"
                   f"RAW_BUCKET=raw_demo\nSOURCE_ARCHIVE='{archive}'\n")
    bin_dir.mkdir()
    fake = bin_dir / "gcloud"
    fake.write_text(f"#!{sys.executable}\nimport json, os, sys\n"
                    "open(os.environ['CLI_LOG'], 'a').write(json.dumps(sys.argv[1:]) + '\\n')\n"
                    "sys.exit(1 if 'describe' in sys.argv and 'buckets' in sys.argv else 0)\n")
    fake.chmod(0o755)
    env = {k: v for k, v in os.environ.items() if not k.startswith("CONFIRM_")}
    env.update(PATH=f"{bin_dir}:{env['PATH']}", CLI_LOG=str(log), VM_ENV_FILE=str(cfg))

    def run(script, **extra):
        result = subprocess.run(["bash", str(ROOT / "scripts/vm" / script)], env={**env, **extra},
                                capture_output=True, text=True)
        return result, [json.loads(x) for x in log.read_text().splitlines()] if log.exists() else []
    return run


@pytest.mark.parametrize("script, confirmed", [
    ("01_upload_raw.sh", {}), ("01_upload_raw.sh", {"CONFIRM_COST": "yes"}), ("02_create_vm.sh", {}),
])
def test_vm_steps_need_explicit_confirmation(vm, script, confirmed):
    result, calls = vm(script, **confirmed)
    assert result.returncode == 2 and calls == []


def test_vm_is_only_reachable_through_iap(vm):
    result, calls = vm("02_create_vm.sh", CONFIRM_COST="yes")
    assert result.returncode == 0, result.stderr
    rules = [c for c in calls if "firewall-rules" in c]
    assert len(rules) == 1
    assert "--source-ranges=35.235.240.0/20" in rules[0] and "--allow=tcp:22" in rules[0]
    create = next(c for c in calls if c[:3] == ["compute", "instances", "create"])
    assert "--instance-termination-action=STOP" in create and "--scopes=storage-ro" in create
    assert not any("0.0.0.0/0" in a or "27017" in a for c in calls for a in c)


def test_raw_bucket_is_private(vm):
    result, calls = vm("01_upload_raw.sh", CONFIRM_COST="yes", CONFIRM_RAW_PII="yes")
    assert result.returncode == 0, result.stderr
    create = next(c for c in calls if "create" in c)
    assert "--public-access-prevention" in create and "--uniform-bucket-level-access" in create


def test_mongodb_config_is_local_and_authenticated():
    text = (ROOT / "scripts/vm/03_install_mongodb.sh").read_text()
    assert "bindIp: 127.0.0.1" in text and "write_config enabled" in text and "write_config disabled" not in text
