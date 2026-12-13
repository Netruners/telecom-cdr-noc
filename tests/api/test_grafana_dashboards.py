"""Validation tests for provisioned Grafana dashboards and datasources (#52)."""

import json
import re
from pathlib import Path

DASHBOARDS_DIR = Path(__file__).resolve().parents[2] / "05_api_grafana" / "grafana" / "dashboards"
ALLOWED_DS_UIDS = {"ch-telecom", "prometheus"}


def _extract_uid_and_title(data: dict):
    if data.get("apiVersion", "").startswith("dashboard.grafana.app/"):
        return data.get("metadata", {}).get("name"), data.get("spec", {}).get("title")
    return data.get("uid"), data.get("title")


def test_all_provisioned_dashboards_are_valid_and_normalized():
    files = sorted(DASHBOARDS_DIR.glob("*.json"))
    assert len(files) >= 6, f"Expected at least 6 provisioned dashboards, found {len(files)}"

    seen_uids = set()
    for path in files:
        raw = path.read_text(encoding="utf-8")
        data = json.loads(raw)
        uid, title = _extract_uid_and_title(data)

        assert uid, f"Missing dashboard UID in {path.name}"
        assert uid not in seen_uids, f"Duplicate dashboard UID {uid!r} in {path.name}"
        seen_uids.add(uid)

        assert title, f"Missing dashboard title in {path.name}"
        assert "- TEST" not in title, f"Unnormalized '- TEST' title in {path.name}: {title}"

        # Ensure every datasource UID referenced in JSON matches provisioned datasources
        if data.get("apiVersion", "").startswith("dashboard.grafana.app/"):
            ds_uids = set(re.findall(r'"uid"\s*:\s*"([^"]+)"', raw))
            assert ds_uids <= ALLOWED_DS_UIDS, (
                f"Unexpected datasource UIDs in {path.name}: {ds_uids - ALLOWED_DS_UIDS}"
            )
        else:
            for panel in data.get("panels", []):
                ds = panel.get("datasource")
                if isinstance(ds, dict) and ds.get("uid"):
                    assert ds["uid"] in ALLOWED_DS_UIDS, (
                        f"Unexpected datasource UID in {path.name}: {ds['uid']}"
                    )

    assert {
        "cdr-management-v2",
        "cdr-noc-live-v2",
        "cdr-management-standard-v2",
        "cdr-noc-live-standard-v2",
        "cdr-infra-monitoring",
    } <= seen_uids

    # Ensure Standard 1M V2 dashboards never reference telecom_dev
    for std_name in ("cdr-management-standard-v2.json", "cdr-noc-live-standard-v2.json"):
        text = (DASHBOARDS_DIR / std_name).read_text(encoding="utf-8")
        assert "telecom_standard" in text
        assert "telecom_dev" not in text
