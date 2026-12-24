"""Conservative pre-push check for the curated portfolio, not a full secret scanner."""
import io
import re
import struct
import subprocess
import sys
import zipfile
from pathlib import Path

# New path categories (e.g. dashboard images) require an explicit manual review
# and an update to this allowlist before publishing.
ALLOWED = re.compile(
    r"(?:README\.md|LICENSE|\.gitignore|\.gitattributes|\.github/workflows/ci\.yml|"
    r"Makefile|pyproject\.toml|requirements-(?:dev|local)\.txt|publish_to_github\.sh|"
    r"config/(?:pipeline|vm)\.env\.example|src/(?:local_prep|spark)/glamira_[a-z_]+\.py|src/product_catalog/[a-z_]+\.py|"
    r"src/mongodb/(?:process_ip_locations\.py|explore\.js|quality_checks\.js)|scripts/vm/(?:0[1-5]_[a-z_]+|_common)\.sh|"
    r"scripts/(?:gcp/(?:0[1-6]_[a-z_0-9]+|_common)\.sh|check_publish\.py)|"
    r"tests/[a-z_]+\.py|sql/0[1-4]_[a-z0-9_]+\.sql|"
    r"docs/(?:technical_report\.docx|review_notes\.md|pipeline_details\.md|runbook\.md|data_dictionary\.md|project5_requirements\.md|dashboard_v2\.md|images/(?:dashboard\.jpg|01_executive_overview\.png|02_product_analytics\.png|03_geographic_analytics\.png)|evidence/(?:bigquery_verification\.json|cloud_manifest\.json|"
    r"event_counts\.csv|money_manifest\.json|profile_summary\.json|product_extract_summary\.json|dim_product_summary\.json|product_archive_summary\.json|mongodb_summary\.json|mongodb_explore\.txt)))"
)
# Heuristic high-confidence checks; intentionally avoid printing matched values.
PATTERNS = {
    "private key": rb"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----",
    "GitHub token": rb"\b(?:gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{25,})\b",
    "Google API key": rb"\bAIza[A-Za-z0-9_-]{35}\b",
    "AWS access key": rb"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b",
    "dashboard share URL": rb"(?:lookerstudio|datastudio)\.google\.com/reporting/",
    "local user path": rb"/(?:Users|home)/[^/\s]+/(?:Downloads|Documents|Desktop)/",
    "credential in HTTPS URL": rb"https://[^/\s:@]+:[^/\s@]+@",
}


def git(*args):
    return subprocess.check_output(["git", *args], cwd=Path(__file__).resolve().parents[1])


def check_png(data, name):
    """Walk the PNG chunks. Allow no EXIF, no trailing data, and no text except capture timestamps."""
    if not data.startswith(b"\x89PNG\r\n\x1a\n"):
        raise ValueError(f"Unexpected image content: {name}")
    pos, kind = 8, b""
    while pos + 12 <= len(data) and kind != b"IEND":
        size, kind = struct.unpack_from(">I4s", data, pos)
        body = data[pos + 8:pos + 8 + size]
        if kind in (b"eXIf", b"iTXt", b"zTXt") or (kind == b"tEXt" and not body.startswith(b"date:")):
            raise ValueError(f"Unexpected image metadata: {name}")
        pos += 12 + size
    if kind != b"IEND" or pos != len(data):
        raise ValueError(f"Truncated image or trailing data: {name}")


def inspect(data, name):
    # Only the explicitly allowed report is a ZIP-based Office document.
    if name.endswith(".docx"):
        with zipfile.ZipFile(io.BytesIO(data)) as doc:
            pieces = [doc.read(p) for p in doc.namelist() if p.endswith((".xml", ".rels"))]
    elif name.endswith(".jpg"):
        # Reviewed image: verify the file type and reject embedded camera/location metadata.
        if not data.startswith(b"\xff\xd8\xff") or b"Exif\x00" in data:
            raise ValueError(f"Unexpected image content or metadata: {name}")
        pieces = [data]
    elif name.endswith(".png"):
        check_png(data, name)
        pieces = [data]
    else:
        pieces = [data]
        if b"\x00" in data:
            raise ValueError(f"Unexpected binary content: {name}")
    for label, pattern in PATTERNS.items():
        # This scanner's own regex definitions are source text, not credentials.
        if name == "scripts/check_publish.py":
            continue
        if any(re.search(pattern, piece) for piece in pieces):
            raise ValueError(f"Possible {label} in {name}; do not publish")


def main():
    # Require clean state and no extra branch/tag in the publish helper. Here
    # verify every reachable snapshot, not just the latest working tree.
    seen = set()
    commits = git("rev-list", "--all").decode().splitlines()
    if not commits:
        raise ValueError("No commits available for review")
    for commit in commits:
        for entry in git("ls-tree", "-rz", commit).split(b"\0"):
            if not entry:
                continue
            metadata, rawname = entry.split(b"\t", 1)
            mode, kind, oid = metadata.decode().split()
            name = rawname.decode()
            if mode not in ("100644", "100755") or kind != "blob" or not ALLOWED.fullmatch(name):
                raise ValueError(f"Unreviewed path or file type: {name}")
            key = (oid, name)
            if key not in seen:
                data = git("cat-file", "blob", oid)
                if len(data) > 1_000_000:
                    raise ValueError(f"Unexpected large committed file: {name}")
                inspect(data, name)
                seen.add(key)
    print(f"Checked {len(commits)} commits, {len(seen)} file versions. Manual privacy review remains required.")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, subprocess.CalledProcessError, zipfile.BadZipFile) as exc:
        sys.exit(str(exc))
