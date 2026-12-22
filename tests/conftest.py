"""Test configuration.

Tests use tiny, hand-written fixtures that exercise parsing and pipeline logic.
They are NOT samples of the GLAMIRA dataset and are never used for reported metrics.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
for sub in ("src/local_prep", "src/spark", "src/product_catalog", "src/mongodb"):
    sys.path.insert(0, str(ROOT / sub))
