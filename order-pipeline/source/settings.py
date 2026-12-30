"""Reads .env, so the scripts on your machine use the same passwords as the containers."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if (ROOT / ".env").exists():
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.strip().startswith("#"):
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())

SOURCE_DSN = os.getenv("SOURCE_DSN", f"postgresql://shop:{os.getenv('SOURCE_PASSWORD', '')}@localhost:5433/shop")
WAREHOUSE_DSN = os.getenv("WAREHOUSE_DSN", f"postgresql://warehouse:{os.getenv('WAREHOUSE_PASSWORD', '')}@localhost:5434/warehouse")
CLOUD_DSN = os.getenv("CLOUD_DSN", "")
