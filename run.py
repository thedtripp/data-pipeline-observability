#!/usr/bin/env python3
"""python run.py build | serve | bench | alerts | query '<expr>'   (see README)"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "core"))
from factory_core.cli import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main(ROOT, sys.argv[1:], default_out=str(ROOT / "site")))
