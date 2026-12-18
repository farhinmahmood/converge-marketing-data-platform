import sys
import tempfile
from functools import lru_cache
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))


@lru_cache(maxsize=1)
def generate_batches() -> Path:
    """Generate the default seed-42 batches once per test session, outside the repo."""
    from src import generate_data
    out = Path(tempfile.mkdtemp(prefix="mdp-batches-")) / "batches"
    generate_data.main(["--out", str(out), "--seed", "42"])
    return out


@pytest.fixture(scope="session")
def batches_dir() -> Path:
    return generate_batches()
