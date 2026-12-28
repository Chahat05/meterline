import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from meterline import gen, pipeline  # noqa: E402


@pytest.fixture(scope="session")
def world(tmp_path_factory):
    d = tmp_path_factory.mktemp("w")
    truth = gen.generate(gen.World(seed=3, days=2), d)
    run = pipeline.Run(d).run_all()
    return d, truth, run
