import pytest

from cdcmerge.experiment import run_demo
from cdcmerge.source import simulate_source
from cdcmerge.store import connect


@pytest.fixture
def conn():
    c = connect()
    yield c
    c.close()


@pytest.fixture(scope="session")
def source():
    return simulate_source()


@pytest.fixture(scope="session")
def demo():
    return run_demo()
