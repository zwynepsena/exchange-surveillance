import pytest

from marketsim import config


@pytest.fixture(scope="session")
def short_day():
    """A short training day (to keep the tests fast)."""
    return config.sample_day_config(seed=7, day=3, ticks=1200)


@pytest.fixture(scope="session")
def short_test_day():
    return config.sample_day_config(seed=7, day=27, ticks=1200)
