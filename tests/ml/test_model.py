import numpy as np
import pandas as pd
import pytest
from eurogrid_ml import model
from eurogrid_ml.features import FEATURES, ZONES
from eurogrid_ml.model import Variant

ROUNDS = 20


def rows(price_d1: np.ndarray) -> pd.DataFrame:
    """Rows whose price is always yesterday's plus 5, the other features noise."""
    generator = np.random.default_rng(0)
    frame = pd.DataFrame(
        {name: generator.normal(size=len(price_d1)) for name in FEATURES if name != "zone"}
    )
    frame["zone"] = generator.choice(ZONES, size=len(price_d1))
    frame["price_d1"] = price_d1
    frame["price"] = price_d1 + 5
    return frame


def test_a_residual_target_follows_a_level_never_seen_in_training() -> None:
    train = rows(np.random.default_rng(1).uniform(0, 100, size=2000))
    test = rows(np.full(50, 1000.0))
    raw = model.train(train, Variant("raw"), ROUNDS)
    change = model.train(train, Variant("vs_d1"), ROUNDS)
    assert model.predict(raw, test, Variant("raw")).max() <= 105
    np.testing.assert_allclose(model.predict(change, test, Variant("vs_d1")), 1005, atol=0.5)


def test_no_forecast_without_the_anchor() -> None:
    train = rows(np.random.default_rng(1).uniform(0, 100, size=500))
    test = rows(np.array([50.0, np.nan]))
    booster = model.train(train, Variant("vs_d1"), ROUNDS)
    forecast = model.predict(booster, test, Variant("vs_d1"))
    assert np.isfinite(forecast[0])
    assert np.isnan(forecast[1])


def test_an_unknown_target_is_refused() -> None:
    with pytest.raises(ValueError, match="unknown target"):
        Variant("log")
