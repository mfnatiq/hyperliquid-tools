import pytest
import requests
import streamlit as st
from streamlit.testing.v1 import AppTest

NO_STATS = {"name": "A", "settleFraction": "1", "yesStats": None, "noStats": None}
WITH_STATS = {"name": "B", "settleFraction": "0", "yesStats": {"lastPrice": "0.4", "volumeNotional": "10.5", "uniqueTraders": 2},
              "noStats": {"lastPrice": "0.6", "volumeNotional": "4.5", "uniqueTraders": 1}}


class FakeResponse:
    def raise_for_status(self):
        pass

    def json(self):
        return {"outcomes": [NO_STATS, WITH_STATS]}


@pytest.fixture(autouse=True)
def fresh_cache():
    st.cache_data.clear()
    yield
    st.cache_data.clear()


def test_a_market_with_null_stats_shows_zeros_instead_of_crashing_the_page(monkeypatch):
    monkeypatch.setattr(requests, "post", lambda *a, **k: FakeResponse())
    at = AppTest.from_file("pages/hip4_dashboard.py", default_timeout=30).run()
    assert not at.exception
    active, settled = (d.value for d in at.dataframe)
    for df in (active, settled):
        assert df[["Market", "Volume (USD)", "Traders"]].values.tolist() == [["B", 15.0, 3], ["A", 0.0, 0]]
    assert active[["YES Price", "NO Price"]].values.tolist() == [[0.4, 0.6], [0.0, 0.0]]
    assert settled["Outcome"].tolist() == ["NO", "YES"]
