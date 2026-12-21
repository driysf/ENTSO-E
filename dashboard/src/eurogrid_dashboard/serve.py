"""Start the dashboard with its caches warm: `python -m eurogrid_dashboard.serve`.

Streamlit runs nothing until the first visitor arrives, who would then wait for the catalog to
be attached (over a second), the heavy modules to be imported and the Overview's queries to run.
The launcher does that in the background while the server starts. The connection and the query
results are cached per process (`st.cache_resource`, `st.cache_data`), so the first visitor
finds them ready.
"""

import logging
import threading
from pathlib import Path

from streamlit.web import cli

APP = Path(__file__).parent / "app.py"
log = logging.getLogger(__name__)


def warm() -> None:
    """Open the connection, import what pages import, and cache the Overview's results."""
    try:
        import plotly.graph_objects as go

        from eurogrid_dashboard import charts, clock, queries, source  # noqa: F401 - warm imports

        go.Figure(go.Scatter(x=[0, 1], y=[0, 1])).to_json()  # Plotly's serialiser loads lazily
        source.connection()
        source.freshness(clock.now())
        for built in queries.overview(clock.today()).values():
            source.read_or_none(built)
    except Exception:  # the page will show the real error to the visitor
        log.exception("Could not warm the dashboard")


def main() -> None:
    threading.Thread(target=warm, name="warm-catalog", daemon=True).start()
    cli.main(["run", str(APP)], prog_name="streamlit")


if __name__ == "__main__":
    main()
