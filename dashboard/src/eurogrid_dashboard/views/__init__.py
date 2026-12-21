"""The dashboard's pages, one script each, run by app.py's navigation.

Not `pages/`: Streamlit would also build its own navigation from a folder with that name.
"""

from pathlib import Path

PAGES = Path(__file__).parent
OVERVIEW = "Overview"
