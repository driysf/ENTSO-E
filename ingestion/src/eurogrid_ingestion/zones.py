"""Italian bidding zones and their EIC codes."""

from enum import StrEnum


class Zone(StrEnum):
    """A bidding zone. The value is the EIC code that the API expects."""

    IT_NORTH = "10Y1001A1001A73I"
    IT_CENTRE_NORTH = "10Y1001A1001A70O"
    IT_CENTRE_SOUTH = "10Y1001A1001A71M"
    IT_SOUTH = "10Y1001A1001A788"
    IT_CALABRIA = "10Y1001C--00096J"
    IT_SICILY = "10Y1001A1001A75E"
    IT_SARDINIA = "10Y1001A1001A74G"
