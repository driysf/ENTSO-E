"""Make the committed fixtures from real recordings: the real structure, with generated values.

Prices, load and generation may not be re-used freely (ADR 0004), so the committed fixtures keep
everything about a real response except its values: the documents, time series, periods,
resolutions, positions and the points that the API leaves out. Every price and quantity is
replaced by a generated one, seeded by the fixture name so that the output never changes.

Run with `make entsoe-fixtures`, after `make record-entsoe`.
"""

import random
import re
from pathlib import Path

HERE = Path(__file__).parent
RECORDED = HERE / "recorded"
GENERATED = HERE / "generated"

# fixture name: recording it is made from
FIXTURES = {
    "prices_recent": "recent_day_ahead_prices_it_north",
    "prices_switch": "switch_day_ahead_prices_it_north",
    "prices_dst_spring": "dst_spring_day_ahead_prices_it_north",
    "prices_dst_autumn": "dst_autumn_day_ahead_prices_it_north",
    "load_recent": "recent_actual_load_it_north",
    "load_dst_autumn": "dst_autumn_actual_load_it_north",
    "generation_recent": "recent_generation_per_type_it_sicily",  # storage both ways
    "load_forecast_recent": "recent_load_forecast_it_north",
    "load_forecast_dst_spring": "dst_spring_load_forecast_it_north",
}
VALUE = re.compile(rb"<(price\.amount|quantity)>([^<]*)</\1>")


def generate(name: str, body: bytes) -> bytes:
    """Replace every value. Consecutive values differ, as they must where points are explicit."""
    rng = random.Random(name)  # noqa: S311 - repeatable test values, not secrets
    previous = b""

    def replace(match: re.Match[bytes]) -> bytes:
        nonlocal previous
        tag = match.group(1)
        value = previous
        while value == previous:
            if tag == b"price.amount":
                value = f"{rng.uniform(-20, 300):.2f}".encode()
            else:
                value = str(rng.randint(0, 5000)).encode()
        previous = value
        return b"<" + tag + b">" + value + b"</" + tag + b">"

    return VALUE.sub(replace, body)


def main() -> None:
    GENERATED.mkdir(exist_ok=True)
    for name, recording in FIXTURES.items():
        body = (RECORDED / f"{recording}.xml").read_bytes()
        (GENERATED / f"{name}.xml").write_bytes(generate(name, body))
        print(f"{name}.xml from {recording}.xml")


if __name__ == "__main__":
    main()
