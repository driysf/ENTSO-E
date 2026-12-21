"""KPI cards and their sparklines."""

from eurogrid_dashboard.components import Card, card_html, direction, sparkline, versus


def test_a_sparkline_keeps_gaps_and_marks_the_last_value() -> None:
    svg = sparkline([1.0, 2.0, None, 3.0, 4.0, 5.0])

    assert svg.count("<polyline") == 2
    assert svg.count("<circle") == 1


def test_no_sparkline_with_fewer_than_five_values() -> None:
    assert sparkline([1.0, 2.0, None, 3.0, 4.0]) == ""
    assert sparkline([]) == ""


def test_a_card_escapes_its_text_and_shows_the_arrow() -> None:
    card = Card("Price <b>", "92 EUR/MWh", "Tomorrow", "+4 vs today", "up", [1.0, 2, 3, 4, 5])

    html = card_html(card)

    assert "Price &lt;b&gt;" in html
    assert "▲ +4 vs today" in html
    assert "<svg" in html


def test_direction_has_a_dead_band() -> None:
    assert [direction(0.5, 1), direction(2), direction(-2), direction(None)] == [
        "flat",
        "up",
        "down",
        "",
    ]


def test_a_unit_is_set_smaller_than_its_number_but_words_stay_whole() -> None:
    assert '187.9 <span class="kpi-unit">EUR/MWh</span>' in card_html(
        Card("Price", "187.9 EUR/MWh", "")
    )
    assert ">5 of 6 on time<" in card_html(Card("Freshness", "5 of 6 on time", ""))


def test_a_card_leaves_out_what_it_cannot_compare_or_draw() -> None:
    html = card_html(Card("Price", "92 EUR/MWh", "Today", versus("", "vs yesterday"), "", [1.0]))

    assert "kpi-change" not in html
    assert "<svg" not in html


def test_an_empty_card_says_why_instead_of_a_dash() -> None:
    html = card_html(
        Card("Fleet energy today", "No meter data today", "", note="Start it.", empty=True)
    )

    assert '<div class="kpi-empty">No meter data today</div>' in html
    assert "kpi-value" not in html and "Start it." in html
