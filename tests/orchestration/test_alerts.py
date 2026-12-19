import smtplib
from datetime import UTC, datetime
from email.message import EmailMessage
from unittest.mock import MagicMock

import pytest
from eurogrid_orchestration.alerts import (
    Alert,
    EmailSettings,
    Kind,
    Status,
    changes,
    deliver,
    heartbeat,
    send,
)

SETTINGS = EmailSettings("sender@example.com", "app-password", "me@example.com")


@pytest.fixture
def smtp() -> MagicMock:
    """Connects to nothing, and records what would have been sent."""
    return MagicMock()


def sent(smtp: MagicMock) -> list[EmailMessage]:
    server = smtp.return_value.__enter__.return_value
    return [call.args[0] for call in server.send_message.call_args_list]


def test_without_all_three_settings_alerts_are_only_logged() -> None:
    complete = {
        "ALERT_SMTP_USER": "sender@example.com",
        "ALERT_SMTP_PASSWORD": "app-password",
        "ALERT_EMAIL_TO": "me@example.com",
    }

    assert EmailSettings.from_env(complete) == SETTINGS
    assert EmailSettings.from_env({**complete, "ALERT_SMTP_PASSWORD": ""}) is None
    assert EmailSettings.from_env({}) is None


def test_an_alert_is_sent_through_gmail_after_starttls(smtp: MagicMock) -> None:
    send(Alert(Kind.FAIL, "bronze/actual_load complete_days", "IT_SOUTH misses 4"), SETTINGS, smtp)

    smtp.assert_called_once_with("smtp.gmail.com", 587)
    server = smtp.return_value.__enter__.return_value
    assert [call[0] for call in server.method_calls] == ["starttls", "login", "send_message"]
    server.login.assert_called_once_with("sender@example.com", "app-password")
    [message] = sent(smtp)
    assert message["Subject"] == "[eurogrid] FAIL bronze/actual_load complete_days"
    assert (message["From"], message["To"]) == ("sender@example.com", "me@example.com")
    assert message.get_content().strip() == "IT_SOUTH misses 4"


def test_without_settings_nothing_is_sent(
    smtp: MagicMock, caplog: pytest.LogCaptureFixture
) -> None:
    send(Alert(Kind.FAIL, "a check", "why"), None, smtp)

    smtp.assert_not_called()
    assert "[eurogrid] FAIL a check" in caplog.text


def test_only_changes_into_and_out_of_failure_send_an_email() -> None:
    before = {"stays_failing": Status.FAIL, "recovers": Status.FAIL, "warns": Status.OK}
    now = {
        "stays_failing": Status.FAIL,
        "recovers": Status.WARN,
        "warns": Status.WARN,
        "new_and_failing": Status.FAIL,
        "new_and_ok": Status.OK,
    }

    alerts = changes(before, now, {"new_and_failing": "no rows", "recovers": "one day late"})

    assert alerts == [
        Alert(Kind.FAIL, "new_and_failing", "no rows"),
        Alert(Kind.RECOVERED, "recovers", "one day late"),
    ]


def test_the_heartbeat_lists_failures_first_and_counts_every_status() -> None:
    now = {"a": Status.OK, "b": Status.FAIL, "c": Status.WARN, "d": Status.OK}

    alert = heartbeat(now, {"b": "no prices for tomorrow", "c": "yesterday incomplete"}, AT)

    assert alert.subject == "[eurogrid] HEARTBEAT 1 fail, 1 warn, 2 ok"
    assert alert.body.splitlines() == [
        "Checks at 2026-12-19 08:30 UTC: 1 fail, 1 warn, 2 ok.",
        "",
        "Failing:",
        "- b: no prices for tomorrow",
        "",
        "Warnings:",
        "- c: yesterday incomplete",
        "",
        "Passing:",
        "- a",
        "- d",
    ]


AT = datetime(2026, 12, 19, 8, 30, tzinfo=UTC)


def test_a_refused_email_is_tried_again_alone_and_the_ones_before_it_are_not() -> None:
    before = {"a": Status.OK, "b": Status.OK, "c": Status.FAIL}
    now = {"a": Status.FAIL, "b": Status.FAIL, "c": Status.OK, "d": Status.FAIL}
    alerts = changes(before, now, {})
    sent: list[str] = []

    def refuse_b(alert: Alert) -> None:
        if alert.title == "b":
            raise smtplib.SMTPDataError(554, b"refused")
        sent.append(alert.title)

    remembered, all_sent = deliver(alerts, before, now, refuse_b)

    assert (sent, all_sent) == (["a"], False)
    assert remembered == {"a": Status.FAIL, "b": Status.OK, "c": Status.FAIL}  # d never seen
    retried = changes(remembered, now, {})
    assert [alert.title for alert in retried] == ["b", "c", "d"]
    remembered, all_sent = deliver(retried, remembered, now, lambda alert: None)
    assert (remembered, all_sent) == (now, True)
