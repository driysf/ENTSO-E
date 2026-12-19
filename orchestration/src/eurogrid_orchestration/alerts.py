"""Alerts by email: one when a check starts failing, one when it recovers, and a daily heartbeat.

Gmail's SMTP server with an App Password (ADR 0012). Without the three settings, alerts only go to
the log, so the stack needs no account.
"""

import logging
import os
import smtplib
import ssl
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from email.message import EmailMessage
from enum import StrEnum

log = logging.getLogger(__name__)

SUBJECT_PREFIX = "[eurogrid]"


class Kind(StrEnum):
    """What an email says. Part of its subject, so that the emails can be filtered."""

    FAIL = "FAIL"
    RECOVERED = "RECOVERED"
    HEARTBEAT = "HEARTBEAT"


class Status(StrEnum):
    """The state of a check. Failures send an email at once; warnings wait for the heartbeat."""

    OK = "ok"
    WARN = "warn"
    FAIL = "fail"


@dataclass(frozen=True)
class Alert:
    """One email."""

    kind: Kind
    title: str
    body: str

    @property
    def subject(self) -> str:
        """For example `[eurogrid] FAIL bronze/actual_load complete_days`."""
        return f"{SUBJECT_PREFIX} {self.kind} {self.title}"


@dataclass(frozen=True)
class EmailSettings:
    """Where alerts go. The password is an App Password of the sending Gmail account."""

    user: str
    password: str
    to: str
    host: str = "smtp.gmail.com"
    port: int = 587

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> "EmailSettings | None":
        """Return None if a setting is missing: alerts then only go to the log."""
        values = [env.get(name, "") for name in ("ALERT_SMTP_USER", "ALERT_SMTP_PASSWORD")]
        to = env.get("ALERT_EMAIL_TO", "")
        if not all([*values, to]):
            return None
        return cls(values[0], values[1], to)


def connect(host: str, port: int) -> smtplib.SMTP:
    """A connection to the mail server."""
    return smtplib.SMTP(host, port, timeout=30)


def send(
    alert: Alert,
    settings: EmailSettings | None,
    smtp: Callable[[str, int], smtplib.SMTP] = connect,
) -> None:
    """Send the alert, or log it if there are no settings. Raises if the server refuses it."""
    if settings is None:
        log.warning("%s (no email settings, so only logged)\n%s", alert.subject, alert.body)
        return
    message = EmailMessage()
    message["From"] = settings.user
    message["To"] = settings.to
    message["Subject"] = alert.subject
    message.set_content(alert.body)
    with smtp(settings.host, settings.port) as server:
        server.starttls(context=ssl.create_default_context())
        server.login(settings.user, settings.password)
        server.send_message(message)
    log.info("Sent %s", alert.subject)


def changes(
    before: Mapping[str, Status], now: Mapping[str, Status], details: Mapping[str, str]
) -> list[Alert]:
    """The emails that the change from `before` to `now` calls for: never one twice.

    A check that was never seen counts as passing before.
    """
    alerts = []
    for check, status in sorted(now.items()):
        was = before.get(check, Status.OK)
        if status is Status.FAIL and was is not Status.FAIL:
            alerts.append(Alert(Kind.FAIL, check, details.get(check, "")))
        elif was is Status.FAIL and status is not Status.FAIL:
            alerts.append(Alert(Kind.RECOVERED, check, details.get(check, "") or "Passes again."))
    return alerts


def deliver(
    alerts: Sequence[Alert],
    before: Mapping[str, Status],
    now: Mapping[str, Status],
    send_one: Callable[[Alert], None],
) -> tuple[dict[str, Status], bool]:
    """Send the alerts in order, stopping at the first the server refuses.

    Return the status to remember for each check, and whether every alert went out. A check whose
    email did not go keeps its old status, so the next try sends that email, and only that one.
    """
    remembered = {**before, **now}
    for alert in alerts:  # until its email goes out, a check stays as it was
        if alert.title in before:
            remembered[alert.title] = before[alert.title]
        else:
            remembered.pop(alert.title, None)
    for alert in alerts:
        try:
            send_one(alert)
        except (smtplib.SMTPException, OSError):
            log.exception("Could not send %s; the next try sends it again", alert.subject)
            return remembered, False
        remembered[alert.title] = now[alert.title]
    return remembered, True


def heartbeat(now: Mapping[str, Status], details: Mapping[str, str], at: datetime) -> Alert:
    """The daily summary. Its absence is itself an alert: something stopped the sensor or email."""
    by_status = {status: sorted(c for c, s in now.items() if s is status) for status in Status}
    counts = ", ".join(f"{len(by_status[s])} {s}" for s in (Status.FAIL, Status.WARN, Status.OK))
    lines = [f"Checks at {at:%Y-%m-%d %H:%M} UTC: {counts}."]
    for status, heading in ((Status.FAIL, "Failing"), (Status.WARN, "Warnings")):
        if by_status[status]:
            lines += ["", f"{heading}:"]
            lines += [f"- {check}: {details.get(check, '')}" for check in by_status[status]]
    if by_status[Status.OK]:
        lines += ["", "Passing:", *(f"- {check}" for check in by_status[Status.OK])]
    return Alert(Kind.HEARTBEAT, counts, "\n".join(lines))
