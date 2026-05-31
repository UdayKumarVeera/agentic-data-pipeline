"""
SLA alerting module.
Sends alerts when pipeline exceeds SLA or quality gates fail.
Currently supports: log, email (SMTP), Slack webhook.
"""
import json
import logging
import smtplib
import time
from dataclasses import dataclass, field
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Optional

logger = logging.getLogger(__name__)


@dataclass
class PipelineEvent:
    pipeline_name: str
    run_id: str
    status: str            # "started" | "success" | "failed" | "sla_breach"
    duration_seconds: float = 0.0
    rows_processed: int = 0
    quality_failures: list = field(default_factory=list)
    error_message: Optional[str] = None
    timestamp: float = field(default_factory=time.time)

    def to_dict(self) -> dict:
        return {
            "pipeline":         self.pipeline_name,
            "run_id":           self.run_id,
            "status":           self.status,
            "duration_seconds": round(self.duration_seconds, 2),
            "rows_processed":   self.rows_processed,
            "quality_failures": self.quality_failures,
            "error":            self.error_message,
            "timestamp":        self.timestamp,
        }


class AlertManager:
    """
    Dispatches pipeline events to configured alert channels.
    Channels are read from YAML config at init time.
    """

    def __init__(self, sla_config: dict):
        self.max_duration_minutes = sla_config.get("pipeline_max_duration_minutes", 30)
        self.channels = sla_config.get("alert_channels", [{"type": "log"}])

    def check_sla(self, event: PipelineEvent) -> bool:
        """Returns True if SLA was breached."""
        if event.duration_seconds / 60 > self.max_duration_minutes:
            event.status = "sla_breach"
            self.send(event)
            return True
        return False

    def send(self, event: PipelineEvent) -> None:
        """Dispatch event to all configured channels."""
        for channel in self.channels:
            ch_type = channel.get("type", "log")
            try:
                if ch_type == "log":
                    self._send_log(event)
                elif ch_type == "email":
                    self._send_email(event, channel)
                elif ch_type == "slack":
                    self._send_slack(event, channel)
            except Exception as e:
                logger.error(f"Alert channel '{ch_type}' failed: {e}")

    def _send_log(self, event: PipelineEvent) -> None:
        level = logging.ERROR if event.status in ("failed", "sla_breach") else logging.INFO
        logger.log(level, f"PIPELINE EVENT | {json.dumps(event.to_dict())}")

    def _send_email(self, event: PipelineEvent, channel: dict) -> None:
        """Send formatted email via SMTP. Requires SMTP_HOST/PORT/USER/PASS env vars."""
        import os
        host = os.getenv("SMTP_HOST", "smtp.gmail.com")
        port = int(os.getenv("SMTP_PORT", "587"))
        user = os.getenv("SMTP_USER", "")
        password = os.getenv("SMTP_PASS", "")

        if not user or not password:
            logger.warning("Email alert skipped: SMTP_USER/SMTP_PASS not set")
            return

        recipients = channel.get("recipients", [])
        subject = f"[{event.status.upper()}] Pipeline: {event.pipeline_name}"
        body = f"""
Pipeline: {event.pipeline_name}
Run ID:   {event.run_id}
Status:   {event.status}
Duration: {event.duration_seconds:.1f}s
Rows:     {event.rows_processed:,}

Quality Failures: {event.quality_failures or 'None'}
Error: {event.error_message or 'None'}
        """.strip()

        msg = MIMEMultipart()
        msg["From"] = user
        msg["To"] = ", ".join(recipients)
        msg["Subject"] = subject
        msg.attach(MIMEText(body, "plain"))

        with smtplib.SMTP(host, port) as server:
            server.starttls()
            server.login(user, password)
            server.sendmail(user, recipients, msg.as_string())
        logger.info(f"Email alert sent to {recipients}")

    def _send_slack(self, event: PipelineEvent, channel: dict) -> None:
        import urllib.request
        webhook_url = channel.get("webhook_url", "")
        if not webhook_url:
            return

        emoji = "✅" if event.status == "success" else "🚨"
        payload = {
            "text": f"{emoji} *{event.pipeline_name}* — `{event.status.upper()}`",
            "blocks": [{
                "type": "section",
                "text": {"type": "mrkdwn", "text": (
                    f"*Pipeline:* {event.pipeline_name}\n"
                    f"*Status:* `{event.status}`\n"
                    f"*Duration:* {event.duration_seconds:.1f}s\n"
                    f"*Rows:* {event.rows_processed:,}"
                )}
            }]
        }
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(webhook_url, data=data,
                                      headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=5)
        logger.info("Slack alert sent")
