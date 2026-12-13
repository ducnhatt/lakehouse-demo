import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timezone

SEVERITY_STYLES: dict[str, tuple[int, str]] = {
    "INFO": (0x3498DB, "ℹ️"),
    "WARNING": (0xF1C40F, "⚠️"),
    "ERROR": (0xE74C3C, "❌"),
    "CRITICAL": (0xE74C3C, "🚨"),
}

_MAX_TITLE_LEN = 256
_MAX_DESC_LEN = 4096
_MAX_FIELD_VALUE_LEN = 1024


def _truncate(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    return text[: limit - 3] + "..."


def send_discord_alert(
    title: str,
    description: str,
    severity: str = "WARNING",
    fields: dict[str, str] | None = None,
    webhook_url: str | None = None,
    source: str = "lakehouse-pipeline",
    timeout_seconds: int = 10,
) -> bool:
    """Send a formatted embed alert to Discord via webhook (stdlib-only, reusable).

    Returns True on HTTP 2xx, False if no webhook URL is configured or delivery fails.
    Never raises so alerting failures cannot mask or break pipeline execution.
    """
    url = webhook_url or os.environ.get("DISCORD_WEBHOOK_URL", "").strip()
    if not url:
        print(
            f"[notifier] DISCORD_WEBHOOK_URL is not set; "
            f"skipping {severity} alert: {title}"
        )
        return False

    level = severity.upper()
    color, emoji = SEVERITY_STYLES.get(level, SEVERITY_STYLES["WARNING"])

    embed: dict = {
        "title": _truncate(f"{emoji} [{level}] {title}", _MAX_TITLE_LEN),
        "description": _truncate(description, _MAX_DESC_LEN),
        "color": color,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "footer": {"text": source},
    }

    if fields:
        embed["fields"] = [
            {
                "name": _truncate(str(name), _MAX_TITLE_LEN),
                "value": _truncate(str(value) or "-", _MAX_FIELD_VALUE_LEN),
                "inline": len(str(value)) < 40 and "\n" not in str(value),
            }
            for name, value in fields.items()
        ]

    payload = json.dumps({"embeds": [embed]}).encode("utf-8")
    request = urllib.request.Request(
        url,
        data=payload,
        headers={
            "Content-Type": "application/json",
            # Discord/Cloudflare blocks default Python-urllib User-Agent with 403.
            "User-Agent": "LakehouseNotifier/1.0",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
            status = getattr(response, "status", response.getcode())
            if 200 <= status < 300:
                print(f"[notifier] Discord alert sent ({level}): {title}")
                return True
            print(f"[notifier] Discord webhook returned HTTP {status} for: {title}")
            return False
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        print(f"[notifier] Discord webhook HTTP {exc.code}: {body}")
        return False
    except Exception as exc:
        print(f"[notifier] Failed to send Discord alert: {exc}")
        return False
