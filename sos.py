"""safar-sos — Condense custom transform for emergency breakdown & critical alerts.

Consumes enriched events from ``<prefix>.events-enriched`` and fast-tracks
breakdowns and critical-severity incidents onto ``<prefix>.sos-alerts`` so
fleet owners and dispatchers receive immediate escalation without waiting on
corridor windowing.
"""
from __future__ import annotations

from collections import OrderedDict
from datetime import datetime, timezone

DEDUP_MAX_IDS = 10_000


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class SOSEngine:
    """Stateful deduplicating router for breakdown & critical-severity events."""

    def __init__(self, max_ids: int = DEDUP_MAX_IDS) -> None:
        self._seen: OrderedDict[str, str] = OrderedDict()
        self._max_ids = max_ids

    def _is_duplicate(self, event_id: str) -> bool:
        if not event_id:
            return False
        if event_id in self._seen:
            return True
        self._seen[event_id] = now_iso()
        while len(self._seen) > self._max_ids:
            self._seen.popitem(last=False)
        return False

    def process(self, event: dict) -> list[dict]:
        """Return ``[sos_alert]`` for breakdowns or critical events, else ``[]``."""
        if not isinstance(event, dict):
            return []

        event_type = str(event.get("event_type", "")).strip().lower()
        severity = str(event.get("severity", "medium")).strip().lower()

        if event_type != "breakdown" and severity != "critical":
            return []

        event_id = str(event.get("event_id") or "")
        if self._is_duplicate(event_id):
            return []

        is_breakdown = event_type == "breakdown"
        priority = "P1" if is_breakdown else "P2"
        title = (
            "SOS: Vehicle breakdown reported"
            if is_breakdown
            else f"SOS: Critical {event.get('category', event_type)} incident"
        )
        action = (
            "Dispatch roadside assistance and notify fleet owner immediately."
            if is_breakdown
            else "Alert active corridor drivers and escalate to fleet operations."
        )
        desc = event.get("description") or event.get("message") or ""
        lat = event.get("lat")
        lng = event.get("lng")
        loc_text = f" at ({lat:.4f}, {lng:.4f})" if isinstance(lat, (int, float)) and isinstance(lng, (int, float)) else ""

        return [
            {
                "event_type": "sos_alert",
                "event_id": f"sos-{event_id}" if event_id else "",
                "source_event_id": event_id,
                "trip_id": event.get("trip_id"),
                "org_id": event.get("org_id"),
                "driver_id": event.get("driver_id"),
                "vehicle_id": event.get("vehicle_id"),
                "category": "breakdown" if is_breakdown else event.get("category", event_type),
                "severity": "critical" if is_breakdown else severity,
                "priority": priority,
                "lat": lat,
                "lng": lng,
                "geocell": event.get("geocell"),
                "title": title,
                "message": f"[{priority}] {title}{loc_text}. {desc} {action}".strip(),
                "recommended_action": action,
                "ts": event.get("ts") or now_iso(),
                "escalated_at": now_iso(),
            }
        ]
