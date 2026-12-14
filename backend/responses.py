"""Shared JSON response contract for a future NOC-3626 API."""

from typing import Any

HANDOVER_REF = "NOC-3626"


def with_handover_ref(payload: dict[str, Any]) -> dict[str, Any]:
    """Return a copy with the required assessment handover identifier."""
    return {**payload, "handover_ref": HANDOVER_REF}
