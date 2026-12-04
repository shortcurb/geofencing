"""Find or create the geofence calculator's Pub/Sub subscription.

Mirrors `tuvok/telemetry_appender/services/subscription.py`; keep them in step.
"""

from __future__ import annotations

from collections.abc import Iterable

from google.api_core.exceptions import AlreadyExists, NotFound
from google.cloud import pubsub_v1
from google.protobuf import duration_pb2

# Messages are acked once their membership event is published.
ACK_DEADLINE_SECONDS = 60
# Catch up on up to a day of coordinates after an outage.
MESSAGE_RETENTION_SECONDS = 24 * 3600
# Pub/Sub deletes the subscription after this long without subscribers.
EXPIRATION_TTL_SECONDS = 7 * 24 * 3600


def resource_path(project_id: str, kind: str, name: str) -> str:
    """Accept a full ``projects/...`` path or a bare ID in ``project_id``."""
    if name.startswith("projects/"):
        return name
    if not project_id:
        raise ValueError(f"GOOGLE_PROJECT_ID is required for bare {kind} {name!r}")
    return f"projects/{project_id}/{kind}/{name}"


def subscription_filter(fields: Iterable[str]) -> str:
    """Pub/Sub filter matching messages that carry any of ``fields``.

    The aggregator sets a ``has_<field>`` attribute for every field it sends.
    """
    names = sorted(set(fields))
    if not names:
        raise ValueError("At least one field is required")
    return " OR ".join(f"attributes:has_{name}" for name in names)


def ensure_subscription(
    subscriber: pubsub_v1.SubscriberClient,
    subscription: str,
    topic: str,
    filter_: str,
    *,
    ack_deadline_seconds: int = ACK_DEADLINE_SECONDS,
    message_retention_seconds: int = MESSAGE_RETENTION_SECONDS,
    expiration_ttl_seconds: int = EXPIRATION_TTL_SECONDS,
    setting: str = "GEOFENCE_CALCULATOR_SUBSCRIPTION",
) -> bool:
    """Create ``subscription`` on ``topic`` unless it exists; True if created.

    An existing subscription on another topic, or with another filter, is
    refused. Pub/Sub cannot change a filter after creation, so a different
    filter needs a new subscription name, set through the ``setting``
    environment variable. The ack deadline, retention and expiration apply
    only when the subscription is created.
    """
    try:
        subscriber.create_subscription(
            request={
                "name": subscription,
                "topic": topic,
                "filter": filter_,
                "ack_deadline_seconds": ack_deadline_seconds,
                "message_retention_duration": duration_pb2.Duration(
                    seconds=message_retention_seconds
                ),
                "expiration_policy": {
                    "ttl": duration_pb2.Duration(seconds=expiration_ttl_seconds)
                },
            }
        )
        return True
    except AlreadyExists:
        pass
    except NotFound as error:
        raise RuntimeError(f"Pub/Sub topic {topic!r} does not exist") from error

    existing = subscriber.get_subscription(request={"subscription": subscription})
    if existing.topic != topic:
        raise RuntimeError(
            f"Subscription {subscription!r} reads {existing.topic!r}, "
            f"not {topic!r}"
        )
    if existing.filter != filter_:
        raise RuntimeError(
            f"Subscription {subscription!r} has filter {existing.filter!r}, but "
            f"this service needs {filter_!r}. Filters cannot be changed; "
            f"set {setting} to a new name (and delete the old "
            "subscription once nothing reads it)."
        )
    return False
