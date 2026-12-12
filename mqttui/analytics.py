"""Per-topic analytics engine with rate counters and numeric payload histograms.

Provides real-time message rate tracking and statistical aggregation for
numeric JSON payload fields. Subscribes to mqtt_message_received signal
for automatic data collection.
"""
import json
import logging
import threading
import time
from collections import deque

from mqttui.events import mqtt_message_received

logger = logging.getLogger(__name__)

# Maximum timestamps stored per topic and max topics tracked (memory bounding for RPi)
MAX_TIMESTAMPS = 5000
MAX_TOPICS = 500


class TopicAnalytics:
    """Track per-topic message rates and numeric payload histograms.

    Data structures per topic:
        _timestamps: dict[str, deque] -- rolling window of message timestamps
        _histograms: dict[str, dict] -- per-topic numeric stats per field
            Each field: {min, max, sum, count}
    """

    def __init__(self, max_topics: int = MAX_TOPICS):
        self._lock = threading.Lock()
        self._max_topics = max_topics
        self._timestamps: dict[str, deque] = {}
        self._histograms: dict[str, dict] = {}
        self._last_seen: dict[str, float] = {}

    def record(self, topic: str, payload: str, timestamp: float):
        """Record a message for a topic.

        Args:
            topic: MQTT topic string
            payload: Raw payload string (may be JSON)
            timestamp: Unix timestamp of message receipt
        """
        if hasattr(timestamp, 'timestamp'):
            timestamp = timestamp.timestamp()

        # Parse numeric fields outside lock
        numeric_fields = []
        try:
            data = json.loads(payload)
            if isinstance(data, dict):
                for field_name, value in data.items():
                    if isinstance(value, (int, float)) and not isinstance(value, bool):
                        numeric_fields.append((field_name, float(value)))
        except (json.JSONDecodeError, TypeError, ValueError):
            pass

        with self._lock:
            # Evict least-recently-seen topic if at capacity
            if topic not in self._timestamps and len(self._timestamps) >= self._max_topics:
                oldest_topic = min(self._last_seen, key=self._last_seen.get)
                self._timestamps.pop(oldest_topic, None)
                self._histograms.pop(oldest_topic, None)
                self._last_seen.pop(oldest_topic, None)

            if topic not in self._timestamps:
                self._timestamps[topic] = deque(maxlen=MAX_TIMESTAMPS)
            self._timestamps[topic].append(timestamp)
            self._last_seen[topic] = timestamp

            for field_name, value in numeric_fields:
                self._update_histogram(topic, field_name, value)

    def _update_histogram(self, topic: str, field_name: str, value: float):
        """Update histogram stats for a numeric field."""
        if topic not in self._histograms:
            self._histograms[topic] = {}

        if field_name not in self._histograms[topic]:
            self._histograms[topic][field_name] = {
                "min": value,
                "max": value,
                "sum": value,
                "count": 1,
            }
        else:
            stats = self._histograms[topic][field_name]
            stats["min"] = min(stats["min"], value)
            stats["max"] = max(stats["max"], value)
            stats["sum"] += value
            stats["count"] += 1

    def _count_since(self, ts_deque: deque, window: int, now: float) -> float:
        cutoff = now - window
        return float(sum(1 for ts in ts_deque if ts >= cutoff))

    def get_rate(self, topic: str, window: int = 60) -> float:
        """Count messages within the last `window` seconds.

        Args:
            topic: MQTT topic string
            window: Time window in seconds (default 60)

        Returns:
            Number of messages received within the window.
        """
        with self._lock:
            ts_deque = self._timestamps.get(topic)
            if ts_deque is None:
                return 0.0
            return self._count_since(ts_deque, window, time.time())

    def get_topic_stats(self, topic: str, window: int = 60) -> dict:
        """Return full stats dict for a single topic.

        Returns:
            Dict with topic, rate_per_min, rate_per_hour, rate_in_window, message_count, histograms
        """
        now = time.time()
        with self._lock:
            ts_deque = self._timestamps.get(topic)
            if ts_deque is None:
                return {
                    "topic": topic,
                    "rate_per_min": 0.0,
                    "rate_per_hour": 0.0,
                    "rate_in_window": 0.0,
                    "message_count": 0,
                    "histograms": {},
                }
            hist_copy = {
                k: dict(v) for k, v in self._histograms.get(topic, {}).items()
            }
            return {
                "topic": topic,
                "rate_per_min": self._count_since(ts_deque, 60, now),
                "rate_per_hour": self._count_since(ts_deque, 3600, now),
                "rate_in_window": self._count_since(ts_deque, window, now),
                "message_count": len(ts_deque),
                "histograms": hist_copy,
            }

    def get_all_stats(self, limit: int = 20, window: int = 60) -> list:
        """Return stats for all tracked topics, sorted by rate in window descending.

        Args:
            limit: Maximum number of topics to return (default 20)
            window: Rate window in seconds (default 60)

        Returns:
            List of topic stats dicts.
        """
        with self._lock:
            all_topics = list(self._timestamps.keys())
        stats_list = [self.get_topic_stats(t, window=window) for t in all_topics]
        stats_list.sort(key=lambda s: s["rate_in_window"], reverse=True)
        return stats_list[:limit]


# ---------------------------------------------------------------------------
# Module-level singleton
# ---------------------------------------------------------------------------

_analytics = None


def get_analytics() -> TopicAnalytics:
    """Return the module-level TopicAnalytics singleton."""
    global _analytics
    if _analytics is None:
        _analytics = TopicAnalytics()
    return _analytics


# ---------------------------------------------------------------------------
# Signal subscriber
# ---------------------------------------------------------------------------

def _on_mqtt_message(sender, **kwargs):
    """Handle mqtt_message_received signal -- record message in analytics."""
    get_analytics().record(
        kwargs["topic"],
        kwargs["payload"],
        kwargs["timestamp"],
    )
