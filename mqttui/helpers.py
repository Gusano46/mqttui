"""API response and timestamp helpers."""

from datetime import datetime, timezone
import re
from flask import jsonify

_TZ_SUFFIX_RE = re.compile(r'([Zz]|[+-]\d{2}:?\d{2})$')


def format_utc_iso(ts):
    """Format a datetime or ISO/SQLite timestamp string as explicit UTC ISO-8601 with 'Z'."""
    if ts is None:
        return None
    if isinstance(ts, datetime):
        dt = ts.astimezone(timezone.utc)
        return dt.strftime('%Y-%m-%dT%H:%M:%S.%fZ')
    if isinstance(ts, str):
        s = ts.strip()
        if not s:
            return s
        if len(s) >= 19 and s[10] == ' ':
            s = s[:10] + 'T' + s[11:]
        if s.endswith('z'):
            return s[:-1] + 'Z'
        if s.endswith('Z'):
            return s
        if _TZ_SUFFIX_RE.search(s):
            try:
                dt = datetime.fromisoformat(s).astimezone(timezone.utc)
                return dt.strftime('%Y-%m-%dT%H:%M:%S.%fZ')
            except ValueError:
                return s
        # Naive timestamp string (e.g. legacy SQLite rows recorded in UTC) -> explicit Z
        return s + 'Z'
    return str(ts)


def api_success(data=None, status_code=200):
    """Standard success envelope."""
    return jsonify({"status": "success", "data": data, "error": None}), status_code


def api_error(message, code="UNKNOWN_ERROR", status_code=400):
    """Standard error envelope."""
    return jsonify({
        "status": "error",
        "data": None,
        "error": {"code": code, "message": message}
    }), status_code
