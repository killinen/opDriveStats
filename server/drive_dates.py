"""Choose a timeline date without treating a device clock as authoritative."""

import re
from collections import defaultdict
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping, Optional, Sequence


EARLIEST_DRIVE_DATE = datetime(2016, 1, 1, tzinfo=timezone.utc)
CLOCK_TOLERANCE = timedelta(days=1)
# 'drive_order' is an upload estimate moved between its dated neighbours.
ESTIMATED_SOURCES = ('uploaded_at', 'drive_order')
# Modern route names: an 8-digit hex counter, then a random hex suffix.
ROUTE_NAME = re.compile(r'^([0-9a-f]{8})--[0-9a-f]+$')


def parse_timestamp(value: Any) -> Optional[datetime]:
    """Accept ISO timestamps and legacy drive names; normalize to UTC."""
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        timestamp = datetime.fromisoformat(value.strip().replace('Z', '+00:00'))
    except ValueError:
        try:
            timestamp = datetime.strptime(value, '%Y-%m-%d--%H-%M-%S')
        except ValueError:
            return None
    try:
        if timestamp.tzinfo is None:
            return timestamp.replace(tzinfo=timezone.utc)
        return timestamp.astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return None


def _commit_timestamp(value: Any) -> Optional[datetime]:
    if not isinstance(value, str) or not value.strip():
        return None
    value = value.strip().strip("'\"")
    if not value.strip():
        return None
    timestamp = parse_timestamp(value)
    if timestamp is not None:
        return timestamp
    # On-device metadata uses git's "%ct %ci", sometimes wrapped in quotes.
    try:
        return datetime.fromtimestamp(int(value.split()[0]), tz=timezone.utc)
    except (ValueError, OverflowError, OSError):
        return None


@dataclass(frozen=True)
class DriveDate:
    timestamp: Optional[datetime]
    source: Optional[str]

    @property
    def is_estimated(self) -> bool:
        return self.source in ESTIMATED_SOURCES


def resolve_drive_date(
    row: Mapping[str, Any], *, now: Optional[datetime] = None
) -> DriveDate:
    """Prefer a trusted OP-NAS start, then plausible recording dates, then the
    earliest retained server receipt.

    Old uploads remain valid: age alone cannot distinguish an archive from a bad
    clock. A recording predating its software commit, or beyond server time, is
    rejected with one day's tolerance. Device-generated processing dates are
    deliberately not used as substitutes for a server receipt.
    """
    now = now or datetime.now(timezone.utc)
    uploaded_at = parse_timestamp(row.get('uploaded_at'))
    if uploaded_at is not None and not (
        EARLIEST_DRIVE_DATE <= uploaded_at <= now + CLOCK_TOLERANCE
    ):
        uploaded_at = None
    latest = min(uploaded_at, now) if uploaded_at is not None else now
    earliest = EARLIEST_DRIVE_DATE
    commit = _commit_timestamp(row.get('git_commit_date'))
    if commit is not None and EARLIEST_DRIVE_DATE <= commit <= latest + CLOCK_TOLERANCE:
        earliest = max(earliest, commit - CLOCK_TOLERANCE)

    # A start found by OP-NAS (GPS time, or a clock it verified) beats the
    # device clock, which can be plausible yet wrong on an offline device.
    trusted = row.get('trusted_start')
    if isinstance(trusted, Mapping):
        timestamp = parse_timestamp(trusted.get('value'))
        if timestamp is not None and earliest <= timestamp <= latest + CLOCK_TOLERANCE:
            return DriveDate(timestamp, 'trusted_start')

    for source in ('recorded_at', 'drive'):
        timestamp = parse_timestamp(row.get(source))
        if timestamp is not None and earliest <= timestamp <= latest + CLOCK_TOLERANCE:
            return DriveDate(timestamp, source)
    return DriveDate(uploaded_at, 'uploaded_at' if uploaded_at is not None else None)


def _route_counter(name: Any) -> Optional[int]:
    match = ROUTE_NAME.match(name) if isinstance(name, str) else None
    return int(match.group(1), 16) if match else None


def resolve_drive_dates(
    rows: Sequence[Mapping[str, Any]], *, now: Optional[datetime] = None
) -> list[DriveDate]:
    """Resolve every row, then keep upload estimates in drive order.

    A device numbers its routes with an increasing counter, so a drive that
    was uploaded weeks late still happened between its numbered neighbours.
    When a run of upload-dated drives falls outside the dates of the nearest
    dated drives around it, the run is spread evenly across that gap instead
    of piling into the upload week. The results stay marked as estimates.
    """
    now = now or datetime.now(timezone.utc)
    dates = [resolve_drive_date(row, now=now) for row in rows]
    by_device: dict[str, list[tuple[int, int]]] = defaultdict(list)
    for index, row in enumerate(rows):
        counter = _route_counter(row.get('drive'))
        if counter is not None and dates[index].timestamp is not None:
            by_device[row.get('device_id') or 'unknown'].append((counter, index))
    for items in by_device.values():
        items.sort()
        order = [index for _, index in items]
        start = 0
        while start < len(order):
            if not dates[order[start]].is_estimated:
                start += 1
                continue
            end = start
            while end < len(order) and dates[order[end]].is_estimated:
                end += 1
            lower = dates[order[start - 1]].timestamp if start else None
            upper = dates[order[end]].timestamp if end < len(order) else None
            _place_run(dates, order[start:end], lower, upper)
            start = end
    return dates


def _place_run(dates, run, lower, upper):
    if lower is not None and upper is not None and lower > upper:
        return  # Neighbours disagree (e.g. a counter reset): no safe bounds.
    stamps = [dates[index].timestamp for index in run]
    if all((lower is None or stamp >= lower) and (upper is None or stamp <= upper)
           for stamp in stamps):
        return
    for position, (index, stamp) in enumerate(zip(run, stamps), start=1):
        if lower is not None and upper is not None:
            placed = lower + (upper - lower) * position / (len(run) + 1)
            # A drive cannot start after its own upload was received.
            placed = min(placed, stamp) if stamp >= lower else placed
        elif upper is not None:
            placed = min(stamp, upper)
        else:
            placed = max(stamp, lower)
        if placed != stamp:
            dates[index] = replace(dates[index], timestamp=placed, source='drive_order')
