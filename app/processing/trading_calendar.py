from datetime import date, datetime, timedelta

import exchange_calendars


def completed_sessions(
    start: date,
    end: date,
    *,
    as_of: datetime,
    calendar_name: str = "XNAS",
) -> set[date]:
    """Return session dates in [start, end] whose scheduled close has passed."""
    if start > end:
        raise ValueError("Start date must be on or before end date")
    if as_of.utcoffset() is None:
        raise ValueError("as_of must include a time zone")

    # Include surrounding sessions so a holiday-only range is valid.
    calendar = exchange_calendars.get_calendar(
        calendar_name, start=start - timedelta(days=14), end=end + timedelta(days=14)
    )
    closes = calendar.schedule.loc[start.isoformat() : end.isoformat(), "close"]
    return {session.date() for session in closes.index[closes <= as_of]}
