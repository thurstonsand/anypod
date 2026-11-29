"""How a feed's ``since`` and ``keep_last`` select entries from its source.

A sync hands both to yt-dlp while it lists the source: ``keep_last`` as
``--playlist-items`` and the sync cursor as a lazy ``--break-match-filters``
on the upload date. A preview replays ``since`` the same way, but yt-dlp
ignores ``--playlist-items`` on entries captured earlier, so a preview
applies ``keep_last`` to them itself. Both read the rules from here.
"""

from datetime import datetime


def since_filter(since: datetime) -> str:
    """Return the ``--break-match-filters`` expression that ends a listing at ``since``.

    Args:
        since: The first day to take; yt-dlp compares whole days.

    Returns:
        An expression such as ``upload_date >= 20260105``.
    """
    return f"upload_date >= {since.strftime('%Y%m%d')}"


def keep_last_items(keep_last: int) -> str:
    """Return the ``--playlist-items`` value that lists only the newest ``keep_last``.

    Args:
        keep_last: How many of the source's newest items to list.

    Returns:
        A slice such as ``:10``.
    """
    return f":{keep_last}"


def within_keep_last(index: int, keep_last: int) -> bool:
    """Return whether the item at a 1-based position falls inside ``keep_last``.

    ``--playlist-items`` applies at every level of a listing, so this holds
    for a position in the source and for a position inside a nested
    playlist, such as an attachment of a multi-attachment post.

    Args:
        index: The 1-based position.
        keep_last: How many items are listed.

    Returns:
        True when :func:`keep_last_items` lists the position.
    """
    return index <= keep_last
