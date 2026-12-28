from typing import AbstractSet, Any, Mapping


def repeats_id_above_cursor(
    seen_cursors: AbstractSet[str], last_resource: Mapping[str, Any]
) -> bool:
    """
    True when the id:above cursor the receiver is about to send was already sent earlier in this walk.

    That means the server handed back rows we have already read, so another request would make no progress.

    The receivers keep every cursor they have sent (a set) and not just the previous one: a server can
    alternate between two cursors (A, B, A, B...), and comparing with the previous cursor only would never
    notice.

    Args:
        seen_cursors: the id:above cursors already sent on this walk.
        last_resource: the last resource of the page just received; only its "id" is looked at.

    Returns:
        True when that resource has an "id" that is already in seen_cursors; False otherwise,
        including when the resource has no "id".
    """
    return "id" in last_resource and last_resource["id"] in seen_cursors
