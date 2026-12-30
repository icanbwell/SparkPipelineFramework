from typing import AbstractSet, Any, Mapping, Optional

# system of the identifier fhir-server adds to every resource to carry its internal uuid
UUID_IDENTIFIER_SYSTEM = "https://www.icanbwell.com/uuid"


def uuid_identifier_value(resource: Mapping[str, Any]) -> Optional[str]:
    """
    The value of the resource's identifier whose system is UUID_IDENTIFIER_SYSTEM, or None.

    Matched on the system URL, never on the identifier's "id". None when the resource has no such
    identifier (for example _elements or include_only_properties removed it) or its value is empty.

    Args:
        resource: a resource as a plain mapping.
    """
    identifiers = resource.get("identifier")
    if isinstance(identifiers, list):
        for identifier in identifiers:
            if (
                isinstance(identifier, Mapping)
                and identifier.get("system") == UUID_IDENTIFIER_SYSTEM
            ):
                value = identifier.get("value")
                if isinstance(value, str) and value:
                    return value
    return None


def next_id_above_cursor(last_resource: Mapping[str, Any]) -> Optional[str]:
    """
    The id:above cursor to send after a page whose last resource is last_resource.

    fhir-server pages on the internal uuid, and treats a UUID-shaped id:above value as a position in that
    order. A logical id that is not a UUID is not a position in that order, so with such ids the logical id
    can send the walk back over rows it has already read.

    Args:
        last_resource: the last resource of the page just received, as a plain mapping.

    Returns:
        The uuid_identifier_value of the resource when it has one; otherwise the logical id, which is what
        the receivers sent before; None when the resource has neither, which means there is no cursor to send.
    """
    value = uuid_identifier_value(last_resource)
    if value is not None:
        return value
    if "id" in last_resource:
        return str(last_resource["id"])
    return None


def repeats_id_above_cursor(
    seen_cursors: AbstractSet[str], cursor: Optional[str]
) -> bool:
    """
    True when the id:above cursor the receiver is about to send was already sent earlier in this walk.

    That means the server handed back rows we have already read, so another request would make no progress.

    The receivers keep every cursor they have sent (a set) and not just the previous one: a server can
    alternate between two cursors (A, B, A, B...), and comparing with the previous cursor only would never
    notice.

    The check is on the cursor that is actually sent, which is what next_id_above_cursor returns, so it
    protects the logical-id fallback and the uuid-identifier cursor alike.

    Args:
        seen_cursors: the id:above cursors already sent on this walk.
        cursor: the id:above cursor about to be sent, or None when there is none.

    Returns:
        True when cursor is already in seen_cursors; False otherwise, including when there is no cursor.
    """
    return cursor is not None and cursor in seen_cursors
