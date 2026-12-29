"""
Unit tests for the id:above cursor helpers shared by the v1 and v2 receivers. Rows are synthetic.
"""

from typing import Any, Dict, Optional, Set

import pytest

from spark_pipeline_framework.utilities.fhir_helpers.fhir_paging_guard import (
    UUID_IDENTIFIER_SYSTEM,
    next_id_above_cursor,
    repeats_id_above_cursor,
    uuid_identifier_value,
)

U1 = "11111111-1111-4111-8111-111111111111"
U2 = "22222222-2222-4222-8222-222222222222"


def _uuid(value: Any) -> Dict[str, Any]:
    return {"system": UUID_IDENTIFIER_SYSTEM, "value": value}


@pytest.mark.parametrize(
    "resource, expected",
    [
        pytest.param({"id": "mx-1", "identifier": [_uuid(U1)]}, U1, id="uuid-present"),
        pytest.param({"id": "mx-1"}, "mx-1", id="no-identifier-uses-logical-id"),
        pytest.param(
            {"id": "mx-1", "identifier": [{"system": "http://other", "value": U1}]},
            "mx-1",
            id="foreign-system-ignored",
        ),
        pytest.param(
            {"id": "mx-1", "identifier": [{"id": "uuid", "value": U1}]},
            "mx-1",
            id="matched-by-system-not-by-identifier-id",
        ),
        pytest.param(
            {"id": "mx-1", "identifier": [_uuid("")]}, "mx-1", id="empty-value"
        ),
        pytest.param(
            {"id": "mx-1", "identifier": [_uuid(123)]}, "mx-1", id="non-string-value"
        ),
        pytest.param(
            {"id": "mx-1", "identifier": [{"system": UUID_IDENTIFIER_SYSTEM}]},
            "mx-1",
            id="missing-value",
        ),
        pytest.param(
            {"id": "mx-1", "identifier": _uuid(U1)},
            "mx-1",
            id="identifier-not-a-list",
        ),
        pytest.param(
            {"id": "mx-1", "identifier": ["text", None, _uuid(U1)]},
            U1,
            id="non-mapping-entries-skipped",
        ),
        pytest.param(
            {"id": "mx-1", "identifier": [_uuid(U1), _uuid(U2)]},
            U1,
            id="first-uuid-identifier-wins",
        ),
        pytest.param(
            {"id": "mx-1", "identifier": [_uuid(""), _uuid(U2)]},
            U2,
            id="empty-then-valid",
        ),
        pytest.param({"identifier": [_uuid(U1)]}, U1, id="uuid-without-id"),
        pytest.param({"resourceType": "CareTeam"}, None, id="neither"),
    ],
)
def test_next_id_above_cursor(
    resource: Dict[str, Any], expected: Optional[str]
) -> None:
    assert next_id_above_cursor(resource) == expected


@pytest.mark.parametrize(
    "resource, expected",
    [
        pytest.param({"identifier": [_uuid(U1)]}, U1, id="present"),
        pytest.param({"id": "mx-1"}, None, id="absent"),
        pytest.param({"identifier": [_uuid("")]}, None, id="empty"),
    ],
)
def test_uuid_identifier_value(
    resource: Dict[str, Any], expected: Optional[str]
) -> None:
    assert uuid_identifier_value(resource) == expected


@pytest.mark.parametrize(
    "seen, cursor, expected",
    [
        pytest.param({U1}, U1, True, id="sent-before"),
        pytest.param({U1}, U2, False, id="not-sent-before"),
        pytest.param(set(), U1, False, id="nothing-sent"),
        pytest.param({U1}, None, False, id="no-cursor"),
    ],
)
def test_repeats_id_above_cursor(
    seen: Set[str], cursor: Optional[str], expected: bool
) -> None:
    assert repeats_id_above_cursor(seen, cursor) is expected
