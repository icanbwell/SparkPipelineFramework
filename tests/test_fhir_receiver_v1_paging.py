"""
Paging in the v1 FhirReceiver get-all path must terminate. Rows are returned as the server sends them
(master parity); only a repeated id:above cursor stops the walk.

The SDK follows every next link inside one request. The helper only falls back to id:above when a
merged response has no next link. With non-UUID logical ids the server does not apply id:above
against the sort key, so the fallback can return the same rows again. These tests fake the SDK
responses; no server is involved.
"""

import logging
from typing import Any, Dict, List, Optional

import pytest
from helix_fhir_client_sdk.filters.sort_field import SortField

from spark_pipeline_framework.transformers.fhir_receiver.v1.fhir_receiver_helpers import (
    FhirReceiverHelpers,
    _repeats_id_above_cursor,
)


class FakeResource:
    def __init__(self, resource_id: str) -> None:
        self._data: Dict[str, Any] = {"resourceType": "CareTeam", "id": resource_id}

    def dict(self) -> Dict[str, Any]:
        return dict(self._data)

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __getitem__(self, key: str) -> Any:
        return self._data[key]


class FakeResponse:
    def __init__(self, resource_ids: List[str], next_url: Optional[str]) -> None:
        self.status = 200
        self.next_url = next_url
        self.access_token = None
        self.request_id = None
        self.url = "fake"
        self._resources = [FakeResource(rid) for rid in resource_ids]

    def get_resources(self) -> List[FakeResource]:
        return list(self._resources)

    def get_response_text(self) -> str:
        return ""


def _run_get_all(
    monkeypatch: pytest.MonkeyPatch,
    pages: List[FakeResponse],
    sort_fields: Optional[List[SortField]] = None,
) -> tuple[list[str], int]:
    calls: List[Dict[str, Any]] = []

    async def fake_send(**kwargs: Any) -> FakeResponse:
        calls.append(kwargs)
        index = len(calls) - 1
        if index >= len(pages):
            # the helper must stop before asking for more pages than the test scripted
            raise AssertionError(
                f"helper sent request {index + 1}, only {len(pages)} scripted"
            )
        return pages[index]

    monkeypatch.setattr(
        FhirReceiverHelpers, "send_fhir_request_async", staticmethod(fake_send)
    )

    result = FhirReceiverHelpers.get_batch_result(
        page_size=2,
        limit=None,
        server_url="http://fake/4_0_0",
        action=None,
        action_payload=None,
        additional_parameters=["patient=Patient/p1"],
        filter_by_resource=None,
        filter_parameter=None,
        resource_name="CareTeam",
        include_only_properties=["id", "subject"],
        last_updated_after=None,
        last_updated_before=None,
        sort_fields=sort_fields,
        auth_server_url=None,
        auth_client_id=None,
        auth_client_secret=None,
        auth_login_token=None,
        auth_access_token=None,
        auth_scopes=None,
        separate_bundle_resources=False,
        expand_fhir_bundle=True,
        accept_type=None,
        content_type=None,
        additional_request_headers=None,
        accept_encoding=None,
        retry_count=None,
        exclude_status_codes_from_retry=None,
        log_level=None,
        error_view=None,
        ignore_status_codes=[],
        use_data_streaming=False,
        graph_json=None,
        refresh_token_function=None,
    )

    import json

    returned_ids = [json.loads(r)["id"] for r in result.resources]
    return returned_ids, len(calls)


@pytest.mark.parametrize(
    "pages, expected_ids, expected_requests",
    [
        pytest.param(
            # the fallback cursor c repeats on the third page, so the walk stops and that page is not appended
            [
                FakeResponse(["a", "b"], None),
                FakeResponse(["b", "c"], None),
                FakeResponse(["b", "c"], None),
            ],
            ["a", "b", "b", "c"],
            3,
            id="repeated_id_above_cursor_stops_walk",
        ),
        pytest.param(
            # parity with master: two owners sharing id "a" are both returned, even under id-only projection
            [
                FakeResponse(["a", "a"], None),
                FakeResponse([], None),
            ],
            ["a", "a"],
            2,
            id="same_id_two_owners_on_one_page_both_returned",
        ),
        pytest.param(
            # parity with master: a cursor that advances returns every page, including repeated ids across pages
            [
                FakeResponse(["a", "b"], None),
                FakeResponse(["a", "c"], None),
                FakeResponse([], None),
            ],
            ["a", "b", "a", "c"],
            3,
            id="same_id_two_owners_across_pages_both_returned",
        ),
        pytest.param(
            # no next link anywhere: the cursor advances, paging continues until an empty page
            [
                FakeResponse(["a", "b"], None),
                FakeResponse(["c", "d"], None),
                FakeResponse([], None),
            ],
            ["a", "b", "c", "d"],
            3,
            id="advancing_cursor_without_next_links_returns_all_rows",
        ),
        pytest.param(
            # server next link is followed; the final short page has no next link and ends the walk
            [
                FakeResponse(
                    ["a", "b"], "http://fake/4_0_0/CareTeam?_getpagesoffset=2"
                ),
                FakeResponse(["c"], None),
                FakeResponse([], None),
            ],
            ["a", "b", "c"],
            3,
            id="server_next_link_followed_to_short_final_page",
        ),
        pytest.param(
            # the first page's last id is sent as the cursor, and the second page repeats it: stop on page 2
            [
                FakeResponse(["a", "b"], None),
                FakeResponse(["a", "b"], None),
            ],
            ["a", "b"],
            2,
            id="repeat_on_page_2_drops_page",
        ),
        pytest.param(
            # an empty first page ends the walk after one request
            [FakeResponse([], None)],
            [],
            1,
            id="empty_first_page_ends_walk",
        ),
    ],
)
def test_get_all_paging_terminates_without_duplicates(
    monkeypatch: pytest.MonkeyPatch,
    pages: List[FakeResponse],
    expected_ids: List[str],
    expected_requests: int,
) -> None:
    returned_ids, request_count = _run_get_all(monkeypatch, pages)

    assert returned_ids == expected_ids
    assert request_count == expected_requests


def test_repeated_cursor_logs_warning(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    pages = [
        FakeResponse(["a", "b"], None),
        FakeResponse(["b", "c"], None),
        FakeResponse(["b", "c"], None),
    ]

    with caplog.at_level(logging.WARNING):
        returned_ids, _ = _run_get_all(monkeypatch, pages)

    warnings = [
        r
        for r in caplog.records
        if r.levelno == logging.WARNING
        and "id:above cursor already used on this walk" in r.getMessage()
    ]
    assert returned_ids == ["a", "b", "b", "c"]
    assert len(warnings) == 1
    assert "page 3" in warnings[0].getMessage()


@pytest.mark.parametrize(
    "last_resource, expected",
    [
        pytest.param(
            {"resourceType": "CareTeam", "id": "a"}, True, id="id_already_sent"
        ),
        pytest.param({"resourceType": "CareTeam", "id": "z"}, False, id="new_id"),
        pytest.param({"resourceType": "CareTeam"}, False, id="no_id_key_never_repeats"),
    ],
)
def test_repeats_id_above_cursor_checks_only_the_last_id(
    last_resource: Dict[str, Any], expected: bool
) -> None:
    assert _repeats_id_above_cursor({"a"}, last_resource) is expected


def test_repeated_cursor_still_stops_with_non_default_sort(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # sorting by a field other than _uuid: the same cursor-repeat stop applies, no extra request
    pages = [
        FakeResponse(["a", "b"], None),
        FakeResponse(["b", "c"], None),
        FakeResponse(["b", "c"], None),
    ]

    returned_ids, request_count = _run_get_all(
        monkeypatch, pages, sort_fields=[SortField("_lastUpdated")]
    )

    assert returned_ids == ["a", "b", "b", "c"]
    assert request_count == 3
