"""
Paging in the v1 FhirReceiver get-all path must terminate. Rows are returned as the server sends them
(master parity); only a repeated id:above cursor stops the walk.

The SDK follows every next link inside one request. The helper only falls back to id:above when a
merged response has no next link. With non-UUID logical ids the server does not apply id:above
against the sort key, so the fallback can return the same rows again. These tests fake the SDK
responses; no server is involved.
"""

import logging
from typing import Any, Dict, List, Optional, Union

import pytest
from helix_fhir_client_sdk.filters.sort_field import SortField

from spark_pipeline_framework.transformers.fhir_receiver.v1.fhir_receiver_helpers import (
    FhirReceiverHelpers,
)
from spark_pipeline_framework.utilities.fhir_helpers.fhir_paging_guard import (
    UUID_IDENTIFIER_SYSTEM,
)


class FakeResource:
    # like the SDK's resource, direct access only works for a few keys outside a transaction
    _DIRECT_KEYS = ("id", "resourceType")

    def __init__(
        self,
        resource_id: Optional[str],
        identifier: Optional[List[Dict[str, Any]]] = None,
    ) -> None:
        self._data: Dict[str, Any] = {"resourceType": "CareTeam"}
        if resource_id is not None:
            self._data["id"] = resource_id
        if identifier is not None:
            self._data["identifier"] = identifier

    def dict(self) -> Dict[str, Any]:
        return dict(self._data)

    def __contains__(self, key: object) -> bool:
        if key not in self._DIRECT_KEYS:
            raise RuntimeError(f"direct access to {key!r} needs a transaction")
        return key in self._data

    def __getitem__(self, key: str) -> Any:
        if key not in self._DIRECT_KEYS:
            raise RuntimeError(f"direct access to {key!r} needs a transaction")
        return self._data[key]


class FakeResponse:
    def __init__(
        self,
        resource_ids: List[Union[Optional[str], FakeResource]],
        next_url: Optional[str],
    ) -> None:
        self.status = 200
        self.next_url = next_url
        self.access_token = None
        self.request_id = None
        self.url = "fake"
        self._resources = [
            rid if isinstance(rid, FakeResource) else FakeResource(rid)
            for rid in resource_ids
        ]

    def get_resources(self) -> List[FakeResource]:
        return list(self._resources)

    def get_response_text(self) -> str:
        return ""


def _run_get_all(
    monkeypatch: pytest.MonkeyPatch,
    pages: List[FakeResponse],
    sort_fields: Optional[List[SortField]] = None,
    include_only_properties: Optional[List[str]] = None,
    sent_calls: Optional[List[Dict[str, Any]]] = None,
) -> tuple[list[Optional[str]], int]:
    # sent_calls, when given, receives the keyword arguments of every request the helper sends
    calls: List[Dict[str, Any]] = sent_calls if sent_calls is not None else []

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
        include_only_properties=include_only_properties or ["id", "subject"],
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

    returned_ids = [json.loads(r).get("id") for r in result.resources]
    return returned_ids, len(calls)


def _sent_cursors(calls: List[Dict[str, Any]]) -> List[Optional[str]]:
    return [
        next(
            (
                p.split("=", 1)[1]
                for p in (c["additional_parameters"] or [])
                if p.startswith("id:above")
            ),
            None,
        )
        for c in calls
    ]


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
            # the last resource has no id, so there is no cursor to send: the walk moves on and ends on the empty page
            [
                FakeResponse(["a", None], None),
                FakeResponse([], None),
            ],
            ["a", None],
            2,
            id="last_resource_without_id_sends_no_cursor_and_walk_ends",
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
    expected_ids: List[Optional[str]],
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


def test_logical_id_cursor_is_logged_only_when_the_uuid_identifier_is_missing(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    pages = [
        FakeResponse([_row("pr-1", _uuid_identifier(U1))], None),
        FakeResponse([_row("pr-2", None)], None),
        FakeResponse([], None),
    ]

    with caplog.at_level(logging.INFO):
        _run_get_all(monkeypatch, pages)

    messages = [
        r.getMessage() for r in caplog.records if "is the logical id" in r.getMessage()
    ]
    assert len(messages) == 1
    assert "page 2" in messages[0]


def test_no_logical_id_log_when_the_server_sends_next_links(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # the fallback is never reached, so no id:above is sent and nothing is logged
    pages = [
        FakeResponse([_row("pr-1", None)], "http://fhir-server/CareTeam?_count=1"),
        FakeResponse([], None),
    ]

    with caplog.at_level(logging.INFO):
        _run_get_all(monkeypatch, pages)

    assert not [r for r in caplog.records if "is the logical id" in r.getMessage()]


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


U1, U2, U3 = (
    "11111111-1111-4111-8111-111111111111",
    "22222222-2222-4222-8222-222222222222",
    "33333333-3333-4333-8333-333333333333",
)


def _uuid_identifier(value: str) -> List[Dict[str, Any]]:
    return [{"system": UUID_IDENTIFIER_SYSTEM, "value": value}]


def _row(rid: str, identifier: Optional[List[Dict[str, Any]]]) -> FakeResource:
    return FakeResource(rid, identifier)


@pytest.mark.parametrize(
    "include_only, pages, expected_ids, expected_cursors",
    [
        pytest.param(
            None,
            [
                FakeResponse(
                    [
                        _row("pr-1", _uuid_identifier(U1)),
                        _row("pr-2", _uuid_identifier(U2)),
                    ],
                    None,
                ),
                FakeResponse([_row("pr-3", _uuid_identifier(U3))], None),
                FakeResponse([], None),
            ],
            ["pr-1", "pr-2", "pr-3"],
            [None, U2, U3],
            id="identifier_present_sends_uuid_cursor",
        ),
        pytest.param(
            None,
            [
                FakeResponse([_row("pr-1", None), _row("pr-2", None)], None),
                FakeResponse([_row("pr-3", None)], None),
                FakeResponse([], None),
            ],
            ["pr-1", "pr-2", "pr-3"],
            [None, "pr-2", "pr-3"],
            id="identifier_absent_sends_logical_id_like_master",
        ),
        pytest.param(
            ["id"],
            [
                FakeResponse(["pr-1", "pr-2"], None),
                FakeResponse(["pr-3"], None),
                FakeResponse([], None),
            ],
            ["pr-1", "pr-2", "pr-3"],
            [None, "pr-2", "pr-3"],
            id="identifier_stripped_by_include_only_properties_sends_logical_id",
        ),
        pytest.param(
            None,
            [
                FakeResponse(
                    [_row(U1, _uuid_identifier(U1)), _row(U2, _uuid_identifier(U2))],
                    None,
                ),
                FakeResponse([], None),
            ],
            [U1, U2],
            [None, U2],
            id="uuid_logical_id_sends_that_uuid",
        ),
        pytest.param(
            None,
            [
                FakeResponse(
                    [
                        _row(
                            "pr-1",
                            [{"system": "http://example.test/npi", "value": "x"}],
                        ),
                        _row(
                            "pr-2",
                            [{"system": "http://example.test/npi", "value": "y"}],
                        ),
                    ],
                    None,
                ),
                FakeResponse([], None),
            ],
            ["pr-1", "pr-2"],
            [None, "pr-2"],
            id="only_a_foreign_identifier_sends_logical_id",
        ),
        pytest.param(
            None,
            [
                FakeResponse(
                    [
                        _row(
                            "pr-1",
                            [
                                {
                                    "id": "uuid",
                                    "system": "http://example.test/other",
                                    "value": "not-it",
                                }
                            ],
                        ),
                        _row(
                            "pr-2",
                            [
                                {
                                    "id": "uuid",
                                    "system": "http://example.test/other",
                                    "value": "not-it",
                                },
                                {
                                    "id": "other",
                                    "system": UUID_IDENTIFIER_SYSTEM,
                                    "value": U2,
                                },
                            ],
                        ),
                    ],
                    None,
                ),
                FakeResponse([], None),
            ],
            ["pr-1", "pr-2"],
            [None, U2],
            id="identifier_matched_by_system_not_by_id",
        ),
    ],
)
def test_get_all_paging_cursor_source(
    monkeypatch: pytest.MonkeyPatch,
    include_only: Optional[List[str]],
    pages: List[FakeResponse],
    expected_ids: List[Optional[str]],
    expected_cursors: List[Optional[str]],
) -> None:
    sent: List[Dict[str, Any]] = []

    returned_ids, _ = _run_get_all(
        monkeypatch,
        pages,
        include_only_properties=include_only,
        sent_calls=sent,
    )

    assert returned_ids == expected_ids
    assert _sent_cursors(sent) == expected_cursors


@pytest.mark.parametrize(
    "pages, expected_ids, expected_cursors",
    [
        pytest.param(
            # the uuid cursor U2 is sent, and the next page ends on U2 again: stop, drop that page
            [
                FakeResponse(
                    [
                        _row("pr-1", _uuid_identifier(U1)),
                        _row("pr-2", _uuid_identifier(U2)),
                    ],
                    None,
                ),
                FakeResponse([_row("pr-x", _uuid_identifier(U2))], None),
            ],
            ["pr-1", "pr-2"],
            [None, U2],
            id="repeated_sent_uuid_cursor_stops_even_though_logical_ids_differ",
        ),
        pytest.param(
            # same logical id on the last row of two pages, but the cursors sent differ: the walk goes on
            [
                FakeResponse(
                    [
                        _row("pr-1", _uuid_identifier(U1)),
                        _row("pr-2", _uuid_identifier(U2)),
                    ],
                    None,
                ),
                FakeResponse([_row("pr-2", _uuid_identifier(U3))], None),
                FakeResponse([], None),
            ],
            ["pr-1", "pr-2", "pr-2"],
            [None, U2, U3],
            id="same_logical_id_with_a_new_uuid_cursor_is_not_a_repeat",
        ),
        pytest.param(
            # a row without the identifier falls back to the logical id, and a repeat of that id still stops
            [
                FakeResponse([_row("pr-1", None), _row("pr-2", None)], None),
                FakeResponse([_row("pr-1", None), _row("pr-2", None)], None),
            ],
            ["pr-1", "pr-2"],
            [None, "pr-2"],
            id="repeated_logical_id_fallback_cursor_still_stops",
        ),
    ],
)
def test_guard_checks_the_cursor_that_was_sent(
    monkeypatch: pytest.MonkeyPatch,
    pages: List[FakeResponse],
    expected_ids: List[Optional[str]],
    expected_cursors: List[Optional[str]],
) -> None:
    sent: List[Dict[str, Any]] = []

    returned_ids, request_count = _run_get_all(monkeypatch, pages, sent_calls=sent)

    assert returned_ids == expected_ids
    assert _sent_cursors(sent) == expected_cursors
    assert request_count == len(pages)
