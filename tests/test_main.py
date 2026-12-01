import pytest
from fastapi.testclient import TestClient

import api.flink_engine
import api.main


def make_filters(**overrides):
    base = {
        "A": api.main.Filter(step="Data Preparation"),
        "B": api.main.Filter(step="Data Modeling"),
        "X": api.main.Filter(),
    }
    base.update(overrides)
    return base


def patch_table_env(mocker):
    mocker.patch.object(
        api.flink_engine, "create_table_env", return_value=mocker.MagicMock()
    )


def test_condition_single_value_uses_equality():
    condition = api.main.condition_from_filter("T0", api.main.Filter(step="a"))
    assert condition == "T0.`step` = 'a'"


def test_condition_single_item_list_uses_equality():
    condition = api.main.condition_from_filter("T0", api.main.Filter(step=["a"]))
    assert condition == "T0.`step` = 'a'"


def test_condition_several_values_use_in():
    condition = api.main.condition_from_filter("T0", api.main.Filter(step=["a", "b"]))
    assert condition == "T0.`step` IN ('a', 'b')"


def test_condition_columns_are_anded():
    condition = api.main.condition_from_filter(
        "T0", api.main.Filter(library="sklearn", function="fit")
    )
    assert condition == "T0.`library` = 'sklearn' AND T0.`function` = 'fit'"


def test_condition_empty_filter_matches_any_row():
    assert api.main.condition_from_filter("T0", api.main.Filter()) == "TRUE"


def test_condition_escapes_single_quotes():
    condition = api.main.condition_from_filter("T0", api.main.Filter(step="O'Toto"))
    assert condition == "T0.`step` = 'O''Toto'"


def test_adjacent_terms():
    clause, anchors = api.main.clause_from_pattern(make_filters(), "A B")
    assert "PATTERN (T0 T1)" in clause
    assert "T0 AS T0.`step` = 'Data Preparation'" in clause
    assert "T1 AS T1.`step` = 'Data Modeling'" in clause
    assert anchors == set()


def test_each_occurrence_of_a_filter_gets_its_own_variable():
    clause, _ = api.main.clause_from_pattern(make_filters(), "A B A")
    assert "PATTERN (T0 T1 T2)" in clause
    assert "T2 AS T2.`step` = 'Data Preparation'" in clause


def test_wildcard_filter_is_true():
    clause, _ = api.main.clause_from_pattern(make_filters(), "A X*? B")
    assert "PATTERN (T0 T1*? T2)" in clause
    assert "T1 AS TRUE" in clause


def test_negate():
    clause, _ = api.main.clause_from_pattern(make_filters(), "A !B")
    assert "T1 AS NOT COALESCE((T1.`step` = 'Data Modeling'), FALSE)" in clause


@pytest.mark.parametrize("quantifier", ["{3}", "{2,4}", "+", "*"])
def test_quantifiers_are_passed_through(quantifier):
    clause, _ = api.main.clause_from_pattern(make_filters(), f"A{quantifier} B")
    assert f"PATTERN (T0{quantifier} T1)" in clause


@pytest.mark.parametrize("quantifier", ["+", "*"])
def test_trailing_greedy_quantifier_becomes_reluctant(quantifier):
    clause, _ = api.main.clause_from_pattern(make_filters(), f"A B{quantifier}")
    assert f"PATTERN (T0 T1{quantifier}?)" in clause


def test_trailing_exact_quantifier_is_unchanged():
    clause, _ = api.main.clause_from_pattern(make_filters(), "A B{2}")
    assert "PATTERN (T0 T1{2})" in clause


def test_starts_with_anchors_the_first_term():
    clause, anchors = api.main.clause_from_pattern(make_filters(), "^A B")
    assert "AND T0.id = T0.first_id" in clause
    assert "last_id" not in clause
    assert anchors == {"first"}


def test_ends_with_anchors_the_last_term():
    clause, anchors = api.main.clause_from_pattern(make_filters(), "A B$")
    assert "AND T1.id = T1.last_id" in clause
    assert "first_id" not in clause
    assert anchors == {"last"}


def test_both_anchors():
    clause, anchors = api.main.clause_from_pattern(make_filters(), "^A X*? B$")
    assert "T0.id = T0.first_id" in clause
    assert "T2.id = T2.last_id" in clause
    assert anchors == {"first", "last"}


@pytest.mark.parametrize(
    "pattern",
    ["", "   ", "A Z", "A; DROP TABLE x", "A ^B", "A$ B", "A !", "^", "$", "!"],
)
def test_invalid_patterns_are_rejected(pattern):
    with pytest.raises(ValueError):
        api.main.clause_from_pattern(make_filters(), pattern)


def test_filter_rejects_empty_lists():
    with pytest.raises(ValueError):
        api.main.Filter(step=[])


def test_health(mocker):
    patch_table_env(mocker)
    with TestClient(api.main.app) as client:
        response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == "ok"


def test_execute_success(mocker):
    patch_table_env(mocker)
    run = mocker.patch.object(api.flink_engine, "run", return_value=[(1, "n1", 3)])

    with TestClient(api.main.app) as client:
        response = client.post(
            "/execute",
            json={
                "project_id": 4,
                "filters": {"A": {"step": "Data Preparation"}},
                "pattern": "^A",
            },
        )

    assert response.status_code == 200
    assert response.json() == [{"id": 1, "name": "n1", "occurrences": 3}]
    assert run.call_args.args[2] == 4
    assert run.call_args.args[3] == {"first"}


def test_execute_no_match_returns_empty_list(mocker):
    patch_table_env(mocker)
    mocker.patch.object(api.flink_engine, "run", return_value=[])

    with TestClient(api.main.app) as client:
        response = client.post(
            "/execute",
            json={"project_id": 1, "filters": {"A": {"step": "x"}}, "pattern": "A"},
        )

    assert response.status_code == 200
    assert response.json() == []


@pytest.mark.parametrize("pattern", ["", "A B", "A; DROP", "A ^B"])
def test_execute_invalid_pattern_returns_400(mocker, pattern):
    patch_table_env(mocker)

    with TestClient(api.main.app) as client:
        response = client.post(
            "/execute",
            json={"project_id": 1, "filters": {"A": {"step": "x"}}, "pattern": pattern},
        )

    assert response.status_code == 400


@pytest.mark.parametrize("error_class", ["ValidationException", "TableException"])
def test_execute_flink_plan_error_returns_400(mocker, error_class):
    patch_table_env(mocker)
    mocker.patch.object(
        api.flink_engine,
        "run",
        side_effect=Exception(
            "An error occurred.\n"
            f"org.apache.flink.table.api.{error_class}: "
            "Optional pattern cannot be preceded by greedy pattern.\n\tat ..."
        ),
    )

    with TestClient(api.main.app) as client:
        response = client.post(
            "/execute",
            json={"project_id": 1, "filters": {"A": {"step": "x"}}, "pattern": "A"},
        )

    assert response.status_code == 400
    assert response.json()["detail"] == (
        "Optional pattern cannot be preceded by greedy pattern."
    )


@pytest.mark.parametrize(
    "payload",
    [
        {"filters": {"A": {"step": "x"}}, "pattern": "A"},
        {"project_id": 1, "filters": {"A": {"foo": "x"}}, "pattern": "A"},
        {"project_id": 1, "filters": {"A": {"step": []}}, "pattern": "A"},
        {"project_id": 1, "pattern": "A"},
    ],
)
def test_execute_invalid_payload_returns_422(mocker, payload):
    patch_table_env(mocker)

    with TestClient(api.main.app) as client:
        response = client.post("/execute", json=payload)

    assert response.status_code == 422
