import pytest
from fastapi.testclient import TestClient

import api.flink_engine
import api.main


def make_meta_characters(**overrides):
    base = {"startsWith": False, "endsWith": False, "negate": False}
    base.update(overrides)
    return base


def make_group(**overrides):
    base = {
        "name": "g0",
        "steps": ["Data Preparation"],
        "multiplicity": "1",
        "metaCharacters": make_meta_characters(),
    }
    base.update(overrides)
    return api.main.PatternGroup(**base)


def test_single_literal_step():
    clause, _ = api.main.clause_from_groups([make_group()])
    assert "PATTERN (G0)" in clause
    assert "G0 AS (G0.name = 'Data Preparation')" in clause


def test_multiple_steps_or():
    clause, _ = api.main.clause_from_groups(
        [make_group(steps=["Data Preparation", "Data Modeling"])]
    )
    assert "G0.name = 'Data Preparation' OR G0.name = 'Data Modeling'" in clause


@pytest.mark.parametrize("multiplicity,suffix", [("1", ""), ("+", "+?"), ("*", "*?")])
def test_multiplicity_trailing_greedy_becomes_reluctant(multiplicity, suffix):
    clause, _ = api.main.clause_from_groups([make_group(multiplicity=multiplicity)])
    assert f"PATTERN (G0{suffix})" in clause


@pytest.mark.parametrize("multiplicity,suffix", [("1", ""), ("+", "+"), ("*", "*")])
def test_multiplicity_not_last_stays_greedy(multiplicity, suffix):
    clause, _ = api.main.clause_from_groups(
        [make_group(multiplicity=multiplicity), make_group(steps=["Data Modeling"])]
    )
    assert f"PATTERN (G0{suffix} G1)" in clause


def test_negate():
    clause, _ = api.main.clause_from_groups(
        [make_group(metaCharacters=make_meta_characters(negate=True))]
    )
    assert "NOT (G0.name = 'Data Preparation')" in clause


def test_empty_steps_exactly_one_is_a_bare_wildcard():
    clause, _ = api.main.clause_from_groups([make_group(steps=[], multiplicity="1")])
    assert "PATTERN (G0)" in clause
    assert "G0 AS (TRUE)" in clause


@pytest.mark.parametrize("multiplicity", ["*", "+"])
def test_empty_steps_respects_requested_multiplicity_lazily(multiplicity):
    clause, _ = api.main.clause_from_groups(
        [make_group(steps=[], multiplicity=multiplicity)]
    )
    assert f"PATTERN (G0{multiplicity}?)" in clause
    assert "G0 AS (TRUE)" in clause


def test_starts_with_on_first_group():
    clause, _ = api.main.clause_from_groups(
        [make_group(metaCharacters=make_meta_characters(startsWith=True))]
    )
    assert "G0.`position` = 0" in clause


def test_starts_with_on_non_first_group_raises():
    groups = [
        make_group(name="g0"),
        make_group(name="g1", metaCharacters=make_meta_characters(startsWith=True)),
    ]
    with pytest.raises(ValueError, match="startsWith"):
        api.main.clause_from_groups(groups)


def test_ends_with_on_last_group():
    groups = [
        make_group(name="g0"),
        make_group(name="g1", metaCharacters=make_meta_characters(endsWith=True)),
    ]
    clause, _ = api.main.clause_from_groups(groups)
    assert "G1.`position` = G1.max_position" in clause


def test_ends_with_on_non_last_group_raises():
    groups = [
        make_group(name="g0", metaCharacters=make_meta_characters(endsWith=True)),
        make_group(name="g1"),
    ]
    with pytest.raises(ValueError, match="endsWith"):
        api.main.clause_from_groups(groups)


def test_starts_with_and_ends_with_on_single_group():
    clause, _ = api.main.clause_from_groups(
        [
            make_group(
                metaCharacters=make_meta_characters(startsWith=True, endsWith=True)
            )
        ]
    )
    assert "G0.`position` = 0" in clause
    assert "G0.`position` = G0.max_position" in clause


def test_starts_with_rejects_multiplicity_star():
    with pytest.raises(ValueError, match="multiplicity"):
        api.main.clause_from_groups(
            [
                make_group(
                    multiplicity="*",
                    metaCharacters=make_meta_characters(startsWith=True),
                )
            ]
        )


def test_ends_with_rejects_multiplicity_star():
    with pytest.raises(ValueError, match="multiplicity"):
        api.main.clause_from_groups(
            [
                make_group(
                    multiplicity="*", metaCharacters=make_meta_characters(endsWith=True)
                )
            ]
        )


def test_step_name_with_quote_is_escaped_not_injected():
    clause, _ = api.main.clause_from_groups([make_group(steps=["O'Brien"])])
    assert "G0.name = 'O''Brien'" in clause


def test_meta_instruction_value_with_quote_is_escaped():
    mi = api.main.PatternMetaInstruction(algoFamily="to'to")
    condition = api.main.meta_instruction_condition("G0", mi)
    assert condition == "ARRAY_CONTAINS(G0.`algofamily`, 'to''to')"


def test_empty_groups_raises():
    with pytest.raises(ValueError, match="at least one group"):
        api.main.clause_from_groups([])


def test_meta_instruction_single_field():
    mi = api.main.PatternMetaInstruction(algoFamily="toto")
    condition = api.main.meta_instruction_condition("G0", mi)
    assert condition == "ARRAY_CONTAINS(G0.`algofamily`, 'toto')"


def test_meta_instruction_multiple_fields_are_anded():
    mi = api.main.PatternMetaInstruction(algoFamily="toto", function="titi")
    condition = api.main.meta_instruction_condition("G0", mi)
    assert "ARRAY_CONTAINS(G0.`algofamily`, 'toto')" in condition
    assert "ARRAY_CONTAINS(G0.`function`, 'titi')" in condition
    assert " AND " in condition


def test_meta_instruction_no_fields_is_ignored():
    clause, _ = api.main.clause_from_groups([make_group(metaInstructions=[{}])])
    assert "G0 AS (G0.name = 'Data Preparation')" in clause


def test_group_with_one_meta_instruction_entry():
    clause, _ = api.main.clause_from_groups(
        [make_group(metaInstructions=[{"algoFamily": "toto"}])]
    )
    assert "AND (ARRAY_CONTAINS(G0.`algofamily`, 'toto'))" in clause


def test_group_with_multiple_meta_instruction_entries_are_anded():
    clause, _ = api.main.clause_from_groups(
        [make_group(metaInstructions=[{"algoFamily": "toto"}, {"function": "titi"}])]
    )
    assert "AND (ARRAY_CONTAINS(G0.`algofamily`, 'toto'))" in clause
    assert "AND (ARRAY_CONTAINS(G0.`function`, 'titi'))" in clause


def test_meta_instructions_left_out_of_define_for_quantified_group():
    clause, _ = api.main.clause_from_groups(
        [
            make_group(multiplicity="+", metaInstructions=[{"algoFamily": "toto"}]),
            make_group(steps=["Data Modeling"]),
        ]
    )
    assert "ARRAY_CONTAINS" not in clause


def test_health(mocker):
    mocker.patch.object(
        api.flink_engine, "create_table_env", return_value=mocker.MagicMock()
    )
    with TestClient(api.main.app) as client:
        response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == "ok"


def test_execute_success(mocker):
    mocker.patch.object(
        api.flink_engine, "create_table_env", return_value=mocker.MagicMock()
    )
    mocker.patch.object(api.flink_engine, "resolve_profiles", return_value={"p1": "n1"})
    mocker.patch.object(
        api.flink_engine,
        "run",
        return_value={"matches": [], "match_occurrences": 0, "elapsed_ms": 1.0},
    )

    with TestClient(api.main.app) as client:
        response = client.post(
            "/execute",
            json={"project_id": "proj-1", "pattern": [make_group().model_dump()]},
        )

    assert response.status_code == 200
    assert response.json()["match_occurrences"] == 0
    assert response.json()["group_vars"] == ["G0"]


def test_execute_empty_pattern_returns_400(mocker):
    mocker.patch.object(
        api.flink_engine, "create_table_env", return_value=mocker.MagicMock()
    )

    with TestClient(api.main.app) as client:
        response = client.post("/execute", json={"project_id": "proj-1", "pattern": []})

    assert response.status_code == 400


def test_execute_invalid_anchor_returns_400(mocker):
    mocker.patch.object(
        api.flink_engine, "create_table_env", return_value=mocker.MagicMock()
    )

    groups = [
        make_group(name="g0").model_dump(),
        make_group(
            name="g1", metaCharacters=make_meta_characters(startsWith=True)
        ).model_dump(),
    ]

    with TestClient(api.main.app) as client:
        response = client.post(
            "/execute", json={"project_id": "proj-1", "pattern": groups}
        )

    assert response.status_code == 400
