import pytest

import api.flink_engine
import scripts.query


def test_parse_define_single_pair():
    assert scripts.query.parse_define("A=Data Preparation") == [
        ("A", "Data Preparation")
    ]


def test_parse_define_multiple_pairs():
    assert scripts.query.parse_define("A=Data Preparation,B=Model Deployment") == [
        ("A", "Data Preparation"),
        ("B", "Model Deployment"),
    ]


def test_parse_define_strips_whitespace():
    assert scripts.query.parse_define(
        " A = Data Preparation , B = Model Deployment "
    ) == [
        ("A", "Data Preparation"),
        ("B", "Model Deployment"),
    ]


def test_clause_from_pairs_literal_step():
    clause = scripts.query.clause_from_pairs("A", [("A", "Data Preparation")])
    assert "A AS A.name = 'Data Preparation'" in clause
    assert "PATTERN (A)" in clause


def test_clause_from_pairs_wildcard_star():
    clause = scripts.query.clause_from_pairs("A", [("A", "Data *")])
    assert "A AS A.name LIKE 'Data %'" in clause


def test_clause_from_pairs_wildcard_question_mark():
    clause = scripts.query.clause_from_pairs("A", [("A", "Dat? Prep")])
    assert "A AS A.name LIKE 'Dat_ Prep'" in clause


def test_clause_from_pairs_multiple_vars():
    clause = scripts.query.clause_from_pairs(
        "A B", [("A", "Data Preparation"), ("B", "Model Deployment")]
    )
    assert "FIRST(profile_id) AS matched_profile_id" in clause
    assert "LAST(`position`) AS match_end" in clause


def test_flat_clause_builds_sequential_pattern():
    clause = scripts.query.flat_clause(["Data Preparation", "Model Deployment"])
    assert "PATTERN (A0 A1)" in clause
    assert "A0 AS A0.name = 'Data Preparation'" in clause
    assert "A1 AS A1.name = 'Model Deployment'" in clause


def test_sequence_matches_exact():
    assert scripts.query.sequence_matches(
        ["Data Collection", "Data Preparation", "Model Deployment"],
        ["Data Preparation", "Model Deployment"],
    )


def test_sequence_matches_no_match():
    assert not scripts.query.sequence_matches(
        ["Data Collection", "Data Preparation"], ["Model Deployment"]
    )


def test_sequence_matches_terms_longer_than_sequence():
    assert not scripts.query.sequence_matches(["Data Preparation"], ["A", "B", "C"])


def test_build_test_battery_includes_needles_and_fixed_cases():
    battery = scripts.query.build_test_battery(
        {"adjacent": ["Data Preparation", "Model Deployment"]}
    )
    names = [name for name, _ in battery]
    assert "adjacent_exact" in names
    assert "no_match_6" in names
    assert "long_10_terms" in names


def test_timing_stats():
    stats = scripts.query.timing_stats([10.0, 20.0, 30.0, 40.0, 50.0])
    assert stats["count"] == 5
    assert stats["min_ms"] == 10.0
    assert stats["max_ms"] == 50.0
    assert stats["median_ms"] == 30.0


def test_run_repeated_aggregates_timing_over_repeats(mocker):
    mocker.patch.object(
        api.flink_engine,
        "run",
        side_effect=[
            {"matches": [], "match_occurrences": 0, "elapsed_ms": 10.0},
            {"matches": [], "match_occurrences": 0, "elapsed_ms": 20.0},
        ],
    )

    result = scripts.query.run_repeated(
        mocker.MagicMock(), "PATTERN (A)\nDEFINE A AS TRUE", 2, "proj-1", {}, quiet=True
    )

    assert result["timing_ms"]["count"] == 2
    assert result["timing_ms"]["mean_ms"] == 15.0


def test_run_repeated_propagates_failure(mocker):
    mocker.patch.object(
        api.flink_engine,
        "run",
        return_value={
            "matches": [],
            "match_occurrences": -1,
            "elapsed_ms": -1,
            "failed": True,
            "error": "boom",
        },
    )

    result = scripts.query.run_repeated(
        mocker.MagicMock(), "PATTERN (A)\nDEFINE A AS TRUE", 1, "proj-1", {}, quiet=True
    )

    assert result["failed"] is True
    assert result["match_occurrences"] == -1
    assert result["error"] == "boom"
