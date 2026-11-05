import pytest

import api.flink_engine


class FakeDataFrame:
    def __init__(self, records):
        self._records = records

    def to_dict(self, orient):
        assert orient == "records"
        return self._records


def make_t_env(mocker, records):
    t_env = mocker.MagicMock()
    t_env.sql_query.return_value.to_pandas.return_value = FakeDataFrame(records)
    return t_env


def test_sql_literal_escapes_single_quotes():
    assert api.flink_engine.sql_literal("O'Toto") == "'O''Toto'"


def test_build_clause_assembles_pattern_and_define():
    clause = api.flink_engine.build_clause(
        "A B", ["A AS A.name = 'x'", "B AS B.name = 'y'"], "A", "B"
    )
    assert "PATTERN (A B)" in clause
    assert "A AS A.name = 'x'" in clause


def test_build_sql_scopes_by_project_and_escapes_it():
    sql = api.flink_engine.build_sql("PATTERN (A)\nDEFINE A AS TRUE", "proj-1")
    assert "WHERE matched_project_id = 'proj-1'" in sql

    injected = api.flink_engine.build_sql("PATTERN (A)\nDEFINE A AS TRUE", "x' OR '1'='1")
    assert "WHERE matched_project_id = 'x'' OR ''1''=''1'" in injected


def test_resolve_project_id_found(mocker):
    fake_cursor = mocker.MagicMock()
    fake_cursor.fetchone.return_value = ("project-123",)
    fake_conn = mocker.MagicMock()
    fake_conn.__enter__.return_value = fake_conn
    fake_conn.cursor.return_value.__enter__.return_value = fake_cursor
    mocker.patch.object(api.flink_engine.psycopg, "connect", return_value=fake_conn)

    assert api.flink_engine.resolve_project_id("scale-test") == "project-123"
    fake_cursor.execute.assert_called_once_with(
        "SELECT id::text FROM project WHERE name = %s", ("scale-test",)
    )


def test_resolve_project_id_not_found(mocker):
    fake_cursor = mocker.MagicMock()
    fake_cursor.fetchone.return_value = None
    fake_conn = mocker.MagicMock()
    fake_conn.__enter__.return_value = fake_conn
    fake_conn.cursor.return_value.__enter__.return_value = fake_cursor
    mocker.patch.object(api.flink_engine.psycopg, "connect", return_value=fake_conn)

    with pytest.raises(ValueError):
        api.flink_engine.resolve_project_id("missing")


def test_resolve_profiles(mocker):
    fake_cursor = mocker.MagicMock()
    fake_cursor.fetchall.return_value = [("id-1", "name-1"), ("id-2", "name-2")]
    fake_conn = mocker.MagicMock()
    fake_conn.__enter__.return_value = fake_conn
    fake_conn.cursor.return_value.__enter__.return_value = fake_cursor
    mocker.patch.object(api.flink_engine.psycopg, "connect", return_value=fake_conn)

    profiles = api.flink_engine.resolve_profiles("project-123")
    assert profiles == {"id-1": "name-1", "id-2": "name-2"}
    fake_cursor.execute.assert_called_once_with(
        "SELECT id::text, name FROM profile WHERE project_id = %s", ("project-123",)
    )


def test_run_groups_matches_by_profile_name(mocker):
    t_env = make_t_env(
        mocker,
        [
            {"matched_profile_id": "p1", "match_start": 0, "match_end": 1},
            {"matched_profile_id": "p1", "match_start": 2, "match_end": 3},
            {"matched_profile_id": "p2", "match_start": 0, "match_end": 0},
        ],
    )
    profiles = {"p1": "notebook-1", "p2": "notebook-2"}

    result = api.flink_engine.run(t_env, "PATTERN (A)\nDEFINE A AS TRUE", "proj-1", profiles)

    assert result["match_occurrences"] == 3
    by_name = {m["profile_name"]: m["occurrences"] for m in result["matches"]}
    assert by_name["notebook-1"] == [
        {"match_start": 0, "match_end": 1},
        {"match_start": 2, "match_end": 3},
    ]
    assert by_name["notebook-2"] == [{"match_start": 0, "match_end": 0}]
    assert "elapsed_ms" in result


def test_run_no_matches(mocker):
    t_env = make_t_env(mocker, [])
    result = api.flink_engine.run(t_env, "PATTERN (A)\nDEFINE A AS TRUE", "proj-1", {})
    assert result["matches"] == []
    assert result["match_occurrences"] == 0


def test_run_timed_out(mocker):
    class FakeJavaError(Exception):
        pass

    mocker.patch.object(api.flink_engine, "Py4JJavaError", FakeJavaError)

    t_env = mocker.MagicMock()
    t_env.sql_query.side_effect = FakeJavaError("boom")

    result = api.flink_engine.run(t_env, "PATTERN (A)\nDEFINE A AS TRUE", "proj-1", {})

    assert result == {
        "matches": [],
        "match_occurrences": -1,
        "elapsed_ms": -1,
        "timed_out": True,
    }
