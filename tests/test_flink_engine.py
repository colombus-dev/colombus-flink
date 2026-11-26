import pytest

import api.flink_engine


class FakeDataFrame:
    def __init__(self, rows):
        self._rows = rows

    def itertuples(self, index):
        assert index is False
        return iter(self._rows)


def make_t_env(mocker, rows):
    t_env = mocker.MagicMock()
    t_env.sql_query.return_value.to_pandas.return_value = FakeDataFrame(rows)
    return t_env


def test_sql_literal_escapes_single_quotes():
    assert api.flink_engine.sql_literal("O'Toto") == "'O''Toto'"


def test_jdbc_url_reads_environment():
    assert api.flink_engine.jdbc_url() == "jdbc:postgresql://test-host:5432/test-db"


def test_jdbc_options_use_credentials_and_table():
    options = api.flink_engine.jdbc_options("meta_instruction")
    assert "'table-name' = 'meta_instruction'" in options
    assert "'username' = 'test-user'" in options
    assert "'password' = 'test-pass'" in options


def test_build_clause_assembles_pattern_and_define():
    clause = api.flink_engine.build_clause(
        "T0 T1", ["T0 AS T0.step = 'x'", "T1 AS T1.step = 'y'"]
    )
    assert "PATTERN (T0 T1)" in clause
    assert "T0 AS T0.step = 'x'" in clause
    assert "T1 AS T1.step = 'y'" in clause
    assert "AFTER MATCH SKIP PAST LAST ROW" in clause


def test_build_sql_filters_by_project():
    query = api.flink_engine.build_sql("CLAUSE", 7, set())
    assert "FROM (SELECT * FROM meta_instruction WHERE project_id = 7)" in query
    assert "CLAUSE" in query


def test_build_sql_without_anchors_has_no_window_columns():
    query = api.flink_engine.build_sql("CLAUSE", 1, set())
    assert "first_id" not in query
    assert "last_id" not in query


@pytest.mark.parametrize(
    "anchors,has_first,has_last",
    [
        ({"first"}, True, False),
        ({"last"}, False, True),
        ({"first", "last"}, True, True),
    ],
)
def test_build_sql_adds_only_requested_anchor_columns(anchors, has_first, has_last):
    query = api.flink_engine.build_sql("CLAUSE", 1, anchors)
    assert ("MIN(id) OVER (PARTITION BY profile_id) AS first_id" in query) is has_first
    assert ("MAX(id) OVER (PARTITION BY profile_id) AS last_id" in query) is has_last


def test_build_sql_window_columns_are_computed_after_the_project_filter():
    query = api.flink_engine.build_sql("CLAUSE", 1, {"first"})
    assert query.index("first_id") < query.index("WHERE project_id = 1")


def test_run_returns_plain_python_rows(mocker):
    t_env = make_t_env(mocker, [(1, "n1", 3), (2, "n2", 1)])

    rows = api.flink_engine.run(t_env, "CLAUSE", 1, set())

    assert rows == [(1, "n1", 3), (2, "n2", 1)]
    assert all(type(row[0]) is int and type(row[2]) is int for row in rows)


def test_run_sends_the_built_query_to_flink(mocker):
    t_env = make_t_env(mocker, [])

    api.flink_engine.run(t_env, "CLAUSE", 5, {"last"})

    t_env.sql_query.assert_called_once_with(
        api.flink_engine.build_sql("CLAUSE", 5, {"last"})
    )


def test_run_no_matches(mocker):
    assert api.flink_engine.run(make_t_env(mocker, []), "CLAUSE", 1, set()) == []
