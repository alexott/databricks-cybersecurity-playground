import importlib.util
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "check_sql", Path(__file__).parent.parent / "scripts" / "check_sql.py")
cs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cs)

SPACE = {
    "data_sources": {"tables": [{"identifier": "c.s.auth"}, {"identifier": "c.s.proc"}]},
    "instructions": {
        "example_question_sqls": [{"id": "1", "question": ["Q1"], "sql": ["SELECT 1\n", "FROM c.s.auth"]}],
        "sql_snippets": {
            "filters": [{"id": "f", "display_name": "failed", "sql": ["status_id = 2"]}],
            "measures": [{"id": "m", "alias": "fails", "sql": ["COUNT(*)"]}],
            "expressions": [{"id": "e", "alias": "day", "sql": ["date(time)"]}],
        },
        "join_specs": [{"id": "j", "sql": ["auth.x = proc.x"]}],
    },
    "benchmarks": {"questions": [{"id": "b", "question": ["B1"],
                                   "answer": [{"format": "SQL", "content": ["SELECT 2"]}]}]},
}


def test_iter_sql_finds_examples_snippets_and_benchmarks():
    got = dict(cs.iter_sql(SPACE))
    assert got["example: Q1"] == "SELECT 1\nFROM c.s.auth"
    assert got["filter: failed"] == "SELECT 1 FROM c.s.auth AS auth WHERE status_id = 2"
    assert got["measure: fails"] == "SELECT COUNT(*) FROM c.s.auth AS auth"
    assert got["expression: day"] == "SELECT date(time) FROM c.s.auth AS auth"
    assert got["benchmark: B1"] == "SELECT 2"


def test_iter_sql_skips_join_specs():
    assert not any(label.startswith("join") for label, _ in cs.iter_sql(SPACE))


def test_wrap_limits_rows():
    assert cs.wrap("SELECT 1;") == "SELECT * FROM (SELECT 1) LIMIT 1"


def test_snippet_uses_qualified_table():
    sp = {"data_sources": SPACE["data_sources"],
          "instructions": {"sql_snippets": {"filters": [{"id": "f", "display_name": "p", "sql": ["proc.pid > 0"]}]}}}
    assert cs.iter_sql(sp) == [("filter: p", "SELECT 1 FROM c.s.proc AS proc WHERE proc.pid > 0")]


def test_snippet_with_full_column_name_uses_that_table_without_alias():
    sp = {"data_sources": SPACE["data_sources"],
          "instructions": {"sql_snippets": {"filters": [{"id": "f", "display_name": "p", "sql": ["c.s.proc.pid > 0"]}]}}}
    assert cs.iter_sql(sp) == [("filter: p", "SELECT 1 FROM c.s.proc WHERE c.s.proc.pid > 0")]
