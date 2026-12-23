"""Run every SQL statement of a Genie Agent definition on a SQL warehouse.

Checks example SQL, SQL snippets (filters, measures, expressions), and benchmark answers of
a `src/*.geniespace.json` file, so that a renamed column or table shows up before deploy.
Join specs are skipped (they are join conditions, not statements). Each statement runs as
`SELECT * FROM (<sql>) LIMIT 1`.

    python scripts/check_sql.py src/lakewatch_ocsf.geniespace.json -p az-alexott \
        --warehouse-id 36b8c996a42c066d [-m old=new ...]

`-m` applies the same rewrite rules as `genie_table_mapping` (for a target with other names).
Exit code 1 if any statement fails.
"""
import argparse
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


def _text(lines) -> str:
    return "".join(lines) if isinstance(lines, list) else str(lines)


def _table_for(sql: str, tables: list[str]) -> str:
    """The table whose short name is used as a qualifier in the snippet, else the first one."""
    for t in tables:
        if re.search(rf"(?<![\w.]){re.escape(t.split('.')[-1])}\.", sql):
            return t
    return tables[0]


def iter_sql(space: dict) -> list[tuple[str, str]]:
    """(label, sql) for every runnable statement in the definition."""
    tables = [t["identifier"] for t in (space.get("data_sources") or {}).get("tables", [])]
    ins = space.get("instructions") or {}
    out = []
    for ex in ins.get("example_question_sqls", []):
        out.append((f"example: {_text(ex.get('question'))}", _text(ex["sql"])))
    snippets = ins.get("sql_snippets") or {}
    for kind, key in (("filter", "filters"), ("measure", "measures"), ("expression", "expressions")):
        for sn in snippets.get(key, []):
            body = _text(sn["sql"])
            name = sn.get("display_name") or sn.get("alias") or sn.get("id")
            if not tables:
                continue
            full = [t for t in tables if f"{t}." in body]
            t = full[0] if full else _table_for(body, tables)
            src = t if full else f"{t} AS {t.split('.')[-1]}"
            sql = f"SELECT 1 FROM {src} WHERE {body}" if kind == "filter" else f"SELECT {body} FROM {src}"
            out.append((f"{kind}: {name}", sql))
    for q in (space.get("benchmarks") or {}).get("questions", []):
        for a in q.get("answer", []):
            out.append((f"benchmark: {_text(q.get('question'))}", _text(a["content"])))
    return out


def wrap(sql: str) -> str:
    return f"SELECT * FROM ({sql.strip().rstrip(';').strip()}) LIMIT 1"


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("file")
    p.add_argument("-p", "--profile", required=True)
    p.add_argument("--warehouse-id", required=True)
    p.add_argument("-m", "--map", action="append", default=[], metavar="OLD=NEW")
    args = p.parse_args(argv)

    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import StatementState

    space = json.loads(Path(args.file).read_text())
    if args.map:
        import genie_agent_retarget as gr
        space, _ = gr.retarget_space(space, gr.parse_rules(dict(m.split("=", 1) for m in args.map)))
    w = WorkspaceClient(profile=args.profile)
    failed = 0
    for label, sql in iter_sql(space):
        r = w.statement_execution.execute_statement(
            statement=wrap(sql), warehouse_id=args.warehouse_id, wait_timeout="50s")
        state = r.status.state
        while state in (StatementState.PENDING, StatementState.RUNNING):
            r = w.statement_execution.get_statement(r.statement_id)
            state = r.status.state
        if state == StatementState.SUCCEEDED:
            print(f"OK   {label[:100]}")
        else:
            failed += 1
            msg = r.status.error.message if r.status.error else state
            print(f"FAIL {label[:100]}: {str(msg)[:300]}")
    print(f"{failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
