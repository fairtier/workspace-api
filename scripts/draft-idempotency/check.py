"""Builds every recorded transformation draft with the worker's dbt and checks
that it is safe to run twice. See docs/transformation-drafts.md.

Runs inside a dlt-worker image (run.sh mounts this directory and the drafts),
so dbt, the DuckDB driver and its extensions are the image's, and every build
goes through the worker's own build_project.

    check.py DRAFTS_DIR [SLUG ...]

For each draft: load batch 1 of the sources, build twice and compare every
table the models made (run 2 must change nothing); then load batch 2, build
a third time, rebuild from scratch, and compare (the incremental result must
equal the full one). Exits 1 if any draft fails.
"""

from __future__ import annotations

import glob
import json
import os
import shutil
import sys
import tempfile

from dlt_worker import config

CATALOG = "http://lakekeeper:8181/catalog"
TOKEN_URL = "http://token:8080/token"
SOURCES = ("shop", "web")
HERE = os.path.dirname(os.path.abspath(__file__))

config.LAKEKEEPER_URL = "http://lakekeeper:8181"
config.LAKEKEEPER_WAREHOUSE = "demo"
config.OIDC_CLIENT_ID = "local"
config.OIDC_CLIENT_SECRET = "local"
config.OIDC_TOKEN_URL = TOKEN_URL

from dlt_worker.transformation_runner import build_project  # noqa: E402

# The corpus's warehouse (llm/testdata/transformation_drafts/warehouse.txt),
# as dlt would have loaded it. Batch 2 is what the next pipeline runs bring:
# new orders, a new version of every tenth order (the pipeline appends each
# version), lines for the new orders, later events, and late events in hours
# batch 1 already holds.
#
# Rows are compared whole, so a column that differs per run (a
# current_timestamp) fails run 2 even when no row was added: a drafted model
# should not carry one, its value is a run's and not the data's.
DDL = [
    "CREATE TABLE lake.shop.customers (id BIGINT, name VARCHAR, email VARCHAR, country VARCHAR,"
    " created_at TIMESTAMPTZ, _dlt_load_id VARCHAR, _dlt_id VARCHAR)",
    "CREATE TABLE lake.shop.orders (id BIGINT, customer_id BIGINT, status VARCHAR, amount DOUBLE,"
    " created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ, _dlt_load_id VARCHAR, _dlt_id VARCHAR)",
    "CREATE TABLE lake.shop.order_items (order_id BIGINT, product_id BIGINT, quantity BIGINT,"
    " unit_price DOUBLE, _dlt_load_id VARCHAR, _dlt_id VARCHAR)",
    "CREATE TABLE lake.web.events (event_id VARCHAR, user_id BIGINT, event_type VARCHAR,"
    " page VARCHAR, occurred_at TIMESTAMPTZ, _dlt_load_id VARCHAR, _dlt_id VARCHAR)",
]
STATUSES = "['pending', 'paid', 'shipped', 'completed', 'cancelled']"
EVENT_TYPES = "['page_view', 'click', 'signup', 'purchase']"
BASE = "TIMESTAMPTZ '2026-03-01 00:00:00+00'"
LOAD_1, LOAD_2 = "1772323200.1", "1772409600.2"


def _orders(lo: int, hi: int, load: str) -> str:
    return (
        f"INSERT INTO lake.shop.orders SELECT i, i % 50 + 1, {STATUSES}[i % 5 + 1], i * 1.5,"
        f" {BASE} + i * INTERVAL 7 HOUR, {BASE} + i * INTERVAL 7 HOUR, '{load}', 'o-' || i"
        f" FROM range({lo}, {hi}) t(i)"
    )


def _items(lo: int, hi: int, load: str) -> str:
    return (
        "INSERT INTO lake.shop.order_items SELECT o, o * 10 + n, n + 1, 2.5 * (n + 1),"
        f" '{load}', 'oi-' || o || '-' || n FROM range({lo}, {hi}) a(o), range(0, 3) b(n)"
        " WHERE n <= o % 3"
    )


def _events(lo: int, hi: int, load: str) -> str:
    return (
        f"INSERT INTO lake.web.events SELECT 'e-' || i, i % 40 + 1, {EVENT_TYPES}[i % 4 + 1],"
        f" '/p/' || (i % 9), {BASE} + i * INTERVAL 5 MINUTE, '{load}', 'ev-' || i"
        f" FROM range({lo}, {hi}) t(i)"
    )


BATCH_1 = [
    "INSERT INTO lake.shop.customers SELECT i, 'Customer ' || i, 'c' || i || '@example.com',"
    f" ['CZ', 'DE', 'AT', 'PL'][i % 4 + 1], {BASE} - (60 - i) * INTERVAL 1 DAY, '{LOAD_1}',"
    " 'c-' || i FROM range(1, 51) t(i)",
    _orders(1, 201, LOAD_1),
    _items(1, 201, LOAD_1),
    _events(1, 1001, LOAD_1),
]
BATCH_2 = [
    _orders(201, 261, LOAD_2),
    # Changed after batch 1 was loaded, so updated after every row it holds.
    "INSERT INTO lake.shop.orders SELECT i, i % 50 + 1, 'completed', i * 1.5,"
    f" {BASE} + i * INTERVAL 7 HOUR, {BASE} + 1500 * INTERVAL 1 HOUR + i * INTERVAL 1 MINUTE,"
    f" '{LOAD_2}', 'o2-' || i FROM range(10, 201, 10) t(i)",
    _items(201, 261, LOAD_2),
    _events(1001, 1301, LOAD_2),
    # Late arrivals in the hour of event 1000, the newest batch 1 held, and
    # in an hour a day older.
    "INSERT INTO lake.web.events SELECT 'late-' || i, i, 'click', '/p/late',"
    f" {BASE} + 1000 * INTERVAL 5 MINUTE - i * INTERVAL 1 MINUTE, '{LOAD_2}', 'evl-' || i"
    " FROM range(1, 4) t(i)",
    "INSERT INTO lake.web.events SELECT 'old-' || i, i, 'signup', '/p/late',"
    f" {BASE} + 1000 * INTERVAL 5 MINUTE - INTERVAL 1 DAY - i * INTERVAL 1 MINUTE, '{LOAD_2}',"
    " 'evo-' || i FROM range(1, 3) t(i)",
]


def duck():
    import duckdb

    con = duckdb.connect()
    for ext in ("iceberg", "httpfs", "avro"):
        con.execute(f"INSTALL {ext}; LOAD {ext}")
    con.execute(
        "CREATE SECRET (TYPE iceberg, CLIENT_ID 'local', CLIENT_SECRET 'local',"
        f" OAUTH2_SERVER_URI '{TOKEN_URL}')"
    )
    con.execute(f"ATTACH 'demo' AS lake (TYPE iceberg, ENDPOINT '{CATALOG}')")
    return con


def tables(con) -> list[tuple[str, str]]:
    rows = con.execute("SHOW ALL TABLES").fetchall()
    return sorted((r[1], r[2]) for r in rows if r[0] == "lake")


def drop_all(con, keep_sources: bool) -> None:
    for schema, name in tables(con):
        if keep_sources and schema in SOURCES:
            continue
        con.execute(f'DROP TABLE lake."{schema}"."{name}"')


def load_sources() -> None:
    con = duck()
    drop_all(con, keep_sources=False)
    for schema in SOURCES:
        con.execute(f"CREATE SCHEMA IF NOT EXISTS lake.{schema}")
    for stmt in DDL + BATCH_1:
        con.execute(stmt)


def load_batch_2() -> None:
    con = duck()
    for stmt in BATCH_2:
        con.execute(stmt)


def _norm(v):
    return round(v, 6) if isinstance(v, float) else v


def contents() -> dict[str, tuple[int, list]]:
    """Every model table's row count and sorted rows."""
    con = duck()
    out = {}
    for schema, name in tables(con):
        if schema in SOURCES:
            continue
        rows = con.execute(f'SELECT * FROM lake."{schema}"."{name}"').fetchall()
        norm = sorted((tuple(_norm(v) for v in r) for r in rows), key=repr)
        out[f"{schema}.{name}"] = (len(rows), norm)
    return out


def project_for(draft: dict, tmp: str) -> str:
    """The starter project with the draft's files in it, and the corpus's
    sources.yml unless the draft declares sources of its own."""
    clone = os.path.join(tmp, "repo")
    shutil.copytree(os.path.join(HERE, "project"), clone, ignore=shutil.ignore_patterns("sources.yml"))
    declares_sources = False
    for f in draft["files"]:
        dest = os.path.join(clone, f["path"])
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        with open(dest, "w") as fh:
            fh.write(f["content"])
        if f["path"].endswith(".yml") and "\nsources:" in "\n" + f["content"]:
            declares_sources = True
    if not declares_sources:
        os.makedirs(os.path.join(clone, "models"), exist_ok=True)
        shutil.copy(os.path.join(HERE, "project", "sources.yml"), os.path.join(clone, "models", "sources.yml"))
    return clone


def build(draft: dict, label: str) -> bool:
    tmp = tempfile.mkdtemp()
    try:
        res = build_project(project_for(draft, tmp), tmp, "")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    bad = [n for n in res.nodes if n["status"] not in ("success", "pass")]
    if res.returncode or bad:
        print(f"    {label}: dbt build failed")
        for n in bad:
            print(f"      {n['name']}: {n['status']} {(n.get('message') or '')[:400]}")
        if not res.nodes:
            print(res.tail[-2000:])
        return False
    return True


def counts(c: dict) -> str:
    return ", ".join(f"{k}={v[0]}" for k, v in sorted(c.items())) or "no tables"


def check(slug: str, draft: dict) -> bool:
    print(f"== {slug}")
    load_sources()
    if not build(draft, "run 1"):
        return False
    first = contents()
    print(f"    run 1: {counts(first)}")
    if not first:
        print("    FAIL: run 1 made no model tables, so there is nothing to compare")
        return False
    if not build(draft, "run 2"):
        return False
    second = contents()
    print(f"    run 2: {counts(second)}")
    ok = True
    if first.keys() != second.keys():
        print(f"    FAIL: run 2 made other tables: {sorted(first)} -> {sorted(second)}")
        ok = False
    for t in sorted(first.keys() & second.keys()):
        if first[t][0] != second[t][0]:
            print(f"    FAIL: run 2 changed {t} from {first[t][0]} to {second[t][0]} rows")
            ok = False
        elif first[t][1] != second[t][1]:
            print(f"    FAIL: run 2 changed the rows of {t}")
            ok = False

    load_batch_2()
    if not build(draft, "run 3, after new source data"):
        return False
    incremental = contents()
    drop_all(duck(), keep_sources=True)
    if not build(draft, "full rebuild"):
        return False
    full = contents()
    print(f"    run 3: {counts(incremental)}")
    print(f"    full rebuild: {counts(full)}")
    for t in sorted(full.keys() | incremental.keys()):
        if incremental.get(t) != full.get(t):
            print(f"    FAIL: after new source data, {t} differs from a full rebuild")
            ok = False
    print(f"    {'ok' if ok else 'FAILED'}")
    return ok


def main() -> int:
    drafts_dir, only = sys.argv[1], set(sys.argv[2:])
    failed, refused, checked = [], [], 0
    for path in sorted(glob.glob(os.path.join(drafts_dir, "*.json"))):
        slug = os.path.basename(path).removesuffix(".json")
        if only and slug not in only:
            continue
        with open(path) as fh:
            out = json.load(fh)["model_output"]
        if out["status"] != "ok":
            print(f"== {slug}: refused: {out['unsupported_reason']}")
            refused.append(slug)
            continue
        checked += 1
        if not check(slug, out):
            failed.append(slug)
    print(f"{checked} drafts built, {len(refused)} refused, {len(failed)} failed {' '.join(failed)}".rstrip())
    return 1 if failed or not checked else 0


if __name__ == "__main__":
    sys.exit(main())
