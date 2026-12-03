"""Qafila margin mart, end to end: your capstone pipeline.

    cd labs
    uv run python capstone/pipeline.py                  # the whole pipeline, November batch fixed
    uv run python capstone/pipeline.py --batch broken   # the contract must block: the mart is not refreshed
    uv run python capstone/pipeline.py --backfill 2026-10   # after the fix: rebuild one month only

Each step below names the lab whose code it reuses. Replace each NotImplementedError with your own code; the
steps you have not built yet are reported, not fatal, so you can run the file at any point. The run writes
labs/artifacts/capstone/run_report.json (row counts, test results and run time per step): commit a copy of it as
evidence. The brief and the rubric are in capstone/README.md.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import time
from pathlib import Path

LABS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(LABS))

import qafila as Q  # noqa: E402
import contract_gate as G  # noqa: E402

OUT = Q.ARTIFACTS / "capstone"
DB = OUT / "qafila.duckdb"
REPORT: dict = {"steps": [], "row_counts": {}, "tests": {}}


def step(fn):
    """Run a step, time it, and record it in the report; a step not built yet is reported, not fatal."""
    def run(*args, **kwargs):
        t = time.perf_counter()
        try:
            result = fn(*args, **kwargs)
            status = "done"
        except NotImplementedError as e:
            result, status = None, f"not built yet ({e})"
        REPORT["steps"].append({"step": fn.__name__, "status": status, "seconds": round(time.perf_counter() - t, 2)})
        print(f"{fn.__name__:22s} {status} in {REPORT['steps'][-1]['seconds']} s")
        return result
    return run


@step
def land_raw():
    """Raw layer: the nightly extracts as they arrived (supplied)."""
    OUT.mkdir(parents=True, exist_ok=True)
    con = Q.warehouse(DB, history=False)
    con.execute("CREATE OR REPLACE VIEW products AS SELECT * FROM raw.products")
    con.close()


@step
def ingest_supplier_api() -> int:
    import requests

    api = Q.SupplierAPI(release=2, fail_first=2)

    cols = ["price_id", "product_id", "supplier_name",
            "cost", "currency", "unit", "valid_from",
            "updated_at", "incoterm"]

    inserted = []
    retries = 0

    try:
        with Q.connect(DB) as con:
            con.execute("""
                CREATE TABLE IF NOT EXISTS raw.supplier_prices (
                    price_id VARCHAR,
                    product_id VARCHAR,
                    supplier_name VARCHAR,
                    cost VARCHAR,
                    currency VARCHAR,
                    unit VARCHAR,
                    valid_from DATE,
                    updated_at TIMESTAMPTZ,
                    incoterm VARCHAR,
                    PRIMARY KEY (price_id, updated_at)
                )
            """)

            con.execute("""
                CREATE TABLE IF NOT EXISTS raw._load_state (
                    source VARCHAR PRIMARY KEY,
                    cursor VARCHAR
                )
            """)

            for _ in range(2):
                row = con.execute("""
                    SELECT cursor FROM raw._load_state
                    WHERE source = 'supplier_prices'
                """).fetchone()

                params = {"updated_since": row[0] if row else ""}
                new = []

                while True:
                    for attempt in range(4):
                        try:
                            r = requests.get(
                                f"{api.url}/prices",
                                params=params,
                                timeout=10
                            )

                            if r.status_code in (429, 503) and attempt < 3:
                                retries += 1
                                time.sleep(float(r.headers.get("Retry-After", "0.2")))
                                continue

                            r.raise_for_status()
                            break

                        except (requests.Timeout, requests.ConnectionError):
                            if attempt == 3:
                                raise
                            retries += 1
                            time.sleep(0.2)

                    page = r.json()
                    new += page["data"]

                    if not page["next_cursor"]:
                        break

                    params = {"cursor": page["next_cursor"]}

                before = con.execute(
                    "SELECT count(*) FROM raw.supplier_prices"
                ).fetchone()[0]

                con.execute("BEGIN TRANSACTION")

                try:
                    if new:
                        con.executemany(
                            f"INSERT OR IGNORE INTO raw.supplier_prices "
                            f"({', '.join(cols)}) "
                            f"VALUES ({', '.join('?' * len(cols))})",
                            [[x.get(c) for c in cols] for x in new]
                        )

                        con.execute("""
                            INSERT OR REPLACE INTO raw._load_state (source, cursor)
                            VALUES ('supplier_prices', ?)
                        """, [max(x["updated_at"] for x in new)])

                    con.execute("COMMIT")

                except Exception:
                    con.execute("ROLLBACK")
                    raise

                after = con.execute(
                    "SELECT count(*) FROM raw.supplier_prices"
                ).fetchone()[0]

                inserted.append(after - before)

    finally:
        api.stop()

    REPORT["tests"]["api_rerun_adds_nothing"] = inserted[1] == 0

    REPORT["api_ingestion"] = {
        "first_load": inserted[0],
        "second_load": inserted[1],
        "retries": retries,
        "total_versions": after
    }

    print(f"First load: {inserted[0]}")
    print(f"Second load: {inserted[1]}")
    print(f"Retries: {retries}")
    print(f"Total versions: {after}")

    return inserted[0]


@step
def ingest_supplier_changes() -> int:
    s = Q.posix(Q.RAW / "suppliers")

    cols = [
        "supplier_id", "name_en", "name_ar",
        "country", "currency", "payment_terms_days",
        "contact_name", "contact_email", "iban",
        "contract_ref"
    ]

    with Q.connect(DB) as con:
        con.execute(f"""
            CREATE OR REPLACE TABLE raw.supplier_feed AS
            SELECT op, before, after,
                   source.lsn AS lsn,
                   make_timestamptz(source.ts_ms * 1000) AS changed_at
            FROM read_json(
                '{s}/supplier_changes.jsonl',
                format = 'newline_delimited'
            )
        """)

        con.execute(f"""
            CREATE OR REPLACE TABLE raw.supplier_history AS
            WITH versions AS (
                SELECT {', '.join(cols)},
                       TIMESTAMPTZ '2026-08-01 00:00:00+03' AS valid_from,
                       0 AS lsn,
                       false AS is_delete
                FROM read_csv('{s}/suppliers_2026-08-01.csv')

                UNION ALL

                SELECT DISTINCT ON (lsn)
                       {', '.join('after.' + c for c in cols)},
                       changed_at, lsn, false
                FROM raw.supplier_feed
                WHERE op IN ('c', 'u')

                UNION ALL

                SELECT DISTINCT ON (lsn)
                       before.supplier_id,
                       NULL, NULL, NULL, NULL, NULL,
                       NULL, NULL, NULL, NULL,
                       changed_at, lsn, true
                FROM raw.supplier_feed
                WHERE op = 'd'
            ),
            ranged AS (
                SELECT *,
                       lead(valid_from) OVER (
                           PARTITION BY supplier_id
                           ORDER BY lsn
                       ) AS valid_to
                FROM versions
            )
            SELECT {', '.join(cols)}, valid_from, valid_to
            FROM ranged
            WHERE NOT is_delete
        """)

        overlaps = con.execute("""
            SELECT count(*)
            FROM raw.supplier_history a
            JOIN raw.supplier_history b USING (supplier_id)
            WHERE a.valid_from < b.valid_from
              AND coalesce(
                  a.valid_to,
                  TIMESTAMPTZ '9999-12-31 00:00:00+00'
              ) > b.valid_from
        """).fetchone()[0]

        n = con.execute("""
            SELECT count(*) FROM raw.supplier_history
        """).fetchone()[0]

    REPORT["tests"]["supplier_history_no_overlap"] = overlaps == 0

    print(f"Supplier history rows: {n}")
    print(f"Overlapping ranges: {overlaps}")

    return n


@step
def contract_gate(batch_file: str) -> bool:
    contract = G.load(
        LABS / "contracts" / "supplier_prices.odcs.yaml"
    )

    with Q.connect(DB) as con:
        con.execute(f"""
            CREATE OR REPLACE TABLE raw.november_batch AS
            SELECT * FROM read_json(
                '{Q.posix(Q.RAW / "supplier_api" / batch_file)}'
            )
        """)

        results = G.run(con, contract, "raw.november_batch")

    failed = [r["id"] for r in results if not r["passed"]]

    REPORT["tests"]["contract_" + batch_file] = not failed
    REPORT["contract_failed_checks"] = failed
    REPORT["contract_results"] = results

    print(f"Batch: {batch_file}")
    print(f"Total contract checks: {len(results)}")
    print(f"Failed checks: {failed}")
    print(f"Contract passed: {not failed}")

    return not failed

@step
def build_models() -> dict:
    with Q.connect(DB) as con:
        con.execute(G.NUM_MACRO)

        con.execute("""
            CREATE OR REPLACE TABLE raw.current_prices AS
            SELECT price_id, product_id, num(cost) AS cost,
                   currency, unit, valid_from, updated_at
            FROM (
                SELECT price_id, product_id, cost, currency,
                       unit, valid_from, updated_at
                FROM raw.supplier_prices

                UNION ALL

                SELECT price_id, product_id, cost, currency,
                       unit, valid_from, updated_at
                FROM raw.november_batch
            )
            QUALIFY row_number() OVER (
                PARTITION BY price_id
                ORDER BY CAST(updated_at AS TIMESTAMPTZ) DESC
            ) = 1
        """)

        con.execute("""
            CREATE OR REPLACE TABLE raw.supplier_history AS
            SELECT * REPLACE (
                CAST(valid_from AS VARCHAR) AS valid_from,
                CAST(valid_to AS VARCHAR) AS valid_to
            )
            FROM raw.supplier_history
        """)

        built = Q.build_models(con)

        tables = [
            "mart.dim_customer",
            "mart.dim_product",
            "mart.dim_supplier",
            "mart.fct_order_line",
            "mart.margin_monthly"
        ]

        counts = {
            t: con.execute(
                f"SELECT count(*) FROM {t}"
            ).fetchone()[0]
            for t in tables
        }

        print(f"Models built: {len(built)}")

        for table, count in counts.items():
            print(f"{table}: {count} rows")

        monthly = con.execute("""
            SELECT * FROM mart.margin_monthly
            ORDER BY month
        """).df()

        print(monthly.to_string(index=False))

    REPORT["models_built"] = built
    REPORT["monthly_margin"] = monthly.to_dict(orient="records")

    return counts


@step
def backfill(month: str) -> int:
    with Q.connect(DB) as con:
        before = {
            row[0]: row[1:]
            for row in con.execute(
                "SELECT * FROM mart.margin_monthly"
            ).fetchall()
        }

        if month not in before:
            raise ValueError(f"Unknown month: {month}")

        con.execute("BEGIN TRANSACTION")

        try:
            con.execute("""
                DELETE FROM mart.margin_monthly
                WHERE month = ?
            """, [month])

            con.execute("""
                INSERT INTO mart.margin_monthly
                SELECT
                    strftime(order_date, '%Y-%m') AS month,
                    round(sum(revenue), 2),
                    round(sum(cost), 2),
                    round(sum(revenue) - sum(cost), 2),
                    round(100 * (sum(revenue) - sum(cost))
                          / sum(revenue), 2)
                FROM mart.fct_order_line
                WHERE strftime(order_date, '%Y-%m') = ?
                GROUP BY 1
            """, [month])

            con.execute("COMMIT")

        except Exception:
            con.execute("ROLLBACK")
            raise

        after = {
            row[0]: row[1:]
            for row in con.execute(
                "SELECT * FROM mart.margin_monthly"
            ).fetchall()
        }

    unchanged = all(
        after.get(m) == values
        for m, values in before.items()
        if m != month
    )

    REPORT["backfill"] = {
        "month": month,
        "months_rebuilt": 1,
        "months_left_alone": len(after) - 1
    }

    REPORT["tests"]["backfill_rebuilds_one_month"] = (
        month in after
        and before.keys() == after.keys()
        and unchanged
    )

    print(f"Month rebuilt: {month}")
    print(f"Months left unchanged: {len(after) - 1}")

    return 1


@step
def run_tests() -> dict:
    fa = Q.reference("finance_answers")

    with Q.connect(DB) as con:

        def q(sql):
            return con.execute(sql).fetchone()[0]

        tests = {
            "fact_grain_unique": q("""
                SELECT count(*) - count(DISTINCT (order_id, line_no))
                FROM mart.fct_order_line
            """) == 0,

            "fact_row_count_correct": q("""
                SELECT count(*) FROM mart.fct_order_line
            """) == q("""
                SELECT count(*)
                FROM stg.order_lines l
                JOIN stg.orders o USING (order_id)
                WHERE o.status = 'confirmed'
            """),

            "fact_customer_known": q("""
                SELECT count(*)
                FROM mart.fct_order_line f
                LEFT JOIN mart.dim_customer c USING (customer_id)
                WHERE c.customer_id IS NULL
            """) == 0,

            "fact_product_known": q("""
                SELECT count(*)
                FROM mart.fct_order_line f
                LEFT JOIN mart.dim_product p USING (product_id)
                WHERE p.product_id IS NULL
            """) == 0,

            "fact_supplier_version_found": q("""
                SELECT count(*)
                FROM mart.fct_order_line f
                LEFT JOIN mart.dim_supplier s USING (supplier_key)
                WHERE s.supplier_key IS NULL
            """) == 0,

            "cost_valid": q("""
                SELECT count(*)
                FROM mart.fct_order_line
                WHERE cost IS NULL OR cost <= 0
            """) == 0,

            "freight_counted_once": abs(
                q("SELECT sum(freight) FROM mart.fct_order_line")
                - q("SELECT sum(freight_sar) FROM stg.shipments")
            ) < 1
        }

        base = """
            FROM mart.fct_order_line f
            JOIN mart.dim_customer c USING (customer_id)
            JOIN mart.dim_product p USING (product_id)
            LEFT JOIN mart.dim_supplier s USING (supplier_key)
        """

        metrics = """
            round(sum(revenue), 2) AS revenue,
            round(sum(cost), 2) AS cost,
            round(sum(revenue) - sum(cost), 2) AS margin,
            round(100 * (sum(revenue) - sum(cost))
                  / sum(revenue), 2) AS margin_pct
        """

        questions = {
            "q1_monthly": (
                "SELECT * FROM mart.margin_monthly ORDER BY month",
                ["month"]
            ),

            "q2_type_city": (
                f"""SELECT customer_type, city, {metrics}
                    {base} GROUP BY 1, 2 ORDER BY 1, 2""",
                ["customer_type", "city"]
            ),

            "q3_country_at_order": (
                f"""SELECT coalesce(s.country, 'Unknown') AS country,
                    {metrics}
                    {base} GROUP BY 1 ORDER BY 1""",
                ["country"]
            ),

            "q4_category_month": (
                f"""SELECT category,
                    strftime(order_date, '%Y-%m') AS month,
                    {metrics}
                    {base} GROUP BY 1, 2 ORDER BY 1, 2""",
                ["category", "month"]
            ),

            "q5_city_after_freight": (
                f"""SELECT city, {metrics},
                    round(sum(freight), 2) AS freight,
                    round(sum(revenue) - sum(cost) - sum(freight), 2)
                    AS margin_after_freight
                    {base} GROUP BY 1 ORDER BY 1""",
                ["city"]
            )
        }

        reconciliation = {}

        for name, (sql, keys) in questions.items():

            actual = con.execute(sql).df().to_dict(orient="records")
            expected = fa[name]

            actual_map = {
                tuple(row[k] for k in keys): row
                for row in actual
            }

            expected_map = {
                tuple(row[k] for k in keys): row
                for row in expected
            }

            same_groups = (
                actual_map.keys() == expected_map.keys()
                and len(actual_map) == len(actual)
                and len(expected_map) == len(expected)
            )

            differences = []
            rows = []

            for key in expected_map.keys() & actual_map.keys():

                a = actual_map[key]
                e = expected_map[key]

                diff = {
                    col: abs(float(a[col]) - float(e[col]))
                    for col in e
                    if col not in keys
                }

                differences.append(all(
                    value <= (0.01 + 1e-9 if col == "margin_pct" else 1)
                    for col, value in diff.items()
                ))

                rows.append({
                    "actual": a,
                    "reference": e,
                    "difference": diff
                })

            passed = same_groups and all(differences)

            tests[f"finance_{name}"] = passed

            reconciliation[name] = {
                "actual_groups": len(actual),
                "expected_groups": len(expected),
                "passed": passed,
                "rows": rows
            }

            print(f"{name}: {'PASS' if passed else 'FAIL'}")
            print(f"Groups: {len(actual)}/{len(expected)}")

    REPORT["tests"].update(tests)
    REPORT["finance_reconciliation"] = reconciliation

    return tests


@step
def write_iceberg() -> int:
    import pyarrow as pa
    import pyarrow.compute as pc
    import duckdb

    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.transforms import MonthTransform

    with Q.connect(DB) as con:
        mart = Q.mart_table(con)

    mart = mart.cast(
        pa.schema([
            pa.field(
                f.name,
                pa.float64() if pa.types.is_decimal(f.type) else f.type
            )
            for f in mart.schema
        ])
    )

    before_oct = mart.filter(
        pc.less(mart["month"], "2026-10")
    ).drop(["freight"])

    october = mart.filter(
        pc.equal(mart["month"], "2026-10")
    )

    wh = OUT / "iceberg"
    wh.mkdir(parents=True, exist_ok=True)

    catalog = SqlCatalog(
        "qafila",
        uri=f"sqlite:///{Q.posix(wh)}/catalog.db",
        warehouse=Q.posix(wh)
    )

    catalog.create_namespace_if_not_exists("mart")

    if catalog.table_exists("mart.margin_lines"):
        catalog.drop_table("mart.margin_lines")

    table = catalog.create_table(
        "mart.margin_lines",
        schema=before_oct.schema
    )

    with table.update_spec() as spec:
        spec.add_field(
            "order_date",
            MonthTransform(),
            "order_month"
        )

    table.append(before_oct)

    first_snapshot = table.current_snapshot().snapshot_id

    old_files = set(
        table.inspect.files().to_pandas().file_path
    )

    with table.update_schema() as update:
        update.union_by_name(october.schema)

    table.append(october)

    schema_evolution_snapshot = table.current_snapshot().snapshot_id

    schema_evolution_files = set(
        table.inspect.files().to_pandas().file_path
    )

    old_files_preserved = old_files <= schema_evolution_files

    historical = mart.filter(
        pc.less(mart["month"], "2026-10")
    )

    table.overwrite(
        historical,
        overwrite_filter="order_date < '2026-10-01'"
    )

    second_snapshot = table.current_snapshot().snapshot_id

    current_files = set(
        table.inspect.files().to_pandas().file_path
    )

    metadata = table.metadata_location.split("://", 1)[-1]

    if len(metadata) > 2 and metadata[0] == "/" and metadata[2] == ":":
        metadata = metadata[1:]

    with duckdb.connect() as duck:
        duck.execute("INSTALL iceberg")
        duck.execute("LOAD iceberg")

        def monthly(engine, snapshot_id):
            if engine == "pyiceberg":
                t = table.scan(
                    snapshot_id=snapshot_id
                ).to_arrow()

                return duck.sql("""
                    SELECT month,
                           round(sum(revenue), 2),
                           round(sum(cost), 2),
                           round(sum(margin), 2)
                    FROM t
                    GROUP BY 1 ORDER BY 1
                """).fetchall()

            return duck.execute(f"""
                SELECT month,
                       round(sum(revenue), 2),
                       round(sum(cost), 2),
                       round(sum(margin), 2)
                FROM iceberg_scan(
                    '{metadata}',
                    snapshot_from_id = {snapshot_id}
                )
                GROUP BY 1 ORDER BY 1
            """).fetchall()

        py_first = monthly("pyiceberg", first_snapshot)
        py_current = monthly("pyiceberg", second_snapshot)

        duck_first = monthly("duckdb", first_snapshot)
        duck_current = monthly("duckdb", second_snapshot)

    n = table.scan().to_arrow().num_rows

    ref = {
        r["month"]: r["margin"]
        for r in Q.reference("finance_answers")["q1_monthly"]
    }

    tests = {
        "iceberg_rows_equal_mart": n == mart.num_rows,

        "iceberg_schema_evolved":
            "freight" in table.schema().column_names,

        "iceberg_old_files_unchanged":
            old_files_preserved,

        "iceberg_current_engines_agree":
            py_current == duck_current,

        "iceberg_first_engines_agree":
            py_first == duck_first,

        "iceberg_time_travel":
            len(py_first) == 2 and len(py_current) == 3,

        "iceberg_finance_match":
            {r[0] for r in duck_current} == set(ref)
            and all(
                abs(float(margin) - ref[month]) < 1
                for month, revenue, cost, margin in duck_current
            )
    }

    current = table.scan().to_arrow()

    tests["iceberg_freight_complete"] = (
        current["freight"].null_count == 0
    )

    tests["iceberg_freight_matches_mart"] = abs(
        float(pc.sum(current["freight"]).as_py())
        - float(pc.sum(mart["freight"]).as_py())
    ) < 1

    REPORT["tests"].update(tests)

    REPORT["iceberg"] = {
        "rows": n,
        "partition": "month(order_date)",
        "first_snapshot": first_snapshot,
        "second_snapshot": second_snapshot,
        "first_snapshot_rows": before_oct.num_rows,
        "current_snapshot_rows": n,
        "pyiceberg_first": py_first,
        "pyiceberg_current": py_current,
        "duckdb_first": duck_first,
        "duckdb_current": duck_current,
        "old_files_unchanged": old_files_preserved
    }

    print(f"Iceberg rows: {n}")
    print(f"First snapshot: {first_snapshot}")
    print(f"Second snapshot: {second_snapshot}")
    print(f"First snapshot months: {len(py_first)}")
    print(f"Current snapshot months: {len(py_current)}")
    print(f"Both engines agree: {py_current == duck_current}")
    print(f"Old files unchanged: {old_files_preserved}")

    return n


@step
def govern() -> dict:
    import duckdb

    analyst = OUT / "analyst.duckdb"

    register = {
        "customers.customer_id": ("Restricted", False, "Links to customer transactions"),
        "customers.name": ("Public", False, "Business trading name"),
        "customers.customer_type": ("Public", False, "Business category"),
        "customers.city": ("Public", False, "Geographical information"),
        "customers.contact_name": ("Restricted", True, "Identifies a person"),
        "customers.mobile": ("Restricted", True, "Personal contact number"),
        "customers.email": ("Restricted", True, "Personal email address"),
        "customers.cr_number": ("Restricted", False, "Linked to internal credit records"),
        "customers.credit_limit_sar": ("Restricted", False, "Private financial information"),
        "customers.created_at": ("Restricted", False, "Internal account history"),

        "suppliers.supplier_id": ("Restricted", False, "Links to supplier records"),
        "suppliers.name_en": ("Public", False, "Registered business name"),
        "suppliers.name_ar": ("Public", False, "Registered business name"),
        "suppliers.country": ("Public", False, "Business location"),
        "suppliers.currency": ("Public", False, "Business currency"),
        "suppliers.payment_terms_days": ("Restricted", False, "Commercial agreement"),
        "suppliers.contact_name": ("Restricted", True, "Identifies a person"),
        "suppliers.contact_email": ("Public", False, "General company contact address"),
        "suppliers.iban": ("Restricted", False, "Company banking information"),
        "suppliers.contract_ref": ("Restricted", False, "Internal contract identifier")
    }

    needed = ["customer_id", "customer_type", "city"]

    personal_fields = {
        field for field, value in register.items()
        if value[1]
    }

    analyst.unlink(missing_ok=True)

    with Q.connect(DB) as con:

        customer_cols = con.table("raw.customers").columns

        supplier_cols = con.execute(f"""
            SELECT *
            FROM read_csv(
                '{Q.posix(Q.RAW / "suppliers" / "suppliers_2026-10-31.csv")}'
            )
            LIMIT 0
        """).df().columns.tolist()

        fields = (
            {f"customers.{c}" for c in customer_cols}
            | {f"suppliers.{c}" for c in supplier_cols}
        )

        con.execute("""
            CREATE OR REPLACE TABLE mart.dim_customer_min AS
            SELECT customer_id, customer_type, city
            FROM raw.customers
            WHERE customer_id <> 'Unknown'

            UNION ALL

            SELECT 'Unknown', 'Unknown', 'Unknown'
        """)

        min_cols = con.table("mart.dim_customer_min").columns

        con.execute(
            f"ATTACH '{Q.posix(analyst)}' AS analyst"
        )

        con.execute(r"""
            CREATE TABLE analyst.customers AS
            SELECT customer_id, name, customer_type, city,

                regexp_replace(
                    contact_name, '(\w)\w*', '\1.', 'g'
                ) AS contact_name,

                left(mobile, 4)
                || repeat('*', greatest(length(mobile) - 6, 0))
                || right(mobile, 2) AS mobile,

                regexp_replace(
                    email, '^[^@]+', '***'
                ) AS email

            FROM raw.customers
        """)

        con.execute("""
            CREATE TABLE analyst.margin_lines AS
            SELECT
                f.order_id,
                f.line_no,
                f.order_date,
                c.customer_type,
                c.city,
                p.category,
                f.qty_pieces,
                f.revenue,
                f.cost,
                f.freight

            FROM mart.fct_order_line f

            JOIN mart.dim_customer_min c
                USING (customer_id)

            JOIN mart.dim_product p
                USING (product_id)
        """)

        con.execute("DETACH analyst")

    with duckdb.connect(str(analyst), read_only=True) as a:

        values = [
            str(v)
            for t in ("customers", "margin_lines")
            for row in a.execute(f"SELECT * FROM {t}").fetchall()
            for v in row
            if v is not None
        ]

        try:
            a.execute("SELECT * FROM raw.customers").fetchall()
            raw_hidden = False
        except duckdb.Error:
            raw_hidden = True

        analyst_cols = set(a.table("customers").columns)
        margin_cols = set(a.table("margin_lines").columns)

        city_results = a.execute("""
            SELECT city,
                   round(sum(revenue) - sum(cost) - sum(freight), 2)
                   AS margin_after_freight
            FROM margin_lines
            GROUP BY city
            ORDER BY city
        """).fetchall()

    actual = {
        city: float(margin)
        for city, margin in city_results
    }

    expected = {
        r["city"]: float(r["margin_after_freight"])
        for r in Q.reference("finance_answers")["q5_city_after_freight"]
    }

    forbidden = {
        "cr_number", "credit_limit_sar",
        "iban", "contract_ref"
    }

    tests = {
        "classification_all_fields":
            set(register) == fields,

        "classification_valid_levels":
            all(
                v[0] in {"Public", "Restricted", "Secret", "Top Secret"}
                for v in register.values()
            ),

        "personal_fields_not_public":
            all(v[0] != "Public" for v in register.values() if v[1]),

        "minimisation_no_personal_fields":
            set(min_cols) == set(needed)
            and not any(
                f"customers.{c}" in personal_fields
                for c in min_cols
            ),

        "analyst_cannot_read_raw":
            raw_hidden,

        "analyst_sees_no_mobile":
            not any(
                re.search(r"\+9665\d{8}", v)
                for v in values
            ),

        "analyst_sees_no_email":
            not any(
                re.search(r"[A-Za-z0-9._-]+@[A-Za-z0-9.-]+", v)
                for v in values
            ),

        "analyst_sensitive_columns_removed":
            not bool(forbidden & analyst_cols)
            and not bool(
                {"contact_name", "mobile", "email"} & margin_cols
            ),

        "analyst_finance_q5_match":
            actual.keys() == expected.keys()
            and all(
                abs(actual[city] - expected[city]) < 1
                for city in expected
            )
    }

    classification = [
        {
            "field": field,
            "level": value[0],
            "personal": value[1],
            "reason": value[2]
        }
        for field, value in register.items()
    ]

    evidence = LABS / "capstone" / "evidence"
    evidence.mkdir(parents=True, exist_ok=True)

    (evidence / "classification_register.json").write_text(
        json.dumps(classification, indent=2),
        encoding="utf-8"
    )

    REPORT["tests"].update(tests)

    REPORT["governance"] = {
        "classified_fields": len(register),
        "personal_fields": len(personal_fields),
        "kept_customer_columns": needed,
        "dropped_customer_columns": [
            c for c in customer_cols if c not in needed
        ],
        "classification_register": classification,
        "analyst_margin_by_city": actual,
        "finance_reference": expected,
        "access_tests": tests
    }

    print(f"Classified fields: {len(register)}")
    print(f"Personal fields: {len(personal_fields)}")
    print(f"Customer columns retained: {len(needed)}")
    print(f"Governance tests passed: {sum(tests.values())}/{len(tests)}")

    return tests


def report():
    with Q.connect(DB) as con:
        for (schema, table) in con.execute("SELECT table_schema, table_name FROM information_schema.tables "
                                            "WHERE table_schema IN ('raw', 'stg', 'mart') ORDER BY 1, 2").fetchall():
            REPORT["row_counts"][f"{schema}.{table}"] = con.execute(f"SELECT count(*) FROM {schema}.{table}").fetchall()[0][0]
    (OUT / "run_report.json").write_text(json.dumps(REPORT, indent=1, default=str), encoding="utf-8")
    passed = sum(1 for v in REPORT["tests"].values() if v)
    print(f"\n{passed} of {len(REPORT['tests'])} tests passed; report: {(OUT / 'run_report.json').relative_to(LABS).as_posix()}")
    for k, v in REPORT["tests"].items():
        print(("PASS " if v else "FAIL ") + k)
    return REPORT


def main(batch: str = "fixed", backfill_month: str | None = None) -> dict:
    t = time.perf_counter()

    if backfill_month:
        if batch == "broken":
            raise ValueError("Backfill requires a valid batch")

        if not DB.exists():
            raise RuntimeError("Run the fixed pipeline first")

        backfill(backfill_month)
        run_tests()

        REPORT["mart_refreshed"] = True
        REPORT["refresh_scope"] = "monthly_backfill"
        REPORT["total_seconds"] = round(time.perf_counter() - t, 2)

        return report()

    land_raw()
    ingest_supplier_api()
    ingest_supplier_changes()
    ok = contract_gate("batch_2026-11-01.jsonl" if batch == "broken" else "batch_2026-11-01_fixed.jsonl")
    if ok is False:
        print("contract failed:", REPORT.get("contract_failed_checks"), "- the mart is not refreshed")
        REPORT["mart_refreshed"] = False
    else:
        build_models()
        if backfill_month:
            backfill(backfill_month)
        run_tests()
        write_iceberg()
        govern()
        REPORT["mart_refreshed"] = True
    REPORT["total_seconds"] = round(time.perf_counter() - t, 2)
    return report()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--batch", choices=["fixed", "broken"], default="fixed")
    p.add_argument("--backfill", metavar="YYYY-MM", help="after a fix: rebuild this month of the monthly mart only")
    args = p.parse_args()
    main(args.batch, args.backfill)
