# Qafila Trading - Margin Mart

> An end-to-end data engineering pipeline that provides Qafila Trading's finance team with accurate margin reporting using order data, supplier prices, shipment records, and historical supplier information.

[Modern Data Engineering - SDAIA Academy](https://github.com/sdaiaacademy/data-engineering/)

**Author:** Ahmed Saeed AlAmri

**Engine and tools:** Python, DuckDB, SQL, Requests, Pandas, PyArrow, and PyIceberg, chosen because they provide efficient data ingestion, analytical processing, data validation, historical tracking, and Iceberg table management.

## How to run

From the repository root:

```bash
cd labs
uv sync

uv run python capstone/pipeline.py
uv run python capstone/pipeline.py --batch broken
uv run python capstone/pipeline.py --backfill 2026-10
```

The pipeline uses the supplied synthetic dataset and a simulated supplier API. No external API keys are required.

The project was successfully tested in Google Colab. Fresh-clone verification remains pending. The DuckDB Iceberg extension may require an initial download.

### Tested environment

| Library | Version |
|---|---|
| Python | 3.13.18 |
| DuckDB | 1.3.2 |
| Pandas | 2.2.3 |
| PyArrow | 23.0.1 |
| PyIceberg | 0.12.0 |
| PyIceberg Core | 0.10.1 |
| PyYAML | 6.0.3 |
| Requests | 2.32.4 |
| SQLAlchemy | 2.1.9 |

The complete environment information is available in [environment.txt](evidence/environment.txt).

## Results of the last run

| Table | Rows |
|---|---:|
| Fact order line | 17,665 |
| Customer dimension | 240 |
| Product dimension | 58 |
| Supplier dimension | 52 |
| Monthly margin | 3 |
| Supplier price versions | 127 |
| Current supplier prices | 102 |
| Supplier history | 52 |
| Iceberg margin lines | 17,665 |

| Test | Result |
|---|---|
| Fixed pipeline | 33/33 PASS |
| Broken batch | Successfully blocked |
| Monthly backfill | 13/13 PASS |
| API rerun adds nothing | PASS |
| Supplier history has no overlaps | PASS |
| Fact grain is unique | PASS |
| Fact row count is correct | PASS |
| Customer relationship | PASS |
| Product relationship | PASS |
| Historical supplier relationship | PASS |
| Cost validity | PASS |
| Freight counted once | PASS |
| Finance reconciliation | 5/5 PASS |
| Iceberg schema evolution | PASS |
| Iceberg time travel | PASS |
| Iceberg cross-engine reconciliation | PASS |
| Iceberg historical freight completeness | PASS |
| Iceberg freight matches the mart | PASS |
| Governance tests | 9/9 PASS |

### Execution time

The following execution times were recorded during the final broken-batch test and backfill test.

| Step | Seconds |
|---|---:|
| Land raw data | 1.04 |
| Supplier API ingestion | 1.39 |
| Supplier change ingestion | 0.23 |
| Contract gate | 0.15 |
| Backfill finance and integrity tests | 0.12 |

The complete execution times for the successful pipeline, including model building, Iceberg, and governance, are recorded in [final_fixed_report.json](evidence/final_fixed_report.json).

### Finance's five questions

| Question | Actual groups | Reference groups | Group difference | Result |
|---|---:|---:|---:|---|
| Q1: Monthly margin | 3 | 3 | 0 | PASS |
| Q2: Margin by customer type and city | 13 | 13 | 0 | PASS |
| Q3: Margin by supplier country at order date | 5 | 5 | 0 | PASS |
| Q4: Margin by product category and month | 18 | 18 | 0 | PASS |
| Q5: City margin after freight | 4 | 4 | 0 | PASS |

All five finance questions matched the reference answers within the defined reconciliation tolerances.

- Monetary amounts: maximum difference of SAR 1.
- Margin percentages: maximum difference of 0.01 percentage points.

The actual financial values, reference answers, and numerical differences for every group are recorded under `finance_reconciliation` in [final_fixed_report.json](evidence/final_fixed_report.json).

## Model

- **Grain of the fact:** One row per confirmed order line, identified by `order_id` and `line_no`. This grain allows product-level margin analysis and accurate freight allocation. An order-level grain would prevent detailed profitability analysis by product category.

- **Dimensions:** The model includes customer, product, and supplier dimensions. The supplier dimension uses Slowly Changing Dimension Type 2 to preserve historical supplier information and identify the correct supplier version at the time of an order.

- **Freight:** Freight is allocated to individual order lines proportionally according to each line's contribution to the total order revenue. A reconciliation test confirms that the allocated freight matches the original shipment freight within SAR 1.

- **Cost:** Supplier prices are normalised into SAR per piece. Currency conversion and carton-to-piece conversion are applied before matching each order line with the supplier price valid on its order date.

### Architecture

```text
Raw Sources
    |
    v
Incremental Supplier API Ingestion
    |
    v
Supplier CDC and SCD Type 2
    |
    v
Data Contract Gate
    |
    v
Staging and Data Normalisation
    |
    v
Star Schema and Margin Mart
    |
    v
Finance and Integrity Tests
    |
    v
Apache Iceberg
    |
    v
Data Governance
```

## Ingestion and history

The supplier API is ingested incrementally using pagination and a stored update cursor.

The primary key consists of:

```text
(price_id, updated_at)
```

The latest successful update cursor is stored in `raw._load_state`.

New records are inserted using `INSERT OR IGNORE` to prevent duplicate versions. Data insertion and cursor updates are committed within the same database transaction.

The API ingestion supports retries for:

- HTTP 429 rate limiting.
- HTTP 503 service unavailable.
- Connection errors.
- Request timeouts.

The pipeline stores 127 supplier price versions. Re-running the ingestion without new data inserts zero additional records.

The supplier change feed uses log sequence numbers (LSN) to process changes in the correct order.

Insert and update events create historical versions. Delete events close the previous active version without retaining the deletion event as an active supplier record.

The `LEAD()` window function determines the end of each historical validity period.

Late events present in the supplied change feed are processed according to their LSN rather than their arrival order when the history is rebuilt.

The resulting supplier history contains 52 records with zero overlapping validity ranges.

## Contract and tests

The supplier price contract is defined in:

```text
contracts/supplier_prices.odcs.yaml
```

The contract contains 15 validation checks designed to prevent invalid supplier price records from reaching downstream models.

The contract validates required fields, data structure, and supplier price quality.

The supplier data owner should maintain the source contract, while the data engineering team is responsible for implementing and enforcing its validation rules.

The broken November batch failed the following checks:

```text
cost_present
cost_positive_number
```

When a contract check fails, the pipeline stops the downstream refresh and preserves the previously validated mart.

The analytical mart is tested for:

- Unique order-line grain to prevent duplicates.
- Correct row counts to prevent missing or extra records.
- Valid customer relationships.
- Valid product relationships.
- Valid historical supplier relationships.
- Positive and non-null costs.
- Correct freight allocation.
- Reconciliation with all five finance reference answers.

The final successful pipeline passed all 33 tests.

## Orchestration and recovery

The pipeline uses sequential Python functions to orchestrate ingestion, validation, transformation, testing, Iceberg storage, and governance.

Each step records its execution status and duration in a structured JSON report.

The contract gate prevents downstream processing when the supplier batch fails validation.

### Broken batch

The broken batch produced the following result:

```text
Total contract checks: 15
Failed checks: ['cost_present', 'cost_positive_number']
Contract passed: False
The mart is not refreshed
```

The two failed contract checks were expected. The rejection of the invalid batch demonstrates that the contract gate works correctly.

The mart protection evidence is available in:

- [mart_before.txt](evidence/mart_before.txt)
- [mart_after.txt](evidence/mart_after.txt)

### Backfill

The backfill command rebuilds the monthly margin for October 2026 from the existing validated fact table.

```bash
uv run python capstone/pipeline.py --backfill 2026-10
```

The backfill updates only the selected month using a database transaction.

August and September remain unchanged.

The final backfill passed all 13 tests, including the test confirming that only the requested month was rebuilt.

## Table format

Apache Iceberg is used as the analytical table format.

The table is partitioned by month using:

```text
month(order_date)
```

The implementation demonstrates schema evolution, snapshot-based time travel, monthly partitioning, and cross-engine reconciliation.

The initial snapshot contains August and September data without the freight column.

The freight column is added through schema evolution before October data is appended. Existing data files are preserved during the schema evolution step.

A targeted historical overwrite then restores the freight values for August and September.

The final Iceberg table contains 17,665 order lines with complete freight values.

Two independent engines are used:

- PyIceberg.
- DuckDB with the Iceberg extension.

Both engines query the earlier and current snapshots and produce matching monthly financial results.

The earlier snapshot contains two months, while the current snapshot contains three months.

Snapshot identifiers, reconciliation results, and row counts are recorded in [final_fixed_report.json](evidence/final_fixed_report.json).

## Governance

| Field | Level | Personal? | Why | Analyst sees |
|---|---|---|---|---|
| customers.customer_id | Restricted | No | Transaction identifier | Original |
| customers.name | Public | No | Business trading name | Original |
| customers.customer_type | Public | No | Business category | Original |
| customers.city | Public | No | Geographical information | Original |
| customers.contact_name | Restricted | Yes | Identifies a person | Initials |
| customers.mobile | Restricted | Yes | Personal contact number | Masked |
| customers.email | Restricted | Yes | Personal email address | Masked |
| customers.cr_number | Restricted | No | Internal credit identifier | Hidden |
| customers.credit_limit_sar | Restricted | No | Financial information | Hidden |
| customers.created_at | Restricted | No | Internal account history | Hidden |
| suppliers.supplier_id | Restricted | No | Supplier identifier | Hidden |
| suppliers.name_en | Public | No | Registered business name | Hidden |
| suppliers.name_ar | Public | No | Registered business name | Hidden |
| suppliers.country | Public | No | Business location | Hidden |
| suppliers.currency | Public | No | Business currency | Hidden |
| suppliers.payment_terms_days | Restricted | No | Commercial agreement | Hidden |
| suppliers.contact_name | Restricted | Yes | Identifies a person | Hidden |
| suppliers.contact_email | Public | No | General company contact address | Hidden |
| suppliers.iban | Restricted | No | Company banking information | Hidden |
| suppliers.contract_ref | Restricted | No | Internal contract information | Hidden |

### Data minimisation

The minimised customer dimension contains only the three attributes required for financial analysis:

- customer_id
- customer_type
- city

Personal contact information and unnecessary financial attributes are excluded from the minimised analytical dimension.

### Data masking

Customer contact names are reduced to initials.

Mobile numbers are partially masked, and email usernames are replaced with asterisks.

Sensitive financial information and supplier banking details are not exposed to the analyst.

### Access tests

The analyst receives a separate DuckDB database without access to the raw schema through that database connection.

The following governance tests were performed:

| Test | Result |
|---|---|
| All fields classified | PASS |
| Valid classification levels | PASS |
| Personal fields are not public | PASS |
| Minimisation removes personal fields | PASS |
| Analyst cannot read raw schema | PASS |
| Analyst cannot see full mobile numbers | PASS |
| Analyst cannot see full email addresses | PASS |
| Sensitive columns removed | PASS |
| Analyst finance Q5 reconciliation | PASS |

All nine governance tests passed.

The complete classification register is available in [classification_register.json](evidence/classification_register.json).

## Evidence

| Evidence | File |
|---|---|
| Final successful pipeline report | [final_fixed_report.json](evidence/final_fixed_report.json) |
| Final successful pipeline log | [iceberg_final.log](evidence/iceberg_final.log) |
| Broken batch report | [final_broken_report.json](evidence/final_broken_report.json) |
| Broken batch log | [final_broken.log](evidence/final_broken.log) |
| Backfill report | [final_backfill_report.json](evidence/final_backfill_report.json) |
| Backfill log | [final_backfill.log](evidence/final_backfill.log) |
| API integration log | [api_integration.log](evidence/api_integration.log) |
| Classification register | [classification_register.json](evidence/classification_register.json) |
| Mart before broken batch | [mart_before.txt](evidence/mart_before.txt) |
| Mart after broken batch | [mart_after.txt](evidence/mart_after.txt) |
| Tested environment | [environment.txt](evidence/environment.txt) |
| Starter pipeline | [starter_run.log](evidence/starter_run.log) |
| Model development | [step4_models.log](evidence/step4_models.log) |
| Finance testing | [step6_tests.log](evidence/step6_tests.log) |
| Iceberg development | [step7_iceberg.log](evidence/step7_iceberg.log) |
| Governance development | [step8_governance.log](evidence/step8_governance.log) |

The evidence directory also contains intermediate reports and timestamped execution logs documenting the development and testing process.

## AI assistance

ChatGPT helped me understand the project requirements and pipeline steps and provided assistance with Python and SQL code, debugging, and terminal commands.

I executed the pipeline in Google Colab, reviewed the outputs, corrected errors, and verified the test results.

The implementation builds on the supplied course starter and reference approaches.

## Limitations

- The project uses synthetic data and a simulated supplier API.
- The pipeline uses sequential Python functions instead of a production scheduling platform.
- The backfill rebuilds the selected monthly aggregate from an existing validated fact table rather than reprocessing all affected upstream records.
- Currency conversion uses fixed exchange rates from the course dataset.
- Supplier history is rebuilt from the supplied change feed rather than maintained through a production streaming CDC system.
- The analyst database provides local data isolation rather than enterprise identity-based access control.
- Iceberg tables are recreated during full pipeline runs. A production implementation should preserve catalog history across executions.
- Mart quality test failures are reported, but a production implementation should enforce a blocking publication gate for all failed quality checks.
- The DuckDB Iceberg extension may require an initial download.
- The tested DuckDB version is 1.3.2, while pyproject.toml specifies version 1.4 or later.
- Compatibility with the locked dependencies and fresh-clone reproducibility remain to be verified.
- Production deployment would require automated scheduling, monitoring, alerting, secure credential management, durable storage, and stronger access controls.
