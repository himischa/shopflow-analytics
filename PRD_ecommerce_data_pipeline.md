# PRD: End-to-End E-Commerce Data Pipeline & Analytics Project

**Type:** Portfolio project (Data Engineering + Data Analysis)
**Working title:** `shopflow-analytics`
**Estimated effort:** 4-6 weeks part-time
**Status:** Draft v1

---

## 1. Overview

### 1.1 What you're building
A pipeline that takes messy raw e-commerce data (orders, customers, products, payments, web events), cleans and models it into a warehouse, and answers real business questions with SQL and a written insights report.

### 1.2 Why this project
- Covers the full flow recruiters look for: **ingest -> clean -> model -> test -> orchestrate -> analyze**
- E-commerce data is easy to explain in an interview (everyone understands orders and customers)
- You control the "mess", so you can deliberately show how you handle bad data
- Every phase produces something you can link in a README or CV

### 1.3 Goals
- Build a reproducible pipeline that runs with one command
- Model data into a star schema (facts and dimensions)
- Add automated data quality tests
- Produce an analysis answering at least 6 business questions
- Document everything well enough that a stranger can run it

### 1.4 Non-goals (for v1)
- No dashboards or charts (add later if you want, see Stretch Goals)
- No real-time streaming
- No paid cloud services (everything runs locally or on free tiers)
- No ML models

---

## 2. Target Audience (who you're showing this to)

- **Hiring managers / recruiters:** skim the README, want to see a clear architecture and results
- **Senior engineers:** read the code, check tests, SQL quality, and project structure
- **Analysts:** read the insights report and check that your numbers make sense

---

## 3. Tech Stack

| Layer | Tool | Why |
|---|---|---|
| Language | Python 3.11+ | Standard for ingestion and scripting |
| Warehouse | DuckDB (local) or PostgreSQL | Free, fast, easy to run anywhere |
| Transformation | dbt-core (with `dbt-duckdb` or `dbt-postgres`) | Industry standard for SQL modeling and tests |
| Orchestration | Prefect or Apache Airflow (pick one) | Shows scheduling and dependency handling |
| Data generation | Faker + pandas | Create realistic raw data |
| Containerization | Docker + docker-compose | One-command setup |
| CI | GitHub Actions | Runs tests on every push |
| Docs | Markdown + dbt docs | Lineage and column descriptions |

**Tip:** if you're short on time, DuckDB + dbt + Prefect is the lightest combo.

---

## 4. Architecture (text version)

```
[Data generator]  ->  raw CSV/JSON files  (data/raw/)
        |
        v
[Ingestion (Python)]  ->  schema: raw        (as-is, append-only)
        |
        v
[dbt staging models]  ->  schema: staging    (cleaned, typed, deduped)
        |
        v
[dbt mart models]     ->  schema: marts      (star schema: facts + dims)
        |
        v
[SQL analysis + report]  ->  docs/insights.md
```

**Layer rules**
- `raw`: never modified, exactly what came in
- `staging`: one model per source table, only cleaning (rename, cast, dedupe, standardize)
- `marts`: business logic lives here (joins, aggregations, metrics)

---

## 5. Sample Datasets

These are small examples to show the **shape and the deliberate mess**. Your generator script should produce thousands to hundreds of thousands of rows following the same patterns.

### 5.1 `customers.csv`

```csv
customer_id,full_name,email,phone,city,province,signup_date,marketing_opt_in
C001,Budi Santoso,budi.santoso@mail.com,081234567890,Surabaya,Jawa Timur,2024-01-15,true
C002,Siti Rahma,SITI.RAHMA@MAIL.COM,+6281298765432,Bandung,Jawa Barat,2024-02-03,false
C003,Andi Pratama,andi.p@mail.com,,Makassar,Sulawesi Selatan,2024-02-20,true
C004,budi santoso,budi.santoso@mail.com,081234567890,Surabaya,Jawa Timur,2024-01-15,true
C005,Dewi Lestari,dewi.l@mail,081377788899,Jakarta,DKI Jakarta,15/03/2024,yes
C006,Rizky Hakim,rizky.h@mail.com,085611122233,Mataram,NTB,2024-04-01,false
```

**Deliberate issues**
- `C004` is a duplicate of `C001` (different casing)
- Inconsistent email casing (`C002`)
- Missing phone (`C003`)
- Invalid email (`C005`, no `.com`)
- Mixed date format (`C005`: `15/03/2024`)
- Boolean as `yes`/`true`/`false` (`C005`)
- Province abbreviation vs full name (`C006`: `NTB`)

### 5.2 `products.csv`

```csv
product_id,product_name,category,sub_category,unit_price_idr,cost_idr,is_active
P100,Wireless Mouse M200,Electronics,Accessories,150000,90000,true
P101,Mechanical Keyboard K87,Electronics,Accessories,650000,420000,true
P102,Cotton T-Shirt Basic,Fashion,Tops,75000,30000,true
P103,Running Shoes Z1,Fashion,Footwear,450000,250000,true
P104,Stainless Water Bottle,Home,Kitchen,95000,40000,true
P105,Old USB Hub,Electronics,Accessories,-1,50000,false
```

**Deliberate issues**
- `P105` has a negative price (`-1`) as a placeholder, and is inactive

### 5.3 `orders.csv`

```csv
order_id,customer_id,order_timestamp,order_status,shipping_city,shipping_fee_idr,coupon_code
O5001,C001,2024-05-01 10:23:11,delivered,Surabaya,15000,WELCOME10
O5002,C002,2024-05-01 14:05:42,delivered,Bandung,20000,
O5003,C003,2024-05-02 09:12:00,cancelled,Makassar,25000,
O5004,C001,2024-05-03 18:45:30,delivered,Surabaya,15000,
O5005,C999,2024-05-04 11:00:00,delivered,Jakarta,18000,FREESHIP
O5006,C006,2024-05-05 20:30:15,shipped,Mataram,30000,
O5006,C006,2024-05-05 20:30:15,shipped,Mataram,30000,
O5007,C002,2024-05-06 08:10:00,returned,Bandung,20000,
```

**Deliberate issues**
- `O5005` references a customer that doesn't exist (`C999`, orphan record)
- `O5006` appears twice (exact duplicate)
- Statuses to normalize: `delivered`, `cancelled`, `shipped`, `returned`

### 5.4 `order_items.csv`

```csv
order_id,line_number,product_id,quantity,unit_price_idr,discount_idr
O5001,1,P100,1,150000,15000
O5001,2,P104,2,95000,0
O5002,1,P102,3,75000,0
O5003,1,P103,1,450000,0
O5004,1,P101,1,650000,0
O5005,1,P104,1,95000,0
O5006,1,P100,2,150000,0
O5007,1,P102,1,75000,0
O5007,2,P101,1,650000,50000
```

### 5.5 `payments.json`

```json
[
  {"payment_id": "PAY9001", "order_id": "O5001", "method": "gopay", "amount_idr": 280000, "status": "paid", "paid_at": "2024-05-01T10:25:00+07:00"},
  {"payment_id": "PAY9002", "order_id": "O5002", "method": "bank_transfer", "amount_idr": 245000, "status": "paid", "paid_at": "2024-05-01T14:30:00+07:00"},
  {"payment_id": "PAY9003", "order_id": "O5003", "method": "credit_card", "amount_idr": 475000, "status": "refunded", "paid_at": "2024-05-02T09:15:00+07:00"},
  {"payment_id": "PAY9004", "order_id": "O5004", "method": "GOPAY", "amount_idr": 665000, "status": "paid", "paid_at": "2024-05-03T18:50:00+07:00"},
  {"payment_id": "PAY9005", "order_id": "O5007", "method": "bank_transfer", "amount_idr": 695000, "status": "refunded", "paid_at": "2024-05-06T08:20:00+07:00"}
]
```

**Deliberate issues**
- `method` casing inconsistent (`gopay` vs `GOPAY`)
- Orders `O5005` and `O5006` have no payment row (missing data)
- Amount should reconcile with order items + shipping - discounts (a test later)

### 5.6 `web_events.jsonl` (one JSON object per line)

```json
{"event_id":"E1","session_id":"S1","customer_id":"C001","event_type":"page_view","page":"/products/P100","ts":"2024-05-01T10:10:02Z","device":"mobile","utm_source":"instagram"}
{"event_id":"E2","session_id":"S1","customer_id":"C001","event_type":"add_to_cart","page":"/products/P100","ts":"2024-05-01T10:12:40Z","device":"mobile","utm_source":"instagram"}
{"event_id":"E3","session_id":"S1","customer_id":"C001","event_type":"purchase","page":"/checkout","ts":"2024-05-01T10:23:11Z","device":"mobile","utm_source":"instagram"}
{"event_id":"E4","session_id":"S2","customer_id":null,"event_type":"page_view","page":"/","ts":"2024-05-01T11:00:00Z","device":"desktop","utm_source":"google"}
{"event_id":"E5","session_id":"S2","customer_id":null,"event_type":"page_view","page":"/products/P101","ts":"2024-05-01T11:02:30Z","device":"desktop","utm_source":"google"}
```

**Notes**
- Anonymous sessions have `customer_id = null` (realistic, handle in joins)
- Timestamps are UTC here but order timestamps are local time (a timezone trap to resolve in staging)

---

## 6. Target Data Model (Star Schema)

### 6.1 Dimensions
- `dim_customer` - one row per unique real customer (deduped), with `first_order_date`, `city`, `province`
- `dim_product` - one row per product, with `margin_idr`, `margin_pct`
- `dim_date` - calendar table (date, day_of_week, week, month, quarter, year, is_weekend)
- `dim_payment_method` - normalized payment methods

### 6.2 Facts
- `fct_orders` - one row per order (revenue, shipping, discount, status, payment status)
- `fct_order_items` - one row per order line (quantity, line revenue, line profit)
- `fct_web_events` - one row per event, linked to customer when known
- `fct_sessions` - one row per session (event count, converted flag, source, device)

### 6.3 Key metrics definitions (write these in the docs)
- **Gross revenue** = sum(quantity x unit_price) for non-cancelled orders
- **Net revenue** = gross revenue - discounts - refunds
- **Gross profit** = net revenue - cost of goods
- **AOV** = net revenue / number of completed orders
- **Repeat customer rate** = customers with 2+ orders / customers with 1+ orders
- **Conversion rate** = sessions with `purchase` / total sessions

---

## 7. Step-by-Step Plan

### Phase 0: Setup (Day 1-2)
**Tasks**
- Create GitHub repo `shopflow-analytics`
- Set up folder structure (see section 9)
- Create virtual environment, `requirements.txt`, `.gitignore`
- Write a placeholder README with the project goal

**Done when**
- Repo is public and `README.md` exists with the problem statement

---

### Phase 1: Data Generation (Day 3-5)
**Tasks**
- Write `generate_data.py` using Faker and pandas
- Produce the 6 datasets in section 5 with realistic distributions:
  - ~5,000 customers, ~500 products, ~50,000 orders, ~120,000 order items, ~1M web events
  - Seasonality (higher sales near month-end and holidays)
  - Pareto-ish behavior (about 20% of customers produce about 60% of revenue)
- Inject the deliberate issues listed in each dataset (about 2-5% dirty rows)
- Use a fixed random seed so results are reproducible

**Done when**
- Running `python src/generate_data.py --seed 42` always creates the same files in `data/raw/`

---

### Phase 2: Ingestion to Raw Layer (Day 6-8)
**Tasks**
- Write `ingest.py` to load every file into the `raw` schema as-is
- Add metadata columns: `_ingested_at`, `_source_file`
- Make it idempotent (running twice does not duplicate data)
- Log row counts per table

**Done when**
- `raw.customers`, `raw.orders`, etc. exist and row counts match the source files

---

### Phase 3: Staging Layer with dbt (Day 9-13)
**Tasks**
- Create one staging model per source (`stg_customers`, `stg_orders`, ...)
- Cleaning rules to implement:
  - Lowercase and trim emails, validate format
  - Parse mixed date formats into a single `DATE`
  - Convert `yes/true/1` into proper booleans
  - Normalize province names (`NTB` -> `Nusa Tenggara Barat`)
  - Normalize payment method casing
  - Convert order timestamps and event timestamps into one timezone (UTC)
  - Deduplicate orders and customers (keep the earliest record, document the rule)
  - Replace placeholder prices (`-1`) with `NULL`
- Add `sources.yml` with freshness checks

**Done when**
- `dbt run --select staging` succeeds and no staging table has duplicate primary keys

---

### Phase 4: Marts Layer (Day 14-19)
**Tasks**
- Build dimensions and facts from section 6
- Create surrogate keys (e.g. `dbt_utils.generate_surrogate_key`)
- Handle orphan orders (`C999`): route to an "Unknown customer" row, don't drop silently
- Build `dim_date` with a dbt-utils date spine
- Add column descriptions in `schema.yml`

**Done when**
- `dbt build` succeeds end to end and `dbt docs generate` shows a lineage graph

---

### Phase 5: Data Quality Tests (Day 20-22)
**Tasks**
- Generic tests: `unique`, `not_null`, `relationships`, `accepted_values`
- Custom tests (singular SQL tests):
  - Payment amount reconciles with order total (within tolerance)
  - No order has a `delivered` status without a payment
  - No negative quantities or prices in marts
  - Revenue in `fct_orders` equals revenue in `fct_order_items`
- Document which tests are expected to warn vs fail, and why

**Example custom test**

```sql
-- tests/assert_order_total_matches_payment.sql
-- Returns rows that violate the rule (test fails if any rows returned)
select
    o.order_id,
    o.order_total_idr,
    p.amount_idr
from {{ ref('fct_orders') }} o
join {{ ref('stg_payments') }} p using (order_id)
where p.status = 'paid'
  and abs(o.order_total_idr - p.amount_idr) > 1000
```

**Done when**
- At least 25 tests exist, and failing tests are intentional and explained

---

### Phase 6: Orchestration (Day 23-25)
**Tasks**
- Build a flow: generate -> ingest -> dbt build -> dbt test -> export reports
- Add retries and failure notifications (log file is fine)
- Schedule it daily (local schedule is enough)

**Done when**
- One command (`make run` or `docker compose up`) executes the full pipeline

---

### Phase 7: Analysis (Day 26-30)
Answer these business questions with SQL in `analysis/`, one `.sql` file per question.

| # | Question | Key techniques |
|---|---|---|
| 1 | What is monthly net revenue and month-over-month growth? | Window functions (`LAG`) |
| 2 | Who are the top 10% customers by lifetime value? | `NTILE`, CTEs |
| 3 | What is the monthly customer retention (cohort) table? | Cohort analysis, self-joins |
| 4 | Which product categories have the best margin vs volume? | Aggregations, ratios |
| 5 | Which marketing source (`utm_source`) converts best? | Funnel analysis |
| 6 | What is the return/refund rate by category and payment method? | Conditional aggregation |
| 7 | (Bonus) Which customers are likely to churn (no order in 60+ days)? | Recency logic, RFM |

**Example query (Q1)**

```sql
with monthly as (
    select
        date_trunc('month', order_date) as month,
        sum(net_revenue_idr) as net_revenue_idr
    from marts.fct_orders
    where order_status not in ('cancelled')
    group by 1
)
select
    month,
    net_revenue_idr,
    lag(net_revenue_idr) over (order by month) as prev_month,
    round(
        100.0 * (net_revenue_idr - lag(net_revenue_idr) over (order by month))
        / nullif(lag(net_revenue_idr) over (order by month), 0), 2
    ) as mom_growth_pct
from monthly
order by month;
```

**Done when**
- Each question has a query, its result table, and a 2-3 sentence interpretation

---

### Phase 8: Documentation & Showcase (Day 31-35)
**Tasks**
- Write a strong `README.md` (see section 10)
- Write `docs/insights.md` with your findings
- Write `docs/data_dictionary.md` (every mart column)
- Write `docs/decisions.md` (why DuckDB, why dedupe rule X, etc.)
- Add a CI workflow that runs `dbt build` on push
- Record a 2-3 minute walkthrough video (optional but strong)

**Done when**
- A stranger can clone the repo and run it in under 10 minutes

---

## 8. Success Criteria

- Pipeline runs end to end with one command
- 25+ passing data tests (plus documented intentional warnings)
- 6+ business questions answered with SQL and written interpretation
- README explains the architecture, the decisions, and how to run it
- CI badge is green on the repo

---

## 9. Suggested Repo Structure

```
shopflow-analytics/
├── README.md
├── Makefile
├── docker-compose.yml
├── requirements.txt
├── .github/workflows/ci.yml
├── data/
│   └── raw/                  # generated files (gitignored)
├── src/
│   ├── generate_data.py
│   ├── ingest.py
│   └── flows/pipeline.py     # orchestration
├── dbt_project/
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── staging/
│   │   └── marts/
│   ├── tests/
│   └── macros/
├── analysis/
│   ├── q01_monthly_revenue.sql
│   └── ...
└── docs/
    ├── insights.md
    ├── data_dictionary.md
    └── decisions.md
```

---

## 10. README Checklist (this is what gets read first)

- One-line pitch: *"End-to-end ELT pipeline turning messy e-commerce data into a tested star schema and business insights."*
- Problem statement (3-4 lines)
- Architecture section (the text diagram from section 4)
- Tech stack table
- Quick start (3-5 commands)
- Key results (3 bullet insights with real numbers)
- Data quality approach (what's dirty, how you handled it)
- What I'd improve next

---

## 11. Risks & Mitigations

| Risk | Mitigation |
|---|---|
| Scope creep | Freeze scope after Phase 2, put new ideas in Stretch Goals |
| Synthetic data looks fake | Add seasonality, skewed distributions, and realistic mess |
| Spending weeks on tooling | Start with DuckDB + dbt, add Airflow/Docker later |
| Weak storytelling | Write insights in plain language, tied to a business decision |

---

## 12. Stretch Goals (only after v1 is done)

- Dashboard on top of the marts (Tableau, Metabase, or Streamlit)
- Incremental dbt models and snapshots (SCD Type 2 for customers)
- Cloud deploy (BigQuery or Snowflake free tier)
- Add streaming ingestion for web events (Kafka or Redpanda)
- Data observability (Great Expectations or Elementary)
- Simple churn or CLV model

---

## 13. How to Talk About It in Interviews

- **Problem:** "Raw data was inconsistent, so I built layers that isolate cleaning from business logic."
- **Decision:** "I chose dbt because tests and lineage come built-in."
- **Trade-off:** "I used DuckDB for zero-cost local runs, and the SQL ports to a cloud warehouse with minimal changes."
- **Result:** "I caught X bad records with tests, and found that Y% of revenue comes from Z% of customers."

---

## 14. Immediate Next Steps (do these today)

- [ ] Create the GitHub repo and folder structure
- [ ] Install Python, DuckDB, dbt-duckdb
- [ ] Copy the sample datasets from section 5 into `data/raw/` as a starter
- [ ] Write `generate_data.py` for just `customers` first, then expand
