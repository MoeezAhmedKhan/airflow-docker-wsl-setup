"""
Daily E-Commerce Order Analytics Pipeline
==========================================
Simulates a production ETL that runs at 03:00 UTC each day:

  extract_orders   — reads yesterday's orders from the OLTP source (PostgreSQL)
  transform_orders — applies business rules, computes tax, aggregates KPIs
  load_to_warehouse — upserts fact rows + daily summaries into Snowflake

In production the extract and load tasks would use Airflow Connections
(postgres_default, snowflake_default) via provider operators. The core
DAG structure and transformation logic stay exactly the same.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Region-specific VAT / sales-tax rates
# ---------------------------------------------------------------------------
TAX_RATES: dict[str, float] = {
    "North America": 0.08,
    "Europe":        0.20,
    "Asia Pacific":  0.07,
    "Middle East":   0.05,
    "Latin America": 0.12,
}

default_args = {
    "owner":            "data-engineering",
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry":   False,
}


@dag(
    dag_id="ecommerce_daily_order_summary",
    description="Daily ETL: raw OLTP orders → transform → Snowflake data warehouse",
    schedule="0 3 * * *",         # 03:00 UTC — after midnight batch window closes
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["etl", "ecommerce", "snowflake", "daily"],
)
def ecommerce_daily_order_summary():

    # ------------------------------------------------------------------
    # TASK 1 — EXTRACT
    # ------------------------------------------------------------------
    @task(task_id="extract_orders")
    def extract_orders(**context) -> list[dict]:
        """
        Reads raw orders from the transactional PostgreSQL database.

        Production query (run via PostgresOperator or psycopg2):
            SELECT * FROM public.orders
            WHERE  created_at::date = '{{ ds }}'
              AND  status NOT IN ('pending', 'voided');

        The Airflow template variable {{ ds }} injects the logical run date
        (YYYY-MM-DD) automatically, making the task idempotent.
        """
        run_date = context["ds"]
        log.info("Extracting orders for date: %s", run_date)

        # Raw records as they arrive from the source database.
        # In production these come from cursor.fetchall().
        raw_orders: list[dict] = [
            {
                "order_id":       "ORD-20240915-00841",
                "customer_id":    "CUS-18472",
                "product_sku":    "ELEC-LAPTOP-PRO15",
                "product_name":   "ProBook Laptop 15\"",
                "category":       "Electronics",
                "quantity":       1,
                "unit_price_usd": 1_349.99,
                "discount_pct":   0.10,
                "region":         "North America",
                "country":        "United States",
                "status":         "completed",
                "payment_method": "credit_card",
                "created_at":     f"{run_date}T01:12:44Z",
            },
            {
                "order_id":       "ORD-20240915-00842",
                "customer_id":    "CUS-29301",
                "product_sku":    "FASH-SHOES-RUN42",
                "product_name":   "RunFlex Trainers",
                "category":       "Fashion",
                "quantity":       2,
                "unit_price_usd": 89.95,
                "discount_pct":   0.00,
                "region":         "Europe",
                "country":        "Germany",
                "status":         "completed",
                "payment_method": "paypal",
                "created_at":     f"{run_date}T02:07:21Z",
            },
            {
                "order_id":       "ORD-20240915-00843",
                "customer_id":    "CUS-44812",
                "product_sku":    "HOME-COFFEE-DLX",
                "product_name":   "Deluxe Espresso Machine",
                "category":       "Home & Kitchen",
                "quantity":       1,
                "unit_price_usd": 299.00,
                "discount_pct":   0.05,
                "region":         "Asia Pacific",
                "country":        "Japan",
                "status":         "completed",
                "payment_method": "credit_card",
                "created_at":     f"{run_date}T03:45:08Z",
            },
            {
                "order_id":       "ORD-20240915-00844",
                "customer_id":    "CUS-57293",
                "product_sku":    "ELEC-TABLET-AIR",
                "product_name":   "AirTab 11 Pro",
                "category":       "Electronics",
                "quantity":       3,
                "unit_price_usd": 679.00,
                "discount_pct":   0.15,
                "region":         "Middle East",
                "country":        "UAE",
                "status":         "completed",
                "payment_method": "debit_card",
                "created_at":     f"{run_date}T06:18:33Z",
            },
            {
                "order_id":       "ORD-20240915-00845",
                "customer_id":    "CUS-63017",
                "product_sku":    "BOOK-PYTHON-ADV",
                "product_name":   "Advanced Python for Data Engineers",
                "category":       "Books & Media",
                "quantity":       4,
                "unit_price_usd": 49.99,
                "discount_pct":   0.00,
                "region":         "Latin America",
                "country":        "Mexico",
                "status":         "completed",
                "payment_method": "credit_card",
                "created_at":     f"{run_date}T08:52:01Z",
            },
            {
                "order_id":       "ORD-20240915-00846",
                "customer_id":    "CUS-72840",
                "product_sku":    "HLTH-TRACKER-FIT",
                "product_name":   "FitTrack Smart Band",
                "category":       "Health & Fitness",
                "quantity":       2,
                "unit_price_usd": 119.00,
                "discount_pct":   0.00,
                "region":         "Asia Pacific",
                "country":        "Singapore",
                "status":         "refunded",        # excluded by transform step
                "payment_method": "credit_card",
                "created_at":     f"{run_date}T09:31:55Z",
            },
            {
                "order_id":       "ORD-20240915-00847",
                "customer_id":    "CUS-81209",
                "product_sku":    "ELEC-HEADPH-PRO",
                "product_name":   "ProSound Headphones ANC",
                "category":       "Electronics",
                "quantity":       1,
                "unit_price_usd": 249.00,
                "discount_pct":   0.20,
                "region":         "Europe",
                "country":        "France",
                "status":         "completed",
                "payment_method": "paypal",
                "created_at":     f"{run_date}T11:04:17Z",
            },
            {
                "order_id":       "ORD-20240915-00848",
                "customer_id":    "CUS-92744",
                "product_sku":    "HLTH-YOGA-MAT6",
                "product_name":   "PremiumGrip Yoga Mat",
                "category":       "Health & Fitness",
                "quantity":       1,
                "unit_price_usd": 65.00,
                "discount_pct":   0.00,
                "region":         "Asia Pacific",
                "country":        "India",
                "status":         "completed",
                "payment_method": "upi",
                "created_at":     f"{run_date}T13:20:42Z",
            },
        ]

        log.info("Extracted %d raw order records from source DB.", len(raw_orders))
        return raw_orders  # passed to the next task via XCom automatically

    # ------------------------------------------------------------------
    # TASK 2 — TRANSFORM
    # ------------------------------------------------------------------
    @task(task_id="transform_orders")
    def transform_orders(raw_orders: list[dict]) -> dict:
        """
        Applies business rules to produce analytics-ready data:
          - Drops non-completed orders (refunded, cancelled, pending)
          - Applies per-order discount and region-specific tax
          - Classifies each order into a revenue tier
          - Aggregates daily KPIs by region and product category

        Returns a dict containing fact rows + two summary tables so the
        load task can write all three targets in one pass.
        """
        log.info("Transforming %d raw records.", len(raw_orders))

        EXCLUDED_STATUSES = {"refunded", "cancelled", "pending", "voided"}
        fact_rows: list[dict] = []
        excluded_count = 0

        for order in raw_orders:
            if order["status"] in EXCLUDED_STATUSES:
                log.info(
                    "Excluding %s (status=%s)", order["order_id"], order["status"]
                )
                excluded_count += 1
                continue

            gross          = order["quantity"] * order["unit_price_usd"]
            discount_amt   = round(gross * order["discount_pct"], 2)
            net_revenue    = round(gross - discount_amt, 2)
            tax_rate       = TAX_RATES.get(order["region"], 0.08)
            tax_amount     = round(net_revenue * tax_rate, 2)
            total_charged  = round(net_revenue + tax_amount, 2)

            if total_charged < 100:
                revenue_tier = "small"
            elif total_charged < 1_000:
                revenue_tier = "medium"
            else:
                revenue_tier = "large"

            fact_rows.append({
                "order_id":       order["order_id"],
                "customer_id":    order["customer_id"],
                "product_sku":    order["product_sku"],
                "product_name":   order["product_name"],
                "category":       order["category"],
                "region":         order["region"],
                "country":        order["country"],
                "quantity":       order["quantity"],
                "gross_revenue":  round(gross, 2),
                "discount_amt":   discount_amt,
                "net_revenue":    net_revenue,
                "tax_amount":     tax_amount,
                "total_charged":  total_charged,
                "revenue_tier":   revenue_tier,
                "payment_method": order["payment_method"],
                "order_date":     order["created_at"][:10],
            })

        # --- daily aggregates by region ---
        region_summary: dict[str, dict] = {}
        for row in fact_rows:
            bucket = region_summary.setdefault(
                row["region"], {"orders": 0, "revenue": 0.0}
            )
            bucket["orders"]  += 1
            bucket["revenue"] += row["total_charged"]

        # --- daily aggregates by product category ---
        category_summary: dict[str, dict] = {}
        for row in fact_rows:
            bucket = category_summary.setdefault(
                row["category"], {"orders": 0, "revenue": 0.0}
            )
            bucket["orders"]  += 1
            bucket["revenue"] += row["total_charged"]

        for d in region_summary.values():
            d["revenue"] = round(d["revenue"], 2)
        for d in category_summary.values():
            d["revenue"] = round(d["revenue"], 2)

        log.info(
            "Transformation complete — %d fact rows, %d excluded.",
            len(fact_rows), excluded_count,
        )

        return {
            "fact_rows":        fact_rows,
            "region_summary":   region_summary,
            "category_summary": category_summary,
            "excluded_count":   excluded_count,
        }

    # ------------------------------------------------------------------
    # TASK 3 — LOAD
    # ------------------------------------------------------------------
    @task(task_id="load_to_warehouse")
    def load_to_warehouse(payload: dict) -> None:
        """
        Upserts data into three Snowflake targets.

        Production equivalent (snowflake-connector-python):
            with snowflake.connector.connect(**conn_params) as conn:
                conn.cursor().executemany(
                    "MERGE INTO ecommerce.fact_orders USING (...) ON ...",
                    payload["fact_rows"],
                )

        Using MERGE instead of INSERT makes the task idempotent — safe to
        re-run if a previous attempt partially failed.
        """
        fact_rows        = payload["fact_rows"]
        region_summary   = payload["region_summary"]
        category_summary = payload["category_summary"]
        excluded_count   = payload["excluded_count"]

        # --- fact_orders table ---
        log.info("Upserting %d rows → ECOMMERCE.FACT_ORDERS", len(fact_rows))
        for row in fact_rows:
            log.info(
                "  MERGE %-24s | %-28s | %-15s | $%8.2f",
                row["order_id"],
                row["product_name"],
                row["region"],
                row["total_charged"],
            )

        # --- region_daily_summary table ---
        log.info("Writing region aggregates → ECOMMERCE.REGION_DAILY_SUMMARY")
        for region, stats in region_summary.items():
            log.info(
                "  %-20s  %2d orders   $%.2f revenue",
                region, stats["orders"], stats["revenue"],
            )

        # --- category_daily_summary table ---
        log.info("Writing category aggregates → ECOMMERCE.CATEGORY_DAILY_SUMMARY")
        for cat, stats in category_summary.items():
            log.info(
                "  %-20s  %2d orders   $%.2f revenue",
                cat, stats["orders"], stats["revenue"],
            )

        total_revenue = sum(r["total_charged"] for r in fact_rows)
        top_region    = max(region_summary,   key=lambda k: region_summary[k]["revenue"])
        top_category  = max(category_summary, key=lambda k: category_summary[k]["revenue"])

        log.info("=" * 65)
        log.info("  PIPELINE COMPLETE")
        log.info("  Run date        : %s", fact_rows[0]["order_date"] if fact_rows else "N/A")
        log.info("  Orders loaded   : %d", len(fact_rows))
        log.info("  Orders excluded : %d (refunded / cancelled)", excluded_count)
        log.info("  Total revenue   : $%.2f", total_revenue)
        log.info("  Top region      : %s ($%.2f)", top_region, region_summary[top_region]["revenue"])
        log.info("  Top category    : %s ($%.2f)", top_category, category_summary[top_category]["revenue"])
        log.info("=" * 65)

    # ------------------------------------------------------------------
    # Wire up the task graph  extract → transform → load
    # ------------------------------------------------------------------
    raw     = extract_orders()
    payload = transform_orders(raw)
    load_to_warehouse(payload)


ecommerce_daily_order_summary()
