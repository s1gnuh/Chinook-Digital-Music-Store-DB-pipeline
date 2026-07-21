import logging
from tasks.load_staging import get_conn, DWH_CONN

def data_quality_check():
    logging.info("Starting Data Quality Checks...")

    # Using 'with' automatically closes the Connection and Cursor even if an Exception occurs
    with get_conn(DWH_CONN) as conn:
        with conn.cursor() as cur:
            
            # 1. ROW COUNT CHECKS (For the entire DWH)
            # Since dimensions run in parallel, we must ensure NO table is completely empty
            tables_to_check = [
                "dw.dim_customer",
                "dw.dim_track",
                "dw.dim_employee",
                "dw.dim_date",
                "dw.fact_sales"
            ]

            for table in tables_to_check:
                cur.execute(f"SELECT COUNT(*) FROM {table};")
                count = cur.fetchone()[0]
                
                if count == 0:
                    raise ValueError(f"Data Quality Failed: Table {table} is completely empty (0 rows)!")
                logging.info(f"Pass: Table {table} contains {count} rows.")

            # 2. BUSINESS LOGIC CHECKS
            checks = {
                "null_customer_key": "SELECT COUNT(*) FROM dw.fact_sales WHERE customer_key IS NULL;",
                "null_track_key": "SELECT COUNT(*) FROM dw.fact_sales WHERE track_key IS NULL;",
                "null_date_key": "SELECT COUNT(*) FROM dw.fact_sales WHERE date_key IS NULL;",
                "negative_sales_amount": "SELECT COUNT(*) FROM dw.fact_sales WHERE sales_amount < 0;",
                "negative_quantity": "SELECT COUNT(*) FROM dw.fact_sales WHERE quantity <= 0;",
            }

            for check_name, sql in checks.items():
                cur.execute(sql)
                result = cur.fetchone()[0]

                if result > 0:
                    raise ValueError(f"Data Quality Failed: Found {result} rows violating rule '{check_name}'")
                logging.info(f"Pass: Rule {check_name} passed (0 violations).")

    logging.info("Success! All data in the DWH meets quality standards.")