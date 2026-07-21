from tasks.build_dimensions import run_dwh_sql


def build_fact_sales():
    sql = """
    CREATE SCHEMA IF NOT EXISTS dw;

    -- 1. Khai báo thẳng các Khóa ngoại (Foreign Key) ngay lúc tạo bảng
    CREATE TABLE IF NOT EXISTS dw.fact_sales (
        sales_key SERIAL PRIMARY KEY,
        invoice_line_id INT UNIQUE, -- Thêm UNIQUE để làm mỏ neo cho UPSERT
        invoice_id INT,
        customer_key INT REFERENCES dw.dim_customer(customer_key),
        track_key INT REFERENCES dw.dim_track(track_key),
        employee_key INT REFERENCES dw.dim_employee(employee_key),
        date_key INT REFERENCES dw.dim_date(date_key),
        quantity INT,
        unit_price NUMERIC(10, 2),
        sales_amount NUMERIC(10, 2)
    );

    -- 2. Dùng UPSERT thay cho lệnh TRUNCATE CASCADE
    INSERT INTO dw.fact_sales (
        invoice_line_id,
        invoice_id,
        customer_key,
        track_key,
        employee_key,
        date_key,
        quantity,
        unit_price,
        sales_amount
    )
    SELECT
        il.invoice_line_id,
        i.invoice_id,
        dc.customer_key,
        dt.track_key,
        de.employee_key,
        dd.date_key,
        il.quantity,
        il.unit_price,
        il.quantity * il.unit_price AS sales_amount
    FROM staging.stg_invoice_line il
    JOIN staging.stg_invoice i
        ON il.invoice_id = i.invoice_id
    JOIN staging.stg_customer c
        ON i.customer_id = c.customer_id
    JOIN dw.dim_customer dc
        ON c.customer_id = dc.customer_id
    JOIN dw.dim_track dt
        ON il.track_id = dt.track_id
    LEFT JOIN dw.dim_employee de
        ON c.support_rep_id = de.employee_id
    JOIN dw.dim_date dd
        ON i.invoice_date::date = dd.full_date
    ON CONFLICT (invoice_line_id) DO UPDATE SET
        invoice_id = EXCLUDED.invoice_id,
        customer_key = EXCLUDED.customer_key,
        track_key = EXCLUDED.track_key,
        employee_key = EXCLUDED.employee_key,
        date_key = EXCLUDED.date_key,
        quantity = EXCLUDED.quantity,
        unit_price = EXCLUDED.unit_price,
        sales_amount = EXCLUDED.sales_amount;
    """

    run_dwh_sql(sql)