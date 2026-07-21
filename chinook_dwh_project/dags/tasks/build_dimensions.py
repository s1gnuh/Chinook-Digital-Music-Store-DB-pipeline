from tasks.load_staging import get_conn, DWH_CONN


def run_dwh_sql(sql):
    conn = get_conn(DWH_CONN)
    cur = conn.cursor()
    cur.execute(sql)
    conn.commit()
    cur.close()
    conn.close()


def build_dim_customer():
    sql = """
    CREATE SCHEMA IF NOT EXISTS dw;

    CREATE TABLE IF NOT EXISTS dw.dim_customer (
        customer_key SERIAL PRIMARY KEY,
        customer_id INT UNIQUE, -- Ràng buộc UNIQUE để dùng UPSERT
        full_name VARCHAR(100),
        city VARCHAR(40),
        country VARCHAR(40),
        email VARCHAR(60)
    );

    -- Dùng UPSERT: Nếu đã có ID thì Cập nhật, nếu chưa có thì Thêm mới
    INSERT INTO dw.dim_customer (
        customer_id,
        full_name,
        city,
        country,
        email
    )
    SELECT
        customer_id,
        COALESCE(first_name || ' ' || last_name, first_name, last_name) AS full_name,
        city,
        country,
        email
    FROM staging.stg_customer
    ON CONFLICT (customer_id) DO UPDATE SET
        full_name = EXCLUDED.full_name,
        city = EXCLUDED.city,
        country = EXCLUDED.country,
        email = EXCLUDED.email;
    """
    run_dwh_sql(sql)


def build_dim_track():
    sql = """
    CREATE SCHEMA IF NOT EXISTS dw;

    CREATE TABLE IF NOT EXISTS dw.dim_track (
        track_key SERIAL PRIMARY KEY,
        track_id INT UNIQUE, -- Ràng buộc UNIQUE
        track_name VARCHAR(200),
        album_name VARCHAR(160),
        artist_name VARCHAR(120),
        genre_name VARCHAR(120),
        media_type VARCHAR(120),
        milliseconds INT
    );

    INSERT INTO dw.dim_track (
        track_id,
        track_name,
        album_name,
        artist_name,
        genre_name,
        media_type,
        milliseconds
    )
    SELECT
        t.track_id,
        t.name AS track_name,
        al.title AS album_name,
        ar.name AS artist_name,
        g.name AS genre_name,
        mt.name AS media_type,
        t.milliseconds
    FROM staging.stg_track t
    LEFT JOIN staging.stg_album al
        ON t.album_id = al.album_id
    LEFT JOIN staging.stg_artist ar
        ON al.artist_id = ar.artist_id
    LEFT JOIN staging.stg_genre g
        ON t.genre_id = g.genre_id
    LEFT JOIN staging.stg_media_type mt
        ON t.media_type_id = mt.media_type_id
    ON CONFLICT (track_id) DO UPDATE SET
        track_name = EXCLUDED.track_name,
        album_name = EXCLUDED.album_name,
        artist_name = EXCLUDED.artist_name,
        genre_name = EXCLUDED.genre_name,
        media_type = EXCLUDED.media_type,
        milliseconds = EXCLUDED.milliseconds;
    """
    run_dwh_sql(sql)


def build_dim_employee():
    sql = """
    CREATE SCHEMA IF NOT EXISTS dw;

    CREATE TABLE IF NOT EXISTS dw.dim_employee (
        employee_key SERIAL PRIMARY KEY,
        employee_id INT UNIQUE, -- Ràng buộc UNIQUE
        employee_name VARCHAR(100),
        title VARCHAR(30)
    );

    INSERT INTO dw.dim_employee (
        employee_id,
        employee_name,
        title
    )
    SELECT
        employee_id,
        COALESCE(first_name || ' ' || last_name, first_name, last_name) AS employee_name,
        title
    FROM staging.stg_employee
    ON CONFLICT (employee_id) DO UPDATE SET
        employee_name = EXCLUDED.employee_name,
        title = EXCLUDED.title;
    """
    run_dwh_sql(sql)


def build_dim_date():
    sql = """
    CREATE SCHEMA IF NOT EXISTS dw;

    CREATE TABLE IF NOT EXISTS dw.dim_date (
        date_key INT PRIMARY KEY,
        full_date DATE UNIQUE,
        day INT,
        month INT,
        quarter INT,
        year INT,
        day_of_week VARCHAR(20)
    );

    -- Dùng generate_series để tạo ra chuỗi ngày liên tục thay vì phụ thuộc vào stg_invoice
    INSERT INTO dw.dim_date (
        date_key,
        full_date,
        day,
        month,
        quarter,
        year,
        day_of_week
    )
    SELECT
        TO_CHAR(datum, 'YYYYMMDD')::INT AS date_key,
        datum AS full_date,
        EXTRACT(DAY FROM datum)::INT AS day,
        EXTRACT(MONTH FROM datum)::INT AS month,
        EXTRACT(QUARTER FROM datum)::INT AS quarter,
        EXTRACT(YEAR FROM datum)::INT AS year,
        TRIM(TO_CHAR(datum, 'Day')) AS day_of_week
    FROM (
        -- Tự động sinh lịch từ năm 2000 đến năm 2030 (bao quát toàn bộ dữ liệu)
        SELECT datum::date
        FROM generate_series(
            '2000-01-01'::DATE, 
            '2030-12-31'::DATE, 
            '1 day'::interval
        ) AS datum
    ) d
    ON CONFLICT (date_key) DO NOTHING; -- Nếu ngày đã tồn tại thì bỏ qua, không làm gì cả
    """
    run_dwh_sql(sql)