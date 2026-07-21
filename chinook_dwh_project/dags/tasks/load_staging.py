import psycopg2
from psycopg2.extras import execute_values

# 1. CẤU HÌNH MẠNG DOCKER 
SOURCE_CONN = {
    "host": "chinook_oltp", 
    "port": 5432,
    "database": "chinook_source",
    "user": "postgres",
    "password": "postgres",
}

DWH_CONN = {
    "host": "chinook_dwh", 
    "port": 5432,
    "database": "chinook_dw",
    "user": "postgres",
    "password": "postgres",
}

# 2. MAPPING BẢNG VÀ KHÓA CHÍNH ĐỂ LÀM MỎ NEO UPSERT
TABLE_PK_MAPPING = {
    "customer": ("staging.stg_customer", "customer_id"),
    "employee": ("staging.stg_employee", "employee_id"),
    "invoice": ("staging.stg_invoice", "invoice_id"),
    "invoice_line": ("staging.stg_invoice_line", "invoice_line_id"),
    "track": ("staging.stg_track", "track_id"),
    "album": ("staging.stg_album", "album_id"),
    "artist": ("staging.stg_artist", "artist_id"),
    "genre": ("staging.stg_genre", "genre_id"),
    "media_type": ("staging.stg_media_type", "media_type_id"),
}


def get_conn(config):
    return psycopg2.connect(
        host=config["host"],
        port=config["port"],
        dbname=config["database"],
        user=config["user"],
        password=config["password"],
    )


def create_staging_schema_and_tables():
    # Đã bổ sung PRIMARY KEY cho toàn bộ các bảng để dùng được ON CONFLICT
    sql = """
    CREATE SCHEMA IF NOT EXISTS staging;
    CREATE SCHEMA IF NOT EXISTS dw;

    CREATE TABLE IF NOT EXISTS staging.stg_customer (
        customer_id INT PRIMARY KEY,
        first_name VARCHAR(40),
        last_name VARCHAR(20),
        company VARCHAR(80),
        address VARCHAR(70),
        city VARCHAR(40),
        state VARCHAR(40),
        country VARCHAR(40),
        postal_code VARCHAR(10),
        phone VARCHAR(24),
        fax VARCHAR(24),
        email VARCHAR(60),
        support_rep_id INT
    );

    CREATE TABLE IF NOT EXISTS staging.stg_employee (
        employee_id INT PRIMARY KEY,
        last_name VARCHAR(20),
        first_name VARCHAR(20),
        title VARCHAR(30),
        reports_to INT,
        birth_date TIMESTAMP,
        hire_date TIMESTAMP,
        address VARCHAR(70),
        city VARCHAR(40),
        state VARCHAR(40),
        country VARCHAR(40),
        postal_code VARCHAR(10),
        phone VARCHAR(24),
        fax VARCHAR(24),
        email VARCHAR(60)
    );

    CREATE TABLE IF NOT EXISTS staging.stg_invoice (
        invoice_id INT PRIMARY KEY,
        customer_id INT,
        invoice_date TIMESTAMP,
        billing_address VARCHAR(70),
        billing_city VARCHAR(40),
        billing_state VARCHAR(40),
        billing_country VARCHAR(40),
        billing_postal_code VARCHAR(10),
        total NUMERIC(10, 2)
    );

    CREATE TABLE IF NOT EXISTS staging.stg_invoice_line (
        invoice_line_id INT PRIMARY KEY,
        invoice_id INT,
        track_id INT,
        unit_price NUMERIC(10, 2),
        quantity INT
    );

    CREATE TABLE IF NOT EXISTS staging.stg_track (
        track_id INT PRIMARY KEY,
        name VARCHAR(200),
        album_id INT,
        media_type_id INT,
        genre_id INT,
        composer VARCHAR(220),
        milliseconds INT,
        bytes INT,
        unit_price NUMERIC(10, 2)
    );

    CREATE TABLE IF NOT EXISTS staging.stg_album (
        album_id INT PRIMARY KEY,
        title VARCHAR(160),
        artist_id INT
    );

    CREATE TABLE IF NOT EXISTS staging.stg_artist (
        artist_id INT PRIMARY KEY,
        name VARCHAR(120)
    );

    CREATE TABLE IF NOT EXISTS staging.stg_genre (
        genre_id INT PRIMARY KEY,
        name VARCHAR(120)
    );

    CREATE TABLE IF NOT EXISTS staging.stg_media_type (
        media_type_id INT PRIMARY KEY,
        name VARCHAR(120)
    );
    """
    
    with get_conn(DWH_CONN) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            conn.commit()


def load_staging_tables():
    create_staging_schema_and_tables()

    with get_conn(SOURCE_CONN) as source_conn, get_conn(DWH_CONN) as dwh_conn:
        with source_conn.cursor() as source_cur, dwh_conn.cursor() as dwh_cur:
            
            for source_table, (target_table, pk_col) in TABLE_PK_MAPPING.items():
                
                source_cur.execute(f"SELECT * FROM {source_table};")
                rows = source_cur.fetchall()

                if rows:
                    # 1. Trích xuất tên cột tự động
                    col_names = [desc[0] for desc in source_cur.description]
                    cols_str = ", ".join(col_names)
                    
                    # 2. Tạo động chuỗi "cột = EXCLUDED.cột" cho UPSERT
                    update_statements = [f"{col} = EXCLUDED.{col}" for col in col_names if col != pk_col]
                    update_clause = ", ".join(update_statements)

                    # 3. Lắp ráp câu lệnh UPSERT hoàn chỉnh (Loại bỏ hoàn toàn TRUNCATE)
                    insert_sql = f"""
                        INSERT INTO {target_table} ({cols_str}) 
                        VALUES %s 
                        ON CONFLICT ({pk_col}) 
                        DO UPDATE SET {update_clause};
                    """
                    
                    execute_values(dwh_cur, insert_sql, rows)
            
            dwh_conn.commit()

if __name__ == "__main__":
    load_staging_tables()
    print("Load to Staging with UPSERT completed successfully!")