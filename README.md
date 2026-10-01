# Chinook Digital Music Store – Data Warehouse Pipeline

Pipeline ELT đưa dữ liệu từ cơ sở dữ liệu OLTP **Chinook** (PostgreSQL) sang **Data Warehouse** (PostgreSQL) theo mô hình star schema, được điều phối bằng **Apache Airflow 2.8.1** chạy trên Docker.

## Kiến trúc

```
Chinook OLTP (chinook_source)
        │  upsert
        ▼
   staging.stg_*   (9 bảng)
        │
        ▼
 dw.dim_customer / dim_track / dim_employee / dim_date
        │
        ▼
   dw.fact_sales  ──►  Data quality check  ──►  Telegram thông báo
```

### DAG: `chinook_dw_elt_pipeline`

- Lịch chạy: mỗi giờ (`0 * * * *`), `catchup=False`, `max_active_runs=1`
- Luồng task:

```
load_staging_tables
   └─► [build_dim_customer, build_dim_track, build_dim_employee, build_dim_date]
         └─► build_fact_sales
               └─► data_quality_check
                     └─► telegram_success_notification
```

- Khi một task lỗi, `on_failure_callback` gửi tin nhắn Telegram.

## Cấu trúc thư mục

```
chinook_dwh_project/
├── docker-compose.yml          # Airflow (postgres, init, webserver, scheduler)
├── dags/
│   ├── chinook_dw_elt.py       # Định nghĩa DAG + thông báo Telegram
│   └── tasks/
│       ├── load_staging.py     # Nguồn → staging (upsert)
│       ├── build_dimensions.py # Các bảng dimension
│       ├── build_fact.py       # fact_sales
│       └── quality_check.py    # Kiểm tra chất lượng dữ liệu
└── sql/
    ├── 01_create_tables_chinook.sql  # Schema OLTP (bảng, PK, FK, index)
    ├── 02_insert_data_chinook.sql    # Dữ liệu mẫu
    └── Chinook_PostgreSql.sql        # Bản đầy đủ của Chinook
```

## Mô hình dữ liệu

| Bảng | Mô tả |
|---|---|
| `dw.dim_customer` | Khách hàng (họ tên, thành phố, quốc gia, email) |
| `dw.dim_track` | Bài hát kèm album, nghệ sĩ, thể loại, loại media, thời lượng |
| `dw.dim_employee` | Nhân viên hỗ trợ (tên, chức danh) |
| `dw.dim_date` | Lịch từ 2000-01-01 đến 2030-12-31 |
| `dw.fact_sales` | Mỗi dòng là một invoice line: số lượng, đơn giá, `sales_amount` |

Tất cả bảng dùng upsert (`ON CONFLICT`) theo business key, nên pipeline chạy lặp lại được (idempotent). Dimension theo SCD Type 1 (ghi đè, không lưu lịch sử).

## Data quality check

- Các bảng `dim_*` và `fact_sales` không được rỗng
- `fact_sales` không có `customer_key`, `track_key`, `date_key` bị NULL
- Không có `sales_amount < 0` và không có `quantity <= 0`

## Cách chạy

### Yêu cầu
- Docker và Docker Compose
- Hai container PostgreSQL đã chạy sẵn trong network `chinook_network`:
  - `chinook_oltp` – database `chinook_source`
  - `chinook_dwh` – database `chinook_dw`
  (user/password mặc định `postgres/postgres`, cấu hình trong `dags/tasks/load_staging.py`)

### Các bước

1. Tạo network dùng chung:
   ```bash
   docker network create chinook_network
   ```
2. Nạp dữ liệu nguồn vào `chinook_source`: chạy lần lượt `sql/01_create_tables_chinook.sql` và `sql/02_insert_data_chinook.sql`.
3. (Tùy chọn) Cấu hình Telegram trong `docker-compose.yml`: `TELEGRAM_BOT_TOKEN` và `TELEGRAM_CHAT_ID`.
4. Khởi động Airflow:
   ```bash
   cd chinook_dwh_project
   docker compose up -d
   ```
5. Mở Airflow UI tại http://localhost:8080 (tài khoản `admin` / `admin`), bật DAG `chinook_dw_elt_pipeline` và trigger.

## Hạn chế đã biết

- Thông tin đăng nhập DB và Telegram đang hardcode; nên chuyển sang Airflow Connections hoặc file `.env`.
- Upsert không xử lý bản ghi bị xóa ở nguồn.
- `fact_sales` dùng inner join với `dim_date`, hóa đơn sau năm 2030 sẽ bị loại.
- Quality check chưa kiểm tra `employee_key` NULL và chưa đối chiếu số dòng với staging.
- Dimension chưa lưu lịch sử thay đổi (SCD Type 2).
