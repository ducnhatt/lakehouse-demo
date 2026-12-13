# Odoo Lakehouse: Source đến Gold

Tài liệu mô tả luồng dữ liệu hiện tại từ Odoo/PostgreSQL đến Gold Iceberg, gồm công cụ, incremental, SCD2, accumulating fact và kiểm thử.

## 1. Mục tiêu

Pipeline tạo các bảng:

- `gold.dim_date`: dimension ngày.
- `gold.dim_customer`: lịch sử khách hàng theo SCD Type 2.
- `gold.dim_product`: lịch sử sản phẩm theo SCD Type 2.
- `gold.fact_sales`: một dòng cho mỗi đơn hàng, cập nhật theo state.
- `gold.fact_product_sales`: một dòng cho mỗi dòng sản phẩm trong đơn.

Nguyên tắc:

1. Source giữ dữ liệu nghiệp vụ Odoo và `create_date`, `write_date`.
2. Bronze lưu dữ liệu source theo batch giờ.
3. Silver chuẩn hóa source và giữ metadata lineage.
4. Gold chỉ rebuild các natural key xuất hiện trong Silver batch hiện tại.
5. Dimension dùng SCD2; fact dùng accumulating snapshot.
6. Mỗi tầng chạy theo mô hình Write-Audit-Publish.

## 2. Công cụ

| Thành phần | Công cụ | Vai trò |
|---|---|---|
| Source | Odoo 19 + PostgreSQL 15 | Hệ thống nghiệp vụ và database nguồn |
| Simulator | Python/FastAPI + XML-RPC/PostgreSQL | Tạo và cập nhật dữ liệu Odoo |
| Orchestrator | Apache Airflow 3 | Lập lịch, data interval, dependency |
| Ingestion | PySpark/JDBC | Đọc PostgreSQL và ghi Bronze |
| Storage | MinIO/S3 | Lưu file Iceberg |
| Table format | Apache Iceberg | Table, partition, merge, branch |
| Transformation | dbt + dbt-spark | Xây Silver và Gold |
| Query | Trino | Kiểm tra dữ liệu và metrics |
| Alert | Discord callback | Báo lỗi audit |

## 3. Sơ đồ pipeline

```mermaid
flowchart LR
    A[Odoo Web / Simulator] --> B[(PostgreSQL odoo_db)]
    B -->|JDBC theo write_date| C[PySpark Bronze job]
    C --> D[(Iceberg Bronze)]
    C --> M[(Batch metrics)]
    D -->|dbt write WAP| E[(Silver WAP branch)]
    E -->|dbt tests| F{Audit pass?}
    F -->|No| X[Fail + Discord alert]
    F -->|Yes| G[Publish branch -> main]
    G --> H[(Iceberg Silver)]
    H -->|affected keys + full key history| I[(Gold WAP branch)]
    I -->|dbt tests| J{Gold audit pass?}
    J -->|No| X
    J -->|Yes| K[Publish branch -> main]
    K --> L[(Iceberg Gold)]
    L --> N[Trino / BI]
```

## 4. Các file chính

- DAG: `airflow/dags/odoo_hourly.py`
- WAP task group: `airflow/dags/task_groups/dbt_wap.py`
- Bronze ingestion: `spark/jobs/common/bronze.py`
- Gold customer: `dbt/models/gold/dim_customer.sql`
- Gold product: `dbt/models/gold/dim_product.sql`
- Gold order fact: `dbt/models/gold/fact_sales.sql`
- Gold line fact: `dbt/models/gold/fact_product_sales.sql`
- Fact cleanup: `dbt/macros/fact_incremental.sql`
- End-to-end test: `scripts/test_gold_incremental_flow.sql`

## 5. Airflow và data interval

Trong `airflow/dags/odoo_hourly.py`, DAG dùng:

```python
schedule=CronDataIntervalTimetable("0 * * * *", timezone=LOCAL_TZ)
bronze_group >> silver_group >> gold_group
```

Ba group là:

1. `bronze_group`: chạy Spark cho source tables.
2. `silver_group`: chạy dbt trên `models/silver`.
3. `gold_group`: chạy dbt trên `models/gold`.

Airflow dùng interval hoàn chỉnh. Ví dụ UI chọn 10:00–11:00 giờ Việt Nam:

```text
start local = 2026-12-03 10:00:00 +07
end local   = 2026-12-03 11:00:00 +07

start UTC   = 2026-12-03 03:00:00
end UTC     = 2026-12-03 04:00:00
```

`data_interval_start` được truyền thành `silver_processing_time` và `gold_processing_time`. Vì vậy `_processing_time` là đầu interval, còn `_ingestion_ts` là lúc Spark ghi dữ liệu.

## 6. Source Odoo

| Bảng | Grain | Khóa |
|---|---|---|
| `res_partner` | Một customer/partner | `id` |
| `product_template` | Một product template | `id` |
| `product_product` | Một product variant | `id` |
| `sale_order` | Một order | `id` |
| `sale_order_line` | Một order line | `id` |

Ý nghĩa timestamp:

- `create_date`: thời điểm tạo record trong Odoo.
- `write_date`: thời điểm cập nhật lần cuối trong Odoo.

PostgreSQL đang lưu source timestamp theo UTC wall-clock. Bronze đọc bằng:

```sql
write_date >= TIMESTAMP '<start_utc>'
AND write_date < TIMESTAMP '<end_utc>'
```

## 7. Bronze bằng Spark

Code chính là `spark/jobs/common/bronze.py`.

### 7.1. Window và lookback

`parse_hour_window()` làm tròn start về `HH:00:00` và tạo window một giờ:

```text
[start, start + 1 hour)
```

`read_postgres_window()` mở rộng cận dưới:

```text
read_start = interval_start - lookback_hours
read_end   = interval_end
```

Ví dụ interval 10:00–11:00 local, lookback 2 giờ:

```text
read window local = 08:00–11:00
read window UTC   = 01:00–04:00
```

Lookback dùng để bắt late-arriving data hoặc thay đổi đến muộn.

### 7.2. Metadata

Bronze thêm:

```text
_processing_time  = interval_start UTC
_ingestion_ts     = current_timestamp() của Spark
_ingestion_run_id = run_id
```

### 7.3. Ghi Iceberg

Bronze partition theo:

```python
partitionedBy(F.hours(F.col("_processing_time")))
```

Khi bảng tồn tại, job dùng `overwritePartitions()`, nên chạy lại cùng interval sẽ ghi đè partition thay vì append vô hạn.

Trước khi ghi, schema contract được kiểm tra. Thiếu cột bắt buộc thì job dừng để tránh dữ liệu không tương thích.

## 8. Silver bằng dbt

`silver_group` gọi dbt với:

```text
select = path:models/silver
exclude = tag:test
silver_processing_time = data_interval_start UTC
```

Silver chuẩn hóa dữ liệu và bổ sung:

- `_silver_processed_at`
- `_silver_model_name`
- `_record_hash`
- các metadata Bronze như `_processing_time`, `_ingestion_ts`, `_ingestion_run_id`

Silver vẫn giữ source-shaped data và có thể giữ nhiều version theo `id` và `write_date`. Gold sẽ chọn current version hoặc dựng lịch sử tùy model.

## 9. WAP

Mỗi dbt group có chuỗi:

```text
write_wap -> audit_wap -> publish_wap -> emit asset
```

- **Write:** dbt ghi vào Iceberg branch tạm.
- **Audit:** chạy `dbt test` trên branch.
- **Publish:** chỉ fast-forward branch vào `main` nếu audit pass.
- **Metrics:** ghi vào `iceberg.observability.pipeline_batch_metrics`.
- **Asset:** emit asset để downstream có thể theo dõi.

Nếu audit fail, branch không được publish và Airflow gửi cảnh báo.

## 10. Gold incremental theo affected keys

Mỗi Gold model lấy các key xuất hiện trong batch hiện tại:

```sql
where _processing_time =
  cast('{{ var("gold_processing_time") }}' as timestamp)
```

Sau đó model đọc toàn bộ lịch sử Silver của các key đó.

Ví dụ:

```text
batch có partner_id = 102
        |
        +--> lấy toàn bộ history Silver của partner 102
        +--> dựng lại SCD2 cho customer 102
        +--> merge vào Gold theo customer_key = md5(customer_id | write_date)
```

Điều này giúp xử lý incremental nhưng vẫn rebuild đủ lịch sử của key bị ảnh hưởng.

## 11. Customer dimension SCD2

Code: `dbt/models/gold/dim_customer.sql`.

### 11.1. Version source

Các dòng cùng `partner_id` được sắp xếp theo **thứ tự nạp**:

```text
_ingestion_ts   (giờ thật Bronze đọc)
write_date      (phá hòa trong cùng lần nạp)
```

Lý do: Bronze chụp trạng thái hiện tại của Odoo nên bản nạp sau luôn mới hơn. `write_date` không đảm bảo
tăng dần theo từng bản ghi (Odoo lấy giờ bắt đầu transaction, transaction dài ghi sau vẫn mang giờ sớm hơn;
lệch đồng hồ; sim `late_arrival` lùi write_date). Không dùng `_processing_time` để xếp vì backfill một giờ cũ
gắn `_processing_time` cũ cho trạng thái hiện tại (Silver MERGE ghi đè), làm bản mới nhất trông như cũ nhất.

### 11.2. Hiệu lực

- Bản nạp đầu: `valid_from = least(create_date, write_date)`.
- Bản sau có `write_date` lớn hơn mọi bản nạp trước: `valid_from = write_date`.
- Bản sau có `write_date` nhỏ hơn bản đã nạp (đến muộn bị đảo thứ tự): `valid_from` = ngay sau bản trước
  (`timestampadd(MICROSECOND, load_rn, max write_date trước đó)`), nên current luôn là bản nạp sau cùng.
  Không dùng `_processing_time`/`_ingestion_ts` làm giá trị vì Silver ghi đè chúng mỗi lần lookback đọc lại.
- `valid_to = lead(valid_from)`.
- Version cuối: `valid_to = 9999-12-31 23:59:59`, `is_current = true`.

Join as-of:

```sql
d.valid_from <= fact_business_time
AND fact_business_time < d.valid_to
```

### 11.3. Hash và merge

`record_hash` tính trên các trường nghiệp vụ, không tính metadata ingest. Hash giúp phân biệt business change với việc chỉ đọc lại cùng dữ liệu.

Merge key (surrogate PK kiểu Kimball sinh xác định bằng MD5 từ `(customer_id, write_date)`, dòng unknown dùng `'-1'`).
`(id, write_date)` là khóa duy nhất, bất biến của Silver nên key không đổi khi `valid_from` được tính lại:

```text
customer_key
```

Metadata lakehouse gồm:

```text
_lakehouse_created_at
_lakehouse_updated_at
silver_processed_at
gold_processed_at
```

Các trường này dùng cho lineage/audit, không dùng để join fact-dimension.

## 12. Product dimension SCD2

Code: `dbt/models/gold/dim_product.sql`.

Quan hệ:

```text
product_product.product_tmpl_id -> product_template.id
```

Model xử lý:

1. Thay đổi trực tiếp ở `product_product`.
2. Thay đổi ở `product_template`, ảnh hưởng các variant thuộc template.

Các product/template event được tạo thành timeline. Tại mỗi event, model dựng snapshot, tính `record_hash`, loại event không làm thay đổi nội dung, rồi tính `valid_to` bằng `lead(valid_from)`.

Timeline variant và template đều xếp theo thứ tự nạp, cùng quy tắc `valid_from` với customer (template bản đầu bắt đầu 1900).

Merge key (surrogate PK kiểu Kimball sinh xác định bằng MD5 từ `(product_id, write_date variant, write_date template)`,
dòng unknown dùng `'-1'`):

```text
product_key
```

Các trường nghiệp vụ gồm `product_name`, `sku`, `barcode`, `product_type`, `list_price`, `weight`, `volume`, `is_active`, `is_sellable`, `is_purchasable`.

## 13. Order fact accumulating snapshot

Code: `dbt/models/gold/fact_sales.sql`.

### 13.1. Grain

```text
một dòng = một sale_order
merge key = order_id
```

Khi order đổi state, fact được update trên chính dòng đó.

### 13.2. Affected order

Order bị ảnh hưởng nếu order hoặc một line của order xuất hiện trong Silver batch hiện tại. Sau đó model đọc toàn bộ history của order.

### 13.3. Current state

Model chọn current record bằng:

```sql
row_number() over (
  partition by id
  order by _ingestion_ts desc, is_from_batch desc, write_date desc   -- thứ tự nạp, không theo write_date
)
```

### 13.4. Milestone state

Từ state history, model tính:

```text
draft_at     = create_date của đơn
sent_at      = write_date của bản NẠP SỚM NHẤT ở state = sent    (ưu tiên dòng hàng, không có thì lấy từ đơn)
sale_at      = write_date của bản NẠP SỚM NHẤT ở state = sale
cancelled_at = write_date của bản NẠP SỚM NHẤT ở state = cancel
```

Không dùng `min`/`least` trên write_date: một write_date bị lùi (sim lùi write_date của đơn nhưng không lùi
dòng hàng) sẽ kéo mốc sớm sai. Mốc đặt một lần: Gold đã có thì giữ, batch chỉ điền mốc còn trống,
nên incremental cho cùng kết quả với full refresh.

`last_state_change_at` là timestamp mới nhất khi state khác state trước đó.

Ví dụ `draft -> sent -> sale -> cancel` tạo một dòng fact có đủ bốn milestone và `order_state = cancel`.

## 14. Product-line fact accumulating snapshot

Code: `dbt/models/gold/fact_product_sales.sql`.

### 14.1. Grain

```text
một dòng = một sale_order_line sản phẩm
merge key = order_line_id
```

Model lấy history của line bị ảnh hưởng, chọn bản mới nhất và tính các milestone:

```text
draft_at
sent_at
sale_at
cancelled_at
last_state_change_at
```

Các số liệu lấy từ version mới nhất:

```text
quantity
unit_price
discount_percent
line_subtotal
line_tax
line_total
```

Nếu quantity/price đổi nhưng state không đổi, cùng fact row được update và các milestone giữ nguyên.

Join product dimension dùng thời gian nghiệp vụ của order:

```sql
sol.product_id = dp.product_id
AND so.date_order >= dp.valid_from
AND so.date_order < dp.valid_to
```

## 15. Idempotency

Khi chạy lại cùng batch:

1. Bronze overwrite partition theo `_processing_time`.
2. Silver merge theo identity/version.
3. Gold rebuild affected keys.
4. Dimension merge theo surrogate key (`customer_key` / `product_key`, ánh xạ 1-1 với `(natural_key, write_date)`).
5. Fact merge theo `order_id` hoặc `order_line_id`.
6. Hash và `not exists` ngăn bản ghi giống nhau.

Lookback có thể đọc lại một record ở nhiều batch, nhưng không được tạo thêm business version. Cần giữ ổn định processing time và identity/version key khi rerun.

## 16. Script kiểm thử end-to-end

File:

```text
scripts/test_gold_incremental_flow.sql
```

Dữ liệu test hiện tại:

```text
partner_id = 102
order_id = 144
order_line_id = 408, 409
product_id = 19, 95
```

Các phase:

1. **Baseline:** đọc source trước thay đổi.
2. **Dimension update:** update customer 102 và product templates, chạy Bronze → Silver → Gold, kiểm tra version SCD2.
3. **State transition:** đổi order/lines sang `sale`, kiểm tra `sale_at`.
4. **Numeric update:** tăng quantity/price nhưng không đổi state, kiểm tra cùng fact key và milestone không bị reset.
5. **Cancellation:** đổi sang `cancel`, kiểm tra `cancelled_at` và giữ `sale_at`.
6. **Invariant:** kiểm tra một current dimension, không overlap SCD2 và một fact row cho mỗi key.

Sau mỗi phase phải chạy DAG với interval chứa `write_date` vừa cập nhật, rồi chạy các query TRINO tương ứng.

## 17. Query kiểm tra nhanh

### Source mới nhất

```sql
SELECT 'sale_order' AS table_name, MAX(write_date) AS max_write_date
FROM public.sale_order
UNION ALL
SELECT 'sale_order_line', MAX(write_date)
FROM public.sale_order_line;
```

### Unknown product

```sql
SELECT COUNT(*)
FROM iceberg.gold.fact_product_sales
WHERE product_key = '-1';
```

### Một fact row mỗi order

```sql
SELECT order_id, COUNT(*)
FROM iceberg.gold.fact_sales
GROUP BY order_id
HAVING COUNT(*) <> 1;
```

### SCD2 overlap

```sql
SELECT a.customer_id
FROM iceberg.gold.dim_customer a
JOIN iceberg.gold.dim_customer b
  ON a.customer_id = b.customer_id
 AND a.valid_from <> b.valid_from
 AND a.valid_from < b.valid_to
 AND b.valid_from < a.valid_to;
```

Các query kiểm tra phải trả về không có dòng lỗi.

## 18. Lưu ý vận hành

1. `write_date` của Odoo được xử lý theo UTC; interval trên Airflow UI hiển thị theo giờ Việt Nam phải được quy đổi đúng.
2. `valid_from/valid_to` là thời gian nghiệp vụ SCD2, không phải thời gian ingest.
3. `_processing_time` là batch timestamp; `_ingestion_ts` là thời điểm ghi.
4. Accumulating fact cập nhật milestone trên cùng một dòng, không append một dòng cho mỗi state.
5. Update số liệu nhưng giữ nguyên state phải giữ nguyên các milestone state.
6. Lookback có thể làm record xuất hiện lại; Gold phải deduplicate theo identity/version.
7. Khi thay đổi schema Bronze, phải cập nhật schema contract và kiểm thử tương thích trước khi chạy DAG.

