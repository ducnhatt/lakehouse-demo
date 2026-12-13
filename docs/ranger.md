# Ranger và HTTPS Trino — PC lab

Phạm vi: Ranger kiểm soát truy cập **qua Trino**. Spark và dbt/Spark Thrift truy cập Iceberg trực tiếp, chưa chịu policy plugin Trino. Chứng chỉ tự ký và cách triển khai này phục vụ lab.

## 1. Phạm vi và biến cấu hình

Thứ tự cài lần đầu nằm trong [README](../README.md). Tài liệu này cung cấp chi tiết cho các bước bảo mật được README dẫn tới; không cần chạy toàn bộ tài liệu trước khi bắt đầu README. Chạy PowerShell tại thư mục gốc repo.

| Biến | Ý nghĩa |
|---|---|
| `RANGER_POSTGRES_PASSWORD` | Mật khẩu tài khoản PostgreSQL (role) `postgres` của server database Ranger riêng |
| `RANGER_DB_PASSWORD` | Mật khẩu tài khoản PostgreSQL (role) `rangeradmin` mà Ranger dùng kết nối database; image cũng dùng giá trị này để khởi tạo mật khẩu admin UI và tài khoản nội bộ |
| `RANGER_POLICY_USER` / `RANGER_POLICY_PASSWORD` | Tài khoản `trino_policy_reader` dùng tải policy |
| `TRINO_KEYSTORE_PASSWORD` | Mật khẩu file chứng chỉ `trino.p12` |
| `TRINO_INTERNAL_SHARED_SECRET` | Khóa ngẫu nhiên xác thực giao tiếp nội bộ Trino |
| `TRINO_PLATFORM_ADMIN_PASSWORD` | Mật khẩu Trino platform_admin dùng khởi tạo JDBC lookup; không phải mật khẩu Ranger UI |
| `RANGER_DEFAULT_USER_PASSWORD` | Tùy chọn: mật khẩu khởi tạo các user Ranger UI mới, không đổi user đã tồn tại |
| `TRINO_AIRFLOW_PASSWORD` | Mật khẩu gốc user Trino `airflow`, khớp hash trong `password.db` |

**Phân biệt:** `rangeradmin` là role đăng nhập PostgreSQL, được cấu hình bằng `RANGER_DB_USER: rangeradmin` trong Compose; nó không xuất hiện trong danh sách Users/Groups/Roles của Ranger UI. Các role `Admin` và `User` trên UI thuộc hệ thống quyền của Ranger, độc lập với role PostgreSQL.

`RANGER_DB_PASSWORD` cần tối thiểu 8 ký tự, có chữ hoa, chữ thường và số. Tài khoản Ranger UI và tài khoản Trino độc lập dù cùng tên. Không copy mật khẩu thực tế vào repo.

Sinh secret và tạo network bằng bước 1 trong README (`setup.ps1 prepare`). Ranger và platform là hai Compose project riêng; Admin/Solr/Trino giao tiếp qua `lakehouse-security`, database Ranger ở network riêng.

## 2. Tạo tài khoản Trino

`password.db` và `tls/` đã được loại khỏi Git. Dùng công cụ htpasswd để tạo bcrypt cost 10; nhập mật khẩu tại prompt, không đưa vào câu lệnh:

```powershell
docker run --rm -it --entrypoint htpasswd httpd:2.4-alpine -nB -C 10 platform_admin
docker run --rm -it --entrypoint htpasswd httpd:2.4-alpine -nB -C 10 airflow
docker run --rm -it --entrypoint htpasswd httpd:2.4-alpine -nB -C 10 analyst
docker run --rm -it --entrypoint htpasswd httpd:2.4-alpine -nB -C 10 bi_lead
```

Dán đúng bốn dòng kết quả `username:$2y$10$...` vào `infrastructure/trino/password.db`, mỗi user một dòng. Không thêm nháy hoặc thay ký tự `$`. Điền mật khẩu gốc của `airflow` vào `TRINO_AIRFLOW_PASSWORD`, của `platform_admin` vào `TRINO_PLATFORM_ADMIN_PASSWORD` trong `.env`. Giữ riêng mật khẩu analyst/bi_lead để kiểm thử. Không cần tạo user Trino `trino_policy_reader`: đây là tài khoản xác thực với Ranger.

## 3. Tạo chứng chỉ HTTPS

Tạo một lần trên máy; không ghi đè keystore đang dùng. Khi hết hạn cần tạo lại và cập nhật chứng chỉ cho các client.

```powershell
New-Item -ItemType Directory -Force .\infrastructure\trino\tls

docker run --rm -it `
  --mount "type=bind,source=${PWD}/infrastructure/trino/tls,target=/certs" `
  --entrypoint /opt/java/openjdk/bin/keytool apache/ranger:2.9.0 `
  -genkeypair -alias trino -keyalg RSA -keysize 2048 -validity 365 `
  -storetype PKCS12 -keystore /certs/trino.p12 -dname "CN=trino" `
  -ext "SAN=dns:trino,dns:localhost,ip:127.0.0.1"

docker run --rm -it `
  --mount "type=bind,source=${PWD}/infrastructure/trino/tls,target=/certs" `
  --entrypoint /opt/java/openjdk/bin/keytool apache/ranger:2.9.0 `
  -exportcert -rfc -alias trino -keystore /certs/trino.p12 `
  -storetype PKCS12 -file /certs/trino.crt
```

Nhập cùng mật khẩu keystore ở hai lệnh và điền nó vào `TRINO_KEYSTORE_PASSWORD`. `.p12` chứa khóa riêng; Scheduler chỉ mount `.crt` để xác minh server, không tắt kiểm tra TLS.

Tạo truststore một lần để Ranger tin chứng chỉ Trino (file này cũng nằm ngoài Git):

```powershell
docker run --rm -it `
  --mount "type=bind,source=${PWD}/infrastructure/trino/tls,target=/certs" `
  --entrypoint /opt/java/openjdk/bin/keytool apache/ranger:2.9.0 `
  -importcert -alias trino -file /certs/trino.crt `
  -keystore /certs/ranger-trino-truststore.jks -storetype JKS
```

Đặt mật khẩu truststore, nhập lại và gõ `y` khi được hỏi tin chứng chỉ. Compose mount file này vào Ranger tại `/etc/ranger/certs/trino-truststore.jks`; tạo file trước khi bật Ranger.

## 4. Ranger initializer và JDBC metadata lookup

Bước 5 README bật Ranger và chạy `scripts/init_ranger.py` với cấu hình `infrastructure/ranger/ranger_config.json`; không còn dùng file export policy cũ. Script quản lý user, service, role, security zone, policy và tag. Tài khoản user mới trong Ranger có role UI **User**; tài khoản Trino cùng tên được xác thực riêng qua password.db.

`--prune` còn xóa policy Trino và role ngoài cấu hình quản lý, kể cả policy mặc định. Chỉ dùng như hướng dẫn cho instance mới; với hệ thống đã tùy chỉnh, export dự phòng và xem xét thay đổi trước. `--dry-run` chỉ đọc API/in các thao tác dự kiến. Script không đổi password user Ranger đã tồn tại; hai biến reader phải khớp tài khoản trên Ranger.

Sau khi Trino đã bật và catalog đã bootstrap (bước 8 README), vào **Service Manager → Lakehouse Trino → Edit**, kiểm tra:

| Trường | Giá trị / tác dụng |
|---|---|
| Service Name | `lakehouse_trino`, phải khớp tên service trong plugin |
| Username | `platform_admin`, tài khoản Trino dùng lấy metadata |
| Password | Mật khẩu Trino platform_admin, khớp hash trong password.db |
| jdbc.driverClassName | `io.trino.jdbc.TrinoDriver` |
| jdbc.url | URL HTTPS kèm truststore bên dưới |
| Policy Download Users | `trino_policy_reader`, dành cho plugin tải policy |

Giữ role/zone/tag/quyền khác theo initializer. Image Ranger đã có JDBC driver. URL lookup:

```text
jdbc:trino://trino:8443?SSL=true&SSLTrustStorePath=/etc/ranger/certs/trino-truststore.jks&SSLTrustStoreType=JKS&SSLTrustStorePassword=MAT_KHAU_TRUSTSTORE
```

Thay placeholder bằng mật khẩu **truststore JKS** ở mục 3 (URL-encode ký tự đặc biệt); bấm **Test Connection → Save**. Không commit URL chứa mật khẩu. Khi service đã tồn tại, initializer giữ URL JDBC hiện có và không tự cập nhật password lookup; cần sửa đúng trên UI khi đổi mật khẩu Trino.

Lookup đã được kiểm thử catalog/schema/table/column: chọn lần lượt từng cấp, gõ `*` để hiện danh sách rồi chọn tên cụ thể. **Create "*"** là đặt wildcard cho policy. Bảng/cột chỉ xuất hiện khi tồn tại và tài khoản lookup có quyền xem.

## 5. Bật platform và xác nhận

Khởi động và bootstrap theo thứ tự README. Trino nhận tài khoản reader qua biến môi trường, lấy policy của `lakehouse_trino`, và gửi audit tới core Solr `ranger_audits`. Các lệnh sau dùng biến `$stack` khai báo ở bước 7 README.

Sau khi sửa cấu hình trên stack đã chạy, khai báo `$stack` theo README rồi áp dụng:

```powershell
docker compose @stack up -d --no-deps trino airflow-scheduler
docker compose @stack logs --tail 200 trino |
    Select-String -Pattern 'SERVER STARTED|PolicyRefresher|policy evaluators|Unauthenticated|ERROR'
```

Cần thấy SERVER STARTED, policy engine có evaluator và không có lỗi tải policy. Thay riêng XML mà Compose không tạo lại container thì cần restart Trino; thay biến môi trường hoặc mount thì dùng `up` để tạo lại container.

Đăng nhập UI tại https://localhost:8443 bằng username/password **Trino**. Trình duyệt có thể cảnh báo chứng chỉ tự ký. Trino HTTP 8080 không publish ra host và không cho client tự khai báo user để truy vấn.

Kiểm thử dùng chính client của task metrics:

```powershell
# Đúng mật khẩu: trả về số dòng metrics.
docker compose @stack exec -w /opt/airflow/dags airflow-scheduler python -c "from utils.observability import query_trino; print(query_trino('SELECT COUNT(*) AS metric_rows FROM iceberg.observability.pipeline_batch_metrics'))"

# Sai mật khẩu: mong đợi HTTP 401.
docker compose @stack exec -e TRINO_PASSWORD=invalid-test-password -w /opt/airflow/dags airflow-scheduler python -c "from utils.observability import query_trino; print(query_trino('SELECT 1'))"

# Đăng nhập đúng nhưng ngoài quyền: mong đợi PERMISSION_DENIED.
docker compose @stack exec -w /opt/airflow/dags airflow-scheduler python -c "from utils.observability import query_trino; print(query_trino('SELECT id FROM iceberg.bronze.sale_order LIMIT 1'))"

# Analyst đọc Silver qua HTTPS; nhập mật khẩu Trino analyst tại prompt.
docker compose @stack exec -it -e TRINO_USER=analyst -w /opt/airflow/dags airflow-scheduler python -c "import os, getpass; os.environ['TRINO_PASSWORD'] = getpass.getpass('Trino analyst password: '); from utils.observability import query_trino; print(query_trino('SELECT id, email, email_normalized, phone, phone_sanitized FROM iceberg.silver.res_partner ORDER BY id LIMIT 5'))"
```

Cấu hình tag hiện tại dùng HASH cho email và SHOW_LAST_4 cho số điện thoại; không kỳ vọng toàn bộ là NULL như bộ policy cũ. Đối chiếu cùng dòng có giá trị gốc bằng platform_admin; bảng rỗng hoặc cột vốn NULL chưa chứng minh masking. Để đối chiếu, dùng lệnh có getpass trên nhưng đổi `TRINO_USER=platform_admin` và nhập đúng mật khẩu của user đó. Kiểm tra analyst bị chặn đọc Bronze bằng cách đổi SQL sang `SELECT id FROM iceberg.bronze.res_partner LIMIT 1`.

Trong Ranger → Audits → Access, lọc service Lakehouse Trino, user, thời gian và Allowed/Denied. Một query có thể có nhiều audit theo cột; `getColumnMask` Allowed không có nghĩa cho xem giá trị gốc. Cuối cùng trigger DAG `odoo_bronze_hourly` và xác nhận các task emit Asset vẫn Success.

Thực hiện checklist này trên từng máy sau setup; không suy ra mọi policy/row filter đã đúng chỉ từ một query thành công. Luồng Spark/dbt không đi qua plugin Ranger của Trino.

## 6. Lỗi đã gặp và lưu trữ

- **Setup lỗi mật khẩu:** xem log Admin; mật khẩu quản trị phải đạt quy tắc Ranger. Web UI lên chưa có nghĩa setup hoàn tất.
- **Đổi .env nhưng PostgreSQL báo sai mật khẩu:** database trên volume giữ mật khẩu cũ. Đồng bộ đúng role bằng psql `\password rangeradmin` hoặc `\password postgres` dưới tài khoản quản trị, rồi tạo lại Admin. Không xóa volume để sửa lỗi mật khẩu. Đổi `.env` không tự đổi password Ranger UI đã khởi tạo.
- **Unauthenticated access not allowed:** kiểm tra reader đã có Policy Download Users và hai biến RANGER_POLICY_* trong Trino. Mật khẩu download khác với mật khẩu truy vấn.
- **Lookup HTTP 400, log báo CSRF:** đăng xuất/đăng nhập lại Ranger hoặc thử cửa sổ ẩn danh; không tắt CSRF. **PKIX / truststore password incorrect:** kiểm tra mount, chứng chỉ và mật khẩu truststore trong JDBC URL.
- **CERTIFICATE_VERIFY_FAILED:** kiểm tra chứng chỉ `.crt`, SAN `trino`, thời hạn và mount trong Scheduler. Không tắt verify TLS.
- **401:** kiểm tra mật khẩu Trino khớp hash password.db. **PERMISSION_DENIED:** đã qua xác thực nhưng policy không cấp thao tác/tài nguyên.
- **Policy trùng resource:** chỉnh policy hiện có, ví dụ `all - queryid`, thay vì tạo bản thứ hai có resource giống hệt.
- **Orphan warning khi chỉ dùng một file Compose:** Spark/Airflow vẫn cần; không dùng `--remove-orphans` để xóa chúng.
- Script setup của image có thể in biến môi trường chứa secret vào log. Che thông tin trước khi chia sẻ; không commit log.

Database policy nằm trong `lakehouse-ranger_ranger-db-data`, audit trong `lakehouse-ranger_ranger-solr-data`. `ranger_config.json` là cấu hình khai báo của initializer, không thay thế backup database; giữ cấu hình này đồng bộ với thay đổi được duyệt trên UI. Export policy chỉ là một phần cấu hình, không chứa mật khẩu hoặc chứng chỉ. Tài khoản admin chỉ quản trị Ranger, platform_admin quản trị truy vấn Trino.

## Nguồn chính thức

- [Apache Ranger Docker images và QuickStart](https://hub.docker.com/r/apache/ranger)
- [Trino Ranger access control](https://trino.io/docs/current/security/ranger-access-control.html)
- [Trino password file authentication](https://trino.io/docs/current/security/password-file.html)
- [Trino TLS/HTTPS](https://trino.io/docs/current/security/tls.html)
- [Trino internal shared secret](https://trino.io/docs/current/security/internal-communication.html)
