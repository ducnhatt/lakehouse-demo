# Benchmark Bronze

DAG `bronze_benchmark` chỉ chạy một bảng Bronze mỗi lượt, không nối Silver/Gold.
Dùng `airflow_spark_submit.sh → bronze_benchmark_runner.py → bronze_runner.main() → run_bronze_job()`.
`write_mode=production` giữ nguyên writer; tùy chọn `round_robin_2` thay writer trong process benchmark.
DAG mới không có lịch, mặc định paused. Không tự trigger khi tạo file.

## Chuẩn bị và trigger

1. Hoàn tất tạo nguồn; kiểm tra lỗi Simulator, count và MIN/MAX(write_date).
2. Cố định nguồn trong suốt các lượt so sánh. DAG không tự dừng Simulator.
3. Chọn một start_hour có timezone, đúng đầu giờ, đã kết thúc cửa sổ một giờ.
   Phạm vi đọc UTC tương ứng: [start_hour - lookback_hours, start_hour + 1 giờ).
4. Trong Airflow, trigger bronze_benchmark với bảng và cùng cửa sổ cho mọi lượt.
   Baseline: jdbc_partitions=8, jdbc_fetchsize=10000.
5. Chọn mode và giữ nguyên mode giữa các cấu hình so sánh:
   - existing_empty: tạo bảng rỗng bằng DDL bảng Bronze thật trước khi đo load.
   - initial_load: runner tự tạo bảng; chỉ kiểm tra pinned contract khi tạo mới.
6. trial_label dùng để phân biệt baseline/warmup/lần lặp. Không chứa mật khẩu.

Mỗi run dùng namespace `bronze_benchmark_<hash run_id>`, giữ nguyên tên bảng ngắn
để tìm contract. Đích nằm dưới
`s3://lakehouse/warehouse/bronze/_benchmark/<namespace>/<table>`.
Không mở rộng IAM và không tự xóa bất kỳ bảng nào.
Các kết quả được giữ để kiểm tra; theo dõi dung lượng trước các lượt tiếp theo.
Trigger một run mới cho mỗi phép đo, không clear/retry run cũ.

## Phạm vi đo

validate_trial → prepare_empty_target → load_bronze → emit_benchmark_asset.

Đo thời gian task load_bronze và Spark application có tên bench-<table>-p...-f...
Chuẩn bị bảng là Spark application riêng, nằm ngoài thời gian load.
Không dùng tổng thời gian DAG thay cho thời gian ingestion.
Load timeout cố định 60 phút (khác timeout production 10/15 phút), retries=0.
Đây là khác biệt của khung thử nghiệm, không phải thay đổi thuật toán.

Metrics vẫn ghi vào iceberg.observability.pipeline_batch_metrics, layer là
namespace benchmark của từng run. Asset có URI benchmark riêng.
Lọc theo target_table và run_id; không cộng các layer bronze_benchmark_* vào production.
Contract violation vẫn có thể quarantine/alert qua cơ chế production.

Event log dùng volume spark-events/History Server có sẵn.
Collector bên dưới lấy docker stats và cache trực tiếp; analyzer đọc event log. DAG không tự đóng băng nguồn.
Lưu riêng cấu hình, run_id/application_id, count, thời gian task/stage, GC,
shuffle/spill, cache RAM/disk, task ghi có dữ liệu, metadata file và OOM container.
Không suy số task ghi từ số file; phân biệt cache disk và shuffle spill.
Chạy warm-up và ít nhất 3 lượt/cấu hình xen kẽ; giữ cùng trạng thái tải nền.
Một dataset không đổi chưa đủ chứng minh mọi lần đọc giống nhau nếu nguồn vẫn đang ghi.

## Giới hạn

- existing_empty là bảng có schema nhưng không có lịch sử; không đại diện bảng tích lũy nhiều ngày.
- initial_load dùng properties do runner tạo, có thể khác properties đã chỉnh của bảng thật.
- prepare có thể làm nóng catalog/cache; áp dụng cùng quy trình cho mọi lượt.
- Nhiều run làm tăng metadata catalog/observability và dung lượng; không đo vô hạn.
- Mặc định production giữ hash distribution. round_robin_2 chỉ đổi phân phối ghi; partition theo processing_time và cache giữ nguyên.

## Thu thập chỉ số

Không cần build lại image: scripts chạy trên máy host, Python analyzer dùng mount jobs có sẵn.
Bật collector **trước** khi trigger DAG, giữ cửa sổ PowerShell này chạy:

```powershell
.\scripts\benchmark.ps1 collect -OutputDirectory .\tmp\bronze-benchmarks\sale-order-p8-f10000-r1
```

Mặc định lấy mẫu mục tiêu mỗi 5 giây. Mỗi lượt phải dùng thư mục mới.
Sau khi nguồn đã gen xong và cố định cửa sổ đọc, trigger DAG như phần trên.
Collector in application ID khi Spark UI xuất hiện. Chọn application tên
`bench-<table>-p...-f...`, không chọn `bench-prepare-...`.

Khi DAG kết thúc, dùng terminal thứ hai:

```powershell
.\scripts\benchmark.ps1 stop -OutputDirectory .\tmp\bronze-benchmarks\sale-order-p8-f10000-r1
.\scripts\benchmark.ps1 list
.\scripts\benchmark.ps1 report -OutputDirectory .\tmp\bronze-benchmarks\sale-order-p8-f10000-r1 -ApplicationId app-THAY-BANG-ID-THUC
```

`stop` chờ mẫu đang thu xong; đợi terminal collector kết thúc rồi chạy report.
Báo cáo nằm trong thư mục con theo application ID. Lưu thêm run_id, conf và
thời gian task `load_bronze` từ Airflow: thời gian Spark application không bao gồm
phần khởi động spark-submit/JVM trước ApplicationStart.

| File | Nội dung |
|---|---|
| capture.json, capture-end.json | Thời điểm đo, tài nguyên Docker, trạng thái container ban đầu |
| samples.jsonl | Chuỗi mẫu CPU/RAM container, RDD cache RAM/disk, executor và trạng thái OOM/restart |
| summary.md, report.json | Tổng hợp và cảnh báo thiếu dữ liệu; JSON giữ chi tiết |
| stages.csv | Thời gian stage, CPU task, GC, shuffle read/write, spill và task output |
| tasks.csv | Từng task attempt: executor, thời gian, records/bytes, shuffle, spill |
| sql.csv | Thời gian SQL execution và pha đọc/cache, ghi Bronze, hậu kiểm, ghi metrics |
| containers.csv | Đỉnh RAM MiB, CPU phần trăm quan sát được của từng container |
| cache.csv | Cache RAM/disk và số partition cache theo thời điểm |

Analyzer lọc mẫu theo vòng đời application được chọn. Task ghi Bronze được nhận diện
qua SQL plan và output metrics, loại task ghi observability; các attempt thành công
trùng partition không bị cộng hai lần. Kết quả có số task có output, executor thực sự
ghi và tỷ trọng records của task lớn nhất. Không suy task ghi từ số file Parquet.
Task output chưa chứng minh commit Iceberg thành công: đối chiếu trạng thái Airflow
và snapshot của bảng. Giữ event log để xem DAG/stage chi tiết trên History Server.

### Diễn giải và giới hạn đo

- CPU Docker 100% tương đương khoảng một core; CPU task trong event log tính bằng ms.
  RAM Docker không phải JVM heap. Peak execution memory không phải tổng RAM executor.
- Shuffle/spill/cache ghi đơn vị bytes trong CSV; cache disk khác execution/shuffle spill.
- Tổng RAM tại cùng mẫu khác tổng các đỉnh RAM riêng từng container. Báo cáo giữ cả hai.
- Stage/SQL có thể chồng thời gian; không cộng duration để suy tổng thời gian chạy.
  Tổng CPU/GC gồm các attempt; GC có thể trùng khoảng thời gian giữa task.
- Chu kỳ mục tiêu 5s có thể dài hơn do thời gian gọi Docker/API. Timestamp thực được lưu;
  peak ngắn có thể bị bỏ lỡ. Cache API cũng chịu độ trễ cập nhật của Spark.
- Thiếu Spark UI/cache được ghi là chưa quan sát được, không coi là 0. Cache cần thu
  khi application còn chạy; event log hiện tại không đủ để dựng lại peak cache chính xác.
- Không tính overhead Docker Desktop/VM/Windows. Collector có overhead riêng; giữ cùng
  cách thu mẫu cho các lượt so sánh. OOM/restart polling có thể bỏ lỡ trạng thái thoáng qua.
- Analyzer dùng event log JSON không nén như cấu hình hiện tại; chưa hỗ trợ log nén.
  Không xuất Spark EnvironmentUpdate vì có thể chứa cấu hình nhạy cảm.
- Không tự trigger DAG, reset dữ liệu, dừng Simulator hay thay đổi logic Bronze.
## Thử hai task ghi cùng partition giờ

Thêm `write_mode` vào form Trigger (refresh UI nếu chưa thấy):

- `production` (mặc định): writer production không đổi, dùng để đối chứng.
- `round_robin_2`: chỉ cho `existing_empty` và đích `iceberg.bronze_benchmark_<hash>.*`.
  Benchmark wrapper thay hàm writer trong process con; không sửa common/bronze.py.
  Trước overwrite: `repartition(2)` round-robin (đã bỏ explicit sort vì batch chỉ có một processing_time),
  write option `distribution-mode=none` để Iceberg không hash lại theo cùng một giờ.
  Giữ nguyên partition spec, schema, cache, window, credential và hậu kiểm/count/metrics.

Đối chiếu p2_r2 (JDBC 2, writer production) với p2_w2_r1 (JDBC 2, hai writer).
Không dùng p8 làm đối chứng duy nhất vì khi đó đổi cả đọc và ghi.

```json
{
  "table": "sale_order_line",
  "start_hour": "2026-12-11T17:00:00+07:00",
  "lookback_hours": 2,
  "jdbc_partitions": 2,
  "jdbc_fetchsize": 10000,
  "mode": "existing_empty",
  "write_mode": "round_robin_2",
  "trial_label": "p2_w2_r1"
}
```

Bật trước khi trigger:

```powershell
.\scripts\benchmark.ps1 collect -OutputDirectory .\tmp\bronze-benchmarks\sale-order-line-p2-f10000-w2-r1
```

Sau khi DAG xong, terminal khác:

```powershell
.\scripts\benchmark.ps1 stop -OutputDirectory .\tmp\bronze-benchmarks\sale-order-line-p2-f10000-w2-r1
```

Đợi collector hiện Samples saved, rồi xuất đúng application:

```powershell
$dockerExe = 'C:\Users\Admin\AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe'
$apps = (& $dockerExe exec lakehouse-platform-airflow-scheduler-1 python /opt/lakehouse/jobs/benchmark_metrics.py list) | ConvertFrom-Json
$app = $apps | Where-Object { $_.name -like 'bench-sale_order_line-p2-f10000-w2-p2_w2_r1-*' } | Sort-Object start_ms -Descending | Select-Object -First 1
if (-not $app) { throw 'Không tìm thấy đúng application p2_w2_r1; kiểm tra tham số DAG.' }
.\scripts\benchmark.ps1 report -OutputDirectory .\tmp\bronze-benchmarks\sale-order-line-p2-f10000-w2-r1 -ApplicationId $app.id
```

Xác nhận 1.590.000 records, hai task có output và so thời gian SQL bronze_write
(gồm shuffle + writer), tổng application, spill và cache. Repartition vẫn có chi phí,
không giả định hai writer chắc chắn nhanh hơn. Theo dõi số file/kích thước file và partition
qua metadata Iceberg; hai task không mặc định đồng nghĩa chính xác hai file trên mọi dataset.
Thử integration local 10.000 dòng đã cho hai task output, hai file cùng partition giờ,
count không đổi sau overwrite lặp lại. Chưa phải kết quả đo tải thật qua MinIO/Standalone.

Lượt p2_w2_r1 dùng bản writer có explicit sort. Sau khi bỏ sort, dùng trial_label=p2_w2_nosort_r1 và thư mục sale-order-line-p2-f10000-w2-nosort-r1 để không lẫn kết quả cũ. Không thay spark.sql.execution.sortBeforeRepartition: Spark có thể vẫn sort nội bộ khi round-robin, nên chưa đảm bảo hết spill.

## Đo engine Bronze mới từ fac66cd

Các lượt trước fac66cd là baseline lịch sử. `write_mode=production` nay dùng writer mới
(coalesce/giữ partition và distribution-mode none); round_robin_2 là thử nghiệm khác,
không dùng cho phép đo engine mới. Override benchmark đã nhận thêm row_count để tương thích.

DAG đưa rõ `jdbc_target_rows=250000` và `write_target_rows=100000` vào env.
Số jdbc_partitions là trần, không phải số thực tế: 1.590.000 dòng, trần 8 => 7 partition
khi giữ target_rows mặc định. Trần 2 => 2 partition. Ghi còn giới hạn defaultParallelism.

Lượt đầu: giữ dataset/cửa sổ, JDBC 2, fetchsize 10000, existing_empty,
write_mode production, trial_label newprod_p2_r1. Đo tối thiểu:
- Count nguồn/bảng đích đúng 1.590.000; task có output và executor ghi thực tế.
- SQL ghi tổng, từng stage và task; xác nhận không còn Exchange toàn bộ batch ở bước ghi.
  Shuffle rất nhỏ của COUNT/MAX/metrics vẫn có thể tồn tại.
- Cache RAM/disk, execution spill RAM/disk, shuffle bytes, CPU/GC và RAM container.
- Số partition đọc thực tế và strategy even/quantile trong log, lệch thời gian task đọc.
- Số file, record_count và partition giờ trong metadata Iceberg để kiểm tra thêm sau lượt chạy.

Runner lưu benchmark-trial-<hash application name>.json cùng volume event log, chỉ gồm
tham số không nhạy cảm và SHA256 các file thực thi. Analyzer gắn vào report.json.trial_metadata;
log cũ không có manifest thì giá trị null, không gán phiên bản hiện tại ngược cho log cũ.
Không sửa code giữa lúc DAG đang chạy. Không giữ source thay đổi trong các lượt so sánh.

Container dừng thì khởi động stack theo README trước. Không cần build cho thay đổi Python
được bind mount. Kiểm tra form Trigger đã hiện jdbc_target_rows và write_target_rows.
Sau lượt đầu kiểm tra tính đúng, chạy lặp cùng cấu hình để đánh giá dao động; sau đó mới thử
trần JDBC 8 (thực tế dự kiến 7). Chưa đổi fetchsize đồng thời. Nếu so trước/sau khác ngày,
coi là so sánh thăm dò vì trạng thái cache/tải nền có thể khác.