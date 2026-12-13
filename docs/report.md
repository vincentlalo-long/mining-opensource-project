# Báo cáo cuối kỳ: Mining the Global Open-Source Software Ecosystem

**Học phần:** IT4931 - Lưu trữ và Xử lý Dữ liệu lớn (Big Data Storage and Processing)  
**Đơn vị:** Trường Công nghệ Thông tin và Truyền thông, Đại học Bách khoa Hà Nội  
**Giảng viên hướng dẫn:** Nguyễn Bình Minh  
**Đề tài:** Capstone Project 3: Mining the Global Open-Source Software Ecosystem  
**Nhóm thực hiện:**
- Nguyễn Trí Hiếu (202416203): Thu thập dữ liệu và xử lý bán cấu trúc (Ingestion & Semi-Structured)
- Phạm Gia Linh (202416262): Xử lý phân tán và mô hình hóa dữ liệu (Distributed Processing & Data Model)
- Nguyễn Đăng Long (202400057): Hạ tầng nền tảng, phục vụ truy vấn và độ tin cậy (Platform, Serving & Reliability)

---

## 1. Tóm tắt (Abstract)

Báo cáo trình bày thiết kế, triển khai và đánh giá thực nghiệm một nền tảng dữ liệu phân tán theo kiến trúc Lakehouse trên cụm Kubernetes (`k3d-gh`) nhằm thu thập, chuẩn hóa và phân tích sự tiến hóa của hệ sinh thái mã nguồn mở toàn cầu từ tập dữ liệu sự kiện công khai GH Archive (định dạng `.json.gz` theo giờ UTC).

Hệ thống được phát triển và nghiệm thu theo hai giai đoạn nối tiếp trên cùng một kho mã nguồn, chuyển đổi môi trường hoàn toàn qua tệp cấu hình:
1. Giai đoạn 1 (Cụm Kubernetes cục bộ `k3d-gh` và MinIO, Mục 2 đến Mục 6): Nạp và xử lý 22 ngày liên tiếp (`2024-01-01-0` đến `2024-01-22-23`, gồm 528 giờ; tổng dung lượng 528 tệp `.json.gz` đo từ `manifest.csv` cục bộ tại thời điểm nạp là 44.59 GB tương đương 41.52 GiB / `44,586,262,139` bytes). Quá trình xử lý ghi nhận `102,592,512` bản ghi ở `bronze.events` và `102,592,407` sự kiện duy nhất ở `silver.events` sau khi loại bỏ 105 bản ghi trùng lặp (0 xung đột nội dung). Toàn bộ 11 bảng Silver định kiểu và 8 bảng Gold đều cho số lượng bản ghi khớp tuyệt đối khi đối chiếu giữa Spark và Trino.
2. Giai đoạn 2 (Triển khai và nghiệm thu toàn tháng 01/2024 trên Đám mây AWS `k3d-gh-aws`, EC2 `m7i.4xlarge` và AWS S3 Standard, Mục 7): Cô lập hai namespace `gh` (Main) và `gh-demo` (Sandbox), mở rộng nạp trọn 31 ngày (744 giờ, 64.68 GB raw `.json.gz` trên S3, `148,031,128` bản ghi Bronze, `148,030,496` bản ghi Silver/Gold, 101.90 GB Iceberg active trên S3). Khi chạy lại `EXP-023` trên cùng ba mốc `10M → 50M → 100M+` ở AWS (2 workers / 8 cores / 16 GiB RAM), toàn bộ 5.46 GB spill ở cục bộ giảm về 0 B, thời gian mốc 102.59M giảm từ 46.69s xuống 20.20s (thông lượng 5.08M events/s). Hệ thống đồng thời vượt qua kiểm thử phục vụ đồng thời 8/8 biểu đồ trên tập 148M (`AWS-SERVING-001`), 3 lượt tiêm lỗi worker lặp (`EXP-024`, phát hiện ≈ 2.1s, worker thay thế 24-25s, khớp SHA-256 100%) và tự phục hồi sau chu kỳ dừng/bật EC2 trong 52s.

Các kết quả thực nghiệm chính gồm:
1. So sánh định dạng lưu trữ (`EXP-001`): Iceberg/Parquet giảm dung lượng 11.01× so với JSON giải nén (`12.88 GB → 1.17 GB`) và 1.55× so với `.json.gz` (`1.81 GB → 1.17 GB`); giảm thời gian quét chiếu cột 1.94× (`4.22s → 2.17s`), độ trễ truy vấn phân tích lạnh (cold run) 4.34× (`4.77s → 1.10s`) và truy vấn ấm (warm run) 1.59× (`4.35s → 2.74s`).
2. So sánh bố cục phân vùng và nén dữ liệu (`EXP-022`): Bố cục `days(created_at)` kết hợp nén Iceberg (`rewrite_data_files`, chiến lược `binpack`) duy trì cấu trúc tệp cân bằng hơn so với `(days(created_at), event_type)`, vốn làm tăng 15× số phân vùng, để lại 63.3% tệp dưới ngưỡng `1 MiB` sau khi nén và độ lệch phân vùng đạt 7.77×.
3. Khả năng mở rộng `10M → 50M → 100M+` và phân tích kế hoạch thực thi (`EXP-023`): Trên `gh_ecosystem.silver.events` (2 worker, 4 cores, `executor_memory=1536m`), khi khối lượng dữ liệu tăng 7.89× (`13.00M → 102.59M`), thời gian thực thi tăng dưới tuyến tính 5.32× (`8.78s → 34.35s → 46.69s`), thông lượng đạt 2.20M events/s. So với cấu hình tài nguyên thấp ban đầu (`2 cores`, `512m`, `bronze.events`, `216.24s`, `9.58 GB` spill), cấu hình chuẩn (`4 cores`, `1536m`, `silver.events`) giảm thời gian thực thi 4.63×, cắt tổng spill xuống `5.46 GB` và chuyển chi phí chi phối từ `spill` sang `shuffle`.
4. Kiểm thử chịu lỗi và tính bất biến (`EXP-024`): Khi chấm dứt trực tiếp một pod `spark-worker` trong quá trình chạy job `gold`, driver phát hiện sự cố sau 2.59s, Kubernetes khởi tạo pod thay thế đạt trạng thái `Ready` sau 18.84s, và Spark tự lập lịch lại tác vụ để hoàn tất ghi đè nguyên tử sau 129.03s. Đối chiếu 8/8 bảng Gold trên Trino với lượt chạy đối chứng không lỗi cho kết quả khớp hoàn toàn (`idempotent = 1`).
5. Tiến hóa lược đồ Iceberg trên dữ liệu thực tế: Ở quy mô 102.59M sự kiện, quá trình kiểm tra hợp đồng ghi nhận sự tồn tại của bản ghi GH Archive bị ẩn nội dung có `payload = "{}"` (`IssueCommentEvent`, `event_id=34634096758`) và áp dụng `ALTER TABLE ... ALTER COLUMN ... DROP NOT NULL` để mở rộng tính tương thích lược đồ mà không làm sai lệch đối chiếu số dòng.

---

## 2. Đặt vấn đề, Khảo sát nguồn dữ liệu và Quy hoạch dung lượng

### 2.1. Câu hỏi nghiên cứu và đặc thù dữ liệu bán cấu trúc
Nghiên cứu giải quyết câu hỏi trọng tâm: Làm thế nào thiết kế một nền tảng lưu trữ và xử lý dữ liệu có khả năng mở rộng nhằm mô tả sự tiến hóa của hệ sinh thái mã nguồn mở toàn cầu và phát hiện sớm các kho lưu trữ hoặc cộng đồng có tốc độ tăng trưởng bất thường?

Tập dữ liệu đầu vào GH Archive (các tệp nén `.json.gz` phân tách theo từng giờ UTC) thể hiện bốn đặc trưng thách thức của dữ liệu bán cấu trúc ở quy mô lớn:
1. Cấu trúc `payload` đa hình và lồng sâu: Định dạng đối tượng JSON bên trong `payload` thay đổi theo từng `event_type` (ví dụ `PushEvent` chứa mảng `commits[]`, `PullRequestEvent` chứa cấu trúc `pull_request.base.ref`, trong khi `IssueCommentEvent` chứa `issue.pull_request.url`).
2. Phân bố dữ liệu lệch (Data Skew): Lưu lượng tập trung không đều theo loại sự kiện (`PushEvent` chiếm khoảng hai phần ba tổng số bản ghi) và theo nhóm kho lưu trữ lớn hoặc tài khoản tự động hóa (CI/CD bots).
3. Tính tùy chọn của thuộc tính và ngoại lệ ở quy mô lớn: Trường `org` vắng mặt ở đa số bản ghi (83.47% trong giờ mẫu); khi mở rộng lên hàng trăm triệu sự kiện còn xuất hiện các bản ghi bị thu hồi nội dung có `payload = "{}"`.
4. Yêu cầu toàn vẹn và khả năng chạy lại (Idempotency): Quá trình tải hàng trăm tệp nén qua mạng đòi hỏi cơ chế manifest kiểm tra mã băm SHA-256 và toàn vẹn gzip CRC để tránh nạp dữ liệu lỗi hoặc ghi trùng lặp khi phục hồi.

### 2.2. Kết quả khảo sát nguồn dữ liệu
- Khảo sát 1 giờ mẫu (`2024-01-01-0.json.gz`): Ghi nhận `153,619` sự kiện, dung lượng nén 74.53 MB (`74,527,660` B / ≈ 71.08 MiB), dung lượng giải nén 503.25 MB (`503,253,982` B / ≈ 479.94 MiB), 0 dòng lỗi cú pháp JSON và 0 mã `event_id` trùng lặp. Dữ liệu bao gồm 15 loại sự kiện; trường `org` vắng mặt ở `128,230 / 153,619` bản ghi (83.47%), trong khi các trường cốt lõi (`id`, `type`, `actor`, `repo`, `payload`, `public`, `created_at`) hiện diện đầy đủ 100%.
- Khảo sát 24 giờ liên tiếp (`2024-01-01-0..23`): Tổng cộng `3,879,843` sự kiện, dung lượng nén 1,811.82 MB (`1,811,820,137` B / ≈ 1.69 GiB), dung lượng giải nén 12,876.44 MB (`12,876,438,167` B / ≈ 11.99 GiB), không phát sinh giờ lỗi.

### 2.3. Quy hoạch dung lượng và phạm vi dữ liệu thực tế
- Ước tính tuyến tính cho khung 30 ngày: Dựa trên mẫu 24 giờ ngày `2024-01-01`, quy hoạch 30 ngày tương ứng khoảng 54.35 GB nén (≈ 116.40M sự kiện), nằm trong dải dung lượng khuyến nghị 30-80 GB của đề tài và trong ngân sách lưu trữ raw `64 GiB` (`68,719,476,736` B).
- Phạm vi thực tế đã nạp (`2024-01-01-0` đến `2024-01-22-23`): Do lưu lượng các ngày làm việc đầu tháng 1/2024 dao động từ 4.7M đến 5.5M sự kiện/ngày (cao hơn ngày `2024-01-01` là 3.88M), sau 22 ngày (528 giờ, 44.59 GB / 41.52 GiB nén) tổng sản lượng đã đạt `102,592,512` sự kiện raw (`102,592,407` sự kiện sau khử trùng lặp), đáp ứng đầy đủ ba mốc quy mô `10M`, `50M` và `100M+` cho thí nghiệm mở rộng.

---

## 3. Kiến trúc nền tảng và Triển khai trên Kubernetes

### 3.1. Kiến trúc tổng thể hệ thống

```text
                        ┌────────────────────────────────────────────────────────────┐
                        │           Kubernetes Cluster (k3d-gh: 1 server + 2 agents) │
                        │                                                            │
 GH Archive (.json.gz)  │  ┌───────────┐    ┌───────────────────────────┐            │
 2024-01-01..2024-01-22 ├──▶ MinIO S3  ├───▶│ Apache Spark 3.5.5 (2×W)  │            │
 (528h · 44.59 GB)      │  │ raw/      │    │ • Bronze (raw JSON→Parq)  │            │
  + SHA-256 manifest    │  │ bronze/   │◀──▶│ • Silver (dedup + 11 type)│            │
                        │  │ silver/   │    │ • Gold   (8 metric tables)│            │
                        │  │ gold/     │    └─────────────┬─────────────┘            │
                        │  └─────┬─────┘                  │ Iceberg v2 (Parquet)     │
                        │        │                        ▼                          │
                        │        │            ┌───────────────────────┐              │
                        │        │            │ Postgres JDBC Catalog │              │
                        │        │            │ (Shared Spark↔Trino)  │              │
                        │        │            └───────────┬───────────┘              │
                        │        │                        ▼                          │
                        │        └────────────▶┌─────────────────────┐               │
                        │                      │ Trino 484 (SQL)     │               │
                        │                      └──────────┬──────────┘               │
                        │                                 ▼                          │
                        │                      ┌─────────────────────┐               │
                        │                      │ Apache Superset 4.1 │               │
                        │                      │ (8 Mandatory Charts)│               │
                        │                      └─────────────────────┘               │
                        └────────────────────────────────────────────────────────────┘
  Điều phối duy nhất qua `Makefile` + `CONFIG=config/*.yml` (local parity & cluster parity)
```

### 3.2. Môi trường phần cứng và phân bổ tài nguyên cụm `k3d-gh`
Toàn bộ hệ thống và các thí nghiệm được triển khai trên máy chủ chạy Fedora Linux (kernel `7.2.13-200.fc44.x86_64`), vi xử lý AMD Ryzen 7 7735HS (8 nhân / 16 luồng), bộ nhớ 14 GiB RAM (8.0 GiB swap), sử dụng Docker `29.9.2`, k3d `v5.9.0` và `kubectl v1.37.2`. Cụm Kubernetes `gh` được tạo bằng k3d gồm 1 nút điều khiển (`k3d-gh-server-0`) và 2 nút tính toán (`k3d-gh-agent-0`, `k3d-gh-agent-1`). Các thành phần dịch vụ và hạn mức tài nguyên cấp phát được tổng hợp như sau:

| Thành phần | Phiên bản Image | Tài nguyên Request / Limit | Chức năng chính |
|---|---|---|---|
| MinIO | `bitnamilegacy/minio:2025.7.23-debian-12-r5` | `100m / 256Mi` → `500m / 512Mi`, PVC `5Gi` | Lưu trữ đối tượng tương thích S3 cho 4 vùng `raw`, `bronze`, `silver`, `gold`. |
| PostgreSQL | `postgres:16-alpine` | `50m / 128Mi` → `500m / 512Mi`, PVC `1Gi` | Cơ sở dữ liệu Iceberg JDBC Catalog (`iceberg_catalog`) dùng chung cho Spark và Trino. |
| Spark Master | `gh-spark:3.5.5-iceberg1.10.0` | `100m / 256Mi` → `500m / 512Mi` | Quản lý tài nguyên và điều phối cụm Spark Standalone (`spark://spark-master:7077`). |
| Spark Worker | `gh-spark:3.5.5-iceberg1.10.0` | Mặc định: `250m / 768Mi` → `1 CPU / 1536Mi` (`--memory 768m`); thí nghiệm `EXP-023` mở rộng 2 replicas (`2 cores / 2g`) | Thực thi các tác vụ `bronze`, `silver`, `gold`, thí nghiệm hiệu năng và kiểm thử tiêm lỗi. |
| Trino | `trinodb/trino:484` | `250m / 1Gi` → `1 CPU / 1536Mi` (`-Xmx1G`, `query.max-memory=512MB`) | Máy truy vấn SQL phân tán đọc trực tiếp bảng Iceberg/Parquet qua JDBC Catalog. |
| Superset | `gh-superset:4.1.2` | `250m / 512Mi` → `1 CPU / 1Gi`, PVC `1Gi` | Tầng trực quan hóa, quản lý bộ lọc tương tác và truy vấn SQL Lab kết nối Trino. |

### 3.3. Các quyết định kiến trúc và phương án không lựa chọn

| Hạng mục | Phương án lựa chọn | Phương án không lựa chọn và cơ sở đánh giá |
|---|---|---|
| Môi trường triển khai | Cụm Kubernetes `k3d-gh` (1 server + 2 agents) sử dụng Spark Driver Job và Worker Deployment. | Docker Compose đơn máy: không đáp ứng yêu cầu triển khai phân tán của đề bài và không hỗ trợ kiểm thử cơ chế tự phục hồi pod của Kubernetes. |
| Quản lý siêu dữ liệu (Catalog) | Sử dụng chung một Iceberg JDBC Catalog trên PostgreSQL (`gh_ecosystem` phía Spark, `iceberg` phía Trino), tự động đối chiếu số dòng Spark ↔ Trino sau mỗi job. | Catalog riêng lẻ hoặc đọc trực tiếp JSONL: dễ phát sinh sai lệch siêu dữ liệu giữa tầng ghi (Spark) và tầng truy vấn (Trino). |
| Quản lý cấu hình | Toàn bộ đường dẫn, bucket và tham số tài nguyên được nạp động từ tệp cấu hình môi trường, bảo đảm cùng một mã nguồn chạy được cả cục bộ lẫn trên cụm. | Cố định đường dẫn trong mã nguồn hoặc tách nhánh xử lý riêng cho cụm: làm giảm khả năng kiểm thử cục bộ và tăng rủi ro sai lệch môi trường. |
| Chuẩn hóa giao diện vận hành | Mọi bước (`up`, `ingest`, `bronze`, `silver`, `gold`, `all`, `serve`, `exp`, `fault`, `test`, `check`) được điều phối qua một điểm vào duy nhất. | Các kịch bản độc lập rời rạc: gây khó khăn cho việc tái lập thí nghiệm và kiểm soát phụ thuộc giữa các bước. |
| Thực thi tổng hợp tầng Gold | Cài đặt toàn bộ 8 bảng Gold bằng Spark SQL thuần trên JVM (Catalyst/AQE) và tự nối theo ngày dương lịch (`date_add`) cho chỉ số tăng trưởng. | Python UDF (tốn chi phí tuần tự hóa ở mốc 100M+ sự kiện) và hàm cửa sổ `LAG()` (so sánh sai các ngày không liên tiếp khi kho lưu trữ gián đoạn hoạt động). |

---

## 4. Thiết kế lưu trữ, Hợp đồng lược đồ và Quy trình Raw → Curated

### 4.1. Phân vùng lưu trữ theo mô hình Medallion
Hệ thống tổ chức dữ liệu theo bốn vùng lưu trữ độc lập trên MinIO. Trong thiết kế hiện tại, bảng `bronze.events` được quản lý dưới thư mục warehouse mặc định của Iceberg catalog (`s3://bronze/warehouse/bronze/events`), còn toàn bộ các bảng thuộc tầng Silver và Gold sử dụng mệnh đề `LOCATION` tường minh theo từng bucket (`s3://silver/<entity>` và `s3://gold/<entity>`).

| Tầng | Vị trí lưu trữ trên MinIO | Định dạng | Khóa phân vùng | Grain và chính sách ghi |
|---|---|---|---|---|
| Raw | `s3://raw/<hour>.json.gz` | `.json.gz` | Theo giờ UTC (`YYYY-MM-DD-H`) | Lưu trữ nguyên bản bất biến; xác thực SHA-256 và gzip CRC qua manifest. |
| Bronze | `s3://bronze/warehouse/bronze/events` | Iceberg v2 / Parquet | `days(created_at)` | `bronze.events`: 1 dòng cho mỗi bản ghi hợp lệ từ raw, giữ nguyên các bản ghi trùng `event_id`. Ghi đè chọn lọc theo các ngày bị ảnh hưởng, bảo toàn các tệp nguồn khác cùng ngày. |
| Silver | `s3://silver/<entity>` | Iceberg v2 / Parquet | `days(created_at)` (trừ `conflicts` không phân vùng) | `silver.events` (1 dòng cho mỗi `event_id` duy nhất), `silver.conflicts` và 11 bảng theo loại sự kiện. Ghi đè snapshot toàn cục bất biến (`overwrite(true)`). |
| Gold | `s3://gold/<entity>` | Iceberg v2 / Parquet | `event_date` | 8 bảng tổng hợp phân tích phục vụ trực tiếp Trino và Superset. Ghi đè snapshot toàn cục bất biến. |

Tổng dung lượng lưu trữ thực đo trên toàn bộ các tầng đã xử lý (curated) cho mẫu nghiệm thu 24 giờ (`2024-01-01`, `3,879,843` sự kiện raw/bronze, `3,879,837` sự kiện silver, dung lượng raw `.json.gz` là `1.81 GB`) đạt `2.70 GB` (`2,701,181,401` B), phân bổ gồm `1.17 GB` (`1,169,154,591` B) tại `bronze.events`, `1.17 GB` (`1,169,131,225` B) tại `silver.events`, `0 B` tại `silver.conflicts`, `356.07 MB` trên 11 bảng Silver định kiểu và `6.82 MB` trên toàn bộ 8 bảng Gold.

### 4.2. Đặc tả lược đồ sự kiện và ánh xạ Raw → Bronze → Silver

#### (a) Lược đồ chung của `bronze.events` và `silver.events` (9 cột)
Tầng Bronze trích xuất 6 trường định danh và thời gian dùng chung để hỗ trợ lọc và gom nhóm, giữ nguyên trường `payload` dưới dạng chuỗi JSON chuẩn hóa thay vì làm phẳng lược đồ (schema flattening) ngay tại bước nạp thô nhằm tránh gãy quy trình khi cấu trúc sự kiện thay đổi, đồng thời bổ sung 2 cột truy vết nguồn gốc (`ingested_at`, `source_file`). Các bản ghi thiếu trường bắt buộc hoặc sai kiểu dữ liệu sẽ dừng xử lý ngay (fail-fast) thay vì ép kiểu ngầm.

| Tên cột | Trường nguồn JSON | Kiểu Spark / Iceberg | Cho phép `NULL` | Quy ước hợp đồng |
|---|---|---|---|---|
| `event_id` | `$.id` | `string` | Không | Khóa duy nhất sau tầng Silver; tầng Bronze giữ nguyên bản ghi trùng. |
| `event_type` | `$.type` | `string` | Không | Chấp nhận mọi chuỗi khác rỗng nhằm không loại bỏ các loại sự kiện mới. |
| `actor_id` | `$.actor.id` | `long` / `bigint` | Không | Số nguyên dương 64-bit định danh người dùng. |
| `repo_id` | `$.repo.id` | `long` / `bigint` | Không | Số nguyên dương 64-bit định danh kho lưu trữ. |
| `org_id` | `$.org.id` | `long` / `bigint` | Có | Giá trị `NULL` khi sự kiện không thuộc tổ chức (≈ 83.5% bản ghi). |
| `created_at` | `$.created_at` | `timestamp` (UTC) | Không | Chuẩn hóa múi giờ UTC; dùng làm khóa phân vùng `days(created_at)`. |
| `payload` | `$.payload` | `string` | Không | Chuỗi JSON đã chuẩn hóa khóa; tách cấu trúc chi tiết ở tầng Silver. |
| `ingested_at` | `$ingested_at` | `timestamp` (UTC) | Không | Thời điểm nạp từ manifest, làm tiêu chí ưu tiên khi khử trùng lặp. |
| `source_file` | `$source_file` | `string` | Không | URL chuẩn GH Archive giúp đồng nhất thông tin nguồn giữa cục bộ và cụm. |

#### (b) Ánh xạ từ `silver.events` sang 11 bảng Silver theo loại sự kiện
Từ `silver.events`, hợp đồng lược đồ v1 xây dựng 11 bảng định kiểu (typed tables) bao phủ `101,625,874 / 102,592,407` (99.06%) tổng lưu lượng trong 22 ngày. Bốn loại sự kiện có tần suất thấp (`CommitCommentEvent`, `GollumEvent`, `MemberEvent`, `PublicEvent`, tổng `966,533` bản ghi, chiếm 0.94%) không tách bảng riêng trong phiên bản v1 nhưng vẫn được lưu trữ đầy đủ tại `silver.events` theo chính sách bảo toàn loại sự kiện chưa định kiểu.

| Bảng Silver định kiểu | Số cột `payload` | Các thuộc tính trích xuất chính | Số bản ghi thực đo 22 ngày |
|---|---:|---|---:|
| `silver.push_events` | 7 | `push_id`, `size`, `distinct_size`, `ref`, `head`, `before`, `commit_count` (`size(commits)`) | 67,841,930 (66.13%) |
| `silver.create_events` | 3 | `ref`, `ref_type`, `master_branch` | 10,776,353 (10.50%) |
| `silver.pull_request_events` | 7 | `action`, `pull_request_id`, `pull_request_number`, `body`, `merged`, `base_ref`, `head_ref` | 6,068,589 (5.92%) |
| `silver.watch_events` | 1 | `action` | 4,223,676 (4.12%) |
| `silver.issue_comment_events` | 6 | `action`, `issue_id`, `issue_number`, `comment_id`, `comment_body`, `pull_request_url` | 3,971,739 (3.87%) |
| `silver.delete_events` | 2 | `ref`, `ref_type` | 2,481,642 (2.42%) |
| `silver.pull_request_review_events` | 5 | `action`, `pull_request_id`, `pull_request_number`, `review_id`, `review_state` | 1,954,060 (1.90%) |
| `silver.issues_events` | 5 | `action`, `issue_id`, `issue_number`, `body`, `pull_request_url` | 1,639,856 (1.60%) |
| `silver.pull_request_review_comment_events` | 5 | `action`, `pull_request_id`, `pull_request_number`, `comment_id`, `path` | 1,173,903 (1.14%) |
| `silver.fork_events` | 2 | `forkee_id`, `forkee_full_name` | 1,009,579 (0.98%) |
| `silver.release_events` | 5 | `action`, `release_id`, `tag_name`, `draft`, `prerelease` | 484,547 (0.47%) |

### 4.3. Khử trùng lặp toàn cục và tối ưu hóa tầng Silver ở quy mô 102.6M+
- Quy tắc khử trùng lặp (`dedup_winner`): Với các bản ghi có cùng `event_id` trong `bronze.events`, bản ghi đại diện được chọn theo thứ tự tất định `(ingested_at ASC, source_file ASC, sha256(canonical_content) ASC)`. Mọi nhóm khóa trùng có từ hai giá trị băm nội dung trở lên được ghi nhận vào bảng `silver.conflicts`.
- Tối ưu hóa thực thi ở quy mô 100M+:
  - Hạn chế của thiết kế ban đầu: Việc đẩy toàn bộ dữ liệu (bao gồm chuỗi `payload`) qua Python RDD `mapPartitions` để tính SHA-256, áp dụng `Window.partitionBy("event_id")` trên toàn tập và lưu đệm `persist(StorageLevel.DISK_ONLY)` đồng thời 11 DataFrame làm nhu cầu dung lượng đĩa tạm ước tính tăng lên khoảng 160 GB, vượt quá khả năng lưu trữ của cụm `k3d-gh`.
  - Giải pháp tối ưu hóa:
    1. Khử trùng lặp hai nhánh: Thực hiện gom nhóm trước trên riêng cột `event_id` để xác định tập khóa có `count > 1`. Hơn 99.999% bản ghi duy nhất được tách bằng phép nối `left_anti` và xử lý trực tiếp mà không qua bước băm Python hay `Window` shuffle; chỉ 105 nhóm khóa trùng đi qua nhánh tính SHA-256.
    2. Kiểm tra hợp lệ một lượt trên JVM: Sử dụng hàm native `F.from_json(..., mode="PERMISSIVE")` để kiểm tra toàn bộ 11 loại sự kiện trong một lượt quét trên JVM, chỉ gọi bộ kiểm tra chi tiết đối với bản ghi phát hiện bất thường.
    3. Ghi tuần tự từng bảng định kiểu: Đọc trực tiếp từ `silver.events` đã commit và ghi tuần tự từng bảng trong 11 bảng định kiểu, loại bỏ hoàn toàn việc lưu đệm `DISK_ONLY` đồng thời.

### 4.4. Tiến hóa lược đồ Iceberg trên dữ liệu thực tế
Trong quá trình xử lý tập dữ liệu 22 ngày, bộ kiểm tra hợp đồng ghi nhận sự xuất hiện của bản ghi GH Archive bị ẩn nội dung có `payload = "{}"` (ví dụ `IssueCommentEvent`, `event_id=34634096758`, thời điểm `2024-01-07 22:35:26 UTC`). Thay vì loại bỏ bản ghi (gây sai lệch đối chiếu giữa `silver.events` và bảng định kiểu) hoặc bỏ qua bước kiểm tra kiểu dữ liệu, hệ thống vẫn duy trì cơ chế fail-fast đối với JSON sai cú pháp/sai kiểu, đồng thời tiến hóa các cột trích xuất từ `payload` sang cho phép `NULL` thông qua câu lệnh DDL của Iceberg:

```sql
ALTER TABLE <catalog>.silver.<typed_table> ALTER COLUMN <payload_col> DROP NOT NULL
```

Kết quả chạy toàn quy trình trên 22 ngày (`2024-01-01..2024-01-22`) ghi nhận `102,592,512` bản ghi ở `bronze.events`, `102,592,407` bản ghi ở `silver.events` (105 bản ghi trùng được loại bỏ, 0 xung đột, 11/11 bảng định kiểu khớp giữa Spark và Trino) và `102,592,407` sự kiện tổng hợp ở tầng `gold` với 8/8 bảng khớp giữa Spark và Trino.

---

## 5. Phân tích phân tán và Tầng phục vụ trực quan hóa

### 5.1. Mô hình 8 bảng Gold
Toàn bộ 8 bảng Gold được cài đặt bằng Spark SQL thuần (không dùng Python UDF), phân vùng theo `event_date` (UTC) và cập nhật theo cơ chế ghi đè nguyên tử toàn cục (`overwrite(true)`):

| Bảng Gold | Grain | Các chỉ số và công thức tính | Số dòng thực đo 22 ngày |
|---|---|---|---:|
| `gold.event_volume_daily` | `(event_date, event_type)` | `event_count`: tổng số sự kiện hợp lệ theo ngày và loại sự kiện. | 330 (22 × 15) |
| `gold.active_repositories_daily` | `event_date` | `active_repository_count`: số `repo_id` duy nhất có ít nhất một sự kiện trong ngày (suy xuất từ `repository_activity_daily` để tránh đọc lại `silver.events`). | 22 |
| `gold.temporal_activity` | `(event_date, event_hour, event_type)` | `event_count` phân bổ theo ngày, giờ UTC (`0..23`) và loại sự kiện. | 7,920 (22 × 24 × 15) |
| `gold.repository_activity_daily` | `(event_date, repo_id)` | `event_count`, `unique_contributors` (`countDistinct(actor_id)`), `push_count`, `issue_count`, `pull_request_count`, `fork_count`. | 17,295,224 |
| `gold.contributor_concentration_daily` | `(event_date, repo_id)` | `top_contributor_share = max(c_i)/N` và chỉ số tập trung HHI `contributor_hhi = sum(c_i^2)/N^2 ∈ (0, 1]` tính trực tiếp bằng phép gom nhóm băm. | 17,295,224 |
| `gold.repository_growth_daily` | `(event_date, repo_id)` | Self left-join theo ngày dương lịch `date_add(prev.event_date, 1)`: `previous_day_event_count`, `relative_growth = (today - prev)/prev` (`NULL` khi `prev=0`), và thứ hạng `growth_rank` theo `(relative_growth IS NULL ASC, relative_growth DESC, event_count DESC, repo_id ASC)`. Ngưỡng cảnh báo tăng trưởng nóng được áp dụng ở tầng truy vấn (`relative_growth >= 1.0 AND event_count >= 20`). | 17,295,224 |
| `gold.issue_pr_relationships_daily` | `(event_date, repo_id)` | Trích xuất tham chiếu `#N` cùng kho lưu trữ từ `PullRequestEvent.body` và `IssueCommentEvent.comment_body` gắn với PR (loại trừ mã màu CSS hex, `owner/repo#N`, URL fragment, `#0` và tự tham chiếu): `explicit_link_count`, `closing_link_count` (`close/fix/resolve`), `linked_pr_count`, `linked_issue_count`, và `observed_issue_match_count` đối chiếu `silver.issues_events`. | 572,346 |
| `gold.community_development_daily` | `(event_date, repo_id)` | Chỉ số phát triển cộng đồng do nhóm định nghĩa gồm `active_contributors`, `new_contributors`, `returning_contributors` và `new_contributor_share`. | 17,295,224 |

### 5.2. Định nghĩa chỉ số phát triển cộng đồng và các kết quả phân tích ở quy mô 102.6M
- Cơ sở xây dựng chỉ số `gold.community_development_daily`: Sự gia tăng đột biến tổng số sự kiện của một kho lưu trữ không đồng nghĩa với tăng trưởng cộng đồng bền vững, vì có thể bắt nguồn từ hoạt động tự động hóa (CI/CD) hoặc tần suất đẩy mã của một cá nhân đơn lẻ. Để tách biệt mức độ mở rộng thành viên mới khỏi hoạt động duy trì của nhóm đóng góp cũ, chỉ số phân rã tập người đóng góp theo từng cặp `(event_date, repo_id)`:
  - $\text{active\_contributors}(d, r) = |A_{d,r}|$ (số `actor_id` duy nhất tương tác tại kho lưu trữ $r$ trong ngày $d$).
  - $\text{new\_contributors}(d, r) = |\{a \in A_{d,r} : \min_{d'}(d' \mid a \in A_{d',r}) = d\}|$ (số người đóng góp xuất hiện lần đầu tại $r$ trong cửa sổ dữ liệu đã nạp).
  - $\text{returning\_contributors}(d, r) = \text{active\_contributors}(d, r) - \text{new\_contributors}(d, r)$.
  - $\text{new\_contributor\_share}(d, r) = \frac{\text{new\_contributors}(d, r)}{\text{active\_contributors}(d, r)}$ (`NULL` nếu mẫu số bằng `0`).
  - Phạm vi diễn giải: Do được tính trên cửa sổ 22 ngày đã nạp thay vì toàn bộ lịch sử GitHub, ngày đầu tiên của snapshot (`2024-01-01`) luôn có `new_contributor_share = 1.0`. Khi kết hợp cùng `contributor_hhi` và `repository_growth_daily`, chỉ số này giúp phân biệt các kho lưu trữ tăng trưởng nhờ mở rộng cộng đồng đóng góp mới.
- Các đặc trưng định lượng rút ra từ tập dữ liệu 22 ngày (`102,592,407` sự kiện):
  1. Cơ cấu loại sự kiện: Hoạt động tích hợp mã nguồn chiếm ưu thế tuyệt đối với `PushEvent` đạt 66.13% (67.84M), kế tiếp là `CreateEvent` 10.50% (10.78M) và `PullRequestEvent` 5.92% (6.07M). Nhóm sự kiện tương tác cộng đồng và phát hành như `WatchEvent` (4.12%), `IssueCommentEvent` (3.87%), `IssuesEvent` (1.60%) và `ReleaseEvent` (0.47%) có tỷ trọng thấp hơn nhưng phản ánh trực tiếp mức độ tham gia của cộng đồng.
  2. Chu kỳ hoạt động theo tuần (Weekly Seasonality): Lưu lượng sự kiện toàn cầu biến thiên rõ rệt giữa ngày làm việc và cuối tuần/ngày lễ, đạt đỉnh vào Thứ Hai `2024-01-15` (`5,528,300` sự kiện) và `2024-01-22` (`5,380,034`), và giảm xuống mức thấp nhất vào Thứ Bảy `2024-01-06` (`3,347,517` sự kiện, tỷ lệ đỉnh/đáy 1.65×), kế tiếp là ngày lễ `2024-01-01` (`3,879,837`) và hai ngày cuối tuần `2024-01-13` (`3,899,432`), `2024-01-07` (`3,968,595`).
  3. Mật độ kho lưu trữ và liên kết Issue-PR: Trong 22 ngày phát sinh `17,295,224` cặp `(ngày, repo_id)` hoạt động (trung bình ≈ 786,147 kho lưu trữ hoạt động mỗi ngày), trong đó `572,346` cặp (≈ 3.31%) ghi nhận liên kết tường minh `#issue_number` từ PR hoặc bình luận PR. Tỷ lệ này phản ánh phần lớn kho lưu trữ công khai hoạt động theo luồng đẩy commit trực tiếp hoặc tương tác nhẹ thay vì quy trình quản trị Issue-PR chặt chẽ.

### 5.3. Tầng phục vụ Trino + Superset và trực quan hóa Dashboard
Tầng phục vụ sử dụng cơ chế cấp phát khai báo và bất biến qua REST API của Superset: toàn bộ 8 bảng Gold và 8 truy vấn phân tích chuẩn được kiểm chứng trực tiếp qua giao diện HTTP `/v1/statement` của Trino trước khi đồng bộ nguồn dữ liệu, 8 dataset, 8 biểu đồ và 2 bộ lọc gốc (`Event Date (UTC)`, `Repository ID`) lên Dashboard `gh-ecosystem-mandatory-analytics`.

Hai hình dưới đây trình bày giao diện Dashboard thực tế được tách làm hai phần để bảo đảm độ rõ nét cho từng biểu đồ, hiển thị toàn bộ phạm vi dữ liệu 22 ngày (`2024-01-01` đến `2024-01-22`, `102,592,407` sự kiện). Biểu đồ hoạt động theo ngày thể hiện rõ chu kỳ giữa ngày làm việc (≈ 850K-900K kho lưu trữ/ngày) và cuối tuần (≈ 650K kho lưu trữ/ngày); biểu đồ phân bố theo giờ UTC đạt đỉnh tại khung 12:00 UTC (≈ 5.5M sự kiện); bảng tăng trưởng ghi nhận đồng thời các kho lưu trữ tăng trưởng đột biến theo ngày (ví dụ `relative_growth = 17.16`, tức tăng gấp 18.16× từ 4.26K lên 77.3K sự kiện) bên cạnh các ngày đầu cửa sổ có `Relative growth = N/A`.

![Giao diện Dashboard Superset (Phần 1): Bộ lọc gốc và 4 biểu đồ khối lượng sự kiện, kho lưu trữ hoạt động theo 22 ngày, phân bố 24 giờ UTC và mẫu Push/Issue/PR/Fork (toàn tập 102.59M sự kiện)](../results/issue_19_dashboard_part1.png)

![Giao diện Dashboard Superset (Phần 2): 4 bảng phân tích cộng tác viên cộng đồng, mức độ tập trung HHI, tăng trưởng kho lưu trữ và liên kết Issue-PR (toàn tập 102.59M sự kiện)](../results/issue_19_dashboard_part2.png)

Ghi nhận về tài nguyên Trino ở mốc 22 ngày: Với cấu hình mặc định trong cụm (`query.max-memory=512MB`, `-Xmx1G`, giới hạn pod `1536Mi`), truy vấn đồng thời các bảng 17.30M dòng (`gold.repository_activity_daily`, `gold.community_development_daily`) không lọc ngày vượt ngưỡng bộ nhớ của pod Trino đơn node. Khi nâng hạn mức bộ nhớ Trino lên `-Xmx5G` (`query.max-memory=4GB`, giới hạn pod `6Gi`) và điều tiết tuần tự các truy vấn bảng lớn, toàn bộ 8/8 biểu đồ hiển thị đầy đủ trên tập 102.59M sự kiện. Hướng tối ưu dài hạn được phân tích tại Mục 7.

---

## 6. Đánh giá thực nghiệm hệ thống

### 6.0. Ma trận cấu hình và phạm vi bốn thí nghiệm
Các thí nghiệm được thiết kế với phạm vi đầu vào và cấu hình phù hợp từng mục tiêu đánh giá, sử dụng chung mã nguồn xử lý và lưu kết quả thực đo nối tiếp nhau:

| Mã TN | Mục tiêu đánh giá | Hạ tầng và cấu hình | Nguồn và phạm vi dữ liệu |
|---|---|---|---|
| `EXP-001` | Raw JSON vs Iceberg/Parquet | Spark local (`local[*]`) | 24 giờ `2024-01-01-0..23` (`3,879,843` sự kiện) |
| `EXP-022` | Phân vùng A/B và Compaction | Cụm `k3d-gh` (`write_tasks=32`) | 2 ngày `2024-01-01..02` (`468,585` sự kiện, 15 loại) |
| `EXP-023` | Mở rộng `10M→50M→100M+` và Execution Plan | Cụm `k3d-gh` (2 workers / 4 cores / `1536m`) | 22 ngày `2024-01-01..22` (`102,592,407` sự kiện) |
| `EXP-024` | Tiêm lỗi worker và phục hồi bất biến | Cụm `k3d-gh` (chấm dứt 1 worker) | 1 giờ `2024-01-01-0` (`153,619` sự kiện trên `silver.events`) |

---

### 6.1. Thí nghiệm 1: So sánh định dạng Raw JSON và Iceberg/Parquet (`EXP-001`)

Thiết lập thực nghiệm: Trên cùng tập 24 giờ ngày `2024-01-01` (`3,879,843` sự kiện), thí nghiệm đối chiếu trực tiếp dữ liệu Raw JSON (`.json.gz` và kích thước giải nén) với bảng `gh_ecosystem.bronze.events` (11 tệp Parquet) qua ba phép đo:
- `full_scan`: Đọc toàn bộ cột (bao gồm `payload`) vào đầu ra `noop` để đo chi phí đọc và giải mã thực tế.
- `projected_scan`: Chiếu 3 cột nhẹ (`event_type`, `repo_id`, `actor_id`) kết hợp điều kiện lọc `event_type = 'PushEvent'` vào `noop`.
- `analytical_query` (lượt lạnh cold và trung vị 2 lượt ấm warm): `SELECT repo_id, COUNT(*), COUNT(DISTINCT actor_id) ... WHERE event_type = 'PushEvent' GROUP BY repo_id ORDER BY event_count DESC, repo_id ASC LIMIT 20`, xác minh tính tương đương kết quả (`query.result_parity = 1`).

| Chỉ tiêu đo (`EXP-001`) | Raw JSON (`.json.gz` / giải nén) | Iceberg / Parquet (11 tệp) | Tỉ lệ cải thiện |
|---|---:|---:|---:|
| Dung lượng lưu trữ | 1,811.82 MB (`.json.gz`) / 12,876.44 MB (raw) | 1,169.28 MB | 1.55× vs `.json.gz`; 11.01× vs raw |
| Kích thước trung bình / sự kiện | 3,318.80 B (raw) | 301.37 B | Giảm 90.9% |
| Quét toàn bộ cột (`full_scan`) | 9.64s (402,610 events/s) | 9.30s (417,014 events/s) | 1.04× |
| Quét chiếu cột (`projected_scan`) | 4.22s | 2.17s | 1.94× (loại trừ cột `payload`) |
| Truy vấn phân tích (lạnh, cold) | 4.77s | 1.10s | 4.34× |
| Truy vấn phân tích (ấm, warm) | 4.35s | 2.74s | 1.59× |

Phân tích kết quả: Trong phép đo `full_scan`, do vẫn phải đọc và giải mã cột chuỗi `payload` dung lượng lớn nên mức cải thiện giữa Parquet và JSON là nhỏ (1.04×). Ưu thế rõ rệt của định dạng lưu trữ cột thể hiện khi áp dụng phép chiếu cột (columnar projection) loại bỏ `payload`, giúp tăng tốc quét 1.94× và giảm 4.34× độ trễ truy vấn lạnh. Hiệu ứng cắt cột này mở rộng mạnh hơn ở mốc 102.59M sự kiện (`EXP-023`), giảm lượng dữ liệu đọc thực tế từ 31.29 GB kích thước tệp Parquet xuống còn 644.46 MB (giảm 48.6× I/O).

---

### 6.2. Thí nghiệm 2: So sánh bố cục phân vùng A/B và Compaction (`EXP-022`)

Thiết lập thực nghiệm: Từ nguồn `gh_ecosystem.silver.events` phạm vi 2 ngày `2024-01-01..2024-01-02` (`468,585` sự kiện, 15 loại), thí nghiệm tạo hai bảng A/B ở chế độ ghi song song `write.distribution-mode = 'none'` với `repartition(32)` trước và sau khi thực hiện nén binpack (`CALL gh_ecosystem.system.rewrite_data_files(..., strategy => 'binpack', target-file-size-bytes => 134217728)` tương đương `128 MiB`). Độ trễ được đo bằng một lượt khởi động (warmup) cộng trung vị 3 lượt đo trên ngày mục tiêu `2024-01-01` (`300,100` sự kiện) cho ba truy vấn:
- `q_day_all`: Tổng hợp toàn bộ sự kiện trong ngày theo `event_type` (`300,100` sự kiện).
- `q_day_selective_type`: Lọc loại sự kiện hiếm `ForkEvent` (`1,520` sự kiện, chiếm 0.51%) và xếp hạng top-50 kho lưu trữ.
- `q_day_dominant_type`: Lọc loại sự kiện phổ biến nhất `PushEvent` (`211,021` sự kiện, chiếm 70.32%) và xếp hạng top-50 kho lưu trữ.

Bảng cấu trúc lưu trữ, tỉ lệ tệp nhỏ và độ lệch phân vùng (`EXP-022`):

| Bố cục và trạng thái | Tổng dung lượng | Số tệp (trung bình) | Tỉ lệ tệp `< 1 MiB` | Độ lệch phân vùng |
|---|---:|---:|---:|---:|
| `day_raw` (`days(created_at)`) | 158.89 MB | 64 (2.48 MB) | 0.0% | 1.40× |
| `day_compacted` (lựa chọn) | 156.84 MB | 2 (78.42 MB) | 0.0% | 1.41× |
| `day_type_raw` (`day, event_type`) | 145.27 MB | 958 (0.15 MB) | 97.1% | 7.44× |
| `day_type_compacted` | 137.78 MB | 30 (4.59 MB) | 63.3% | 7.77× |

Bảng hiệu năng truy vấn cắt tỉa phân vùng trên ngày mục tiêu `2024-01-01` (`EXP-022`):

| Bố cục và trạng thái | `q_day_all` (tệp / độ trễ) | `q_day_selective_type` (`ForkEvent`, tệp / quét / trễ) | `q_day_dominant_type` (`PushEvent`, tệp / quét / trễ) |
|---|---|---|---|
| `day_raw` | 32 / 1.78s | 32 / 111.60 MB / 1.58s | 32 / 111.60 MB / 1.36s |
| `day_compacted` (lựa chọn) | 1 / 0.59s | 1 / 110.24 MB / 0.25s | 1 / 110.24 MB / 0.83s |
| `day_type_raw` | 480 / 7.39s | 32 / 0.77 MB / 0.57s | 32 / 30.73 MB / 0.75s |
| `day_type_compacted` | 15 / 0.54s | 1 / 0.64 MB / 0.21s | 1 / 29.70 MB / 0.29s |

Phân tích đánh đổi và lựa chọn:
- Hiệu quả của Compaction: Thủ tục nén binpack gộp `64 → 2` tệp ở bố cục `day` (thời gian 11.61s), giảm độ trễ `q_day_all` 3.01× (`1.78s → 0.59s`), đồng thời gộp `958 → 30` tệp ở bố cục `day_type` (thời gian 19.83s), giảm độ trễ từ 7.39s xuống 0.54s.
- Đánh đổi giữa cắt tỉa phân vùng và vấn đề tệp nhỏ: Bố cục kép `(days(created_at), event_type)` cắt giảm lượng dữ liệu quét đáng kể đối với loại sự kiện hiếm (`ForkEvent`: 0.64 MB so với 110.24 MB, chênh lệch độ trễ 0.21s so với 0.25s), nhưng nhân 15× số phân vùng (30 so với 2). Do Iceberg compaction không hợp nhất dữ liệu xuyên ranh giới phân vùng, 63.3% tệp (19/30) vẫn duy trì kích thước dưới `1 MiB` (nhỏ nhất 8.14 KB) và hệ số lệch kích thước phân vùng đạt 7.77×. Vì các truy vấn chuyên biệt theo `event_type` đã được phục vụ thông qua 11 bảng Silver định kiểu và 8 bảng Gold, bố cục `days(created_at)` kết hợp compaction định kỳ là phương án phù hợp hơn cho hai bảng tổng `bronze.events` và `silver.events`.

---

### 6.3. Thí nghiệm 3: Mở rộng quy mô `10M → 50M → 100M+` và Phân tích Execution Plan (`EXP-023`)

Truy vấn đại diện: Truy vấn `daily_repo_activity_and_contributor_hhi_top50` thực hiện tổng hợp hai chặng có wide shuffle trên `gh_ecosystem.silver.events`: chặng thứ nhất gom nhóm theo `(event_date, repo_id, actor_id)` để tính số sự kiện của từng cộng tác viên; chặng thứ hai gom nhóm theo `(event_date, repo_id)` để tính tổng sự kiện, `unique_contributors`, `PushEvent`/`PullRequestEvent`, `top_contributor_share`, chỉ số `contributor_hhi` và `TakeOrderedAndProject(limit=50)`. Cùng một truy vấn được giữ nguyên qua ba lát cắt ngày UTC liên tiếp.

Kết quả thực đo trên cấu hình chuẩn (`k3d-gh`: 2 workers / 4 cores, `executor_memory=1536m`, `driver_memory=1g`, `shuffle_partitions=128`):

| Mốc quy mô | Ngày UTC | Số sự kiện | Thời gian thực thi | Thông lượng (`events/s`) |
|---|---|---:|---:|---:|
| `scale_10m` | `01..03` (3 ngày) | 12,998,995 | 8.78s | 1,480,476 |
| `scale_50m` | `01..12` (12 ngày) | 54,648,153 | 34.35s | 1,590,792 |
| `scale_100m` | `01..22` (22 ngày) | 102,592,407 | 46.69s | 2,197,117 |

Chi phí đọc tệp, trao đổi shuffle, spill bộ nhớ và phân bố độ trễ tác vụ theo từng mốc:

| Mốc quy mô | Tệp (quét / bỏ qua) và `scan_bytes` | Shuffle (`read = write`) | Spill (`mem` / `disk`) | Tasks (`p50` / `max` / `skew`) |
|---|---:|---:|---:|---:|
| `scale_10m` | 32 / 215 (4.02 GB) | 121.16 MB | 0 B / 0 B | 45 (457ms / 2,533ms / 5.54×) |
| `scale_50m` | 135 / 112 (17.16 GB) | 529.57 MB | 2.70 GB / 0.35 GB | 145 (335ms / 11,289ms / 33.70×) |
| `scale_100m` | 247 / 0 (31.29 GB) | 978.99 MB | 4.81 GB / 0.65 GB | 262 (319ms / 8,192ms / 25.68×) |

Kế hoạch thực thi vật lý (`AQE finalPhysicalPlan` tại mốc 102.59M):

```text
TakeOrderedAndProject(limit=50, orderBy=[event_count DESC, event_date ASC, repo_id ASC])
+- *(3) HashAggregate(keys=[event_date, repo_id], functions=[sum, count, max, sum(x*x)])
   +- AQEShuffleRead coalesced
      +- ShuffleQueryStage 1
         +- Exchange hashpartitioning(event_date, repo_id, 128)
            +- *(2) HashAggregate(partial, keys=[event_date, repo_id])
               +- *(2) HashAggregate(keys=[event_date, repo_id, actor_id])
                  +- AQEShuffleRead coalesced
                     +- ShuffleQueryStage 0
                        +- Exchange hashpartitioning(event_date, repo_id, actor_id, 128)
                           +- *(1) HashAggregate(partial, keys=[event_date, repo_id, actor_id])
                              +- *(1) Project [to_date(created_at), repo_id, actor_id, event_type]
                                 +- *(1) ColumnarToRow
                                    +- BatchScan gh_ecosystem.silver.events[event_type, actor_id, repo_id, created_at]
                                       [filters=created_at >= 2024-01-01, created_at < 2024-01-23]
```

Đối chiếu cấu hình cụm tại mốc 102.6M (lưu ý ba biến số thay đổi đồng thời: số core, bộ nhớ executor và bảng nguồn):

| Cấu hình cụm và bảng nguồn | Thời gian | Tổng Spill (`mem + disk`) | Shuffle (`read = write`) | Chi phí chi phối |
|---|---:|---:|---:|---|
| 2 workers / 2 cores, `512m` (`bronze.events`, 102.59M) | 216.24s | 9.58 GB (8.47 + 1.11 GB) | 980.77 MB | `spill` (9.77× shuffle) |
| 2 workers / 4 cores, `1536m` (`silver.events`, 102.59M) | 46.69s (4.63× nhanh hơn) | 5.46 GB (4.81 + 0.65 GB) | 978.99 MB | `shuffle` (2 chặng Exchange) |

Phân tích hành vi mở rộng và độ lệch tác vụ:
1. Cắt tỉa cột và manifest: Tại Stage 23 (246 tác vụ quét), Spark đẩy bộ lọc `created_at` xuống `BatchScan` và chỉ đọc 4 cột cần thiết (644.46 MB dữ liệu đầu vào thực thay vì 31.29 GB tổng dung lượng tệp Parquet, giảm 48.6× I/O), không phát sinh spill ở khâu đọc (0 B).
2. Hợp nhất phân vùng AQE và phân rã độ lệch theo từng stage: Hệ số tổng hợp `task_skew_ratio = 25.68×` trên toàn truy vấn phản ánh sự chênh lệch bản chất giữa giai đoạn quét ngắn và giai đoạn tổng hợp sau shuffle, không phải hiện tượng straggler skew trong nội bộ từng stage:
   - Stage 23 (Quét + Partial Agg): 246 tác vụ, `p50 = 309 ms`, `max = 593 ms`, độ lệch nội bộ 1.92×.
   - Stage 25 (Shuffle 1 + Agg): AQE hợp nhất 128 phân vùng xuống 11 tác vụ, `p50 = 6,399 ms`, `max = 8,192 ms`, độ lệch nội bộ 1.28×.
   - Stage 28 (Shuffle 2 + Final Agg): AQE hợp nhất xuống 5 tác vụ, `p50 = 5,852 ms`, `max = 6,350 ms`, độ lệch nội bộ 1.09×.
3. Ảnh hưởng của tài nguyên cụm: Việc nâng `executor_memory` từ `512m` lên `1536m` loại bỏ hoàn toàn spill ở mốc 13.0M (0 B) và giảm 43% tổng spill ở mốc 102.6M (`9.58 GB → 5.46 GB`); kết hợp với việc tăng gấp đôi số core (`2 → 4`) và loại bỏ 105 bản ghi trùng ở `silver.events`, thời gian thực thi chỉ tăng 5.32× khi khối lượng sự kiện tăng 7.89× (hiệu suất thông lượng tăng 1.48×).

---

### 6.4. Thí nghiệm 4: Tiêm lỗi Worker Kubernetes và Phục hồi bất biến (`EXP-024`)

Quy trình kiểm thử: Trên cụm `k3d-gh` (nguồn `gh_ecosystem.silver.events` phạm vi 1 giờ gồm `153,619` sự kiện), bộ điều phối nộp Spark driver Job `gold` (`fault-gold-c41fb912`), theo dõi nhật ký để xác nhận executor đang xử lý tác vụ, sau đó thực thi lệnh chấm dứt một pod worker (`kubectl delete pod spark-worker-64fb5b85c-lgv56 --wait=false`). Sau khi job hoàn tất, hệ thống kiểm chứng 8 bảng Gold trên Trino, tiếp tục chạy một lượt `gold` đối chứng không lỗi (`gold-8f75220b00`) và đối chiếu kết quả giữa hai lượt.

| Chỉ số phục hồi (`EXP-024`) | Giá trị đo thực | Diễn giải kỹ thuật |
|---|---:|---|
| `fault.detection_seconds` | 2.59s | Driver phát hiện mất kết nối executor (`worker lost: 10.42.0.21:35279 got disassociated`). |
| `fault.worker_ready_seconds` | 18.84s | Kubernetes Deployment khởi tạo pod thay thế `spark-worker-64fb5b85c-cwvww` đạt trạng thái `Ready` và đăng ký `executor 3`. |
| `fault.recovery_seconds` | 129.03s | Spark Standalone tự lập lịch lại các tác vụ gián đoạn và hoàn tất commit Iceberg nguyên tử. |
| `fault.total_wall_seconds` | 135.68s | Tổng thời gian lượt chạy bị tiêm lỗi (chậm hơn lượt đối chứng không lỗi 109.68s đúng 26.00s). |
| `fault.gold_table_count` / `gold_event_count` | 8 bảng / 153,619 sự kiện | Số dòng và tổng sự kiện khớp hoàn toàn trên cả 8 bảng Gold giữa hai lượt chạy trên Trino. |
| `fault.idempotent` | 1 (`True`) | Kết quả đối chiếu cho thấy không phát sinh mất mát hay trùng lặp bản ghi sau sự cố worker. |

---

## 7. Triển khai và Nghiệm thu trên Đám mây AWS (`k3d-gh-aws`)

Sau khi hoàn thiện mã nguồn và bốn thí nghiệm chuẩn trên cụm cục bộ, toàn bộ hệ thống được triển khai lên đám mây AWS để nghiệm thu tải thực tế trọn tháng 01/2024 mà không thay đổi logic xử lý dữ liệu.

### 7.1. Kiến trúc triển khai AWS Cloud và cô lập hai namespace

```text
                        ┌──────────────────────────────────────────────────────────────────┐
                        │        AWS EC2 m7i.4xlarge (ap-southeast-2 · 16 vCPU, 64 GiB)    │
                        │        Cluster k3d-gh-aws (1 server + 2 agents)                  │
                        │                                                                  │
 GH Archive (.json.gz)  │  Namespace gh (Main 148M)         Namespace gh-demo (Sandbox)    │
 2024-01-01..2024-01-31 │  • Spark Master/Driver            • Spark Master + 2 Workers     │
 (744h · 64.68 GB)      │  • Postgres (gh_main_catalog)     • Postgres (gh_demo_catalog)   │
  + SHA-256 manifest    │  • Trino 484 (iceberg & iceberg_demo)                            │
        │               │  • Superset 4.1.2 (127.0.0.1:8088 ◀── AWS SSM Port Forwarding)   │
        ▼               └──────────────┬──────────────────────────────────┬────────────────┘
┌───────────────────────────────┐      │                                  │
│  AWS S3 Standard (Shared)     │◀─────┴──────────────────────────────────┘
│  • raw/ (744h, bất biến)      │   • warehouse/main/  (101.90 GB Iceberg/Parquet)
└───────────────────────────────┘   • warehouse/demo/  (cô lập, hỗ trợ demo-reset)
```

- Chuyển đổi lưu trữ sang AWS S3 Standard và EBS `gp3`: Tập dữ liệu `raw/` bất biến (chặn xóa và ghi đè bằng S3 Bucket Policy) cùng hai vùng `warehouse/main/` và `warehouse/demo/` được lưu trên S3 Standard tại vùng `ap-southeast-2` qua S3 Gateway Endpoint. Hai ổ đĩa EBS `gp3` gắn cố định theo UUID phục vụ trạng thái bền vững (`/mnt/gh-state` cho PVC PostgreSQL, Superset và nhật ký bằng chứng) và không gian tạm (`/mnt/gh-scratch` cho containerd và bộ đệm tải thô).
- Cô lập hai namespace (`gh` và `gh-demo`): Namespace `gh` phục vụ dữ liệu chính (148.03M sự kiện), Trino (cấp 10 GiB RAM) và Superset; namespace `gh-demo` vận hành cụm Spark Master và 2 Spark Worker riêng (mỗi worker 4 CPU / 20 GiB RAM) ghi vào `gh_demo_catalog` và `warehouse/demo/`. Cơ chế đặt lại môi trường demo chỉ gỡ con trỏ bảng trong catalog mà giữ nguyên dữ liệu gốc trên S3, bảo vệ dữ liệu chính khi trình diễn.
- Bảo mật truy cập và tự phục hồi khi tắt/bật EC2: Máy chủ không mở cổng công khai ra Internet; Superset chỉ lắng nghe tại `127.0.0.1:8088` và truy cập từ máy khách thông qua AWS SSM Port Forwarding. Dịch vụ khởi động hệ thống (`gh-aws-boot-recover.service`) tự động kiểm tra kubelet trên cả 3 node, xử lý lệch chứng chỉ TLS khi địa chỉ IP nội bộ thay đổi sau chu kỳ dừng/bật EC2, khôi phục chuyển tiếp cổng Superset và xác nhận trạng thái khỏe mạnh (`HTTP 200`) trong 52s mà không cần can thiệp thủ công.

### 7.2. Nghiệm thu toàn tháng 01/2024 trên AWS (`ISSUE-18`, run `8e4f235c`)
- Phạm vi dữ liệu: Trọn 31 ngày / 744 giờ (`2024-01-01-0` đến `2024-01-31-23`), dung lượng raw `.json.gz` trên S3 đạt 64.68 GB (60.24 GiB / `64,678,184,210` B).
- Đối chiếu sản lượng Spark ↔ Trino: `bronze.events` ghi nhận `148,031,128` bản ghi → `silver.events` giữ `148,030,496` sự kiện duy nhất (loại bỏ 632 bản ghi trùng lặp, 0 xung đột) → tầng Gold tạo 465 dòng ở `gold.event_volume_daily` với tổng `148,030,496` sự kiện, khớp tuyệt đối 100% giữa Spark và Trino.
- Dung lượng Iceberg/Parquet đang hoạt động trên S3 (`curated.active_data_bytes`): Tổng 101.90 GB (`101,901,614,100` B), phân bổ gồm `bronze.events` 45.55 GB, `silver.events` 45.55 GB, 11 bảng Silver định kiểu 10.50 GB (nhỏ hơn 4.3× so với `silver.events` do tách bỏ cột chuỗi JSON `payload` thô; lớn nhất là `silver.push_events` 5.44 GB, `silver.pull_request_events` 2.60 GB và `silver.issue_comment_events` 1.08 GB) và toàn bộ 8 bảng Gold chỉ chiếm 0.30 GB (298.8 MB).

### 7.3. Đối chiếu mở rộng quy mô `EXP-023`: Cụm cục bộ và AWS Cloud (run `0d17dc4e`)
Khi chạy lại đúng truy vấn `EXP-023` trên cùng ba lát cắt 13.00M, 54.65M và 102.59M sự kiện Silver trên AWS EC2 `m7i.4xlarge` (2 workers / 8 cores / 16 GiB RAM, đọc trực tiếp Iceberg/Parquet từ AWS S3, tổng thời gian thực thi toàn bài đo 85s), kết quả so với cụm cục bộ như sau:

| Mốc quy mô (`EXP-023`) | Cụm cục bộ (`4 cores / 1.5 GiB`, MinIO) | AWS EC2 (`8 cores / 16 GiB`, S3) | Mức cải thiện trên AWS |
|---|---|---|---|
| `scale_10m` (13.00M, 3 ngày) | 8.78s · 1.48M/s · 0 B spill | 4.76s · 2.73M/s · 0 B spill | Nhanh hơn 1.84× |
| `scale_50m` (54.65M, 12 ngày) | 34.35s · 1.59M/s · 3.05 GB spill | 11.23s · 4.86M/s · 0 B spill | Nhanh hơn 3.06×, 0 B spill |
| `scale_100m` (102.59M, 22 ngày) | 46.69s · 2.20M/s · 5.46 GB spill | 20.20s · 5.08M/s · 0 B spill | Nhanh hơn 2.31×, 0 B spill |
| Hệ số tăng thời gian (7.89× dữ liệu) | 5.32× (hiệu suất 1.48×) | 4.24× (hiệu suất 1.86×) | Mở rộng dưới tuyến tính tốt hơn |
| `task_skew_ratio` (mốc 100M) | 25.68× (max 8,192 ms) | 9.39× (max 3,618 ms) | Giảm độ trễ đuôi 2.26× |

Kết quả trên kiểm chứng trực tiếp phân tích ở Mục 6.3: khi nâng bộ nhớ executor từ 1.5 GiB (cục bộ) lên 16 GiB (AWS) và tăng gấp đôi số core (4 → 8), toàn bộ 5.46 GB spill ở mốc 102.59M được loại bỏ hoàn toàn về 0 B, thông lượng tăng 2.31× lên 5.08M events/s ngay cả khi đọc trực tiếp từ S3.

### 7.4. Phục vụ đồng thời (`AWS-SERVING-001`), Chịu lỗi lặp (`EXP-024`) và Live Demo 1 giờ
- Phục vụ đồng thời 8/8 biểu đồ trên tập 148M (`AWS-SERVING-001`, run `14f45552`):
  - Nhóm biểu đồ tổng hợp nhẹ (`chart_1..3`: Volume, Active Repos, Temporal 24h): 2.48s, 0.80s và 0.88s.
  - Nhóm biểu đồ kho lưu trữ và HHI (`chart_4..5`): 25.09s và 24.28s.
  - Nhóm biểu đồ quét toàn tháng 31 ngày (`chart_6..8`: Growth, Issue-PR, Community): 41.48s, 42.29s và 42.39s (toàn bộ 8/8 biểu đồ phản hồi thành công đồng thời).
- Tiêm lỗi worker lặp 3 lượt trên AWS (`EXP-024`, namespace `gh-demo`, 3,879,837 sự kiện / 1.17 GB, 2 workers):

| Lượt chạy AWS (`EXP-024`) | Baseline / Fault | Phát hiện / Retry | Worker mới đăng ký | Khớp SHA-256 |
|---|---:|---:|---:|---:|
| Run 1 (`d49081f6`) | 5.77s / 7.73s | 2.11s / 4.50s | 24.50s | 1 (True) |
| Run 2 (`564dbdf4`) | 6.65s / 5.91s | 2.11s / 2.11s | 25.09s | 1 (True) |
| Run 3 (`70cd5aa7`) | 6.69s / 6.07s | 2.13s / 2.13s | 24.13s | 1 (True) |

- Cấu hình Worker Profile (`EXP-025`) và chu trình Live Demo 1 giờ (`2024-01-01-0` trên `gh-demo`):
  - Thí nghiệm `EXP-025` trên 1 giờ (`153,619` sự kiện) đạt 1.37s (profile `P`) và 2.94s (profile `P-memory`).
  - Toàn bộ chu trình Live Demo 1 giờ (`demo-reset` và `demo-run` cho `2024-01-01-0`) hoàn tất trong 4 phút 5 giây (`demo-reset`: 21s, `bronze`: 50s, `silver`: 57s, `gold`: 50s), ghi 15 dòng / `153,619` sự kiện vào `iceberg_demo` trong khi bảo toàn nguyên vẹn `148,030,496` sự kiện của `iceberg` (main).

---

## 8. Hạn chế hiện tại và Hướng phát triển

1. Phạm vi chịu lỗi cấp máy chủ đơn trên AWS và tài nguyên máy cục bộ: Cụm `k3d-gh-aws` vận hành 2 worker logic trên cùng một máy chủ EC2 `m7i.4xlarge`; do đó `EXP-024` kiểm chứng khả năng chịu lỗi ở cấp pod/executor Kubernetes và Spark Standalone nhưng chưa bao phủ tình huống mất toàn bộ máy chủ vật lý. Khi mở rộng quy mô lên 6-24 tháng trong môi trường sản xuất, cần triển khai EKS/EMR đa node trải trên nhiều vùng sẵn sàng (Availability Zone).
2. Độ trễ truy vấn bảng lớn trên Trino đơn node: Ở quy mô 31 ngày (148.03M sự kiện, các bảng mức kho lưu trữ đạt 17M-25M dòng), 3 biểu đồ nặng nhất khi tải đồng thời 8 biểu đồ không lọc ngày cần khoảng 41-42s (còn trên cụm cục bộ mặc định `512MB` cần nâng lên `-Xmx5G` để tránh vượt bộ nhớ). Hướng tối ưu là triển khai Trino nhiều worker kết hợp thiết lập khoảng thời gian lọc mặc định (ví dụ 7 ngày gần nhất) trên bộ lọc `NATIVE_FILTER-time-range` của Superset.
3. Giới hạn cửa sổ quan sát và phạm vi đối khớp `#N`: Cả `new_contributors` (`gold.community_development_daily`) và `previous_day_event_count` (`gold.repository_growth_daily`) đều phụ thuộc vào phạm vi snapshot đã nạp nên cần loại trừ ngày đầu tiên của cửa sổ khỏi tập cảnh báo tăng trưởng nóng. Biểu thức chính quy tại `gold.issue_pr_relationships_daily` chỉ trích xuất tham chiếu `#N` nội bộ cùng kho lưu trữ và loại trừ tham chiếu liên kho (`owner/repo#N`) theo thiết kế nhằm tránh đối khớp nhầm mã định danh.
4. Cơ chế đo dung lượng giải nén `EXP-001` trên S3A: Hàm đếm byte giải nén hiện đọc tuần tự qua Py4J nên phù hợp với lưu trữ cục bộ hơn là đọc 24 tệp qua S3A; hướng cải tiến là dùng tác vụ Spark phân tán để đếm byte giải nén song song trên đám mây.

---

## 9. Phân công thực hiện, Liên kết kho mã nguồn và Phạm vi sử dụng AI

### 9.1. Liên kết kho mã nguồn
- Kho mã nguồn GitHub (chứa toàn bộ mã nguồn, cấu hình Kubernetes/AWS, bộ kiểm thử, nhật ký quyết định kiến trúc và dữ liệu đo thực nghiệm): `https://github.com/vincentlalo-long/mining-opensource-project` (nhánh chính `main` và nhánh triển khai đám mây `aws-deployment`).

### 9.2. Vai trò và phân công thành viên
Dự án được phân chia theo ba trục kỹ thuật độc lập, có giao diện hợp đồng dữ liệu chung và quy trình rà soát chéo (review chéo theo vòng A → B → C → A):

| Thành viên | MSSV | Trục phụ trách | Phạm vi công việc chính |
|---|---|---|---|
| Nguyễn Trí Hiếu | 202416203 | Thu thập dữ liệu và bán cấu trúc | Khảo sát nguồn GH Archive, thiết kế hợp đồng lược đồ v1, quy trình tải dữ liệu bất biến kèm manifest SHA-256, tầng Bronze, trích xuất trường sự kiện ở Silver, bảng Gold khối lượng hoạt động và thí nghiệm `EXP-001` (Raw JSON vs Iceberg/Parquet). |
| Phạm Gia Linh | 202416262 | Xử lý phân tán và mô hình dữ liệu | Khử trùng lặp toàn cục hai nhánh và tối ưu hóa tầng Silver quy mô 100M+, điều phối ghi bảng Gold, các chỉ số hoạt động kho lưu trữ và mức độ tập trung đóng góp (HHI), thí nghiệm `EXP-022` (phân vùng A/B và compaction) và `EXP-023` (mở rộng quy mô `10M→50M→100M+`, phân tích Execution Plan). |
| Nguyễn Đăng Long | 202400057 | Hạ tầng, phục vụ và độ tin cậy | Hạ tầng Kubernetes (`k3d-gh` và AWS EC2/S3 `k3d-gh-aws`), PostgreSQL JDBC Catalog, Spark, Trino, Superset, cơ chế tự phục hồi TLS/SSM sau khởi động lại EC2, các bảng Gold cộng đồng/tăng trưởng/liên kết Issue-PR, tự động hóa Dashboard Superset, khung đo thí nghiệm, `EXP-024` và `EXP-025`. |

Phần kiểm thử tích hợp đầu-cuối, rà soát chéo Pull Request và biên soạn báo cáo là công việc chung của cả ba thành viên.

### 9.3. Phạm vi sử dụng công cụ AI
Trong quá trình thực hiện đồ án, nhóm có sử dụng công cụ trợ lý AI ở phạm vi hỗ trợ kỹ thuật có kiểm soát:
- Hỗ trợ gợi ý khung mã nguồn mẫu, viết bổ sung các ca kiểm thử đơn vị offline (`tests/`), tra cứu cú pháp cấu hình Iceberg/Trino/Kubernetes/AWS IAM-SSM và hỗ trợ biên tập bố cục, định dạng LaTeX cho báo cáo.
- Toàn bộ thiết kế kiến trúc, quyết định lựa chọn phương án, kiểm tra hợp đồng dữ liệu, thực thi trực tiếp pipeline và các thí nghiệm trên cả cụm cục bộ lẫn AWS EC2/S3, đối chiếu tính đúng đắn qua Spark/Trino cũng như xác thực toàn bộ số liệu thực đo trong `results/experiments.csv` (1,650 dòng trên nhánh `aws-deployment`) đều do các thành viên trong nhóm trực tiếp vận hành, kiểm chứng và chịu trách nhiệm.

---

## Phụ lục

### Phụ lục A. Quy trình tái lập hệ thống và thí nghiệm
```bash
# 1. Kiểm tra điều kiện môi trường, quy ước kho mã nguồn và chạy bộ kiểm thử đơn vị không cần mạng
make doctor
make check
make test

# 2. Khởi tạo cụm Kubernetes k3d-gh (MinIO, Postgres, Spark, Trino, Superset) và kiểm tra smoke 1 giờ
make up CONFIG=config/local.yml

# 3. Thực thi pipeline 1 giờ smoke trên cụm và cấp phát Dashboard Superset
#    (make serve đọc config/local.yml và tương tác trực tiếp với pod deploy/superset qua kubectl;
#     nếu truy vấn Dashboard trên toàn tập 22 ngày không lọc ngày, nâng Trino lên -Xmx5G / limit 6Gi)
make all FROM=2024-01-01-0 TO=2024-01-01-0 CONFIG=config/contract-cluster.example.yml
make serve CONFIG=config/local.yml SMOKE_HOUR=2024-01-01-0

# 4. Tái lập các thí nghiệm cơ sở (kết quả tự động nối thêm vào results/experiments.csv)
make exp EXP=EXP-001 CONFIG=config/dev.yml
make exp EXP=EXP-022 CONFIG=config/contract-cluster.example.yml
make fault CONFIG=config/contract-cluster.example.yml

# 5. Tái lập EXP-023 trên cụm cục bộ (yêu cầu nạp >= 100M sự kiện và nâng tài nguyên deploy/spark-worker
#    từ mặc định 768m/1 core lên 2 replicas, mỗi pod >= 2 cores / 2Gi RAM cho executor_memory=1536m)
kubectl -n gh scale deploy/spark-worker --replicas=2
make exp EXP=EXP-023 CONFIG=config/exp-023-cluster.example.yml

# 6. Tái lập Giai đoạn 2 trên AWS Cloud (nhánh aws-deployment, EC2 m7i.4xlarge + S3 + k3d-gh-aws)
make aws-preflight CONFIG=config/aws-pipeline.example.yml
make aws-bootstrap CONFIG=config/aws-bootstrap.example.yml
sudo env KUBECONFIG=/root/gh-kubeconfig.yaml make dashboard-boot-enable CONFIG=/etc/gh/runtime-long-run.yml
sudo env KUBECONFIG=/root/gh-kubeconfig.yaml make demo-reset CONFIG=/etc/gh/runtime-demo-hour.yml APPLY=1
sudo env KUBECONFIG=/root/gh-kubeconfig.yaml make demo-run CONFIG=/etc/gh/runtime-demo-hour.yml FROM=2024-01-01-0 TO=2024-01-01-0
sudo env KUBECONFIG=/root/gh-kubeconfig.yaml make fault CONFIG=/etc/gh/runtime-fault-demo.yml
```

### Phụ lục B. Bảng ánh xạ tiêu chí đánh giá và đối chiếu bằng chứng

| Tiêu chí đánh giá | Trọng số | Mục báo cáo | Bằng chứng đối chiếu trong kho mã nguồn và AWS |
|---|---:|---|---|
| Data-engineering architecture | 15% | Mục 3, 7.1, 8 | `k8s/`, `Makefile`, `src/gh_ecosystem/spark_submit.py`, `aws_host.py`, `dashboard_access.py`, `results/issue_2_smoke.json`, `results/issue_18_acceptance.json`, `docs/decisions.md` |
| Semi-structured data handling | 15% | Mục 2, 4 | `src/gh_ecosystem/event_contract_v1.json`, `src/gh_ecosystem/ingest.py`, `src/gh_ecosystem/silver/events.py`, `results/issue_1_sample.json`, `results/issue_3_capacity.json`, `S0-SCHEMA-001` (`cbe0db24`), `S0-SOURCE-001` (`3897b146`), `results/schema_fields.csv`, `results/event_types.csv` |
| Storage and schema design | 15% | Mục 4, 6.2, 7.2 | `src/gh_ecosystem/bronze.py`, `src/gh_ecosystem/silver/driver.py`, `EXP-022` (`c2418a71`), `ISSUE-18` (local `9b99cf9b`, AWS 148M `8e4f235c`), `results/issue_22_partition_ab_cluster.json`, `results/issue_15_silver_cluster.json` (`d0742e25`), `D-024`, `D-026` |
| Distributed analytics | 15% | Mục 5 | `src/gh_ecosystem/gold/activity.py`, `src/gh_ecosystem/gold/metrics.py`, `src/gh_ecosystem/gold/community.py`, `k8s/superset/queries.sql`, `results/issue_16_gold_cluster.json` (`cb886e31`), `results/issue_17_gold_cluster.json`, `D-020`, `D-022` |
| Storage-format experiments | 15% | Mục 6.1 | `src/gh_ecosystem/bench_storage_scan.py`, `EXP-001` (`8601a72c`, `cbe6f6c3`) trong `results/experiments.csv` |
| Scalability and fault tolerance | 15% | Mục 6.3, 6.4, 7.3, 7.4 | `src/gh_ecosystem/scale_experiment.py`, `src/gh_ecosystem/fault.py`, `EXP-023` (local `3d60e4a1`/`bfefdb10`, AWS `0d17dc4e`), `EXP-024` (local `94fe1d01`, AWS `d49081f6`/`564dbdf4`/`70cd5aa7`), `EXP-025`, `results/issue_23_scale_cluster.json`, `results/issue_24_fault.json` |
| Dashboard | 5% | Mục 5.3, 7.4 | `src/gh_ecosystem/serving.py`, `src/gh_ecosystem/serving_spec.py`, `k8s/superset/bootstrap.py`, `results/issue_19_serving.json` (`df42cbbc`, smoke 1 giờ), `AWS-SERVING-001` (`14f45552`, 8/8 biểu đồ 148M), `results/issue_19_dashboard_part1.png`, `results/issue_19_dashboard_part2.png` |
| Report, reproducibility and presentation | 5% | Toàn báo cáo, Phụ lục | `docs/report.md`, `docs/report.pdf`, `docs/presentation.pptx`, `docs/decisions.md`, `Makefile`, `make check`, `make test`, `results/experiments.csv` |
| **Tổng cộng** | **100%** | - | Toàn bộ các tiêu chí đánh giá của đề tài |

### Phụ lục C. Tổ chức kho mã nguồn

| Thư mục / Tệp | Vai trò trong hệ thống |
|---|---|
| `config/` | Các tệp cấu hình môi trường cục bộ và cụm Kubernetes (`dev.yml`, `contract-cluster.example.yml`, `exp-023-cluster.example.yml`). |
| `src/gh_ecosystem/` | Thư viện lõi gồm thu thập dữ liệu (`ingest.py`), hợp đồng lược đồ (`event_contract_v1.json`), tầng Bronze (`bronze.py`), Silver (`silver/`), Gold (`gold/`), phục vụ truy vấn (`serving.py`) và các mô-đun thí nghiệm (`bench_storage_scan.py`, `partition_experiment.py`, `scale_experiment.py`, `fault.py`). |
| `jobs/` | Các điểm vào mỏng dùng cho `spark-submit` (`build_bronze.py`, `build_silver.py`, `build_gold.py`, `run_exp_001.py`, `run_exp_022.py`, `run_exp_023.py`). |
| `k8s/` | Manifest triển khai Kubernetes cho MinIO, PostgreSQL, Spark, Trino và Superset kèm bộ truy vấn SQL chuẩn. |
| `tests/` | Bộ kiểm thử đơn vị chạy offline cho toàn bộ hợp đồng dữ liệu, biến đổi Silver/Gold, serving và khung thí nghiệm. |
| `results/` | Dữ liệu thực đo tích lũy (`experiments.csv`), các tệp kết quả JSON và ảnh trực quan hóa Dashboard. |
| `docs/` | Nhật ký quyết định kiến trúc (`decisions.md`), tài liệu đề bài tham khảo và báo cáo cuối kỳ (`report.md`, `report.pdf`). |
