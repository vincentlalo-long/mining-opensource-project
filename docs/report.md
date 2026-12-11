# Báo cáo cuối kỳ — Mining the Global Open-Source Software Ecosystem

**Học phần:** IT4931 — Lưu trữ và Xử lý Dữ liệu lớn (Big Data Storage and Processing), Trường Công nghệ Thông tin và Truyền thông, ĐHBK Hà Nội.  
**Nhóm thực hiện (3 thành viên):**
- **Owner A (Ingestion & Semi-Structured):** Nguyễn Trí Hiếu
- **Owner B (Distributed Processing & Data Model):** Phạm Gia Linh
- **Owner C (Platform, Serving & Reliability):** Nguyễn Đăng Long

> **Nguyên tắc truy vết số liệu:** Mọi số liệu hiệu năng, kích thước lưu trữ và thống kê trong báo cáo này đều được đo thực tế trên hệ thống và truy vết 1-1 tới một dòng trong `results/experiments.csv` hoặc tệp bằng chứng tương ứng trong `results/`. Không sử dụng số ước lượng hoặc ngoại suy làm kết quả thí nghiệm.

---

## 1. Tóm tắt điều hành (Executive Summary)

Dự án xây dựng một nền tảng dữ liệu phân tán theo kiến trúc **Lakehouse** triển khai trên **Kubernetes (`k3d-gh`)** để khai thác, chuẩn hóa và phân tích sự tiến hóa của hệ sinh thái mã nguồn mở toàn cầu từ dữ liệu sự kiện công khai **GH Archive** (JSON nén theo giờ).

- **Quy mô thực tế đã vận hành đầu-cuối (`raw → bronze → silver → gold → Trino`):** **22 ngày liên tiếp** (`2024-01-01-0` đến `2024-01-22-23`, **528 giờ**, **`42 GB`** `.json.gz`), đạt **`102,592,512`** sự kiện ở `bronze.events` và **`102,592,407`** sự kiện đã khử trùng lặp ở `silver.events` (`105` bản ghi trùng đã loại bỏ, `0` xung đột, đủ **11 bảng Silver theo loại** và **8 bảng Gold** đối chiếu 1-1 qua Trino).
- **4 nhóm thí nghiệm hệ thống bắt buộc + 2 Stretch Goals đã hoàn tất:**
  1. **Raw JSON vs Iceberg/Parquet (`EXP-001`):** Nén giảm **`11.01×`** so với JSON giải nén (`12.88 GB → 1.17 GB`) và **`1.55×`** so với `.json.gz` (`1.81 GB → 1.17 GB`); tăng tốc quét chiếu cột **`1.94×`** (`4.22s → 2.17s`) và truy vấn phân tích ấm **`1.59×`** (`4.35s → 2.74s`).
  2. **Phân vùng A/B & Compaction (`EXP-022`, Stretch Goal):** Chứng minh phân vùng `days(created_at)` + Iceberg compaction vượt trội `(days(created_at), event_type)` vì bố cục kép nhân `15×` số phân vùng, giữ vĩnh viễn `63.3%` tệp nhỏ và độ lệch `skew = 7.77×`.
  3. **Mở rộng quy mô `10M → 50M → 100M+` & Spark Execution Plan (`EXP-023`):** Trên **`gh_ecosystem.silver.events`** (2 Spark worker, 4 cores, `executor_memory=1536m`), thời gian tăng dưới tuyến tính (**`7.89×`** dữ liệu chỉ tăng **`5.32×`** thời gian: **`8.78s → 34.35s → 46.69s`**, thông lượng đạt **`2.20M events/s`**). Nâng bộ nhớ executor từ `512m` (2 cores) lên `1536m` (4 cores) rút ngắn thời gian mốc `102.6M` **`4.63×`** (`216.24s → 46.69s`), cắt gần một nửa spill (`9.58 GB → 5.46 GB`) và dịch chuyển chi phí chi phối từ `spill` sang `shuffle`.
  4. **Tiêm lỗi worker & Phục hồi bất biến (`EXP-024`):** Xóa trực tiếp pod `spark-worker` giữa lúc chạy `gold` → phát hiện sau **`2.59s`**, Kubernetes tạo pod thay thế `Ready` sau **`18.84s`**, Spark tự phục hồi và hoàn tất ghi đè atomic sau **`129.03s`**, khớp tuyệt đối 8/8 bảng Gold qua Trino (`idempotent = 1`).
  5. **Iceberg Schema Evolution (Stretch Goal):** Khi mở rộng lên 102.6M sự kiện thật, phát hiện bản ghi GH Archive bị ẩn có `payload = "{}"` (`IssueCommentEvent event_id=34634096758`) và tiến hóa lược đồ Iceberg bằng `ALTER TABLE ... ALTER COLUMN ... DROP NOT NULL` mà không mất dữ liệu hay phá vỡ đối chiếu số dòng.

---

## 2. Bài toán, Khảo sát nguồn dữ liệu & Quy hoạch dung lượng

### 2.1. Câu hỏi nghiệp vụ và đặc thù dữ liệu GH Archive
Hệ thống trả lời câu hỏi: *Làm thế nào xây dựng một nền tảng dữ liệu có khả năng mở rộng để mô tả sự tiến hóa của hệ sinh thái mã nguồn mở và phát hiện sớm các kho lưu trữ hoặc cộng đồng đang tăng trưởng nhanh?*

Dữ liệu GH Archive (`.json.gz` theo từng giờ UTC) mang các thách thức điển hình của dữ liệu bán cấu trúc ở quy mô lớn:
- Trường `payload` là đối tượng JSON đa hình, cấu trúc lồng nhau sâu và khác nhau hoàn toàn giữa hơn 15 loại sự kiện (`PushEvent`, `PullRequestEvent`, `IssuesEvent`, `IssueCommentEvent`, `WatchEvent`, `ForkEvent`, `ReleaseEvent`, ...).
- Phân bố cực lệch (skewed) theo loại sự kiện (`PushEvent` chiếm đa số) và theo kho lưu trữ / bot CI/CD.
- Một số trường cấp cao là tùy chọn (`org` vắng mặt ở `128,230 / 153,619` sự kiện ≈ `83.5%` trong giờ mẫu `2024-01-01-0`) và ở quy mô hàng trăm triệu dòng xuất hiện sự kiện bị ẩn/thu hồi có `payload = "{}"`.

### 2.2. Kết quả khảo sát nguồn (S0) và lựa chọn khoảng dữ liệu
- **Khảo sát 1 giờ mẫu (`S0-SCHEMA-001`, `run_id=cbe0db24-b136-4a4c-9f54-12fd5009e099`, `results/issue_1_sample.json`):**
  - Tệp `2024-01-01-0.json.gz`: `153,619` sự kiện, `74,527,660` bytes nén (`~71.1 MiB`), `503,253,982` bytes giải nén (`~480.0 MiB`), `0` dòng lỗi cú pháp, `0` trùng lặp `event_id`.
  - Chi tiết lược đồ và phân bố loại sự kiện lưu tại `results/schema_fields.csv` và `results/event_types.csv`.
- **Đo mẫu 24 giờ đầy đủ & quy hoạch dung lượng (`S0-SOURCE-001`, `run_id=3897b146-315a-4e48-9c97-15fe18358d9e`, `results/issue_3_capacity.json`, `D-008`, `D-010`):**
  - Ngày `2024-01-01` (24 giờ): **`3,879,843`** sự kiện, **`1,811,820,137`** bytes nén (`~1.69 GiB`), **`12,876,438,167`** bytes giải nén (`~11.99 GiB`), `0` giờ lỗi.
  - Vì mật độ GH Archive năm 2024 cao gấp nhiều lần các năm trước (~3.9–5 triệu sự kiện/ngày), giả định quy hoạch tuyến tính 30 ngày rơi vào ~`54.35 GB` nén (~`116.4M` sự kiện) — vừa khớp khung dung lượng `30–80 GB` và vượt mốc `100M+` sự kiện của đề bài.
  - Thực tế nạp **22 ngày (`2024-01-01..2024-01-22`)** đã đạt **`102,592,512`** sự kiện (`42 GB` nén), đủ cả 3 mốc `10M`, `50M`, `100M+` của thí nghiệm mở rộng quy mô.

---

## 3. Kiến trúc nền tảng dữ liệu trên Kubernetes

### 3.1. Sơ đồ kiến trúc tổng thể

```text
                        ┌────────────────────────────────────────────────────────────┐
                        │           Kubernetes Cluster (k3d-gh: 1 server + 2 agents) │
                        │                                                            │
 GH Archive (.json.gz)  │  ┌───────────┐    ┌───────────────────────────┐            │
 2024-01-01..2024-01-22 ├──▶ MinIO S3  ├───▶│ Apache Spark 3.5.5 (2×W)  │            │
 (528h · 42 GB · 102.6M)│  │ raw/      │    │ • Bronze (raw JSON→Parq)  │            │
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
                        │                      │ Trino (SQL Serving) │               │
                        │                      └──────────┬──────────┘               │
                        │                                 ▼                          │
                        │                      ┌─────────────────────┐               │
                        │                      │  Apache Superset    │               │
                        │                      │ (8 Mandatory Charts)│               │
                        │                      └─────────────────────┘               │
                        └────────────────────────────────────────────────────────────┘
  Điều phối duy nhất qua `make` + `CONFIG=config/*.yml` (local parity & cluster parity)
```

### 3.2. Các quyết định kiến trúc cốt lõi (`docs/decisions.md`)
- **Triển khai Kubernetes thật (`D-012`):** Cụm `k3d-gh` gồm 1 control-plane (`k3d-gh-server-0`) và 2 agent (`k3d-gh-agent-0`, `k3d-gh-agent-1`), chạy MinIO (S3-compatible object storage), PostgreSQL (Iceberg JDBC Catalog), Spark Master + Spark Workers, Trino và Superset (`k8s/`, bằng chứng khởi tạo tại `results/issue_2_smoke.json`).
- **Đồng nhất Catalog Spark ↔ Trino (`D-005`, `D-014`):** Spark và Trino dùng chung 1 Iceberg JDBC Catalog trên PostgreSQL (`gh_ecosystem` trên Spark, `iceberg` trên Trino). Mọi job `bronze`, `silver`, `gold` sau khi commit Iceberg đều tự động đối chiếu số dòng và tổng sự kiện qua Trino (`spark_submit.verify_trino`) trước khi ghi bằng chứng.
- **Không hardcode đường dẫn & tương đương Local/Cluster (`D-005`, `D-016`):** Toàn bộ bucket, URI, tài nguyên Spark và đường dẫn bằng chứng đọc từ `config/*.yml`. Cùng một mã nguồn `src/gh_ecosystem/` chạy trên Docker Spark local (`CONFIG=config/local.yml`) và Kubernetes Spark driver Job (`CONFIG=config/contract-cluster.example.yml` hoặc `config/exp-023-cluster.example.yml`) thông qua `src/gh_ecosystem/spark_submit.py`.
- **Một điểm vào duy nhất (`Makefile`):** Toàn bộ vòng đời vận hành đi qua `make up`, `make ingest`, `make bronze`, `make silver`, `make gold`, `make all`, `make serve`, `make exp`, `make fault`, `make test`, `make check`.

---

## 4. Thiết kế lưu trữ, Schema & Quy trình chuyển đổi Raw → Curated

Lược đồ hợp đồng được khóa tại `src/gh_ecosystem/event_contract_v1.json` (`D-002`, `D-003`, `D-004`).

### 4.1. Vùng lưu trữ và quy ước bảng
| Vùng | Bucket MinIO | Định dạng | Phân vùng | Vai trò & Grain |
|---|---|---|---|---|
| **Raw** | `s3://raw` | `.json.gz` | Theo giờ UTC (`YYYY-MM-DD-H`) | Dữ liệu gốc bất biến, kiểm chứng SHA-256 + gzip CRC qua `inspection_manifest.csv` (`D-009`). |
| **Bronze** | `s3://bronze` | Iceberg v2 / Parquet | `days(created_at)` | `bronze.events`: 1 dòng/bản ghi hợp lệ từ raw; **giữ `payload` dạng chuỗi JSON** (`D-002`, `D-015`). |
| **Silver** | `s3://silver` | Iceberg v2 / Parquet | `days(created_at)` | `silver.events` (1 dòng/`event_id` duy nhất), `silver.conflicts` (bằng chứng xung đột nội dung) và **11 bảng typed** (`push_events`, `pull_request_events`, `issues_events`, `issue_comment_events`, `create_events`, `delete_events`, `fork_events`, `watch_events`, `release_events`, `pull_request_review_events`, `pull_request_review_comment_events`) (`D-017`, `D-018`). |
| **Gold** | `s3://gold` | Iceberg v2 / Parquet | `event_date` | **8 bảng tổng hợp phân tích** phục vụ trực tiếp Trino và Superset (`D-020`, `D-022`). |

### 4.2. Khử trùng lặp toàn cục, tối ưu Silver 102.6M+ và Iceberg Schema Evolution (`D-026`)
- **Luật khử trùng lặp (`dedup_winner`):** Khi một `event_id` xuất hiện nhiều lần, bản ghi thắng được chọn xác định theo thứ tự `(ingested_at ASC, source_file ASC, sha256(canonical_content) ASC)`. Mọi `event_id` có hơn 1 giá trị băm nội dung khác nhau được ghi vào `silver.conflicts`.
- **Nút thắt khi mở rộng lên 102.6M+ và cách tối ưu `src/gh_ecosystem/silver/driver.py`:**
  - Thiết kế ban đầu đẩy 100% dòng (kèm chuỗi `payload`) qua Python RDD `mapPartitions` để băm SHA-256, chạy `Window.partitionBy("event_id")` toàn cục và `persist(StorageLevel.DISK_ONLY)` đồng thời 11 bảng — đẩy nhu cầu đĩa tạm lên `~160 GB`.
  - Bản tối ưu chuyển sang: (1) **Khử trùng lặp 2 nhánh** (quét riêng cột `event_id` tìm khóa trùng `count > 1`; >99.99% dòng duy nhất đi thẳng không qua Python hashing hay Window shuffle); (2) **Validate 1-pass & trích xuất typed bằng Spark SQL `from_json` native** trên JVM (chỉ gọi validator Python trên bản ghi nghi lỗi); (3) **Ghi streaming từng bảng typed** trực tiếp từ `silver.events` đã commit, loại bỏ hoàn toàn `DISK_ONLY` cache đồng thời 11 bảng.
- **Tiến hóa lược đồ từ dữ liệu thật (Stretch Goal — Iceberg Schema Evolution):** Khi chạy trên 22 ngày thật, hệ thống phát hiện sự kiện GH Archive bị ẩn có `payload = "{}"` (`IssueCommentEvent`, `event_id=34634096758`, `2024-01-07 22:35:26 UTC`). Thay vì bỏ bản ghi (làm lệch tổng đối chiếu `silver.events` với bảng typed) hoặc nới lỏng kiểm tra JSON sai kiểu, `silver/driver.py` tiến hóa cột payload bảng typed sang `nullable` bằng `ALTER TABLE ... ALTER COLUMN ... DROP NOT NULL` trong khi vẫn chặn fail-fast mọi JSON sai cú pháp hoặc sai kiểu dữ liệu.
- **Kết quả thực đo toàn pipeline 22 ngày (`2024-01-01..2024-01-22`):**
  - `bronze.events`: **`102,592,512`** sự kiện.
  - `silver` (`run_id=d0742e25-78a0-4e21-a2c2-7719026362c2`, `results/issue_15_silver_cluster.json`): **`102,592,407`** sự kiện (`105` trùng lặp đã loại, `0` xung đột, `67,841,930` `PushEvent`, **11/11 bảng typed khớp Trino**).
  - `gold` (`run_id=cb886e31-1743-4a9f-b659-9c9a5ee7a817`, `results/issue_16_gold_cluster.json`): **`102,592,407`** sự kiện, `330` dòng `gold.event_volume_daily`, **8/8 bảng Gold khớp Trino**.

---

## 5. Phân tích phân tán & Dashboard phục vụ (Trino + Superset)

8 bảng Gold bao phủ đầy đủ mọi chỉ số phân tích bắt buộc của đề bài (`src/gh_ecosystem/gold/metrics.py`, `src/gh_ecosystem/gold/community.py`, `k8s/superset/queries.sql`):

| Bảng Gold | Chỉ số nghiệp vụ phục vụ |
|---|---|
| `gold.event_volume_daily` | Khối lượng sự kiện theo ngày và theo từng `event_type`. |
| `gold.active_repositories_daily` | Số lượng kho lưu trữ hoạt động hàng ngày. |
| `gold.temporal_activity` | Phân bố hoạt động theo giờ trong ngày (UTC) và loại sự kiện. |
| `gold.repository_activity_daily` | Số sự kiện, người đóng góp duy nhất, mẫu Push / Issue / PR / Fork theo từng repo/ngày. |
| `gold.contributor_concentration_daily` | Mức độ tập trung đóng góp: `top_contributor_share` và chỉ số **HHI** (Herfindahl–Hirschman Index). |
| `gold.repository_growth_daily` | Tốc độ tăng trưởng kho lưu trữ và phát hiện tăng trưởng nóng (*fast-growth detection*). |
| `gold.issue_pr_relationships_daily` | Liên kết Issue ↔ Pull Request (tham chiếu `#issue_number` trong PR body và bình luận PR). |
| `gold.community_development_daily` | **Chỉ số phát triển cộng đồng do nhóm định nghĩa** (kết hợp quy mô đóng góp, đa dạng người tham gia và tương tác thảo luận/review). |

- **Tự động hóa Serving (`make serve`, `D-023`):** Kiểm tra 8 bảng Gold và 8 truy vấn SQL trong `k8s/superset/queries.sql` qua Trino, sau đó khởi tạo/cập nhật idempotent toàn bộ Database, 8 Dataset, 8 Chart và Dashboard `gh-ecosystem-mandatory-analytics` trong Superset (`k8s/superset/bootstrap.py`).
- **Bằng chứng:** `results/issue_19_serving.json` (`run_id=df42cbbc-22b1-4d9a-9070-fe341f0e0242`, xác nhận 8/8 bảng Gold và 8/8 biểu đồ hoạt động) và ảnh chụp Dashboard tại `results/issue_19_dashboard.png`.
- **Ghi chú vận hành ở mốc 102.6M:** Trên cụm `k3d-gh` sau khi nạp đủ 22 ngày (`102.6M` sự kiện), `verify_gold_in_trino` xác minh thành công cả 8 bảng Gold; tuy nhiên khi Superset kích hoạt `GET /api/v1/chart/4/data/?force=true` truy vấn toàn bộ `repository_activity_daily` 22 ngày không lọc ngày, pod Trino đơn node (giới hạn RAM mặc định trong `k8s/trino/`) bị khởi động lại do tràn bộ nhớ — đây là giới hạn tài nguyên đã ghi nhận ở Mục 10.

---

## 6. Thí nghiệm 1 — Raw JSON vs Iceberg/Parquet (`EXP-001`)

**Nguồn số liệu:** `results/experiments.csv`, `experiment_id=EXP-001`, `run_id=8601a72c-8608-4ddb-8bda-036ad03da926` (`2026-12-08T15:45:46.139463Z`, `config/dev.yml`), tập dữ liệu đầy đủ 24 giờ `2024-01-01-0..23` (**`3,879,843`** sự kiện, đối chiếu kết quả `query.result_parity = 1`).

| Chỉ tiêu đo | Raw JSON (`.json.gz` / giải nén) | Iceberg / Parquet (11 tệp) | Tỉ lệ cải thiện |
|---|---:|---:|---:|
| **Dung lượng lưu trữ** | `1,811.82 MB` (`.json.gz`) / `12,876.44 MB` (raw) | **`1,169.28 MB`** | **`1.55×`** vs `.json.gz`; **`11.01×`** vs raw |
| **Kích thước trung bình / sự kiện** | `3,318.80 B` (raw) | **`301.37 B`** | Giảm **`90.9%`** |
| **Quét toàn bộ cột (`full_scan`)** | `9.64s` (`402,610` events/s) | **`9.30s`** (`417,014` events/s) | `1.04×` |
| **Quét chiếu cột (`projected_scan`)** | `4.22s` | **`2.17s`** | **`1.94×`** (nhờ columnar pruning bỏ `payload`) |
| **Truy vấn phân tích (cold)** | `4.77s` | **`1.10s`** | **`4.34×`** |
| **Truy vấn phân tích (warm)** | `4.35s` | **`2.74s`** | **`1.59×`** |

**Nhận xét:** Lưu trữ dạng cột Parquet trong Iceberg giảm mạnh dung lượng đĩa (`11.01×` so với JSON thô) và cho phép cắt bỏ hoàn toàn cột `payload` nặng khi chạy truy vấn phân tích. Hiệu ứng này còn rõ nét hơn ở mốc `102.6M` sự kiện (`EXP-023`), nơi columnar pruning giảm lượng đọc từ `31.29 GB` kích thước tệp xuống chỉ **`644.5 MB`** dữ liệu cột thực đọc (`~48.5×` giảm I/O).

---

## 7. Thí nghiệm 2 — Bố cục phân vùng A/B & Iceberg Compaction (`EXP-022`)

**Nguồn số liệu:** `results/experiments.csv`, `experiment_id=EXP-022`, `run_id=c2418a71-230f-4906-8772-dbfb5dbde11f` (`2026-12-08T08:49:31.820912Z`, `config/contract-cluster.example.yml`), `results/issue_22_partition_ab_cluster.json`, `D-024`.

| Bố cục & Trạng thái | Tổng dung lượng | Kích thước tệp TB | Tỉ lệ tệp nhỏ (`small_file_ratio`) | Độ lệch (`partition_skew_ratio`) | `q_day_all` (tệp / độ trễ) | `q_day_selective_type` (ForkEvent, tệp / quét / độ trễ) | `q_day_dominant_type` (PushEvent, tệp / quét / độ trễ) |
|---|---:|---:|---:|---:|---|---|---|
| `day_raw` (`days(created_at)`) | `158.89 MB` | `2.48 MB` | `0.0%` | `1.40×` | `32` / `1.78s` | `32` / `111.60 MB` / `1.58s` | `32` / `111.60 MB` / `1.36s` |
| **`day_compacted`** *(được chọn)* | `156.84 MB` | **`78.42 MB`** | **`0.0%`** | **`1.41×`** | **`1` / `0.59s`** | `1` / `110.24 MB` / `0.25s` | `1` / `110.24 MB` / `0.83s` |
| `day_type_raw` (`day, event_type`) | `145.27 MB` | `0.15 MB` | **`97.1%`** | `7.44×` | `480` / `7.39s` | `32` / `0.77 MB` / `0.57s` | `32` / `30.73 MB` / `0.75s` |
| `day_type_compacted` | `137.78 MB` | `4.59 MB` | **`63.3%`** | **`7.77×`** | `15` / `0.54s` | `1` / `0.64 MB` / `0.21s` | `1` / `29.70 MB` / `0.29s` |

**Kết luận & Lý do lựa chọn (`D-024`):**
- Compaction (`rewrite_data_files`) gộp `64 → 2` tệp ở `day` (trong `11.61s`), rút độ trễ `q_day_all` xuống **`3.0×`** (`1.78s → 0.59s`), và gộp `958 → 30` tệp ở `day_type` (trong `19.83s`).
- Tuy nhiên, phân vùng kép `(days(created_at), event_type)` chỉ tạo khác biệt rõ cho loại sự kiện hiếm (`ForkEvent`: `0.64 MB` vs `110.24 MB`), trong khi nhân `15×` số phân vùng, để lại **`63.3%` tệp nhỏ vĩnh viễn** ngay cả sau compaction và độ lệch phân vùng **`7.77×`**. Do các truy vấn theo loại sự kiện đã được phục vụ qua 11 bảng Silver typed và 8 bảng Gold, nhóm chọn giữ **`days(created_at)` + compaction** cho `bronze.events` và `silver.events`.

---

## 8. Thí nghiệm 3 — Mở rộng quy mô `10M → 50M → 100M+` & Spark Execution Plan (`EXP-023`)

### 8.1. Truy vấn đại diện và thiết lập cụm
Truy vấn `daily_repo_activity_and_contributor_hhi_top50` (`src/gh_ecosystem/scale_experiment.py`, chạy qua `make exp EXP=EXP-023` không đổi code giữa các mốc) thực hiện gom nhóm 2 chặng có wide shuffle: `(event_date, repo_id, actor_id)` → `(event_date, repo_id)` tính số sự kiện, số người đóng góp duy nhất, `PushEvent`/`PullRequestEvent`, `top_contributor_share`, chỉ số HHI và `TakeOrderedAndProject(limit=50)`.

### 8.2. Kết quả thực đo chuẩn trên `gh_ecosystem.silver.events`
**Nguồn số liệu:** `results/experiments.csv` (`run_id=3d60e4a1-3408-4485-b79f-1dbc42c56c05`, `2026-12-10T19:48:28.833772Z`), `results/issue_23_scale_cluster.json`, cụm `k3d-gh` (**2 Spark workers / 4 cores**, `executor_memory=1536m`, `driver_memory=1g`, `shuffle_partitions=128`, nguồn 22 ngày `102,592,407` sự kiện).

| Mốc quy mô | Ngày UTC | `event_count` | `wall_seconds` | Thông lượng (`events/s`) | Tệp / `scan_bytes` | `shuffle` (`read = write`) | `mem_spilled` / `disk_spilled` | Tasks (`p50` / `max` / `skew`) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `scale_10m` | `01..03` (3d) | `12,998,995` | **`8.78s`** | `1,480,476` | `32` / `4.02 GB` | `121.16 MB` | **`0 B` / `0 B`** | `45` (`457ms` / `2,533ms` / `5.54×`) |
| `scale_50m` | `01..12` (12d) | `54,648,153` | **`34.35s`** | `1,590,792` | `135` / `17.16 GB` | `529.57 MB` | `2.70 GB` / `0.35 GB` | `145` (`335ms` / `11,289ms` / `33.70×`) |
| `scale_100m` | `01..22` (22d) | `102,592,407` | **`46.69s`** | **`2,197,117`** | `247` / `31.29 GB` | `978.99 MB` | `4.81 GB` / `0.65 GB` | `262` (`319ms` / `8,192ms` / `25.68×`) |

### 8.3. Phân tích Spark Execution Plan & Kiểm chứng tối ưu tài nguyên
Trích xuất `AQE finalPhysicalPlan()` tại `results/issue_23_scale_cluster.json` (mốc `102.6M`):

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

- **So sánh trực tiếp trước/sau tối ưu tài nguyên (`512m` vs `1536m`):**

| Cấu hình cụm (`EXP-023`, mốc `102.6M`) | `run_id` | Bảng nguồn | `wall_seconds` | Tổng Spill (mem + disk) | Chi phí chi phối (`dominant_cost`) |
|---|---|---|---:|---:|---|
| 2 workers / 2 cores, `executor_memory=512m` | `bfefdb10-...` | `bronze.events` | `216.24s` | `9.58 GB` (`8.47 + 1.11 GB`) | **`spill`** (9.8× shuffle) |
| **2 workers / 4 cores, `executor_memory=1536m`** | `3d60e4a1-...` | **`silver.events`** | **`46.69s`** (**4.63× nhanh hơn**) | **`5.46 GB`** (`4.81 + 0.65 GB`) | **`shuffle`** (`978.99 MB`) |

- **Giải thích hành vi mở rộng quy mô (sublinear wall time = superlinear throughput):** Khi dữ liệu tăng **`7.89×`** (`13.0M → 102.6M`), thời gian thực thi chỉ tăng **`5.32×`** (`8.78s → 46.69s`, thông lượng tăng **`1.48×`** từ `1.48M → 2.20M events/s`). Ba nguyên nhân đo được từ stage telemetry:
  1. **Columnar & Manifest pruning:** Stage 23 (quét ban đầu, `246` task) chỉ đọc `644.5 MB` cột Parquet thay vì `31.29 GB` tệp dữ liệu và có `0` byte spill.
  2. **AQE partition coalescing:** AQE tự gộp 128 shuffle partition xuống `11` task ở Stage 25 (skew nội bộ chỉ `1.28×`) và `5` task ở Stage 28 (skew nội bộ chỉ `1.09×`), phân bổ đều công việc trên 4 core.
  3. **Khấu hao chi phí cố định:** Chi phí lập kế hoạch Iceberg và khởi tạo stage được chia đều trên lượng sự kiện lớn hơn. Hệ số `task_skew_ratio = 25.68×` toàn truy vấn phản ánh sự chênh lệch giữa 246 task quét ngắn (`p50 = 309 ms`) và 16 task hash-aggregate sau shuffle (`p50 = 5.85–6.40s`), không phải straggler skew trong nội bộ từng stage.

---

## 9. Thí nghiệm 4 — Tiêm lỗi Worker & Phục hồi bất biến (`EXP-024`)

**Nguồn số liệu:** `results/experiments.csv`, `experiment_id=EXP-024`, `run_id=94fe1d01-3f18-410e-905e-b99f45af089b` (`2026-12-08T10:40:44.091769Z`, `config/contract-cluster.example.yml`), `results/issue_24_fault.json`, `D-025`.

Quy trình `make fault` (`src/gh_ecosystem/fault.py`) nộp job Spark `gold` (`fault-gold-c41fb912`) lên cụm `k3d-gh`, theo dõi log driver để xác nhận executor đang xử lý thực sự, sau đó thực thi `kubectl delete pod spark-worker-64fb5b85c-lgv56 --wait=false`, chờ phục hồi, kiểm chứng Trino và chạy lại một lượt `gold` sạch (`gold-8f75220b00`) để đối chiếu tính bất biến:

| Chỉ số phục hồi (`EXP-024`) | Giá trị đo thực | Ý nghĩa kỹ thuật |
|---|---:|---|
| `fault.detection_seconds` | **`2.59s`** | Spark driver phát hiện mất worker (`worker lost ... got disassociated`). |
| `fault.worker_ready_seconds` | **`18.84s`** | Kubernetes Deployment khởi tạo pod thay thế `Ready` và đăng ký executor mới. |
| `fault.recovery_seconds` | **`129.03s`** | Spark Standalone tự lập lịch lại các task bị gián đoạn và hoàn tất commit Iceberg atomic. |
| `fault.total_wall_seconds` | **`135.68s`** | Tổng thời gian lượt chạy bị tiêm lỗi (chậm hơn lượt chạy sạch `109.68s` đúng `26.0s`). |
| `fault.gold_table_count` / `gold_event_count` | **`8` bảng / `153,619` sự kiện** | Khớp tuyệt đối giữa lượt chạy bị lỗi và lượt chạy lại sạch trên Trino. |
| `fault.idempotent` | **`1` (`True`)** | Không mất dữ liệu, không trùng lặp sau sự cố worker. |

---

## 10. Hạn chế, Phương án đã bác bỏ, Hướng dẫn tái lập & Ánh xạ Rubric

### 10.1. Các phương án đã bác bỏ
- **Docker Compose đơn máy thay cho Kubernetes (`D-012`):** Bác bỏ vì không đáp ứng yêu cầu triển khai phân tán và không kiểm thử được cơ chế tự phục hồi Deployment của Kubernetes.
- **Đổ phẳng toàn bộ `payload` ngay ở Bronze (`D-002`):** Bác bỏ vì dễ gãy pipeline khi GH Archive thay đổi cấu trúc JSON giữa các loại sự kiện; giữ chuỗi `payload` ở Bronze và tách 11 bảng typed ở Silver.
- **Phân vùng `silver.events` theo `(days(created_at), event_type)` (`D-024`):** Bác bỏ do gây `63.3%` tệp nhỏ và `skew = 7.77×`.
- **Ước lượng/ngoại suy số liệu 100M+ từ mẫu nhỏ hoặc đo chỉ trên `bronze.events` (`D-026`):** Bác bỏ; đã tối ưu `silver/driver.py` để đo trực tiếp trên `gh_ecosystem.silver.events` (`102.6M`).

### 10.2. Hạn chế hiện tại & Hướng phát triển
- **Giới hạn tài nguyên đơn máy (`k3d-gh`, 14 GiB RAM):** Tải 42 GB từ GH Archive về mạng nội địa mất ~9.3 giờ và 2 worker giới hạn tổng `3 GiB` RAM executor vẫn còn `5.46 GB` spill ở mốc `102.6M`. Khi mở rộng lên 6–24 tháng hoặc nhiều worker hơn (4–8 nodes), triển khai trên cloud (ví dụ AWS `us-east-1` S3 + EKS/EMR) sẽ loại bỏ đồng thời nút thắt băng thông tải và spill bộ nhớ.
- **Bộ nhớ pod Trino mặc định:** Ở quy mô 22 ngày (`102.6M`), truy vấn quét toàn bộ bảng `gold.repository_activity_daily` không lọc khoảng ngày vượt giới hạn RAM mặc định của pod Trino đơn node; trong production cần nâng giới hạn RAM Trino hoặc áp dụng bộ lọc thời gian mặc định trên chart Superset.

### 10.3. Hướng dẫn tái lập (Reproducibility)
```bash
# 1. Kiểm tra cấu trúc repo và toàn bộ unit test không cần mạng
make check
make test

# 2. Dựng cụm Kubernetes k3d-gh (MinIO, Postgres, Spark, Trino, Superset)
make up CONFIG=config/local.yml

# 3. Chạy trọn bộ pipeline trên 1 giờ smoke (tái sử dụng cache nếu đã có)
make all FROM=2024-01-01-0 TO=2024-01-01-0 CONFIG=config/contract-cluster.example.yml
make serve CONFIG=config/local.yml SMOKE_HOUR=2024-01-01-0

# 4. Tái lập các thí nghiệm (mọi kết quả nối thêm vào results/experiments.csv)
make exp EXP=EXP-001 CONFIG=config/dev.yml
make exp EXP=EXP-022 CONFIG=config/contract-cluster.example.yml
kubectl -n gh scale deploy/spark-worker --replicas=2
make exp EXP=EXP-023 CONFIG=config/exp-023-cluster.example.yml
make fault CONFIG=config/contract-cluster.example.yml
```

### 10.4. Bảng ánh xạ Rubric (Rubric Mapping)

| Tiêu chí đánh giá | Trọng số | Mục báo cáo | Bằng chứng trực tiếp (CSV / Artifact / Code) |
|---|---:|---|---|
| **Data-engineering architecture** | 15% | Mục 3, 10 | `k8s/`, `Makefile`, `src/gh_ecosystem/spark_submit.py`, `results/issue_2_smoke.json`, `docs/decisions.md` (`D-001..D-016`) |
| **Semi-structured data handling** | 15% | Mục 2, 4 | `src/gh_ecosystem/event_contract_v1.json`, `src/gh_ecosystem/ingest.py`, `src/gh_ecosystem/silver/events.py`, `S0-SCHEMA-001`, `S0-SOURCE-001`, `results/schema_fields.csv`, `results/event_types.csv` |
| **Storage and schema design** | 15% | Mục 4, 7 | `src/gh_ecosystem/bronze.py`, `src/gh_ecosystem/silver/driver.py`, `EXP-022` (`run_id=c2418a71...`), `results/issue_22_partition_ab_cluster.json`, `results/issue_15_silver_cluster.json`, `D-024`, `D-026` |
| **Distributed analytics** | 15% | Mục 5 | `src/gh_ecosystem/gold/metrics.py`, `src/gh_ecosystem/gold/community.py`, `k8s/superset/queries.sql`, `results/issue_16_gold_cluster.json`, `results/issue_17_gold_cluster.json`, `D-020`, `D-022` |
| **Storage-format experiments** | 15% | Mục 6 | `src/gh_ecosystem/bench_storage_scan.py`, `EXP-001` (`run_id=8601a72c...`) trong `results/experiments.csv` |
| **Scalability and fault tolerance** | 15% | Mục 8, 9 | `src/gh_ecosystem/scale_experiment.py`, `src/gh_ecosystem/fault.py`, `EXP-023` (`run_id=3d60e4a1...`, `bfefdb10...`), `EXP-024` (`run_id=94fe1d01...`), `results/issue_23_scale_cluster.json`, `results/issue_24_fault.json`, `D-025`, `D-026` |
| **Dashboard** | 5% | Mục 5 | `src/gh_ecosystem/serving.py`, `k8s/superset/bootstrap.py`, `results/issue_19_serving.json`, `results/issue_19_dashboard.png`, `D-023` |
