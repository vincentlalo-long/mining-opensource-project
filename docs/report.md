# Báo cáo cuối kỳ: Mining the Global Open-Source Software Ecosystem

**Học phần:** IT4931 - Lưu trữ và Xử lý Dữ liệu lớn (Big Data Storage and Processing)  
**Đơn vị:** Trường Công nghệ Thông tin và Truyền thông, Đại học Bách khoa Hà Nội  
**Giảng viên hướng dẫn:** Nguyễn Bình Minh  
**Đề tài:** Capstone Project 3: Mining the Global Open-Source Software Ecosystem  
**Nhóm thực hiện:**
- Nguyễn Trí Hiếu (202416203)
- Phạm Gia Linh (202416262)
- Nguyễn Đăng Long (202400057)

---

## 1. Tóm tắt (Abstract)

Báo cáo trình bày thiết kế, triển khai và đánh giá thực nghiệm một nền tảng dữ liệu phân tán theo kiến trúc Lakehouse (`GH Archive → Ingest → MinIO/S3 → Apache Spark → Apache Iceberg/Parquet → Trino → Superset`) nhằm thu thập, chuẩn hóa và phân tích sự tiến hóa của hệ sinh thái mã nguồn mở toàn cầu từ tập dữ liệu sự kiện công khai GH Archive (`.json.gz` theo giờ UTC).

Hệ thống được phát triển và nghiệm thu theo hai giai đoạn nối tiếp nhau trên cùng một kho mã nguồn (chuyển đổi môi trường hoàn toàn qua tệp cấu hình `CONFIG=config/*.yml`):
1. **Giai đoạn 1 - Phát triển và đánh giá định lượng trên cụm Kubernetes cục bộ (`k3d-gh` + MinIO, Chương 2 - 6)**: Nạp và xử lý 22 ngày liên tiếp (`2024-01-01-0` đến `2024-01-22-23`, `528` giờ, `44.59 GB` nén), ghi nhận `102,592,512` bản ghi Bronze → `102,592,407` sự kiện Silver duy nhất (loại 105 bản ghi trùng, 0 xung đột). Trong môi trường phần cứng cố định, nhóm thực hiện đầy đủ bốn thí nghiệm hệ thống: `EXP-001` (Parquet giảm `11.01×` dung lượng so với JSON giải nén và nhanh hơn `4.34×` ở truy vấn lạnh), `EXP-022` (Compaction giảm độ trễ `3.01×`, chọn `days(created_at)` tránh `63.3%` small files), `EXP-023` (`13.00M → 102.59M` tăng dữ liệu `7.89×` nhưng thời gian chỉ tăng `5.32×`, đạt `2.20M events/s`) và `EXP-024` (tiêm lỗi worker phục hồi bất biến `idempotent = 1`).
2. **Giai đoạn 2 - Triển khai và nghiệm thu toàn tháng trên Đám mây AWS (`k3d-gh-aws` trên EC2 `m7i.4xlarge` + AWS S3 Standard, Chương 7)**: Chuyển toàn bộ hạ tầng lên AWS (`ap-southeast-2`) với kiến trúc cô lập hai namespace `gh` (Main) và `gh-demo` (Sandbox), mở rộng nạp đủ **31 ngày trọn tháng 01/2024 (`744` giờ, `64.68 GB` raw → `148,031,128` Bronze → `148,030,496` Silver/Gold, `101.90 GB` Iceberg active trên S3)**. Khi chạy lại `EXP-023` trên cùng 3 mốc `10M → 50M → 100M+` ở AWS (`2W / 8 cores / 16 GiB`), toàn bộ `5.46 GB` spill ở local biến mất hoàn toàn (`0 B` spill), thời gian mốc 102.59M giảm từ `46.69s` xuống còn **`20.20s`** (thông lượng **`5.08M events/s`**). Hệ thống đồng thời vượt qua kiểm thử phục vụ 8/8 biểu đồ đồng thời (`AWS-SERVING-001`), 3 lượt lặp tiêm lỗi worker (`EXP-024`: phát hiện `~2.1s`, worker thay thế `24 - 25s`, SHA-256 khớp 100%) và tự phục hồi TLS/port-forward sau stop/start EC2 (`gh-aws-boot-recover.service`).

---

## 2. Đặt vấn đề, Khảo sát nguồn dữ liệu và Quy hoạch dung lượng

### 2.1. Câu hỏi nghiên cứu và đặc thù dữ liệu bán cấu trúc
Nghiên cứu giải quyết câu hỏi trọng tâm: *Làm thế nào thiết kế một nền tảng lưu trữ và xử lý dữ liệu có khả năng mở rộng nhằm mô tả sự tiến hóa của hệ sinh thái mã nguồn mở toàn cầu và phát hiện sớm các kho lưu trữ hoặc cộng đồng có tốc độ tăng trưởng bất thường?*

Tập dữ liệu đầu vào GH Archive (`.json.gz` theo giờ UTC) mang bốn thách thức đặc trưng của dữ liệu bán cấu trúc ở quy mô lớn:
1. **Cấu trúc `payload` đa hình và lồng sâu**: Lược đồ JSON trong `payload` thay đổi theo từng `event_type` (`PushEvent` chứa `commits[]`, `PullRequestEvent` chứa `pull_request.base.ref`, `IssueCommentEvent` chứa `issue.pull_request.url`).
2. **Phân bố dữ liệu lệch (Data Skew)**: Lưu lượng tập trung mạnh vào `PushEvent` (`66.13%` tổng sự kiện) và các kho lưu trữ lớn hoặc tài khoản tự động hóa (CI/CD bots).
3. **Tính tùy chọn của thuộc tính và ngoại lệ ở quy mô lớn**: Trường `org` vắng mặt ở `83.47%` bản ghi trong giờ mẫu; ở quy mô 100M+ xuất hiện bản ghi bị thu hồi nội dung có `payload = "{}"`.
4. **Yêu cầu toàn vẹn và khả năng chạy lại (Idempotency)**: Tải hàng trăm tệp nén qua mạng đòi hỏi cơ chế manifest xác thực SHA-256 và gzip CRC để tránh nạp dữ liệu lỗi hoặc ghi trùng lặp khi chạy lại.

### 2.2. Kết quả khảo sát nguồn dữ liệu (S0)
- **Khảo sát 1 giờ mẫu (`2024-01-01-0.json.gz`)**: `153,619` sự kiện, dung lượng nén `74.53 MB` (`74,527,660` B), giải nén `503.25 MB` (`503,253,982` B), 0 lỗi JSON, 0 `event_id` trùng. Gồm 15 loại sự kiện; `org` vắng mặt ở `128,230 / 153,619` bản ghi (`83.47%`), các trường cốt lõi hiện diện `100%`.
- **Khảo sát 24 giờ liên tiếp (`2024-01-01-0..23`)**: `3,879,843` sự kiện, dung lượng nén `1,811.82 MB` (`1,811,820,137` B), giải nén `12,876.44 MB` (`12,876,438,167` B), 0 giờ lỗi.

### 2.3. Quy hoạch dung lượng cho giai đoạn cục bộ
- Ước tính tuyến tính từ mẫu 24 giờ cho khung 30 ngày tương ứng `~54.35 GB` nén (`~116.40M` sự kiện), nằm trong dải khuyến nghị `30 - 80 GB` của đề tài.
- Trên cụm cục bộ (`2024-01-01-0` đến `2024-01-22-23`), do lưu lượng ngày làm việc đạt `4.7M - 5.5M` sự kiện/ngày, sau 22 ngày (`528` giờ, `44.59 GB` nén) tổng sản lượng đã đạt `102,592,407` sự kiện Silver, vượt mốc `100M+` phục vụ toàn bộ bộ thí nghiệm giai đoạn 1 (trước khi mở rộng lên trọn 31 ngày / `148.03M` sự kiện trên AWS ở Chương 7).

---

## 3. Kiến trúc nền tảng cục bộ trên Kubernetes (`k3d-gh`)

### 3.1. Kiến trúc tổng thể giai đoạn phát triển cục bộ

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
  Điều phối duy nhất qua Makefile + CONFIG=config/*.yml (local parity & cluster parity)
```

### 3.2. Môi trường phần cứng và tài nguyên cụm `k3d-gh`
Giai đoạn phát triển và thực nghiệm chuẩn được triển khai trên máy chủ Fedora Linux (AMD Ryzen 7 7735HS, 8 nhân / 16 luồng, 14 GiB RAM, 8 GiB swap), Docker `29.9.2`, k3d `v5.9.0`, `kubectl v1.37.2` (1 control-plane + 2 agent):

| Thành phần | Phiên bản Image | Tài nguyên Request / Limit | Chức năng chính |
|---|---|---|---|
| MinIO | `bitnamilegacy/minio:2025.7.23` | `100m / 256Mi` → `500m / 512Mi`, PVC `5Gi` | Lưu trữ đối tượng tương thích S3 cho `raw`, `bronze`, `silver`, `gold`. |
| PostgreSQL | `postgres:16-alpine` | `50m / 128Mi` → `500m / 512Mi`, PVC `1Gi` | Cơ sở dữ liệu Iceberg JDBC Catalog dùng chung cho Spark và Trino. |
| Spark Master | `gh-spark:3.5.5-iceberg1.10.0` | `100m / 256Mi` → `500m / 512Mi` | Điều phối cụm Spark Standalone (`spark://spark-master:7077`). |
| Spark Worker | `gh-spark:3.5.5-iceberg1.10.0` | Mặc định `1 CPU / 1536Mi`; `EXP-023` mở rộng 2 replicas (`2 cores / 2Gi`) | Thực thi `bronze`, `silver`, `gold`, benchmark và tiêm lỗi. |
| Trino | `trinodb/trino:484` | `250m / 1Gi` → `1 CPU / 1536Mi` (nâng `-Xmx5G` cho tập 22 ngày) | Máy truy vấn SQL phân tán đọc trực tiếp Iceberg/Parquet. |
| Superset | `gh-superset:4.1.2` | `250m / 512Mi` → `1 CPU / 1Gi`, PVC `1Gi` | Dashboard trực quan hóa và SQL Lab kết nối Trino. |

### 3.3. Các quyết định kiến trúc cốt lõi

| Hạng mục | Phương án lựa chọn | Phương án không lựa chọn và lý do |
|---|---|---|
| Môi trường triển khai | Kubernetes (`k3d-gh` cục bộ và `k3d-gh-aws` trên AWS) với Spark Driver Job. | Docker Compose đơn máy: không đạt yêu cầu Kubernetes/cloud và không kiểm thử được tự phục hồi pod. |
| Quản lý siêu dữ liệu | Iceberg JDBC Catalog dùng chung trên PostgreSQL, tự động đối chiếu Spark ↔ Trino sau mỗi stage. | Catalog riêng lẻ hoặc đọc JSONL trực tiếp: dễ sai lệch metadata giữa tầng ghi và tầng đọc. |
| Quản lý cấu hình | Tách toàn bộ bucket, đường dẫn, tài nguyên ra `config/*.yml` để giữ 100% tính tương thích local/cloud. | Hardcode đường dẫn theo môi trường: khó kiểm thử cục bộ và dễ gãy khi lên cloud. |
| Giao diện vận hành | Điều phối duy nhất qua `Makefile` (`up`, `ingest`, `bronze`, `silver`, `gold`, `all`, `serve`, `exp`, `fault`, `test`, `check`). | Tập hợp script rời rạc: khó tái lập và dễ sai thứ tự phụ thuộc. |
| Tổng hợp tầng Gold | Spark SQL thuần trên JVM + self left-join theo ngày dương lịch (`date_add`). | Python UDF (chậm ở mốc 100M+) và `LAG()` (tính sai khi repo ngắt quãng ngày hoạt động). |

---

## 4. Thiết kế lưu trữ, Hợp đồng lược đồ và Quy trình Raw → Curated

### 4.1. Phân vùng lưu trữ theo mô hình Medallion

| Tầng | Định dạng | Khóa phân vùng | Grain và chính sách ghi |
|---|---|---|---|
| Raw | `.json.gz` | Theo giờ UTC (`YYYY-MM-DD-H`) | Lưu trữ nguyên bản bất biến; xác thực SHA-256 và gzip CRC qua manifest. |
| Bronze | Iceberg v2 / Parquet | `days(created_at)` | `bronze.events`: 1 dòng/bản ghi hợp lệ từ raw, giữ nguyên bản ghi trùng `event_id`. |
| Silver | Iceberg v2 / Parquet | `days(created_at)` (trừ `conflicts`) | `silver.events` (khử trùng theo `event_id`), `silver.conflicts` và 11 bảng định kiểu. |
| Gold | Iceberg v2 / Parquet | `event_date` | 8 bảng tổng hợp phân tích phục vụ trực tiếp Trino và Superset, ghi đè nguyên tử. |

Trên mẫu nghiệm thu 24 giờ (`2024-01-01`, `3,879,843` sự kiện raw/bronze, `3,879,837` sự kiện silver, raw `.json.gz` là `1.81 GB`), tổng dung lượng curated trên MinIO đạt `2.70 GB` (`bronze.events` `1.17 GB`, `silver.events` `1.17 GB`, 11 bảng Silver định kiểu `356.07 MB`, 8 bảng Gold `6.82 MB`).

### 4.2. Đặc tả lược đồ sự kiện (Bronze → 11 bảng Silver định kiểu)
Tầng Bronze giữ 9 cột chung (`event_id`, `event_type`, `actor_id`, `repo_id`, `org_id`, `created_at`, `payload` dạng chuỗi JSON chuẩn hóa, `ingested_at`, `source_file`) để tránh gãy quy trình khi cấu trúc `payload` thay đổi. Từ `silver.events`, hợp đồng lược đồ v1 trích xuất 11 bảng định kiểu bao phủ `99.06%` tổng lưu lượng (`101,625,874 / 102,592,407` ở tập 22 ngày); 4 loại hiếm (`CommitCommentEvent`, `GollumEvent`, `MemberEvent`, `PublicEvent`) vẫn được bảo toàn đầy đủ tại `silver.events`:

| Bảng Silver định kiểu | Số cột `payload` | Các thuộc tính trích xuất chính | Số bản ghi thực đo 22 ngày |
|---|---:|---|---:|
| `silver.push_events` | 7 | `push_id`, `size`, `distinct_size`, `ref`, `head`, `before`, `commit_count` | 67,841,930 (66.13%) |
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

### 4.3. Khử trùng lặp 2 nhánh và Tiến hóa lược đồ Iceberg ở quy mô 100M+
- **Khử trùng lặp 2 nhánh (`dedup_winner`)**: Thay vì băm SHA-256 và chạy `Window.partitionBy("event_id")` trên toàn tập (tốn ~`160 GB` đĩa tạm), hệ thống gom nhóm trước trên riêng `event_id` để xác định nhóm có `count > 1`. Hơn `99.999%` bản ghi duy nhất đi thẳng qua nhánh `left_anti` trên JVM; chỉ nhóm khóa trùng (105 bản ghi ở 22 ngày; 632 bản ghi ở 31 ngày AWS, 0 xung đột) đi qua nhánh băm SHA-256 và ghi `silver.conflicts`.
- **Tiến hóa lược đồ Iceberg thực tế**: Khi gặp bản ghi GH Archive bị ẩn nội dung có `payload = "{}"` (`IssueCommentEvent`, `event_id=34634096758`), hệ thống áp dụng DDL tiến hóa lược đồ của Iceberg:
```sql
ALTER TABLE <catalog>.silver.<typed_table> ALTER COLUMN <payload_col> DROP NOT NULL
```
nhờ đó duy trì kiểm tra fail-fast đối với JSON sai cú pháp/sai kiểu mà vẫn bảo toàn 100% đối chiếu số dòng giữa Bronze, Silver, Gold và Trino.

---

## 5. Phân tích phân tán và Tầng phục vụ trực quan hóa

### 5.1. Mô hình 8 bảng Gold
Toàn bộ 8 bảng Gold được cài đặt bằng Spark SQL thuần trên JVM, phân vùng theo `event_date` (UTC):

| Bảng Gold | Grain | Các chỉ số và công thức tính | Số dòng 22 ngày (local) |
|---|---|---|---:|
| `gold.event_volume_daily` | `(event_date, event_type)` | `event_count`: tổng số sự kiện hợp lệ theo ngày và loại. | 330 |
| `gold.active_repositories_daily` | `event_date` | `active_repository_count`: số `repo_id` duy nhất hoạt động trong ngày. | 22 |
| `gold.temporal_activity` | `(event_date, event_hour, event_type)` | `event_count` phân bổ theo ngày, giờ UTC (`0..23`) và loại sự kiện. | 7,920 |
| `gold.repository_activity_daily` | `(event_date, repo_id)` | `event_count`, `unique_contributors`, `push_count`, `issue_count`, `pull_request_count`, `fork_count`. | 17,295,224 |
| `gold.contributor_concentration_daily` | `(event_date, repo_id)` | `top_contributor_share = max(c_i)/N` và `contributor_hhi = sum(c_i^2)/N^2 ∈ (0, 1]`. | 17,295,224 |
| `gold.repository_growth_daily` | `(event_date, repo_id)` | Self left-join `date_add(prev.event_date, 1)`: `previous_day_event_count`, `relative_growth`, `growth_rank`. | 17,295,224 |
| `gold.issue_pr_relationships_daily` | `(event_date, repo_id)` | Trích xuất tham chiếu `#N` cùng kho từ `PullRequestEvent.body` và `IssueCommentEvent.comment_body`. | 572,346 |
| `gold.community_development_daily` | `(event_date, repo_id)` | Chỉ số tự định nghĩa: `active_contributors`, `new_contributors`, `returning_contributors`, `new_contributor_share`. | 17,295,224 |

### 5.2. Định nghĩa chỉ số phát triển cộng đồng và phân tích định lượng
Để tách tăng trưởng cộng đồng thực khỏi đột biến do bot CI/CD hoặc cá nhân đơn lẻ, chỉ số `gold.community_development_daily` phân rã người đóng góp theo từng cặp `(event_date, repo_id)`:
- $\text{active\_contributors}(d, r) = |A_{d,r}|$
- $\text{new\_contributors}(d, r) = |\{a \in A_{d,r} : \min_{d'}(d' \mid a \in A_{d',r}) = d\}|$
- $\text{returning\_contributors}(d, r) = \text{active\_contributors}(d, r) - \text{new\_contributors}(d, r)$
- $\text{new\_contributor\_share}(d, r) = \frac{\text{new\_contributors}(d, r)}{\text{active\_contributors}(d, r)}$

Các đặc trưng định lượng rút ra từ 22 ngày (`102,592,407` sự kiện): `PushEvent` chiếm `66.13%` (`67.84M`), chu kỳ hoạt động theo tuần rõ rệt (đỉnh Thứ Hai `5.53M` so với đáy cuối tuần `3.35M`, tỷ lệ `1.65×`), đỉnh lưu lượng theo giờ tại `12:00 UTC`, và `3.31%` cặp `(ngày, repo)` hoạt động có liên kết tường minh `#issue_number`.

### 5.3. Tầng phục vụ Trino + Superset
`make serve` kiểm chứng trực tiếp 8 bảng Gold và 8 câu truy vấn chuẩn qua HTTP `/v1/statement` của Trino trước khi cấp phát tự động 8 dataset, 8 biểu đồ và 2 bộ lọc gốc (`Event Date (UTC)`, `Repository ID`) lên Dashboard `gh-ecosystem-mandatory-analytics`.

![Giao diện Dashboard Superset (gh-ecosystem-mandatory-analytics)](../results/issue_19_dashboard.png)

---

## 6. Đánh giá thực nghiệm trên cụm cục bộ (`k3d-gh` + MinIO)

### 6.0. Ma trận cấu hình bốn thí nghiệm cơ sở

| Mã TN | Mục tiêu đánh giá | Hạ tầng và cấu hình | Phạm vi dữ liệu |
|---|---|---|---|
| `EXP-001` | Raw JSON vs Iceberg/Parquet | Spark local (`local[*]`) | 24 giờ `2024-01-01` (`3,879,843` sự kiện) |
| `EXP-022` | Phân vùng A/B và Compaction | Cụm `k3d-gh` (`write_tasks=32`) | 2 ngày `2024-01-01..02` (`468,585` sự kiện) |
| `EXP-023` | Mở rộng `10M→50M→100M+` và Execution Plan | Cụm `k3d-gh` (2W / 4 cores / `1536m`) | 22 ngày `2024-01-01..22` (`102,592,407` sự kiện) |
| `EXP-024` | Tiêm lỗi worker và phục hồi bất biến | Cụm `k3d-gh` (chấm dứt 1 worker) | 1 giờ `2024-01-01-0` (`153,619` sự kiện) |

### 6.1. Thí nghiệm 1: Raw JSON vs Iceberg/Parquet (`EXP-001`)

| Chỉ tiêu đo (`EXP-001`) | Raw JSON (`.json.gz` / giải nén) | Iceberg / Parquet (11 tệp) | Tỉ lệ cải thiện |
|---|---:|---:|---:|
| Dung lượng lưu trữ | 1,811.82 MB (`.json.gz`) / 12,876.44 MB (raw) | 1,169.28 MB | `1.55×` vs `.json.gz`; `11.01×` vs raw |
| Kích thước trung bình / sự kiện | 3,318.80 B (raw) | 301.37 B | Giảm `90.9%` |
| Quét toàn bộ cột (`full_scan`) | 9.64s (402,610 events/s) | 9.30s (417,014 events/s) | `1.04×` |
| Quét chiếu cột (`projected_scan`) | 4.22s | 2.17s | `1.94×` (loại cột `payload`) |
| Truy vấn phân tích (lạnh, cold) | 4.77s | 1.10s | `4.34×` |
| Truy vấn phân tích (ấm, warm) | 4.35s | 2.74s | `1.59×` |

### 6.2. Thí nghiệm 2: Bố cục phân vùng A/B và Compaction (`EXP-022`)

| Bố cục và trạng thái | Tổng dung lượng | Số tệp (TB) | Tệp `< 1 MiB` | Skew | `q_day_all` | `q_selective` (`Fork`) | `q_dominant` (`Push`) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `day_raw` (`days(created_at)`) | 158.89 MB | 64 (2.48 MB) | 0.0% | 1.40× | 1.78s | 111.60 MB / 1.58s | 111.60 MB / 1.36s |
| **`day_compacted` (chọn)** | **156.84 MB** | **2 (78.42 MB)** | **0.0%** | **1.41×** | **0.59s** | **110.24 MB / 0.25s** | **110.24 MB / 0.83s** |
| `day_type_raw` (`day, type`) | 145.27 MB | 958 (0.15 MB) | 97.1% | 7.44× | 7.39s | 0.77 MB / 0.57s | 30.73 MB / 0.75s |
| `day_type_compacted` | 137.78 MB | 30 (4.59 MB) | 63.3% | 7.77× | 0.54s | 0.64 MB / 0.21s | 29.70 MB / 0.29s |

Compaction `binpack` giảm độ trễ `q_day_all` `3.01×` ở bố cục `day` (`1.78s → 0.59s`). Bố cục kép `(days(created_at), event_type)` nhân `15×` số phân vùng và vẫn để lại `63.3%` tệp nhỏ dưới `1 MiB` (`skew 7.77×`), do đó chọn `days(created_at)` cho `bronze.events` và `silver.events`.

### 6.3. Thí nghiệm 3: Mở rộng quy mô `10M → 50M → 100M+` và Execution Plan (`EXP-023` local)

Truy vấn `daily_repo_activity_and_contributor_hhi_top50` (`2 Exchange`, `4 HashAggregate`, `TakeOrderedAndProject(50)`) trên cụm cục bộ (`2W / 4 cores / 1536m`):

| Mốc quy mô | Ngày UTC | Số sự kiện | Thời gian | Thông lượng | `scan_bytes` | Shuffle (`R=W`) | Spill (`mem`/`disk`) | Tasks (`p50`/`max`/`skew`) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `scale_10m` | `01..03` | 12,998,995 | 8.78s | 1,480,476/s | 4.02 GB | 121.16 MB | 0 / 0 B | 45 (457ms / 2.53s / 5.54×) |
| `scale_50m` | `01..12` | 54,648,153 | 34.35s | 1,590,792/s | 17.16 GB | 529.57 MB | 2.70 / 0.35 GB | 145 (335ms / 11.29s / 33.70×) |
| `scale_100m` | `01..22` | 102,592,407 | 46.69s | 2,197,117/s | 31.29 GB | 978.99 MB | 4.81 / 0.65 GB | 262 (319ms / 8.19s / 25.68×) |

Tại Stage quét (`246` tác vụ), Spark đẩy bộ lọc `created_at` xuống `BatchScan` và chỉ đọc `644.46 MB` trên 4 cột thay vì `31.29 GB` Parquet (giảm `48.6×` I/O). So với cấu hình yếu ban đầu (`2 cores / 512m`: `216.24s`, `9.58 GB` spill), cấu hình `4 cores / 1536m` nhanh hơn `4.63×` và giảm `43%` spill (`5.46 GB`), tuy nhiên vẫn còn spill do giới hạn RAM của máy chủ cục bộ (vấn đề này được giải quyết triệt để khi đưa lên AWS ở Mục 7.3).

### 6.4. Thí nghiệm 4: Tiêm lỗi Worker cơ sở trên cụm cục bộ (`EXP-024` local)
Trên cụm `k3d-gh` (`153,619` sự kiện), khi xóa trực tiếp một pod `spark-worker` giữa lúc chạy `gold`: driver phát hiện mất executor sau `2.59s`, Kubernetes khởi tạo pod thay thế `Ready` sau `18.84s`, job hoàn tất commit nguyên tử sau `129.03s` (tổng `135.68s` so với `109.68s` không lỗi) và đối chiếu 8/8 bảng Gold trên Trino đạt `idempotent = 1`.

---

## 7. Giai đoạn Triển khai và Nghiệm thu trên Đám mây AWS (`k3d-gh-aws`)

Sau khi hoàn thiện mã nguồn và bốn thí nghiệm chuẩn trên cụm cục bộ, toàn bộ hệ thống được triển khai lên đám mây AWS để nghiệm thu tải thực tế trọn tháng 01/2024 mà không thay đổi logic xử lý dữ liệu.

### 7.1. Kiến trúc triển khai AWS Cloud và Cô lập hai Namespace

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

- **Chuyển đổi MinIO → AWS S3 Standard + EBS `gp3`**: Dữ liệu `raw/` bất biến (chặn xóa/ghi đè bằng S3 Bucket Policy) và `warehouse/main`, `warehouse/demo` lưu trên S3 Standard cùng vùng `ap-southeast-2` qua S3 Gateway Endpoint; EBS `gp3` gắn qua UUID cho `/mnt/gh-state` (PVC Postgres/Superset, nhật ký bằng chứng) và `/mnt/gh-scratch` (Docker/containerd data-root và cache tải thô).
- **Cô lập 2 namespace (`gh` và `gh-demo`)**: Namespace `gh` phục vụ dữ liệu chính (`148M` sự kiện), Trino và Superset; namespace `gh-demo` vận hành cụm Spark Master/Worker riêng ghi vào `gh_demo_catalog` / `warehouse/demo`, có `make demo-reset` chỉ gỡ con trỏ bảng trong catalog mà giữ nguyên S3 `raw/`, bảo vệ tuyệt đối dữ liệu chính khi trình diễn.
- **Bảo mật & Tự phục hồi khi tắt/bật EC2**: Không mở cổng công khai ra Internet; Superset chỉ bind `127.0.0.1:8088` trên EC2 và truy cập qua AWS SSM (`AWS-StartPortForwardingSession`). Đơn vị `gh-aws-boot-recover.service` (`make dashboard-boot-enable`) tự động đợi kubelet `:10250` trên cả 3 node, khởi động lại node bị lệch chứng chỉ TLS khi Docker đổi IP sau stop/start EC2, bật lại `gh-superset-port-forward.service` và xác nhận `http://127.0.0.1:8088/health == 200` (kiểm chứng thực tế chu kỳ Stop → Start EC2 tự hồi phục hoàn toàn trong `52s` không can thiệp tay).

### 7.2. Nghiệm thu toàn tháng 01/2024 trên AWS (`ISSUE-18`, run `8e4f235c`)
- **Phạm vi**: Đủ **31 ngày / 744 giờ** (`2024-01-01-0` đến `2024-01-31-23`), raw `.json.gz` trên S3 = **`64,678,184,210` bytes (`64.68 GB` / `60.24 GiB`)**.
- **Sản lượng đối chiếu Spark ↔ Trino**: Bronze **`148,031,128`** → Silver **`148,030,496`** (loại 632 bản ghi trùng, `0` conflicts) → Gold **`465` dòng / `148,030,496` sự kiện**, khớp tuyệt đối 100%.
- **Dung lượng Iceberg/Parquet đang hoạt động trên S3 (`curated.active_data_bytes`)**: Tổng **`101.90 GB`** (`101,901,614,100` bytes), gồm `bronze.events` **`45.55 GB`**, `silver.events` **`45.55 GB`**, 11 bảng Silver định kiểu **`10.50 GB`** (giảm `4.3×` so với `silver.events` do bỏ cột chuỗi JSON `payload` thô; lớn nhất là `push_events` `5.44 GB`, `pull_request_events` `2.60 GB`, `issue_comment_events` `1.08 GB`), và 8 bảng Gold chỉ **`0.30 GB`** (`298.8 MB`).

### 7.3. Đối chiếu mở rộng quy mô `EXP-023`: Cụm cục bộ vs AWS Cloud (run `0d17dc4e`)
Khi chạy lại đúng bài đo `EXP-023` trên cùng 3 lát cắt `13.00M / 54.65M / 102.59M` sự kiện Silver trên AWS EC2 `m7i.4xlarge` (`2 workers / 8 cores / 16 GiB RAM`, đọc trực tiếp Iceberg/Parquet từ AWS S3, tổng thời gian `85s`), kết quả cải thiện vượt bậc:

| Mốc quy mô (`EXP-023`) | Local k3d (`4 cores / 1.5 GiB`, MinIO) | **AWS EC2 (`8 cores / 16 GiB`, S3)** | Mức cải thiện trên AWS |
|---|---|---|---|
| `scale_10m` (`13.00M`, 3 ngày) | `8.78s` · `1.48M/s` · `0 B` spill | **`4.76s` · `2.73M/s` · `0 B` spill** | Nhanh hơn **`1.84×`** |
| `scale_50m` (`54.65M`, 12 ngày) | `34.35s` · `1.59M/s` · `3.05 GB` spill | **`11.23s` · `4.86M/s` · `0 B` spill** | Nhanh hơn **`3.06×`**, **`0 B` spill** |
| `scale_100m` (`102.59M`, 22 ngày) | `46.69s` · `2.20M/s` · `5.46 GB` spill | **`20.20s` · `5.08M/s` · `0 B` spill** | Nhanh hơn **`2.31×`**, **`0 B` spill** |
| Hệ số tăng thời gian (`7.89×` data) | `5.32×` (`efficiency 1.48×`) | **`4.24×` (`efficiency 1.86×`)** | Mở rộng dưới tuyến tính tốt hơn |
| `task_skew_ratio` (`100m`) | `25.68×` (`max 8,192 ms`) | **`9.39×` (`max 3,618 ms`)** | Cắt tail latency **`2.26×`** |

Kết quả đối chiếu chứng minh trực tiếp nhận định ở Chương 6: khi nâng bộ nhớ executor từ `1.5 GiB` (local) lên `16 GiB` (AWS) và tăng gấp đôi số core (`4 → 8`), toàn bộ `5.46 GB` spill ở mốc 102.59M bị triệt tiêu hoàn toàn về `0 B`, thông lượng tăng `2.31×` đạt **`5.08M events/s`** ngay cả khi đọc trực tiếp từ S3.

### 7.4. Phục vụ đồng thời (`AWS-SERVING-001`), Chịu lỗi lặp (`EXP-024`) và Live Demo 1 giờ
1. **Phục vụ đồng thời 8/8 biểu đồ trên tập 148M (`AWS-SERVING-001`, run `14f45552`)**:
   - `chart_1..3` (Volume / Active Repos / Temporal 24h): `2.48s` / `0.80s` / `0.88s`.
   - `chart_4..5` (Push-PR-Fork / HHI): `25.09s` / `24.28s`.
   - `chart_6..8` (Growth / Issue-PR / Community quét toàn tháng): `41.48s` / `42.29s` / `42.39s` (**8/8 thành công**).
2. **Tiêm lỗi worker lặp 3 lượt trên AWS (`EXP-024`, `gh-demo`, `3,879,837` sự kiện / `1.17 GB`, 2 workers)**:

| Lượt chạy AWS (`EXP-024`) | `baseline` | `fault` | Phát hiện mất | Retry tác vụ | Worker mới đăng ký | Khớp SHA-256 |
|---|---:|---:|---:|---:|---:|---:|
| Run 1 (`d49081f6`) | `5.77s` | `7.73s` | `2.11s` | `4.50s` | `24.50s` | `1` (`True`) |
| Run 2 (`564dbdf4`) | `6.65s` | `5.91s` | `2.11s` | `2.11s` | `25.09s` | `1` (`True`) |
| Run 3 (`70cd5aa7`) | `6.69s` | `6.07s` | `2.13s` | `2.13s` | `24.13s` | `1` (`True`) |

3. **Worker Profile (`EXP-025`) & Live Demo 1 giờ (`2024-01-01-0` trên `gh-demo`)**:
   - `EXP-025` trên 1 giờ (`153,619` sự kiện): `1.37s` (profile `P`) và `2.94s` (profile `P-memory`).
   - Toàn bộ chu trình Live Demo 1 giờ (`make demo-reset` + `make demo-run` cho `2024-01-01-0`) hoàn tất trong **`4 phút 5 giây`** (`demo-reset`: `21s`, `bronze`: `50s`, `silver`: `57s`, `gold`: `50s`), ghi `15` dòng / `153,619` sự kiện vào `iceberg_demo` mà giữ nguyên `148,030,496` sự kiện của `iceberg` (main).

---

## 8. Hạn chế hiện tại và Hướng phát triển

1. **Phạm vi chịu lỗi cấp máy chủ đơn trên AWS**: Cụm `k3d-gh-aws` chạy 2 worker logic trên cùng 1 EC2 `m7i.4xlarge`; do đó `EXP-024` chứng minh chịu lỗi ở cấp pod/executor Kubernetes và Spark Standalone, chưa kiểm thử lỗi mất toàn bộ máy chủ vật lý (cần EKS/EMR đa node khác AZ ở môi trường sản xuất).
2. **Độ trễ truy vấn bảng lớn trên Trino đơn node**: Với các bảng 17M - 25M dòng không lọc ngày trên tập 31 ngày, 3 chart nặng nhất cần `~41 - 42s` khi chạy đồng thời 8 biểu đồ; hướng mở rộng là triển khai Trino nhiều worker hoặc áp dụng bộ lọc ngày mặc định trên Dashboard.
3. **Phạm vi cửa sổ chỉ số tăng trưởng và liên kết `#N`**: `new_contributors` và `previous_day_event_count` phụ thuộc vào cửa sổ tháng 01/2024 đã nạp; biểu thức chính quy `issue_pr_relationships_daily` chỉ đối khớp `#N` nội bộ cùng kho để tránh nhầm lẫn mã định danh giữa các kho khác nhau.
4. **Cơ chế đo `uncompressed_bytes` của `EXP-001` trên S3A**: Hàm `_measure_hadoop_gzip_bytes` stream đơn luồng qua Py4J nên phù hợp với ổ cục bộ hơn là đọc 24 tệp qua S3A; hướng cải tiến là dùng Spark distributed RDD để đếm byte giải nén song song trên Cloud.

---

## 9. Phân công thực hiện, Liên kết kho mã nguồn và Phạm vi sử dụng AI

### 9.1. Liên kết kho mã nguồn
- Kho mã nguồn GitHub (mã nguồn, cấu hình k8s/AWS, bộ kiểm thử, nhật ký quyết định `docs/decisions.md`, dữ liệu thực nghiệm `results/experiments.csv` và `README.md` hướng dẫn tái dựng): `https://github.com/vincentlalo-long/mining-opensource-project` (nhánh triển khai AWS: `aws-deployment`).

### 9.2. Vai trò và phân công thành viên

| Thành viên | MSSV | Trục phụ trách | Phạm vi công việc chính |
|---|---|---|---|
| Nguyễn Trí Hiếu | 202416203 | Thu thập dữ liệu và bán cấu trúc | Khảo sát GH Archive, hợp đồng lược đồ v1, nạp dữ liệu bất biến kèm manifest SHA-256, tầng Bronze, trích xuất trường sự kiện ở Silver, bảng Gold khối lượng hoạt động và thí nghiệm `EXP-001`. |
| Phạm Gia Linh | 202416262 | Xử lý phân tán và mô hình dữ liệu | Khử trùng lặp 2 nhánh và tối ưu Silver quy mô 100M+, điều phối ghi Gold, các chỉ số hoạt động kho lưu trữ và HHI, thí nghiệm `EXP-022` và `EXP-023` (Execution Plan). |
| Nguyễn Đăng Long | 202400057 | Hạ tầng, phục vụ và độ tin cậy | Hạ tầng Kubernetes (`k3d-gh` và AWS EC2/S3 `k3d-gh-aws`), PostgreSQL JDBC Catalog, Spark, Trino, Superset, cơ chế tự phục hồi TLS/SSM khi reboot, các bảng Gold cộng đồng/tăng trưởng/Issue-PR, Dashboard, `EXP-024` và `EXP-025`. |

Phần kiểm thử tích hợp đầu-cuối, rà soát chéo Pull Request và biên soạn báo cáo là công việc chung của cả ba thành viên.

### 9.3. Phạm vi sử dụng công cụ AI
- **Công cụ sử dụng**: Trợ lý AI lập trình (hỗ trợ sinh mã nguồn, kiểm thử đơn vị và biên tập tài liệu).
- **Vị trí & Mục đích**: Gợi ý khung mã nguồn mẫu, bổ sung ca kiểm thử đơn vị offline (`tests/`), tra cứu cú pháp Iceberg/Trino/k3d/AWS IAM-SSM, hỗ trợ tự động hóa cơ chế phục hồi khởi động (`dashboard_access.py`) và biên tập định dạng báo cáo.
- **Trách nhiệm kiểm chứng**: Toàn bộ kiến trúc, quyết định kỹ thuật, thực thi pipeline và thí nghiệm trên cả cụm cục bộ lẫn AWS EC2/S3, đối chiếu số dòng Spark ↔ Trino và xác thực toàn bộ 1,650 dòng số liệu trong `results/experiments.csv` đều do các thành viên trực tiếp thực hiện và chịu trách nhiệm.

---

## Phụ lục

### Phụ lục A. Quy trình tái lập hệ thống (Cục bộ và AWS Cloud)
```bash
# 1. Kiểm tra quy ước kho mã nguồn và chạy toàn bộ bộ kiểm thử offline
make check
make test

# 2A. Tái lập Giai đoạn 1 trên cụm Kubernetes cục bộ (k3d-gh + MinIO)
make doctor
make up CONFIG=config/local.yml
make all FROM=2024-01-01-0 TO=2024-01-01-0 CONFIG=config/contract-cluster.example.yml
make serve CONFIG=config/local.yml SMOKE_HOUR=2024-01-01-0
make exp EXP=EXP-001 CONFIG=config/dev.yml
make exp EXP=EXP-022 CONFIG=config/contract-cluster.example.yml
make exp EXP=EXP-023 CONFIG=config/exp-023-cluster.example.yml

# 2B. Tái lập Giai đoạn 2 trên AWS Cloud (EC2 m7i.4xlarge + S3 + k3d-gh-aws)
make aws-preflight CONFIG=config/aws-pipeline.example.yml
make aws-bootstrap CONFIG=config/aws-bootstrap.example.yml
sudo env KUBECONFIG=/root/gh-kubeconfig.yaml make dashboard-boot-enable CONFIG=/etc/gh/runtime-long-run.yml
sudo env KUBECONFIG=/root/gh-kubeconfig.yaml make demo-reset CONFIG=/etc/gh/runtime-demo-hour.yml APPLY=1
sudo env KUBECONFIG=/root/gh-kubeconfig.yaml make demo-run CONFIG=/etc/gh/runtime-demo-hour.yml FROM=2024-01-01-0 TO=2024-01-01-0
sudo env KUBECONFIG=/root/gh-kubeconfig.yaml make fault CONFIG=/etc/gh/runtime-fault-demo.yml
```

### Phụ lục B. Bảng ánh xạ tiêu chí đánh giá và đối chiếu bằng chứng

| Tiêu chí đánh giá | Trọng số | Mục báo cáo | Bằng chứng đối chiếu trong kho mã nguồn & AWS |
|---|---:|---|---|
| Data-engineering architecture | 15% | Mục 3, 7.1, 8 | `k8s/`, `Makefile`, `aws_host.py`, `dashboard_access.py`, `docs/decisions.md` |
| Semi-structured data handling | 15% | Mục 2, 4 | `event_contract_v1.json`, `ingest.py`, `silver/events.py`, `S0-SCHEMA-001`, `S0-SOURCE-001` |
| Storage and schema design | 15% | Mục 4, 6.2, 7.2 | `bronze.py`, `silver/driver.py`, `EXP-022`, `ISSUE-18` (`8e4f235c` - 148M events AWS) |
| Distributed analytics | 15% | Mục 5 | `gold/activity.py`, `gold/metrics.py`, `gold/community.py`, `k8s/superset/queries.sql` |
| Storage-format experiments | 15% | Mục 6.1 | `bench_storage_scan.py`, `EXP-001` (`cbe6f6c3`, `8601a72c`) trong `results/experiments.csv` |
| Scalability and fault tolerance | 15% | Mục 6.3, 6.4, 7.3, 7.4 | `EXP-023` (local & AWS `0d17dc4e`), `EXP-024` (`d49081f6`, `564dbdf4`, `70cd5aa7`), `EXP-025` |
| Dashboard | 5% | Mục 5.3, 7.4 | `serving.py`, `serving_spec.py`, `AWS-SERVING-001` (`14f45552`), `results/issue_19_dashboard.png` |
| Report, reproducibility and presentation | 5% | Toàn báo cáo, Phụ lục | `docs/report.md`, `docs/report.pdf`, `docs/presentation.pptx`, `README.md`, `results/experiments.csv` |
