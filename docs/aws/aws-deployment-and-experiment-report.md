# Kiểm toán repository và thiết kế triển khai AWS

## 1. Tóm tắt điều hành

Repository đã có pipeline Spark Standalone trên Kubernetes, lưu Iceberg/Parquet trên MinIO, phục vụ bằng Trino và Superset. Bằng chứng đã lưu cho thấy 102.592.407 sự kiện Silver và Gold được đối chiếu qua Trino trên cửa sổ 01–22/01/2024. Pipeline AWS, backfill cả tháng và so sánh 1/2/4 worker trên cùng dữ liệu cần nghiệm thu riêng. EXP-023 đo **tăng kích thước dữ liệu** với cùng cấu hình executor. EXP-024 có bằng chứng mất và thay worker pod, nhưng tín hiệu kích hoạt cũ chưa chứng minh task của phép tổng hợp đang chạy. [Ledger](../../results/experiments.csv#L1208) · [Bằng chứng fault](../../results/issue_24_fault.json#L13)

Đề xuất **một EC2 Linux x86_64 `m7i.4xlarge` (16 vCPU, 64 GiB) tại Singapore**, chạy k3d với hai Spark worker pod mặc định, có profile một và bốn pod. Giữ Spark, JDBC catalog PostgreSQL, Trino và Superset. Dùng S3 Standard cho raw và Iceberg, EBS gp3 cho hệ thống, trạng thái dịch vụ và scratch. Chọn **tháng 01/2024 UTC**, gồm ngày 31 mà cửa sổ lập kế hoạch cũ bỏ qua. Metadata nguồn xác nhận **744 archive, 64.678.184.210 byte nén**. Thử profile pipeline hai worker 4 core/16 GiB heap, giữ profile A/B riêng. Dự toán 76,00 USD với mục tiêu dưới 80 USD và cảnh báo 100 USD. Demo uses a separate writable warehouse and shared immutable raw. SQL/dashboard can be shown separately. Đây là thiết kế một máy chủ với nhiều worker logic và một điểm lỗi ở cấp host.

The factual audit, capacity and pricing material below describes the recorded baseline. Later AWS-001 through AWS-005 and AWS-012 local commits are preserved; source and release evidence determine current implementation status. The revised scope in sections 10 through 18 supersedes earlier roadmap proposals. Main SQL/dashboard may be demonstrated separately from isolated demo processing; concurrent availability is not a release requirement.

## 2. Phương pháp kiểm toán

- Baseline Git là nhánh `main`, commit `d93e9988949f3f1e4634edec5e896eea14c0bd98`. Đọc trạng thái, lịch sử gần nhất, danh mục Git, Makefile, cấu hình, Dockerfile, manifests, job wrapper và logic `src/`. Đối chiếu với CI, test, CSV/JSON và ảnh dashboard. Working tree ban đầu có thay đổi ở `docs/decisions.md` và file chưa track `docs/report.md`. Cả hai được dùng để hiểu bối cảnh, với số liệu kiểm tra lại ở mã và ledger.
- Truy nguồn theo các ranh giới HTTP → cache/manifest → object store → Spark → Iceberg catalog → Trino → Superset. Đối chiếu input, kết quả và cơ chế timeout/retry ở mỗi ranh giới trước khi đề xuất thay đổi. So sánh cầu nối MinIO đã chạy với yêu cầu S3, và đối chiếu worker manifest với cấu hình từng benchmark.
- Đọc PDF chính thức, chỉ truy vấn metadata GH Archive và bảng giá công khai. Chạy bộ test được Makefile cung cấp trong phạm vi máy audit. Trạng thái runtime được ghi rõ là bằng chứng k3d đã lưu, test cục bộ hay chưa xác minh trên AWS. Kế hoạch ở §16 là phạm vi triển khai tiếp theo.

## 3. Hiện trạng và luồng thực thi

| Thành phần | Phân loại | Hiện trạng và mức xác minh |
|---|---|---|
| Ingest và manifest | IMPLEMENTED | `make ingest` tải một giờ UTC vào cache, kiểm gzip và SHA-256, quản lý manifest. Resume kiểm lại các giờ đã ghi. Có test và mẫu thực. [Makefile](../../Makefile#L76) · [ingest](../../src/gh_ecosystem/ingest.py#L201) |
| Backfill / staging | IMPLEMENTED | `make all` nhận `FROM..TO` inclusive, ingest tuần tự, kiểm hoặc upload raw qua MinIO, chạy Bronze theo ngày archive, rồi Silver và Gold toàn cục. Bằng chứng k3d theo scope có sẵn, cả tháng chưa nghiệm thu. [Pipeline](../../src/gh_ecosystem/pipeline.py#L22) · [Acceptance](../../results/issue_18_acceptance.json#L87) |
| Bronze | IMPLEMENTED | PySpark đọc gzip theo manifest. `bronze.events` giữ `payload` dạng string, partition theo `days(created_at)` UTC. Read/replace các phân vùng bị ảnh hưởng dựa trên danh tính source archive, giữ các nguồn khác trong cùng ngày. [Bronze](../../src/gh_ecosystem/bronze.py#L44) · [Thay thế theo nguồn](../../src/gh_ecosystem/bronze.py#L93) |
| Silver | IMPLEMENTED | Khử trùng `event_id` toàn cục có tie-break xác định, ghi conflict, parse typed bằng Spark SQL và cập nhật từng bảng; NULL trong payload bị ẩn có xử lý. Có một lượt 102M+ khớp Trino. [Silver](../../src/gh_ecosystem/silver/driver.py#L342) · [Kết quả](../../results/issue_15_silver_cluster.json#L101) |
| Gold | IMPLEMENTED | Đọc toàn bộ Silver, chuẩn bị các dataset rồi overwrite từng bảng. Volume, active repos, repository activity, temporal, concentration, issue/PR, growth và community metric. Tín hiệu issue/PR là tham chiếu quan sát được theo quy tắc, không suy ra quan hệ nhân quả. [Gold](../../src/gh_ecosystem/gold/driver.py#L111) · [Community](../../src/gh_ecosystem/gold/community.py#L255) · [Kết quả](../../results/issue_16_gold_cluster.json#L420) |
| Kubernetes, lưu trữ và catalog | IMPLEMENTED | `make up` dựng local k3d, import image, deploy MinIO, PostgreSQL 16, Spark, Trino, Superset và kiểm smoke. Spark/Iceberg 1.10.0 dùng JDBC catalog, Spark đọc raw qua Hadoop S3A 3.3.4 và làm việc với bảng qua S3FileIO. Trino 484 có catalog Iceberg/JDBC và native S3. Superset 4.1.2 dùng volume metadata riêng. [Platform](../../src/gh_ecosystem/platform.py#L240) · [Dockerfile](../../k8s/spark/Dockerfile#L1) · [Trino](../../k8s/trino/trino.yaml#L20) · [Superset](../../k8s/superset/superset.yaml#L1) |
| Submit Spark | IMPLEMENTED | Nhánh `local...` chạy bằng Docker. Nhánh cluster tạo Kubernetes Job chứa driver, driver submit client mode tới `spark://spark-master:7077`. Spark Standalone master phân executor vào worker pod. Có kiểm sau mỗi stage qua Trino. [Submit](../../src/gh_ecosystem/spark_submit.py#L114) · [Pipeline](../../src/gh_ecosystem/pipeline.py#L131) |
| SQL và dashboard | IMPLEMENTED | `make serve` kiểm Gold và query pack trên Trino rồi bootstrap Superset. Dashboard lấy SQL từ Trino catalog `iceberg`, qua các dataset/chart tài liệu hóa. Có ảnh và JSON serving. `make all` kết thúc trước bước dashboard. [Serving](../../src/gh_ecosystem/serving.py#L129) · [SQL](../../k8s/superset/queries.sql#L20) · [Ảnh dashboard](../../results/issue_19_dashboard.png) |
| Test và tái lập | IMPLEMENTED | CI Ubuntu/Python 3.12 chạy `make check` và `make test`. Có test riêng cho driver, serving, fault, Spark thật ở các target chọn lọc. `make test` gồm submit và storage benchmark thông qua target con. Không tìm thấy Helm chart, Terraform, Compose file hay dependency lockfile cấp repo trong danh mục tracked. [CI](../../.github/workflows/ci.yml) · [Makefile](../../Makefile#L52) |
| Worker sweep và fault | PARTIAL | EXP-001/022/023 có runner, EXP-024 xóa worker thật. Sweep 1/2/4 với cùng input và fault đúng lúc task active cần bổ sung. [Runner](../../src/gh_ecosystem/experiments.py) · [Fault](../../src/gh_ecosystem/fault.py#L364) |
| Cloud AWS và lưu trữ S3 | DOCUMENTED ONLY | Bản thảo hiện có đề xuất EC2/EBS/S3. Các đường chạy hiện hành vẫn gắn với MinIO. [Bản thảo](../../docs/report.md#L232) · [Staging](../../src/gh_ecosystem/pipeline.py#L63) |
| Incremental Silver/Gold và cơ chế phát hành nhiều bảng | MISSING | Ingest và Bronze có scope, Silver/Gold dựng lại snapshot toàn cục. Chưa có watermark/batch publish hoặc chỉ mục trạng thái để cập nhật đúng phạm vi, cũng chưa có giao thức phát hành nhiều bảng. [Silver](../../src/gh_ecosystem/silver/driver.py#L381) · [Gold](../../src/gh_ecosystem/gold/driver.py#L111) |
| Chạy đủ tháng trên AWS, reboot/restore | UNVERIFIED | Artifacts k3d và metadata nguồn cho phép lập kế hoạch. Hành vi IAM, recovery qua EBS/S3 và tải tháng cần pilot trên host mục tiêu. |

## 4. Đối chiếu đề bài chính thức

Nguồn là **Big Data Storage and Processing, Project 3**, trang in 7–8, cùng yêu cầu chung ở trang in 2. Trang 7 khuyến nghị 6–24 tháng và khoảng 30–80 GB khi khả thi. Yêu cầu dự án này chốt một tháng. Quy mô raw đã kiểm metadata nằm trong khoảng dung lượng gợi ý. Trình bày sự khác biệt về bề rộng thời gian cho giảng viên. Khoảng 20–100 GB processed ở trang 2 cũng là khuyến nghị, cần nêu rõ lớp và số đo đang được dùng khi so sánh. [PDF đề bài](../../docs/reference/BDSP_6_Project_Topics_2026-2.pdf)

| Yêu cầu | Hiện trạng và bằng chứng | Mức đáp ứng | Việc còn lại | Ưu tiên |
|---|---|---|---|---|
| Kubernetes hoặc cloud và xử lý/lưu trữ phân tán (tr. 2, 7) | k3d + Spark Standalone + MinIO/Iceberg, [smoke](../../results/issue_2_smoke.json) | Có bằng chứng k3d | Nghiệm thu đúng một EC2, công bố phạm vi phân tán logic và storage S3 | P0 |
| Downloader tự động, giữ archive gốc (tr. 7) | Gzip + checksum + manifest, [ingest](../../src/gh_ecosystem/ingest.py#L201) | Có triển khai | Đo backfill 744 giờ và tải lại kiểm checksum trên S3 | P0 |
| JSON lồng, schema và common/typed Parquet/Iceberg (tr. 7–8) | Contract JSON, Bronze/Silver, [schema](../../src/gh_ecosystem/event_contract_v1.json) | Có bằng chứng | Đóng gói đặc tả biến đổi, policy unknown/null/conflict và checksum manifest | P1 |
| Tổng hợp phân tán, SQL hàng chục triệu và analytics bắt buộc (tr. 7) | Silver/Gold 102M+ và query pack, [Gold ledger](../../results/experiments.csv#L1236) | Có bằng chứng | Chạy AWS cùng scope và tập đối chiếu. Giải thích ý nghĩa, bias và hạn chế của community metric | P1 |
| Dashboard và phục vụ (tr. 2, 7) | Superset/Trino, [serving](../../results/issue_19_serving.json) | Có bằng chứng | Hai snapshot demo, đo tải chart và kiểm filter trên AWS | P1 |
| JSON vs columnar (tr. 7–8) | EXP-001 có bytes/throughput/latency/parity, [ledger](../../results/experiments.csv#L1085) | Có bằng chứng có điều kiện | Tách first timed/warm và thêm bytes I/O quan sát được | P1 |
| Dữ liệu 10M/50M/100M+ và plan (tr. 7–8) | EXP-023 và Spark plan, [ledger](../../results/experiments.csv#L1258) | Có bằng chứng | Lặp trên snapshot AWS. Trình bày Exchange, spill và tail latency | P1 |
| ≥2 layout và phân tích pruning, small file, imbalance (tr. 7) | EXP-022 A/B trước và sau compaction, [artifact](../../results/issue_22_partition_ab_cluster.json) | Có bằng chứng có điều kiện | Lặp ở cửa sổ đại diện, theo dõi I/O vật lý cùng candidate bytes | P2 |
| Tổng hợp đắt trên nhiều worker, lặp với worker bị kill (tr. 7) | EXP-023 và EXP-024 khác workload/điều kiện, [fault](../../results/issue_24_fault.json#L13) | Một phần | Cặp baseline/fault cùng phép tính, chốt task đang chạy. Sweep 1/2/4 theo yêu cầu AWS | P1 |
| Tái lập, báo cáo và demo (tr. 2, 8) | Make + CI + artifacts, [README](../../README.md#L74) | Một phần | Ghim image/config/snapshot, ghi lệnh/số đo và tập dượt kịch bản | P1 |

## 5. Kiến trúc hiện có

```mermaid
flowchart LR
  GA["GH Archive · gzip theo giờ UTC"] --> I["Host: ingest/cache + manifest SHA-256"]
  subgraph K["k3d local · 1 server + 2 agent Kubernetes"]
    I -->|make all · kubectl cp + mc| M["MinIO · raw, bronze, silver, gold"]
    I -->|make → Kubernetes Job| D["Spark driver"]
    D --> SM["Spark Standalone master"]
    SM --> W["Spark worker pods → executors"]
    M <-->|S3A raw / Iceberg S3FileIO| W
    D <-->|JDBC catalog| P["PostgreSQL · catalog"]
    T["Trino · Iceberg JDBC + native S3"] --> P
    T --> M
    S["Superset · chart và dashboard"] --> T
  end
```

Mỗi `make all` giữ lock pipeline, ingest/stage trước rồi dùng manifest scope ngày cho Bronze. Lỗi dừng orchestration. Các commit hoàn tất trước lỗi vẫn có thể xuất hiện cho reader. Chạy lại từ manifest có thể reuse input nguyên vẹn, nhưng vẫn tính lại Silver/Gold. Tránh hai writer đồng thời vào cùng warehouse và kiểm snapshot/table trước giờ demo. [Pipeline](../../src/gh_ecosystem/pipeline.py#L142) · [Orchestration](../../src/gh_ecosystem/pipeline.py#L228) ? [Job spec](../../src/gh_ecosystem/spark_submit.py#L168)

## 6. Rủi ro kỹ thuật và nguyên nhân

| Mức | Phát hiện và cơ sở | Hệ quả và kiểm chứng tiếp theo |
|---|---|---|
| P0 | `stage_raw` dùng `kubectl exec/cp` và `mc` với mọi `s3/s3a`; Spark submit inject MinIO secret, runtime cũng yêu cầu static keys; Trino có config S3 riêng. [Pipeline](../../src/gh_ecosystem/pipeline.py#L63) · [Spark runtime](../../src/gh_ecosystem/spark_runtime.py#L22) · [Submit](../../src/gh_ecosystem/spark_submit.py#L160) · [Trino](../../k8s/trino/trino.yaml#L28) | Đổi URI đơn lẻ vẫn gọi MinIO hoặc sai provider. Kiểm host PUT/HEAD, driver JDBC/S3FileIO, executor S3A và Trino đọc cùng snapshot bằng role. |
| P0 | `make up` là bootstrap k3d phát triển, kiểm đúng ba node và bucket MinIO. Image gh-* được import cục bộ. k3d config thiếu bind mount EBS. [Platform](../../src/gh_ecosystem/platform.py#L240) · [k3d](../../k8s/k3d-config.yaml) | Cần cloud profile, giữ đúng context, persistent mount, smoke cloud. Thử restart, phục hồi dữ liệu và ngăn down nhầm context. |
| P0 | Manifest worker có một replica, advertise 2 core/768m với pod CPU cap 1, còn EXP-023 yêu cầu 2 core/1536m mỗi executor. [Manifest](../../k8s/spark/spark.yaml#L67) · [EXP-023 config](../../config/exp-023-cluster.example.yml#L26) | Nếu dùng chung hai file mặc định, worker không đủ heap cho executor yêu cầu. Tăng replica thôi vẫn giữ vấn đề admission. Đồng bộ worker capacity, pod limits, driver và `spark.cores.max`. |
| P0 | README lấy 30 ngày, `make all` ràng buộc tổng cache, local MinIO PVC yêu cầu 5 GiB và smoke nhỏ. [README](../../README.md#L13) · [Pipeline](../../src/gh_ecosystem/pipeline.py#L32) · [PVC](../../k8s/minio/minio.yaml#L1) | Lập input manifest 744 giờ, kiểm chỗ trống EBS và retained files. Thiết lập ngưỡng pause và dự toán từ pilot trước lúc chạy dài. |
| P1 | Snapshot Iceberg atomic theo một bảng. Silver/Gold ghi tuần tự, recovery test so số đếm. Start marker fault có thể xuất hiện lúc khởi động. [Silver](../../src/gh_ecosystem/silver/driver.py#L418) · [Gold](../../src/gh_ecosystem/gold/driver.py#L124) · [Fault](../../src/gh_ecosystem/fault.py#L398) | Rerun khôi phục theo input đã pin. Use full result digests and verify all demo outputs before presentation. |
| P1 | `make test` trên Windows chạm so sánh đường dẫn POSIX trong `test_resolve_experiments_path_supports_local_cluster_and_absolute_paths`. [Test](../../tests/test_experiments.py#L192) · [CI](../../.github/workflows/ci.yml) | Nghiệm thu trên Linux từ clean checkout. Kết quả Windows không xác nhận một lỗi runtime Linux. |

## 7. Dung lượng tháng 01/2024 UTC

**Thuộc tính nguồn đã xác minh.** Dùng Cloud Storage JSON API với `prefix=2024-01-`, trường `items(name,size),nextPageToken`, `maxResults=1000`. So tên đầy đủ theo lịch UTC với danh sách trả về. Có 744/744 object, tổng 64.678 GB thập phân theo dấu phân cách Việt Nam là **64,678 GB**, tương đương **60,24 GiB**. Archive nhỏ nhất/lớn nhất theo metadata là 37,92/148,82 MB. Ngày nhỏ nhất/lớn nhất là 1,226/2,782 GB. Ngày 31 là 2,514 GB. Thử HEAD tại `data.gharchive.org` nhận 403 từ môi trường audit, sau đó 32/32 HEAD trên endpoint Google Storage cho cùng namespace thành công. Metadata xác nhận sự hiện diện và byte count tại nguồn, việc kiểm gzip/event cần pilot và manifest. [GH Archive](https://www.gharchive.org/) · [Cloud Storage listing đã truy vấn](https://storage.googleapis.com/storage/v1/b/data.gharchive.org/o?prefix=2024-01-&fields=items%28name%2Csize%29%2CnextPageToken&maxResults=1000)

**Căn cứ phân bố.** Ngày 01/01 đã đo 1,812 GB nén, 12,876 GB JSON và 3.879.843 sự kiện, tỷ lệ 7,11× và 2,14 triệu sự kiện/GB nén. Một giờ mẫu có Push 71,8%, Create 7,9%, PullRequest 6,3%, IssueComment 4,7%, Issues 2,6% và tổng các loại còn lại 6,7% (tổng 15 loại ở mẫu). Đây là phân bố giờ mẫu. Cửa sổ Silver 22 ngày cho thấy Push xấp xỉ 66,1%, đủ để bác bỏ giả định dùng cơ cấu một giờ cho cả tháng. Khi pilot, tính tỷ lệ theo cả giờ lưu lượng cao/thấp và nhiều ngày, sau đó thống kê toàn tháng theo UTC event time và lưu riêng phân bố theo source hour. [Mẫu một giờ](../../results/experiments.csv#L31) · [Một ngày](../../results/experiments.csv#L488) · [Silver](../../results/issue_15_silver_cluster.json#L101)

| Hạng mục | Thuận lợi | Cơ sở | Bất lợi |
|---|---:|---:|---:|
| Raw gzip S3, GB đo từ metadata | 64,68 | 64,68 | 64,68 |
| JSON logic, GB, tỷ lệ gzip 6,0/7,11/8,5 | 388 | 460 | 550 |
| Event, triệu, mật độ mô hình 1,85/2,14/2,40 triệu/GB nén | 120 | 138 | 155 |
| Bronze active, GB | 35 | 45 | 58 |
| Silver common active, GB | 36 | 47 | 60 |
| Silver typed + conflicts active, GB | 9 | 15 | 24 |
| Gold active, GB | 0,3 | 1 | 3 |
| Iceberg metadata/manifest + log/backup object nhẹ, GB | 1 | 2 | 5 |
| Snapshot cũ, orphan tạm, file mới khi compact/rewrite, GB | 5 | 20 | 75 |
| Tổng S3 ở đỉnh mô hình, GB | 151 | 195 | 290 |
| Raw cache EBS, GiB, gồm dư chút cho file tải dở | 61 | 61 | 61 |
| Spark spill/shuffle/cache và local materialization, GiB | 45 | 90 | 140 |
| Temp ingest/job và high-water margin cho thao tác đồng thời, GiB | 4 | 8 | 15 |
| Đỉnh scratch EBS, GiB | 110 | 159 | 216 |
| Root dùng cho OS/images/runtime/logs, GiB | 22 | 30 | 36 |
| Catalog/Superset/backup staging cục bộ, GiB | 5 | 10 | 18 |
| Đỉnh EBS sử dụng trên các volume, GiB | 137 | 199 | 270 |

Các hàng suy luận là giả định sizing. Chúng bao quanh footprint một ngày (1,169 GB Bronze, 1,169 GB Silver common và khoảng 0,36 GB phần curated còn lại trong 2,701 GB active). `$files` chỉ đo file active và `content=0`. Bộ đếm memory-spill tích lũy không tương đương disk high-water. EBS 300 GiB tổng, chia root 40, state 20 và scratch 240. Nếu scratch vượt 80% ở pilot, điều chỉnh cap hoặc dọn cache đã xác minh trước backfill lớn, hay tăng volume sau khi tính lại ngân sách. JSON stream được giải nén khi đọc. Dung lượng logic trong bảng không phải yêu cầu lưu một bản JSON giải nén. [Footprint đo](../../results/experiments.csv#L1185) · [Cách tính active](../../src/gh_ecosystem/pipeline.py#L181)

Giữ phân vùng ngày UTC. Đối chiếu 744 source key và SHA-256, tách 403/timeout/404 khỏi thiếu dữ liệu thực, retry có backoff, fail rõ khi gzip/cỡ/checksum không hợp lệ. Đếm malformed, trùng ID toàn cục, khác payload cùng ID, timestamp ngoài cửa sổ, loại chưa biết và typed fields rỗng. Giữ raw bất biến theo key và nguồn đã ghim. Báo riêng hàng có `created_at` nằm ngoài tháng và lọc KPI tháng theo event time, vì archive hour và event time có thể khác nhau. Pilot định lượng typed NULL và skew trước khi nhận các schema mới. Compaction giữ headroom, chỉ expire snapshot sau khi hết cửa sổ rollback/benchmark, chạy orphan cleanup riêng với grace period và duyệt danh sách trước. Không đặt S3 expiration mù lên prefix warehouse. [Iceberg maintenance](https://iceberg.apache.org/docs/latest/maintenance/)

## 8. So sánh phương án và kiến trúc chọn

| Phương án | Lợi ích | Chi phí kỹ thuật và đánh đổi | Quyết định |
|---|---|---|---|
| k3d + MinIO/EBS trên một EC2 | Thay đổi ít nhất, giữ smoke và thao tác quen thuộc | MinIO, Spark và catalog cùng phụ thuộc disk/host, duplicate raw và I/O MinIO tranh scratch, muốn giữ dữ liệu lúc teardown phải tách volume/backup | Baseline pilot hoặc fallback có đối chiếu |
| k3d + S3/EBS trên một EC2 | Giữ image/submit/Spark/Trino/Superset, bỏ I/O MinIO khỏi host, S3 bền và giữ được sau khi xóa compute | Cần sửa staging, endpoint/provider, SQL catalog config và setup PVC; JDBC vẫn phụ thuộc state volume/backup | **Chọn** |
| K3s trực tiếp + S3 | Một Kubernetes node thật, đơn giản hóa mạng container lồng và capacity accounting | Đổi lifecycle, image import, provisioner và probe đang gắn k3d | Dự phòng nếu IAM/Mount trong k3d không qua pilot |
| EKS, Spark native Kubernetes hoặc EMR | Tích hợp quản trị và mô hình executor hiện đại | EKS thêm phí control plane và cấu hình, đổi chế độ submit/fault. EMR làm lệch pipeline/ranh giới một compute host nếu thêm node. | Để ngoài đường triển khai tối thiểu |

```mermaid
flowchart TB
  A["GH Archive HTTPS"] --> H
  U["Nhóm · SSM port forwarding"] --> H
  subgraph E["Một EC2 Singapore · k3d server + 2 agent containers"]
    H["Host · Make / ingest / IAM role"]
    D["Kubernetes Job · Spark driver"]
    M["Spark Standalone master"]
    W["1 / 2 / 4 worker pods · mặc định 2"]
    P["PostgreSQL · JDBC catalog"]
    T["Trino · Iceberg JDBC"]
    B["Superset · dashboard"]
    X["EBS gp3 · root / state / scratch"]
    H --> D
    D --> M --> W
    D --> P
    T --> P
    B --> T
    P --> X
    B --> X
    W --> X
    D --> X
  end
  S["S3 Standard cùng vùng · raw / bronze / silver / gold"]
  H -->|PUT + checksum/HEAD| S
  W <-->|S3A / Iceberg S3FileIO| S
  D <-->|metadata Iceberg| S
  T -->|native S3 đọc| S
```

## 9. EC2, S3, bảo mật và vận hành

- **Compute.** M7i 16 vCPU/64 GiB x86 phù hợp image hiện hành và thí nghiệm duy trì CPU. `m7i.2xlarge` 8/32 phù hợp smoke; sau khi giữ driver/services, profile bốn worker sẽ phải giảm ngân sách mỗi worker. M6i 16/64 là lựa chọn x86 tương đương để báo giá khi M7i thiếu quota/capacity. M7i-flex 16/64 rẻ hơn nếu có giá phù hợp, nhưng baseline CPU 40% mỗi vCPU làm nhiễu benchmark dài. C7i 16/32 giảm dư bộ nhớ cho Silver/shuffle. R7i 16/128 chỉ cân nhắc nếu pilot xác nhận RAM, không phải CPU/I/O, là giới hạn. T3/T4g burst và Graviton cần xử lý credits/kiểm image ARM64. Dùng On-Demand cho benchmark và demo để giảm nhiễu do interruption. Singapore thuận tiện cho truy cập demo. Chỉ chọn vùng khác sau khi so cùng portfolio giá và pilot tải từ nguồn. [M7i](https://aws.amazon.com/ec2/instance-types/m7i/) · [EC2 theo vùng](https://docs.aws.amazon.com/ec2/latest/instancetypes/ec2-instance-regions.html)
- **EBS.** Mã hóa root 40 GiB, state 20 GiB và scratch 240 GiB. Ban đầu giữ gp3 3.000 IOPS/125 MiB/s mỗi volume và đo tổng giới hạn EBS host, queue, throughput và latency. Bind volume host vào các node k3d dùng để chạy workload, chọn/mount PVC Postgres và Superset từ state, mount scratch cục bộ riêng cho driver/worker (`spark.local.dir`/worker work dir). Dùng mount theo UUID có kiểm tra trước khi Docker/k3d khởi động. PVC và writable container layer mặc định tự thân không chứng minh EBS placement. Backup logic PostgreSQL và Superset, lưu event log/config đã khử bí mật, kiểm restore trên volume mới. [k3d hiện tại](../../k8s/k3d-config.yaml) · [k3d storage](https://k3d.io/v5.3.0/usage/k3s/) · [EBS](https://aws.amazon.com/ebs/pricing/)
- **Mạng và IAM.** Một subnet cùng vùng với bốn bucket S3 tên duy nhất, chữ thường, hyphen và không dấu chấm để phù hợp helper hiện có. S3 gateway endpoint theo route table, chặn public access, SSE-S3, bật lifecycle cho multipart bỏ dở. Cho outbound HTTPS cần cho nguồn, images và SSM, dùng một public IPv4 tự cấp cho egress trực tiếp; SG không mở inbound. Bind dashboard/API UI vào loopback và dùng SSM port forwarding cho nhóm. API Spark/Trino, DB và node ports nằm trong cluster/phạm vi host đã khóa. Host instance profile ngắn hạn, IMDSv2 bắt buộc, kiểm hop trong k3d; giới hạn pod nào được tiếp cận IMDS hoặc cấp credential có thời hạn qua broker nếu cần. Role ingest/writer có ListBucket theo prefix và quyền object cần thiết. Bắt buộc vai trò khác nhau cho main writer, demo writer, cleanup demo và Trino read-only. Phân phối credential ngắn hạn theo pod và chặn pod lấy host role qua IMDS. Kiểm quyền thực ngay trong pod; cấm reset nếu chưa chứng minh được demo không ghi main. Dành xóa orphan/snapshot cho quyền bảo trì riêng. Dùng Secrets cho JDBC/bootstrap, không ghi bí mật vào Git/CSV/log. [Gateway endpoint](https://docs.aws.amazon.com/vpc/latest/privatelink/vpc-endpoints-s3.html) · [IMDS options](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/configuring-IMDS-new-instances.html) · [Session Manager](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager.html)
- **Tương thích MinIO → S3.** Giữ object key raw và SHA-256, kiểm metadata hoặc checksum S3 bằng HEAD và kiểm round-trip mẫu; ETag multipart không thay SHA-256. Tách config endpoint/region/path-style/provider ở Hadoop S3A, Iceberg S3FileIO, Trino native S3. S3A bản hiện có dùng AWS SDK v1, S3FileIO và Trino có cấu hình/chuỗi tìm credential riêng. Pilot phải xác minh cả ba thay vì giả định chia sẻ key hay endpoint. Ghim AWS region rõ, bỏ endpoint MinIO và static keys ở cloud mode. Bootstrap JDBC catalog mới giữ cùng catalog name và warehouse mới ở S3, đặt vị trí Silver/Gold đúng bucket. Tái dựng Iceberg từ raw đã đối chiếu. Metadata Iceberg và JDBC pointer chứa URI tuyệt đối, copy tree cũ sang tên bucket khác không tự rewrite manifest. Giữ JDBC Postgres và Trino hiện có, không thêm Glue/RDS. [Spark runtime](../../src/gh_ecosystem/spark_runtime.py#L22) · [Iceberg locations](../../src/gh_ecosystem/silver/driver.py#L96) · [Trino catalog](../../k8s/trino/trino.yaml#L20) · [Trino S3](https://trino.io/docs/current/object-storage/file-system-s3.html)
- **Observation.** Preserve bounded local/S3 event logs, Kubernetes events, Spark task/executor evidence, host cgroup CPU/RAM and EBS measurements, with redacted config/run IDs. Check basic dashboard/Trino health before and after workloads. No additional cloud observation service is introduced. One EC2 remains a shared physical failure domain; S3 data and PostgreSQL/Superset restore state must be retained.


The implemented CloudFormation template uses one bucket with separate raw/main/demo prefixes. Earlier four-bucket discussion in this audit is historical design context. Inbound is closed by default; optional AdminCidr access must be explicitly reviewed. Scoped IAM roles and raw immutability policies remain AWS-014 work. `make up` in AWS mode currently renders infrastructure inputs only, and `doctor` remains local-oriented. Host installation, cluster/service bootstrap and EBS/Secrets/catalog bindings must be implemented and reviewed before provisioning; see the [deployment checklist](aws-implementation-plan.md#aws-014---deployment-checklist-after-authorization).

## 10. Worker profiles and resource safety

Reuse the existing admitted profiles in config/aws-profiles.example.yml. Two workers remain the default. P and P-small are available options; no mandatory optimization comparison or automatic selection gate is required. A/B 1/2/4-worker profiles may be reused, but running every combination is optional.

Run one Spark application at a time and retain existing host admission, OS/service headroom, driver reserve, advertised worker cores/heap, pod requests/limits and static executor settings. Record actual allocation, registered workers and participating executors rather than configured worker count alone. Multiple logical workers on this EC2 share CPU, memory bandwidth, EBS and network. Their measurements do not demonstrate physical machine scale-out or host-level fault tolerance.

Local checks use tiny synthetic fixtures after measuring available resources; production AWS profiles never run on the workstation. Preserve unrelated containers and data. Basic service health and resource safety remain required without a concurrent serving latency guarantee.

## 11. Basic cloud pilot

AWS-015 verifies bounded pipeline correctness, CPU/RAM/EBS consumption, S3 connectivity/storage and basic stage execution times. Use actual pilot evidence and the current approved quote to judge full-workload cost and feasibility before backfill. Do not infer AWS performance from local fixture times or an analytical query's time from prebuilt Silver tables.

AWS-006 and AWS-007 remain closed with daily Bronze and sequential ingestion retained. Multi-day Bronze, parallel ingestion, optimization competitions and extensive profiling matrices are outside the current release. Existing replay/checksum/admission/credential controls remain in force. Stop and reauthorize if the approved budget or resource capacity cannot fit the planned work.

## 12. Chi phí AWS

**Giá truy xuất 11/12/2026, USD trước thuế/credit.** Singapore shared Linux On-Demand `m7i.4xlarge` **1,008 USD/giờ** (rate code `D29PBNYHVV49TWWG.JRTCKXETXF.6YS6EN2CT7`). gp3 **0,096 USD/GiB-tháng**, IOPS trên baseline **0,006 USD/IOPS-tháng**, throughput vượt baseline **49,152 USD/GiB/s-tháng** hay **0,048 USD/MiB/s-tháng**. Thêm 3.000 IOPS và 125 MiB/s là 24 USD/tháng/volume. Model dùng baseline. [AWS EC2 regional Price List](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonEC2/current/ap-southeast-1/index.csv) · [EBS](https://aws.amazon.com/ebs/pricing/)

| Khoản | Căn cứ |
|---|---|
| S3 Standard | 0,025 USD/GB-tháng; PUT/COPY/POST/LIST 0,005 USD/1.000, GET/HEAD tier 2 0,0004 USD/1.000. Dự trù tier 1/2 là 10k/100k, 40k/300k, 120k/1M. Tính cả multipart/retry. DELETE miễn phí request. [Price List Singapore](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/ap-southeast-1/index.json) · [Pricing](https://aws.amazon.com/s3/pricing/) |
| IPv4 và truyền dữ liệu | IPv4 công cộng 0,005 USD/giờ. S3 gateway endpoint 0 USD, không tính phí transfer EC2–S3 cùng vùng trong mô hình, ingest Internet inbound miễn phí. Giả định UI/metrics outbound nằm trong allowance dùng chung của tài khoản, nếu xuất dataset ra Internet cần báo giá lại. [VPC](https://aws.amazon.com/vpc/pricing/) · [EC2](https://aws.amazon.com/ec2/pricing/on-demand/) · [Gateway](https://docs.aws.amazon.com/vpc/latest/privatelink/vpc-endpoints-s3.html) |
| Snapshot và logging | Dự trù snapshot 0,05 USD/GB-tháng, 15/20/35 GB lưu thực, kiểm quote khi dựng. Log cục bộ hoặc S3; CloudWatch tùy chọn 0,70 USD/GB Standard ingest và 0,03 USD/GB-tháng storage theo regional list. [EBS](https://aws.amazon.com/ebs/pricing/) · [CloudWatch Price List Singapore](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonCloudWatch/current/ap-southeast-1/index.json) |
| Dịch vụ còn lại | JDBC PostgreSQL, Trino và Superset nằm trong EC2/EBS. Model không dùng NAT Gateway, EKS, LB, RDS, KMS customer key, ECR hoặc interface endpoint. |

| Phần AWS sau khi nghiệm thu local | Giờ EC2 phân bổ tối đa |
|---|---:|
| Khởi tạo và smoke | 4 |
| Pilot and classroom rehearsal | 6 |
| Một lần chạy đủ tháng | 24 |
| Scale, fault và thí nghiệm trả phí | 12 |
| Demo, phục hồi và dự phòng runtime | 6 |
| **Tổng** | **52** |

| Khoản | USD dự toán |
|---|---:|
| Compute + IPv4, 52 × 1,013 | 52,68 |
| 300 GiB gp3, giữ cả scratch | 15,52 |
| 205 GB S3, gồm main và demo dùng chung raw | 2,76 |
| 20 GB snapshot | 0,54 |
| Requests | 0,50 |
| Dự phòng log và phát sinh nhỏ | 4,00 |
| **Tổng trước làm tròn từng khoản** | **76,00** |

Dùng hệ số `52/720 + 14/30` cho storage, giả định tối đa 14 ngày stopped còn giữ dữ liệu. Dự toán trước credit/thuế và phải cập nhật tại preflight Paid Plan. 24 giờ cho run tháng là allocation, chưa phải số đo. Nếu mất thêm 10 giờ EC2, tổng tăng khoảng 10,62 USD tính cùng storage và vượt mục tiêu. Pilot phải kiểm footprint 205 GB, high-water và dự báo trước khi chạy tháng. Giữ cùng source read-only cho demo và giới hạn số demo run giữ lại. Kiểm tra cả EBS/S3 và thời gian giữ snapshot trước mỗi paid phase.

**Điều kiện.** `m7i.4xlarge` vắng khỏi danh sách instance Free Plan eligible. Dùng Paid Plan nếu đang ở Free Plan. Xác minh quota On-Demand Standard ≥16 vCPU, AZ capacity, credit hiệu lực và dịch vụ được trừ. Mức tối đa 200 USD phụ thuộc 100 USD đăng ký và tối đa 100 USD khi đủ điều kiện. [EC2 Free Tier](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-free-tier-usage.html) · [Free Tier FAQ](https://aws.amazon.com/free/free-tier-faqs/)

**Kiểm soát và cleanup.** Theo dõi gross trước credit, xác minh thuế và chặn mở paid run tiếp theo khi forecast chạm 80 USD. Đặt cảnh báo gross 100 USD và cảnh báo sớm 75 USD. Stop compute khi idle, export evidence và kiểm EBS, snapshots, IPv4, S3 object versions/multipart. [AWS Budgets](https://docs.aws.amazon.com/cost-management/latest/userguide/budgets-managing-costs.html)

## 13. Phương pháp thí nghiệm scalability

| Thí nghiệm | Kiểm soát và phép đo | Bằng chứng và giới hạn |
|---|---|---|
| EXP-001 định dạng | Raw gzip và Parquet có cùng source set, xác minh event parity. Đo storage bytes, full/projected scan, throughput và analytical latency. Cân bằng thứ tự A/B, khai báo cache, tách first timed và warm, đo physical input khi có. | 3.879.843 event, 1,812 GB raw nén so với 1,169 GB active Parquet; full scan 402.610/417.014 event/s; warm analytical latency 4,346/2,738 s. First timed đã có scan trước, storage bytes không phải physical I/O. [CSV](../../results/experiments.csv#L1085) · [Mã](../../src/gh_ecosystem/bench_storage_scan.py#L414) |
| EXP-022 layout | Cùng snapshot và writer settings. So day và day+type trước/sau compaction; đo candidate files/bytes, actual I/O, skew, file nhỏ và cost compaction. So row/digest. | 468.585 event, 64→2 so với 958→30 files. Sau compact, day+type còn 19 file <1 MiB, candidate bytes giảm cho truy vấn loại hiếm. Mẫu nhỏ cố ý tăng phân mảnh. [CSV](../../results/experiments.csv#L998) · [Mã](../../src/gh_ecosystem/partition_experiment.py#L289) |
| EXP-023 input scale | Một profile cố định, slice ngày UTC liền nhau đủ ngưỡng 10M/50M/100M+, đo plan, shuffle, spill, tail latency và scan. | 12.998.995 / 54.648.153 / 102.592.407 Silver events, 8,780 / 34,353 / 46,694 s, hai executor/bốn core trong cả ba scope. Plan có hai Exchange và bốn HashAggregate, spill và task tail rõ với lát lớn. Lượt Bronze cũ đổi source/layout/RAM nên không quy thay đổi cho một biến. [CSV](../../results/experiments.csv#L1258) · [Plan](../../results/issue_23_scale_cluster.json) |
| Worker comparison | Same pinned expensive query/input at different admitted worker counts. Record actual CPU/RAM, workers, input size, elapsed time and correctness. | EXP-025 / AWS-010; real runs in AWS-017. No complete A/B matrix is required. |

**Minimal reproducible procedure.** Reuse daily_repo_activity_and_contributor_hhi_top50, pin the Iceberg source snapshot and query identity, and use equal input and timer boundaries under different worker counts. Record actual workers/executors, CPU/RAM, input events/bytes, elapsed time, canonical result digest, effective configuration and available resource information. Save per-run JSON and append measured numbers to results/experiments.csv. Explicitly state cache/compression conditions and unavailable metrics.

No complete A/B matrix or fixed repeated-run count is mandatory. Describe uncertainty honestly. Heavy measurements belong to AWS-017. Compare only matching input/query/result and explain the shared physical EC2 limitation. Inspect an expensive Spark execution plan for shuffle, skew or another observed dominant cost.

```bash
make exp EXP=EXP-001 CONFIG=config/aws-experiment.yml
make exp EXP=EXP-022 CONFIG=config/aws-experiment.yml
make exp EXP=EXP-023 CONFIG=config/aws-experiment.yml
# EXP-025 is the minimal worker-comparison deliverable of AWS-010.
# Pin the snapshot and admitted worker profile in private CONFIG.
make exp EXP=EXP-025 CONFIG=config/aws-experiment.yml
```

## 14. Fault injection và recovery

**Đường hiện có.** `make fault` chọn worker Ready, submit Gold, dò log rồi xóa pod. K8s tạo pod mới, Spark tiếp tục điều phối. EXP-024 đã ghi detect 2,592 s, pod Ready 18,845 s, completion sau injection 129,035 s và count digest Trino khớp lần Gold rerun. Trigger artifact là lúc BlockManager đăng ký. Runner cũ còn có thể lấy mốc readiness/job end thay detection thật và timing fault/clean khác biên. [CSV](../../results/experiments.csv#L1109) · [Artifact](../../results/issue_24_fault.json#L13) · [Runner](../../src/gh_ecosystem/fault.py#L398)

**Current workflow.** Use two workers and the same sufficiently expensive pinned aggregation for baseline and fault runs. Verify an active task attempt belongs to the selected executor/worker and application immediately before deletion. Validate context, namespace, label, owner, pod UID and app membership. Delete only that worker pod using a UID precondition; never terminate Master, Driver or EC2. If the application ends or identity becomes stale, skip injection and record invalid evidence.

Observe executor loss/task retries, allow Kubernetes to replace the worker, verify registration with Spark Master and successful completion with equal canonical output. Record baseline/fault times and available loss/retry/recovery evidence. Missing signals stay unavailable or invalid; readiness alone is not task retry proof. Spark supplies recovery, with no custom algorithm.

```bash
make fault CONFIG=config/aws-experiment.yml
```

| Phạm vi lỗi | Phục hồi và dữ liệu |
|---|---|
| Executor JVM chết | Worker pod có thể còn Ready; Spark báo executor lost, retry task và có thể cấp executor khác. Shuffle tùy khả năng đọc lại block từ storage/external shuffle đang cấu hình. |
| Worker pod bị xóa | K8s thay pod, Spark worker đăng ký lại. Local shuffle trên pod bị mất hoặc không còn truy cập, fetch failure có thể làm tính lại map stage. Executor thay thế có thể cấp tự động khi app còn chạy, trong giới hạn retry. Có thể job xong trên worker sống trước khi dùng pod mới. |
| Driver chết | Client driver mất scheduler state. Cần submit lại với input đã pin, kiểm Job retry/backoff và cleanup; kiểm snapshot từng bảng trước publish. Đây là phép thử ngoài paired fault worker. |
| Kubernetes agent chết | Có thể mất nhiều pod/scratch cục bộ và chuyển pod sang agent khác. Hai agent k3d dùng cùng EC2. |
| EC2 mất | Toàn bộ compute, catalog runtime và dashboard dừng; S3 còn data. Dựng lại host và restore PostgreSQL/Superset trước khi Trino và dashboard có thể đọc lại snapshot. Iceberg nhất quán trong commit từng bảng, cần tránh publication nhiều thế hệ nếu pipeline dừng giữa các bảng. |


**Acceptance.** Verify the injected application completes correctly, the victim actively executed its tasks, executor loss/retry evidence is available and the replacement worker registers with Master. Local mocks establish workflow correctness only. Real recovery and classroom suitability remain AWS-017/AWS-018. This is logical worker-level tolerance on one physical EC2.

## 15. Minimal isolated demo

Reuse the existing scoped demo JDBC catalog/database and separate writable S3 warehouse with the read-only demo Trino catalog. Share immutable raw with main. The normal Bronze/Silver/Gold pipeline rebuilds the selected small scope; preserve full batch semantics. No multi-generation manager or automatic pool orchestration is required.

Reset validates exact context, namespace, demo catalog and warehouse before mutation, defaults to dry-run and requires explicit apply. Unregister only verified demo table registrations without purging Iceberg files. Never delete raw, main warehouse or main catalog state. Compare main/raw inventories or snapshots around reset in isolated fixture evidence and reject unsafe scope. A new run reuses the fixed isolated demo warehouse and regular pipeline.

Choose a suitable expensive aggregation from measured behavior. Rehearse Spark Master/Application UI, two active workers, active tasks, worker termination, visible retries/recovery, worker replacement/registration and correct completion. Dashboard and Trino may be shown separately. No dual 24h/1h rehearsal, concurrent SQL load test or strict ten-minute gate is required. Use identified prior evidence if a live run is unavailable.

## 16. Revised roadmap and academic traceability

Preserve AWS-001 through AWS-005 and AWS-012 DONE commits. AWS-006 and AWS-007 remain DONE (retain default): daily Bronze and sequential ingestion. AWS-009 is SKIPPED/SCOPE_REMOVED and removed from every blocking dependency; concurrent main SQL/dashboard guarantees are outside scope. Keep existing basic health, credential isolation, resource admission and deployment safety.

Authorized local order is AWS-008 (minimal demo isolation/reset), AWS-010 (minimal reproducible worker experiment), AWS-011 (active-worker native recovery), then AWS-013 (essential local release). Relevant tests, offline config/infrastructure validation and feasible tiny isolated fixtures establish local correctness. Explicitly defer unavailable integration; mocks never establish cloud deployment success. Stop after release summary, commit list, working-tree status and deployment checklist for owner authorization.

AWS-014 deploys one EC2 after authorization. AWS-015 checks correctness, CPU/RAM/EBS, S3, stage times and cost/feasibility. AWS-016 retains all 744 January UTC archives and mandatory analytics/dashboard verification. AWS-017 retains all six academic requirements; AWS-018 rehearses the classroom fault workflow; AWS-019 retains safe closeout.

| Mandatory academic requirement | Reused experiment / issue |
|---|---|
| Raw JSON versus Parquet/Iceberg storage, scan throughput and query latency; equivalent inputs and explicit compression/cache conditions | EXP-001 / AWS-017 |
| Representative query at actual 10M, 50M, 100M+ events where infrastructure/budget permit; explicit limits | EXP-023 / AWS-017 |
| At least two partition layouts; pruning, small files and data imbalance | EXP-022 / AWS-017 |
| Expensive aggregation at different worker counts; actual CPU/RAM and single-host limitations | EXP-025 / AWS-010, AWS-017 |
| Same aggregation normal versus worker failure; correctness and retry/recovery evidence | AWS-011, AWS-017 |
| An expensive Spark plan; shuffle, skew or other dominant cost | EXP-023 / EXP-025, AWS-017 |

Run these before presentation and save reproducible evidence. Every report/slide number traces to results/experiments.csv. Never invent or extrapolate a benchmark value. See the [implementation plan](aws-implementation-plan.md).

## 17. Release and deployment checklist

- Preserve local main commits and user changes. No autonomous branches/worktrees, pushes, remote repository modifications or history rewrites. Never commit credentials, tokens, real Kubernetes Secrets or private .local files.
- After local verification, the owner creates and pushes aws-deployment from verified local HEAD. EC2 deploys that branch and verifies its exact commit, rather than remote main. Cloud fixes stay on aws-deployment. Merge only after AWS-014 and AWS-015 pass and owner approval. No separate repository or CI/CD infrastructure.
- Before authorized AWS operations, review current quote, account/region/quota, budget, one-instance change set, scoped IAM and retained EBS/S3 resources.
- Transfer branch source without secrets/private files; build or pull pinned Docker images, complete private runtime config and Kubernetes Secrets, and verify expiry/revision controls.
- Start Spark, PostgreSQL, Trino and Superset through Make. Verify EBS mounts, two default workers, basic health, raw checksum integrity, S3A/S3FileIO/JDBC/Trino paths, cross-scope denials and tiny end-to-end smoke.
- Record actual pilot/full-month parity, app/run IDs, resource allocations, query/snapshot identity, plans, output digests and worker/retry evidence. Preserve required S3/catalog state and experiment artifacts on stop.

The [implementation plan](aws-implementation-plan.md) contains authorized command examples and pending real-cloud checks.

## 18. Limits and pending verification

Historical capacity/pricing models are planning assumptions. Current pricing, quota, credits/taxes and runtime behavior require the authorized AWS phase. Metadata listing alone does not establish per-hour checksums/gzip, full event-time coverage or retained storage.

The recorded audit baseline and k3d artifacts differ from current local release tests and actual AWS deployment. Record fresh checks and any deferred Linux/Spark/MinIO integration in the release handoff; never carry historical passes/failures forward as new results. Mocks do not prove IAM/S3 authentication or real EC2 placement.

The selected month is narrower than the course's recommended multi-month window. State this tradeoff, actual event counts and archive-time/event-time coverage. Preserve mandatory analytics and all six experiment classes, documenting infrastructure/budget limits explicitly.

## 19. Hồ sơ chứng cứ và nguồn tham chiếu

- **Repository.** [Makefile](../../Makefile) · [README](../../README.md) · [AGENTS](../../AGENTS.md) · [Quyết định nhóm](../../docs/decisions.md) · [CI](../../.github/workflows/ci.yml) · [Ledger](../../results/experiments.csv) · [Đề bài chính thức](../../docs/reference/BDSP_6_Project_Topics_2026-2.pdf)
- **Artifacts chính.** [Capacity](../../results/issue_3_capacity.json) · [Acceptance](../../results/issue_18_acceptance.json) · [Serving](../../results/issue_19_serving.json) · [Partition](../../results/issue_22_partition_ab_cluster.json) · [Scale plan](../../results/issue_23_scale_cluster.json) · [Fault](../../results/issue_24_fault.json)
- **Dịch vụ và giá AWS, truy xuất 11/12/2026.** [EC2 Price List Singapore](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonEC2/current/ap-southeast-1/index.csv) · [S3 Price List Singapore](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/ap-southeast-1/index.json) · [EBS](https://aws.amazon.com/ebs/pricing/) · [AWS Free Tier](https://aws.amazon.com/free/free-tier-faqs/) · [S3 gateway](https://docs.aws.amazon.com/vpc/latest/privatelink/vpc-endpoints-s3.html)
- **Nguồn và runtime.** [GH Archive](https://www.gharchive.org/) · [Cloud Storage Objects:list](https://cloud.google.com/storage/docs/json_api/v1/objects/list) · [Spark Standalone](https://spark.apache.org/docs/3.5.5/spark-standalone.html) · [Iceberg maintenance](https://iceberg.apache.org/docs/latest/maintenance/) · [Trino Iceberg](https://trino.io/docs/current/connector/iceberg.html)

## 20. Local release verification

AWS-008, AWS-010 and AWS-011 are implemented locally. AWS-013 verifies the local release and preserves the unresolved cloud work listed in the [deployment checklist](aws-implementation-plan.md#aws-014---deployment-checklist-after-authorization).

- Windows `make release-check PY=python` passed, including the Markdown/results checks, network-free regression suites and complete-example validation.
- Linux `make test test-release PY=python3` passed from an archive of the staged Git tree, excluding private files and unrelated working-tree changes. The existing Spark image also passed `make test-workers-spark` from that archive, verifying supported-runtime imports and real Iceberg time travel/query behavior.
- Tiny `make test-pipeline-spark` passed with synthetic raw input and cold/warm Bronze/Silver/Gold parity. `make test-demo-spark` passed with isolated PostgreSQL JDBC catalogs and filesystem warehouses: repeated reset preserved main/raw/demo file inventories and the demo rebuilt correctly. Its transport is a local fixture, not an S3 or IAM test. Supply an isolated PostgreSQL fixture through `DEMO_TEST_JDBC_BASE` for that target; it requires synthetic `fixture` credentials and separate `gh_main_catalog`/`gh_demo_catalog` databases.
- The worker-query fixture verifies real pinned snapshot/file metadata and digest comparison while explicitly mocking REST worker topology. Fault tests simulate active-task identity, UID deletion, pending-driver admission, loss/retry and registered replacement. They do not demonstrate a live worker failure. Final review tightened executor-loss recognition so an ordinary task I/O exception cannot count as executor loss.
- Offline infrastructure and worker-profile renders were inspected. Production resource profiles were never applied locally, no raw archives were downloaded and no benchmark rows were invented. Existing local MinIO behavior is covered by regression tests; a fresh full MinIO/Kubernetes smoke was not run in this release session.

All session-owned fixture containers and networks were removed. Non-fatal PySpark socket ResourceWarnings appeared in the integration logs; the fixtures completed successfully.

Actual AWS bootstrap remains incomplete: host tooling, cluster/services, EBS PV/PVC bindings, scoped IAM/Secrets, raw immutability policy and catalog/service wiring must be implemented and reviewed in authorized AWS-014 before spending. Real IAM/S3 access and denied cross-scope writes, end-to-end cloud smoke, resource/cost pilot, worker REST/UID recovery and classroom workload suitability remain unverified. These local results establish implementation correctness within the stated fixtures, not AWS deployment success or cloud performance.

The owner creates and pushes `aws-deployment` from the verified local HEAD. EC2 must deploy that branch and commit. Keep deployment fixes there; merge into `main` only after AWS-014/AWS-015 pass and the owner approves. No branch, push, remote change or AWS operation was performed for this release.
