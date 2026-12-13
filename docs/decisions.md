# Decisions log

Single place for architecture decisions, schema notes and open questions. Append-only: add a new entry
at the bottom, do not rewrite old ones. If an old decision changes, add a new entry that supersedes it.

One entry = one decision, 3–5 lines: what we decided, why, what we rejected. This is what the brief
asks for when it requires students to justify major architectural decisions.

## Template

```
## D-NNN — <short title> (<YYYY-MM-DD>)
Decision: ...
Why: ...
Rejected: ...
```

---

## D-001 — One repository, documentation kept in three files (2026-11-13)

Decision: A single Git repository for code, config and manifests; only `README.md`, `AGENTS.md` and this
file hold written documentation, plus `docs/report.md` at the end.
Why: the team works on three machines and AI assistants kept generating stray markdown files at the
root, which made the repo unreadable and duplicated content that the final report must contain anyway.
Rejected: a full `docs/` tree with ADR-per-file, per-experiment write-ups and a weekly plan file —
too much prose to maintain for a 12-week course project.


## D-002 — Schema bronze (2026-11-15)
Decision: Đề xuất schema trong [contract v1](../src/gh_ecosystem/event_contract_v1.json): trường chung có kiểu rõ ràng, chỉ `org_id` nullable; `payload` là JSON string, timestamp UTC, giữ nguyên gzip ở raw.
Why: Trích trường chung để truy vấn, giữ payload và raw để xử lý khác biệt giữa các event type; dữ liệu sai trường bắt buộc phải báo lỗi.
Rejected: Parse payload thành struct ở bronze, ép kiểu âm thầm hoặc bỏ bản raw.

## D-003 — Grain của silver và gold (2026-11-15)
Decision: Bronze giữ bản trùng; `silver.events` dedup toàn cục theo `event_id`, các bảng theo event giữ một hàng/event_id; gold tổng hợp theo dimension/key. Tên bảng và metric nằm trong contract v1.
Why: Dedup chọn `ingested_at` sớm nhất, rồi `source_file`, rồi hash nội dung; gold ghi lại ngày bị ảnh hưởng để chạy lại không cộng trùng. Loại event lạ vẫn được giữ ở common silver; typed schema đầy đủ để S2.
Rejected: Dedup riêng từng giờ, bung array làm đổi grain hoặc append aggregate khi rerun; định nghĩa metric của B/C cần họ review.

## D-004 — Lưu trữ và partition (2026-11-15)
Decision: Dùng Iceberg/Parquet; bronze/silver partition `days(created_at)`, gold partition `event_date` UTC; mỗi bảng nằm trong bucket của zone lấy từ config.
Why: Phân vùng theo thời gian sự kiện giúp lọc ngày, xử lý dữ liệu đến muộn và hạn chế số partition ở v1.
Rejected: Partition theo repo/loại event/giờ khi chưa đo small-file và skew; v1 chưa phải kết luận hiệu năng.

## D-005 — Config, catalog và entrypoint (2026-11-15)
Decision: Hai config mẫu local/cluster dùng cùng key và cú pháp JSON hợp lệ trong YAML; catalog JDBC `gh_ecosystem`, Postgres database `iceberg_catalog`, warehouse `s3://bronze/warehouse`; credential lấy qua biến môi trường.
Why: Giữ cùng code giữa môi trường và không thêm dependency. `make ingest` và `make inspect` dùng chung hàm tải mẫu trong `src/`; config key/type nằm trong contract, runtime do C review.
Rejected: Hardcode đường dẫn/bucket trong code, nhúng credential, catalog riêng từng engine hoặc downloader riêng cho khảo sát.

## D-006 — Bằng chứng và trạng thái hợp đồng (2026-11-15)
Decision: Issue #1 dùng mẫu UTC `2024-01-01-0`; [bằng chứng](../results/issue_1_sample.json) liên kết URL, checksum, manifest và run_id. Số đo nằm trong [experiments.csv](../results/experiments.csv), header chờ C review; toàn bộ hợp đồng chờ B/C duyệt trong issue.
Why: Nghiệm thu bằng `make inspect HOUR=2024-01-01-0 CONFIG=config/local.yml`, `make contract-check CONFIG=config/local.yml`, `make test-contracts`, `make check`; config/local.yml sao chép từ mẫu local và được gitignore.
Rejected: Coi khảo sát một giờ là benchmark quy mô, ghi thời gian tải mới cho cache hit, triển khai backfill/silver/gold/cluster trong issue này hoặc tự xác nhận review đã hoàn tất.

## D-007 — Triển khai không chờ review (2026-11-15)
Decision: Theo yêu cầu của Hiếu, áp dụng hợp đồng v1 để triển khai; review không còn là điều kiện chặn bàn giao, thay cho phần chờ duyệt trong D-006.
Why: Hợp đồng hỗ trợ phối hợp; kiểm tra thực thi và bằng chứng là cơ sở xác nhận kết quả, trao đổi với owner khi có sự cố hoặc thay đổi giao diện chung.
Rejected: Dừng công việc chỉ vì chưa có comment duyệt hoặc tự nhận rằng người khác đã review.

## D-008 — Khoảng dữ liệu mục tiêu sau khảo sát nguồn (2026-11-15)
Decision: Chọn khoảng mục tiêu `2024-01-01-0` đến `2024-01-07-23` theo ngân sách raw trong config; [bằng chứng issue #3](../results/issue_3_capacity.json) liên kết manifest và run_id. Chỉ tải ngày mẫu, backfill khoảng mục tiêu là việc tiếp theo.
Why: `make measure-source FROM=2024-01-01-0 TO=2024-01-01-23 CONFIG=config/local.yml` đo đủ ngày; `make capacity-check CONFIG=config/local.yml` kiểm file và CSV. Dòng `measured.*` là số đo, `planning.*` là dự trù tuyến tính ngày/tuần/tháng, chưa đo storage curated hay xử lý phân tán.
Rejected: Coi ngày mẫu đại diện mọi ngày, coi budget là dung lượng cluster đã cấp hoặc dùng dự trù làm benchmark; xác minh khả năng lưu trữ và xử lý trước khi backfill.

## D-009 — Trạng thái manifest và chạy tiếp ingestion (2026-11-19)
Decision: #5 giữ một dòng mỗi giờ UTC với các cột `hour,source_url,local_path,sha256,compressed_bytes,downloaded_at,status,ingested_at,error`. Chỉ công bố trạng thái `ok` sau khi kiểm gzip và lưu file. `pending` đánh dấu lần tải chưa xong, `failed` giữ lý do lỗi; checksum, dung lượng và thời điểm nạp để trống ở hai trạng thái này.
Why: Giữ bằng chứng cũ của #1/#3 bằng cách đọc header cũ và giữ nguyên `downloaded_at` khi nâng cấp. `make ingest RESUME=1 CONFIG=config/local.yml` kiểm các giờ đã ghi; file `ok` khớp SHA-256 được dùng lại. Số lần thử và thời gian chờ lấy từ config, một tiến trình ghi manifest tại mỗi thời điểm.
Rejected: Thêm dòng trùng khi chạy lại, coi file tải dở là đã xong, thử lại lỗi HTTP vĩnh viễn hoặc tự tải các giờ chưa có trong manifest.

## D-010 — Mục tiêu 30 ngày thay cho 7 ngày (2026-11-19)

Decision: Chọn target `2024-01-01-0` đến `2024-01-30-23` (30 ngày, ~116.4M events, ~54.35 GB compressed) và budget planning 64 GiB; mẫu đo vẫn là 24 giờ, còn 7 ngày chỉ là một horizon planning nhỏ, không phải target. Thay D-008.
Why: Brief yêu cầu scale 10M → 50M → 100M+ và band 30–80 GB; 7 ngày chỉ có 27.16M events / 12.68 GB nên không đủ 50M/100M. 30 ngày là mốc nhỏ nhất đủ 100M và nằm trong band; 6–24 tháng vẫn là khuyến nghị dài hạn, mở rộng khi storage cho phép.
Rejected: Giữ 7 ngày vì budget 16 GiB; coi 7 ngày là target; coi mẫu 24 giờ là benchmark quy mô.

## D-011 — Merge vào main qua PR, review và CI (2026-11-19)

Decision: Bảo vệ `main` bằng branch protection: bắt buộc PR, 1 approval, check `ci`, dismiss stale approval, resolve conversation, chặn force-push và xóa branch. Owner admin được bypass để unblock; collaborator write phải qua review. Không dùng CODEOWNERS, signed commits hay linear history ở giai đoạn này. Quy trình merge này thay D-007.
Why: Ba PR gần đây merge không có review, issue vẫn open; cần một mức review tối thiểu nhưng không làm nhóm 3 người bị kẹt khi chỉ một người online.
Rejected: Để `main` unprotected; bắt buộc enforce admin tuyệt đối hoặc thêm CODEOWNERS/signed commits quá nặng cho bài tập nhóm.

## D-012 — Nền tảng local k3d và phạm vi smoke test (2026-11-20)

Decision: Dùng k3d một server + hai agent; ảnh ghim `gh-spark:3.5.5`, `trinodb/trino:484`, `apache/superset:4.1.2` và MinIO `bitnamilegacy/minio:2025.7.23-debian-12-r5`. `make up` tạo bucket raw/bronze/silver/gold, đẩy một giờ mẫu lên MinIO, chạy Spark đọc S3A, kiểm Trino `tpch.tiny.nation` và Superset `/health`, rồi ghi `results/issue_2_smoke.json`.
Why: Cần một môi trường Kubernetes tái lập được trên máy 8 GiB; Trino `tpch` và Superset SQLite đủ để chứng minh serving trước khi #4 thêm catalog Iceberg/Postgres. Ảnh chính thức của MinIO không tải được nên dùng tag legacy đã ghim.
Rejected: Docker Compose; chạy MinIO/Trino/Superset bằng binary trên host; dựng Postgres/Iceberg catalog trong #2; dùng `hostNetwork` hoặc port-forward thay cho manifest.

## D-013 — Walking skeleton lát cắt dữ liệu cục bộ cho S1 (2026-11-20)

Decision: Triển khai lát cắt walking skeleton cục bộ định dạng JSONL qua `jobs/build_bronze.py`, `jobs/build_silver.py`, `jobs/build_gold.py` và logic tại `src/gh_ecosystem/`. Bronze trích trường chung và giữ payload string (`bronze.events`); Silver dedup toàn cục theo `event_id` với tie-break canonical hash và trích typed fields cho `PushEvent` (`silver.push_events`); Gold tính số lượng sự kiện theo ngày (`gold.event_volume_daily`). Tất cả partition theo `event_date` UTC từ `created_at`. Đường dẫn và bucket lấy động từ cấu hình `storage.raw_dir` và `storage.buckets`. Silver và Gold luôn đọc toàn bộ đầu vào và ghi lại toàn bộ partition (snapshot), xóa partition cũ không còn dữ liệu; không có chế độ chạy theo giờ cho silver/gold. `make bronze SCOPE_HOUR=YYYY-MM-DD-H` chỉ giới hạn một giờ khi kiểm thử; conflict evidence ghi tại `silver/conflicts.jsonl`. Tạm thời thay thế D-004 cho lát cắt cục bộ S1; định dạng Parquet/Iceberg và serving trên k3d (Trino/Superset) là bước bàn giao tiếp theo cho C.
Why: Hoàn thành kiểm chứng luồng dữ liệu 1 giờ (153.619 bronze events, 110.370 push events, 15 dòng metric gold) độc lập với cụm phân tán và không phụ thuộc Java/Hadoop cục bộ.
Rejected: Bỏ qua deduplication; hardcode đường dẫn dữ liệu; tự động ép kiểu dữ liệu lỗi; tự nhận hoàn thành toàn bộ serving/cluster của #4 trong lát cắt này.

## D-014 — Trino Iceberg JDBC catalog và Superset serving cho #4 (2026-11-22)
Decision: Bổ sung PostgreSQL (`k8s/postgres/postgres.yaml`, `k8s/postgres/init-job.yaml` khởi tạo `iceberg_tables` và `iceberg_namespace_properties`), khai báo catalog `iceberg` (JDBC `gh_ecosystem`, warehouse `s3://bronze/warehouse`) trong `k8s/trino/trino.yaml`, build image `gh-superset:4.1.2` cài `trino` + `sqlalchemy-trino`, và bootstrap dataset/chart (kèm `query_context`) qua `make serve` (`src/gh_ecosystem/serving.py`, `k8s/superset/bootstrap.py`).
Why: Trino 484 Iceberg JDBC không tự tạo bảng metadata trên Postgres và ảnh gốc `apache/superset:4.1.2` thiếu driver Trino; lưu `query_context` giúp `/api/v1/chart/<id>/data/` và Explore UI render trực tiếp từ bảng Iceberg trên MinIO. Vì môi trường local chưa có `spark-submit`/Iceberg JARs (interface gap của S1), `make serve` nạp snapshot `gold.event_volume_daily` vào Trino Iceberg để hoàn thành luồng end-to-end #4 trước khi S2 thay bằng Spark Iceberg writer chạy trên cluster.
Rejected: Để Trino đọc thẳng JSONL local; cấu hình Superset bằng tay qua UI không tái lập được; cài Spark Iceberg runtime đầy đủ trong phạm vi walking skeleton S1.

## D-015 — Bronze Spark/Iceberg và chạy lại theo nguồn (#13)
Decision: `make bronze` dùng Spark đọc gzip, kiểm contract trên executor rồi ghi Iceberg/Parquet qua JDBC catalog V0 dùng chung với Trino; khôi phục partition `days(created_at)` của D-004 cho Bronze, thay phần Bronze JSONL của D-013. `source_file` là URL archive chuẩn trong manifest để cùng nguồn có cùng khóa provenance khi chạy local hoặc cluster. Mỗi lần chạy dựng lại các ngày liên quan, giữ hàng của archive khác và xóa cả partition đã rỗng; Bronze vẫn giữ event trùng trong raw.
Why: Có thể kiểm schema, payload string, count và tính idempotent qua `make test-bronze`, `make test-bronze-spark`, `make bronze SCOPE_HOUR=2024-01-01-0 CONFIG=config/local.yml` và cùng target với config cluster. Runtime ghim Spark 3.5.5, Iceberg 1.10.0 và PostgreSQL JDBC 42.7.5. Thay đổi runtime và cấu hình dùng chung cần Owner C review theo README. `storage.spark_raw_dir` tách nguồn Spark đọc khỏi raw cache của ingestion; adapter chọn Spark local hoặc driver Job trên k3d theo CONFIG. Mọi count thực nằm trong `results/experiments.csv` và artifact theo `bronze.evidence_path`.
Rejected: Append khi chạy lại; chỉ overwrite partition xuất hiện trong dữ liệu mới; làm mất archive khác cùng ngày; dùng parser JSON tự ép kiểu; ghi tiếp JSONL để làm nguồn cho Silver. Silver/Gold chuyển sang đọc Iceberg thuộc #14, không sửa trong #13.

## D-016 — Runtime Bronze đóng gói và giới hạn tài nguyên (#13)
Decision: Local dùng image Spark đã ghim thay vì tự chọn Spark có sẵn trên PATH; cluster dùng driver Job và cùng package Python. Manifest gửi vào Job chỉ chứa scope được chọn, có kiểm giới hạn ConfigMap và owner reference để thu gom theo Job. RAM container lấy từ tổng `spark.driver_memory` và `spark.driver_memory_overhead`; `spark.cache_batch_rows` giới hạn batch cache cho payload có kích thước biến đổi.
Why: Tránh runtime thiếu JAR, annotation quá lớn, pod có giới hạn thấp hơn heap và cache batch vượt bộ nhớ; giữ hành vi theo config trên Windows/Linux. Bằng chứng local và cluster lưu riêng theo `bronze.evidence_path`, các count liên kết run_id trong CSV; không suy ra benchmark từ smoke test.
Rejected: Dùng native Spark chưa kiểm dependency; gửi toàn bộ lịch sử manifest cho một giờ; đặt RAM pod cố định độc lập config.

## D-017 — Silver và Gold Spark/Iceberg, runner chung và serving trực tiếp từ Iceberg (#14)
Decision: Chuyển `make silver` và `make gold` sang Spark/Iceberg đọc trực tiếp từ `bronze.events` và `silver.events`, ghi các bảng Iceberg/Parquet `silver.events`, `silver.push_events` (partition `days(created_at)`), `silver.conflicts` tại `s3://{silver_bucket}/{entity}` và `gold.event_volume_daily` (partition `event_date`) tại `s3://{gold_bucket}/event_volume_daily` theo đúng D-004 bằng ghi đè snapshot toàn cục (`overwrite(true)`). Tổng quát hóa `src/gh_ecosystem/spark_submit.py` thành runner dùng chung (`--job bronze|silver|gold`) kèm kiểm chứng Trino cho cả `silver.events`, `silver.push_events`, `silver.conflicts` và `gold.event_volume_daily` trước khi ghi bằng chứng; cập nhật `make serve` (`src/gh_ecosystem/serving.py`) đọc thẳng bảng `iceberg.gold.event_volume_daily` do Spark ghi và lưu bằng chứng vào `results/issue_14_serving.json`. Thay thế hoàn toàn phần JSONL cục bộ của D-013 và bước nạp JSONL vào Trino của D-014.
Why: Khôi phục đầy đủ kiến trúc Spark -> Iceberg/Parquet -> Trino -> Superset của D-004 trên các zone bucket riêng biệt và một catalog JDBC dùng chung, tránh lặp ~250 dòng hạ tầng Docker/k3d submit giữa các tầng và đảm bảo idempotent kèm tự động dọn partition cũ.
Rejected: Giữ định dạng JSONL cục bộ cho Silver/Gold; để toàn bộ dữ liệu Silver/Gold dồn vào bucket `bronze`; viết submitter Docker/k8s riêng cho từng tầng; để `make serve` xóa và `INSERT` lại bảng Gold từ file cục bộ.

## D-018 — Bảng Silver theo loại sự kiện (#15) (2026-12-03)
Decision: Dùng hợp đồng v1 để khai báo cột chung, đường dẫn `payload`, kiểu dữ liệu và khả năng nhận `NULL` cho các bảng Silver chi tiết. `make silver` trích một dòng mỗi `event_id` đã loại trùng, phân vùng theo `days(created_at)` và giữ chuỗi JSON gốc trong `silver.events` để truy vết.
Why: Kiểm tra trường bắt buộc và kiểu dữ liệu trước khi thay snapshot giúp xác định dữ liệu lỗi theo loại sự kiện, `event_id` và đường dẫn trường. Đối chiếu từng bảng chi tiết với `silver.events` qua Spark và Trino để phát hiện chênh lệch sau khi ghi.
Rejected: Ép kiểu âm thầm, bỏ dòng thiếu trường bắt buộc hoặc chỉ đối chiếu tổng số dòng của tất cả sự kiện.

## D-019 — Chạy pipeline theo khoảng giờ UTC và đo dung lượng (#18) (2026-12-05)
Decision: `make all` lấy cả hai mốc giờ UTC, chạy Bronze theo ngày rồi dựng lại snapshot Silver và Gold theo D-017 và D-018. `capacity.raw_budget_bytes` giới hạn tổng dung lượng archive `.json.gz` trong raw cache được cấu hình, kể cả giờ ngoài khoảng chạy; archive dùng lại hoặc thay thế không bị tính hai lần. Giới hạn này không bao gồm file tạm đang tải, bản sao trên MinIO hoặc dữ liệu curated. CSV ghi byte nén của khoảng đã chọn và byte data file của snapshot Iceberg hiện tại cho tất cả bảng do các tầng trả về. Manifest tạm cho Docker local nằm trong `data/runtime` của checkout dù manifest gốc nằm ngoài repo. Khi gián đoạn, chạy lại cùng khoảng giờ để dùng lại archive có checksum hợp lệ; k3d dùng `kubectl cp` rồi kiểm SHA-256 trước khi ghi MinIO.
Why: Chạy các khoảng rời nhau vẫn tuân thủ ngân sách cache; container đọc được manifest tạm qua mount checkout; phép đo tự bao gồm các bảng Silver bổ sung của D-018. Output `mc --json stat` được đọc theo dòng và chỉ đối chiếu bản ghi có cấu trúc stat hợp lệ.
Rejected: Cấp lại toàn bộ ngân sách khi đổi khoảng giờ; đặt manifest tạm ngoài mount Docker; sửa số liệu lịch sử để giả lập phép đo trên bộ bảng mới; giả định stdout của `mc` luôn là một JSON duy nhất.

## D-020 — Bảng Gold cộng đồng, liên kết Issue–PR và xếp hạng tăng trưởng (#17) (2026-12-05)
Decision: Triển khai 3 bảng Gold do Owner C phụ trách trong `src/gh_ecosystem/gold/community.py` bằng thuần Spark SQL (không dùng Python UDF), ghi vào catalog `gh_ecosystem` theo định dạng Iceberg v2 Parquet tại `s3://{gold_bucket}/{entity}`, phân vùng `event_date` và ghi đè toàn cục idempotent (`overwrite(true)`) cùng `make gold`:
1. `gold.community_development_daily` (grain `(event_date, repo_id)` từ `silver.events`): `active_contributors`, `new_contributors` (số `actor_id` hoạt động tại `repo_id` có ngày xuất hiện đầu tiên trong snapshot `silver.events` bằng `event_date`), `returning_contributors`, `new_contributor_share` (`NULL` nếu mẫu số bằng 0). Giới hạn: đo người đóng góp mới trong phạm vi cửa sổ dữ liệu đã nạp, không phải trọn đời trên GitHub (ngày đầu tiên của snapshot luôn cho `new_contributor_share = 1.0`).
2. `gold.issue_pr_relationships_daily` (grain `(event_date, repo_id)` từ `silver.pull_request_events` và `silver.issue_comment_events` có `pull_request_url IS NOT NULL`): trích tham chiếu `#N` cùng repository bằng regex chuẩn hóa (`ISSUE_REF_PATTERN` và `CLOSING_REF_PATTERN` cho `close/closes/closed/fix/fixes/fixed/resolve/resolves/resolved`, loại bỏ tự tham chiếu `N == pr_number`, `#0`, số >18 chữ số, `owner/repo#N`, URL fragment, tiền tố chữ/gạch nối và mã màu hex), loại trùng cặp `(pr_number, issue_number)` theo ngày để tính `explicit_link_count`, `closing_link_count`, `linked_pr_count`, `linked_issue_count`, và đối chiếu `observed_issue_match_count` với `silver.issues_events` (`pull_request_url IS NULL`). Giới hạn: chỉ nhận tham chiếu tường minh cùng repository và không ép inner join sang `silver.issues_events` để tránh mất liên kết tới issue tạo trước cửa sổ dữ liệu (vì vậy `#N` có thể trỏ tới một PR khác khi issue nằm ngoài cửa sổ; cột `observed_issue_match_count` thể hiện rõ phần đã xác minh được trong snapshot).
3. `gold.repository_growth_daily` (grain `(event_date, repo_id)` từ `silver.events`): đối chiếu ngày dương lịch trước đó bằng self left-join theo `date_add(prev.event_date, 1)` (nếu hôm qua không có sự kiện thì `previous_day_event_count = 0` và `relative_growth = NULL`), xếp hạng tất định `growth_rank` theo `(relative_growth IS NULL ASC, relative_growth DESC, event_count DESC, repo_id ASC)`. Không hardcode ngưỡng cảnh báo; ngưỡng lọc thuộc tầng truy vấn serving.
Why: Dùng thuần Spark SQL giúp chạy trực tiếp trên executor JVM khi scale lên 30 ngày / 100M sự kiện; self-join theo ngày dương lịch tránh lỗi sai ngày của `LAG()` khi chuỗi ngày bị gián đoạn; left-join `silver.issues_events` bảo toàn dữ liệu trên smoke 1 giờ lẫn phạm vi nhiều ngày; tie-break rõ ràng đảm bảo thứ hạng không phụ thuộc thứ tự dòng.
Rejected: Dùng `LAG()` trên chuỗi ngày thưa; inner join `silver.issues_events` làm rơi liên kết tới issue cũ; viết Python UDF phân tích payload; gán ngưỡng `fast_growth` cứng trong bảng Gold.

## D-021 — Khung đo thử nghiệm `make exp` (#20) (2026-12-06)
Decision: Triển khai `src/gh_ecosystem/experiments.py` sau `make exp EXP=<id> CONFIG=<path>` với hợp đồng bất biến `Measurement`/`ExperimentResult`, kiểm tra trước khi ghi (từ chối trường thiếu, `bool`, chuỗi, `NaN`/`Inf` và batch rỗng), ghi nối thật sự ở chế độ `"a"` dưới khóa file trong `tempfile.gettempdir()`, kiểm header trước khi chạy, ánh xạ đường dẫn `/workspace/` qua `host_path`, và thử nghiệm no-op thật `EXP-002` để kiểm chứng offline; công khai `record_measurements` cho `#21`–`#24`.
Why: Giữ `results/experiments.csv` chỉ được nối thêm và tương thích `make check` mà không làm bẩn `results/` bằng file `.lock`, dừng sớm khi header sai trước các lần chạy Spark dài, và cho mọi issue S4 (`#21`–`#24`) dùng chung một writer đã kiểm tra.
Rejected: Ghi lại toàn bộ CSV bằng `write_csv` mỗi lần chạy; đặt file `.lock` trong `results/` được track; chấp nhận `bool` hoặc số dạng chuỗi; hardcode đường dẫn hoặc đăng ký benchmark giả cho `#21`–`#24`.

## D-022 — Bảng Gold bắt buộc về hoạt động kho lưu trữ, phân bố theo giờ và mức độ tập trung đóng góp (#16) (2026-12-06)
Decision: Hoàn thiện 4 bảng Gold bắt buộc còn lại trong `event_contract_v1.json` tại `src/gh_ecosystem/gold/metrics.py` bằng thuần Spark SQL (không dùng Python UDF), ghi vào catalog `gh_ecosystem` theo định dạng Iceberg v2 Parquet tại `s3://{gold_bucket}/{entity}`, phân vùng `event_date` và ghi đè toàn cục idempotent (`overwrite(true)`) trong cùng lệnh `make gold` (cùng `gold.event_volume_daily` của #14 và 3 bảng cộng đồng/tăng trưởng kể cả `gold.repository_growth_daily` đã hoàn thiện tại D-020/#17):
1. `gold.active_repositories_daily` (grain `event_date` từ `silver.events`): `active_repository_count` = số `repo_id` duy nhất có ít nhất một sự kiện trong ngày UTC.
2. `gold.temporal_activity` (grain `(event_date, event_hour, event_type)` từ `silver.events`): `event_hour` trong khoảng `0..23` theo múi giờ UTC, `event_count` là tổng số sự kiện theo ngày, giờ và loại sự kiện.
3. `gold.repository_activity_daily` (grain `(event_date, repo_id)` từ `silver.events`): `event_count`, `unique_contributors` (`countDistinct(actor_id)`), cùng bộ đếm theo loại `push_count` (`PushEvent`), `issue_count` (`IssuesEvent`), `pull_request_count` (`PullRequestEvent`) và `fork_count` (`ForkEvent`).
4. `gold.contributor_concentration_daily` (grain `(event_date, repo_id)` từ `silver.events`): tính số sự kiện theo `(event_date, repo_id, actor_id)` rồi gom nhóm trực tiếp một lượt theo `(event_date, repo_id)` (hash partial aggregation, không dùng `Window` sort) để suy ra `top_contributor_share = max(actor_events) / sum(actor_events)` và chỉ số Herfindahl–Hirschman `contributor_hhi = sum(actor_events^2) / sum(actor_events)^2`, đều nằm trong `(0, 1]`. `gold.active_repositories_daily` được suy ra trực tiếp từ DataFrame `repository_activity_daily` đã persist nhằm tránh quét và shuffle lại `silver.events`.
Toàn bộ 4 bảng được materialize, kiểm biên giá trị và đối chiếu chéo trước khi ghi đè bất kỳ bảng Gold nào (`sum(event_count)` của `temporal_activity` và `repository_activity_daily` khớp `silver.events`; `sum(active_repository_count)` khớp số dòng của `repository_activity_daily` và `contributor_concentration_daily`), sau đó `spark_submit.py` kiểm chứng lại qua Trino trước khi ghi bằng chứng (`results/issue_16_gold*.json`) và các dòng `ISSUE-16` vào `results/experiments.csv`.
Why: Dùng thuần Spark SQL đảm bảo hiệu năng phân tán khi chạy nhiều ngày; tách logic vào `src/gh_ecosystem/gold/metrics.py` giữ đúng ranh giới sở hữu của Owner B (không sửa `gold/activity.py` của Owner A hay `gold/community.py` của Owner C); kiểm bất biến trước khi commit giúp snapshot cũ không bị ghi đè khi dữ liệu nguồn lỗi, còn kiểm chứng Trino đảm bảo tầng serving đọc đúng toàn bộ 8 bảng Gold.
Rejected: Viết Python UDF để tính HHI hoặc đếm theo loại sự kiện; ghi từng bảng Gold trước khi đối chiếu với `silver.events`; chỉ đối chiếu số dòng mà không kiểm `sum(event_count)` qua Trino; tạo lại hoặc sửa đè `gold.repository_growth_daily` đã bàn giao trong D-020.

## D-023 — Dashboard Superset và bộ truy vấn SQL cho 8 chỉ số Gold bắt buộc (#19) (2026-12-07)

Decision: Triển khai tầng phục vụ dashboard và bộ truy vấn phân tích cho toàn bộ 8 bảng Gold bắt buộc theo thiết kế khai báo (declarative) và bất biến khi chạy lại (idempotent):

1. Đặc tả dùng chung tại `src/gh_ecosystem/serving_spec.py`: định nghĩa `DASHBOARD_SLUG` (`gh-ecosystem-mandatory-analytics`), `DASHBOARD_TITLE` (`GH Ecosystem — Mandatory Analytics`), danh sách 8 bảng `GOLD_TABLES`, đặc tả 8 biểu đồ `CHART_SPECS`, bố cục lưới (`build_dashboard_position_json`), 2 bộ lọc gốc `Event Date (UTC)` và `Repository ID` (`build_native_filters`), cùng payload hoàn chỉnh (`build_bootstrap_spec`).
2. Bộ truy vấn chuẩn tại `k8s/superset/queries.sql` gồm 8 truy vấn Trino được đánh dấu bằng `-- @query: <key>` tương ứng với 8 chỉ số Gold bắt buộc (áp dụng `LIMIT 50` cho các bảng cấp kho lưu trữ và không lọc bỏ dòng `relative_growth IS NULL` ở bảng `gold.repository_growth_daily` khi chỉ có dữ liệu 1 giờ).
3. Script cấp phát `k8s/superset/bootstrap.py`: đồng bộ DB Trino, 8 dataset Gold (lọc trường ghi qua `_DATASET_COLUMN_PUT_FIELDS` để tương thích schema `PUT /api/v1/dataset/{id}` của Superset 4.1.2), 8 chart và dashboard qua REST API của Superset một cách idempotent qua nhiều lần `make serve` và sau khi restart pod (`requests` được import lười trong `_make_api_client()` để chạy test offline không cần cài thêm thư viện).
4. Điều phối tại `src/gh_ecosystem/serving.py`: `trino()` gửi truy vấn qua HTTP `/v1/statement` từ pod `deploy/superset` (tránh sinh JVM `trino` CLI trong container `deploy/trino` giới hạn `1536Mi`), `verify_gold_in_trino` kiểm tra toàn bộ 8 bảng Gold, `verify_query_pack_in_trino` thực thi cả 8 truy vấn trong `queries.sql`, `bootstrap_superset` truyền cả script và đặc tả JSON qua `stdin` vào pod Superset (tránh giới hạn độ dài `argv` trên Windows), và `serve` ghi bằng chứng vào `results/issue_19_serving.json` cùng ảnh chụp toàn trang `results/issue_19_dashboard.png` (giữ nguyên `results/issue_14_serving.json`). Các bảng chi tiết cấp kho lưu trữ đều nhóm theo `(event_date, repo_id)` để tránh đếm trùng người đóng góp theo ngày khi xem nhiều ngày.

Why: Tách đặc tả khai báo (`serving_spec.py`) và bộ SQL (`queries.sql`) ra khỏi logic gọi API (`bootstrap.py`) giúp kiểm thử đơn vị toàn diện ở chế độ offline (`tests/test_serving.py`), đảm bảo cùng một đặc tả được dùng cả khi kiểm chứng Trino lẫn khi tạo dashboard Superset, và chạy lại `make serve` nhiều lần không làm trùng lặp hay đổi ID tài nguyên.

Rejected: Tạo biểu đồ hoặc chỉnh sửa dashboard thủ công trên giao diện Superset rồi export file tĩnh (khó đồng bộ schema khi Gold thay đổi và dễ sai lệch khi dựng lại cluster từ đầu); dùng truy vấn SQL viết cứng rải rác trong Python hoặc thêm nhánh `relative_growth IS NOT NULL` làm rỗng biểu đồ tăng trưởng khi chạy dữ liệu 1 giờ.

## D-024 — So sánh bố cục phân vùng A/B (`days(created_at)` vs `(days(created_at), event_type)`) và chiến lược compaction (#22) (2026-12-08)
Decision: Giữ nguyên bố cục phân vùng `PARTITIONED BY (days(created_at))` cho bảng tổng `bronze.events` và `silver.events` trong môi trường production, kết hợp chạy Iceberg binpack compaction định kỳ (`CALL gh_ecosystem.system.rewrite_data_files(..., strategy => 'binpack', options => map('min-input-files', '2', 'target-file-size-bytes', '134217728'))`) sau các đợt ghi song song/nhiều giờ; không thêm `event_type` vào khóa phân vùng của `silver.events`. Toàn bộ phép đo được triển khai qua `make exp EXP=EXP-022` (`src/gh_ecosystem/partition_experiment.py`, `jobs/run_exp_022.py`) và ghi vào `results/experiments.csv` (bằng chứng chi tiết tại `results/issue_22_partition_ab.json` và `results/issue_22_partition_ab_cluster.json`).
Why: Trên cùng tập nguồn `gh_ecosystem.silver.events` (`468,585` sự kiện, 2 ngày UTC `2024-01-01..2024-01-02`, 15 loại sự kiện), phép đo thực tế tách bạch rõ lợi ích cắt tỉa (pruning) và chi phí tệp nhỏ/lệch phân vùng (small-file & skew). Để mô phỏng minh bạch các đợt ghi song song/nhiều batch không shuffle trước khi nén, cả hai bảng thử nghiệm trong `EXP-022` đều cấu hình `'write.distribution-mode'='none'` kết hợp `repartition(write_tasks)` (`write_tasks=4` trên local, `write_tasks=32` trên cluster, khác với chế độ mặc định của `silver.events`); kết luận cốt lõi sau compaction (`30` tệp, `63.3%` tệp nhỏ vĩnh viễn, `skew=7.77x`) vẫn đúng độc lập với chế độ ghi ban đầu:
- **Rủi ro tệp nhỏ và lệch tải khi ghi song song (`config/contract-cluster.example.yml`, `write_tasks=32`)**: `day_raw` tạo `64` tệp (`avg=2.37 MiB`, `0` tệp `< 1 MiB`, `skew=1.40x`), trong khi `day_type_raw` bùng nổ thành `958` tệp (`avg=0.14 MiB`, `930/958 = 97.1%` tệp nhỏ xuống tới `3.0 KiB`, `skew=7.44x`), khiến truy vấn toàn ngày `q_day_all` chậm **4.16×** (`7.389s` trên `480` tệp so với `1.777s` trên `32` tệp).
- **Hiệu quả và giới hạn của compaction (`target=128 MiB`)**: Compaction gom `day` từ `64 → 2` tệp (`11.610s`, `avg=74.79 MiB`, `0%` tệp nhỏ, giảm `q_day_all` từ `1.777s → 0.591s` và `q_day_selective_type` từ `1.584s → 0.247s`), và gom `day_type` từ `958 → 30` tệp (`19.830s`, giảm `q_day_all` từ `7.389s → 0.543s`). Tuy nhiên ngay cả sau khi nén hoàn toàn, `day_type_compacted` vẫn giữ gấp **15×** số tệp (`30` vs `2`), `19/30` (`63.3%`) tệp vẫn mắc kẹt vĩnh viễn dưới `1 MiB` (nhỏ nhất `8.0 KiB`) và độ lệch phân vùng giữ ở mức `7.77x` (vì compaction không thể gộp xuyên ranh giới partition). Trên local (`config/local.yml`, `write_tasks=4`), `day_compacted` (`1` tệp/ngày) chạy `q_day_all` nhanh hơn `day_type_compacted` (`0.309s` vs `0.361s` trên `15` tệp).
- **Tách bạch lợi ích pruning**: Với truy vấn chọn lọc một loại hiếm (`q_day_selective_type`, `ForkEvent`, `1,520` sự kiện), `day_type_compacted` chỉ quét `0.61 MiB` (`1` tệp) thay vì `105.13 MiB` trên `day_compacted` (`0.214s` vs `0.247s` trên cluster; `0.103s` vs `0.152s` trên local); nhưng với loại chiếm đa số (`q_day_dominant_type`, `PushEvent`, `211,021` sự kiện), mức giảm quét thu hẹp đáng kể (`28.33 MiB` vs `105.13 MiB`). Trong kiến trúc hiện tại, các truy vấn lọc theo loại sự kiện đã được phục vụ trực tiếp qua các bảng Silver theo loại (D-018) và Gold tổng hợp sẵn (D-017/D-020/D-022), nên `silver.events` giữ phân vùng theo ngày để tối ưu chi phí metadata, kích thước tệp và cân bằng tải khi scale lên 30 ngày (~116M sự kiện).
Rejected: Phân vùng `silver.events` theo `(days(created_at), event_type)` (nhân `15×` số partition, `63.3%` tệp nhỏ vĩnh viễn ngay cả sau compaction và `skew=7.77x`); bỏ qua compaction sau các đợt ghi nhiều task song song.

## D-025 — Kiểm thử tiêm lỗi worker và phục hồi bất biến qua make fault (#24) (2026-12-08)
Decision: Triển khai và vận hành quy trình tiêm lỗi worker thật trên cụm k3d (`spark://spark-master:7077`) qua `make fault` (`src/gh_ecosystem/fault.py`, kiểm thử đơn vị tại `tests/test_fault.py`). Khi thực thi `make fault CONFIG=config/contract-cluster.example.yml`, điều phối viên nộp Spark driver Job `gold` (`fault-gold-c41fb912`), theo dõi log driver để phát hiện trạng thái thực thi chủ động rồi xóa trực tiếp pod `spark-worker` (`kubectl delete pod spark-worker-64fb5b85c-lgv56 --wait=false`). Sau khi job hoàn tất, hệ thống kiểm chứng cả 8 bảng Gold qua Trino (`spark_submit.verify_trino`), chạy lại toàn bộ job `gold` sạch (`gold-8f75220b00`) và đối chiếu toàn bộ số dòng lẫn tổng sự kiện qua Trino để khẳng định tính bất biến (`idempotent=True`), đồng thời ghi 9 dòng `EXP-024` (chỉ nối thêm) vào `results/experiments.csv` và bằng chứng chi tiết tại `results/issue_24_fault.json`.
Why: Phép chạy thực tế trên cụm k3d (`run_id=94fe1d01-3f18-410e-905e-b99f45af089b`, nguồn `gh_ecosystem.silver.events`, `153,619` sự kiện) chứng minh cơ chế tự phục hồi đầu-cuối: Spark driver phát hiện mất worker và executor (`worker lost: 10.42.0.21:35279 got disassociated`) sau `detection_seconds = 2.592218967001827` giây; Deployment Kubernetes khởi tạo pod thay thế `spark-worker-64fb5b85c-cwvww` đạt trạng thái `Ready` sau `worker_ready_seconds = 18.844529202000558` giây và đăng ký lại executor mới (`executor 3`) với `spark-master`; Spark Standalone scheduler tự động lập lịch lại toàn bộ task bị gián đoạn để hoàn tất ghi đè Iceberg atomic sau `recovery_seconds = 129.0348365500031` giây (`total_wall_seconds = 135.67992195700208` giây so với lần chạy lại sạch `rerun_wall_seconds = 109.67529026099874` giây). Kiểm chứng Trino sau phục hồi và sau lần chạy lại xác nhận kết quả khớp tuyệt đối trên cả `gold_table_count = 8` bảng (`gold_event_count = 153619` sự kiện, `gold_metric_row_count = 15` dòng ở `gold.event_volume_daily`, `idempotent = 1`), không mất hay trùng lặp dữ liệu.
Rejected: Mô phỏng lỗi bằng cách ngủ/kill trong tiến trình Python local (`local[*]`) không đụng worker thật; chỉ kiểm tra exit code mà không đối chiếu số dòng/tổng sự kiện qua Trino và chạy lại kiểm tra idempotency.

## D-026 — Thí nghiệm mở rộng quy mô 10M → 50M → 100M+ sự kiện, tối ưu Silver 100M+ và phân tích Spark execution plan (#23) (2026-12-10)
Decision: Triển khai phép đo mở rộng quy mô `make exp EXP=EXP-023` (`src/gh_ecosystem/scale_experiment.py`, `jobs/run_exp_023.py`, cấu hình cụm mẫu `config/exp-023-cluster.example.yml`, đăng ký trong `src/gh_ecosystem/experiments.py` và `src/gh_ecosystem/spark_submit.py`) chạy cùng một truy vấn phân tích tổng hợp đại diện (`daily_repo_activity_and_contributor_hhi_top50`: gom nhóm 2 chặng `(event_date, repo_id, actor_id)` → `(event_date, repo_id)` tính số sự kiện, số người đóng góp duy nhất, `PushEvent`/`PullRequestEvent`, `top_contributor_share`, chỉ số HHI và `TakeOrderedAndProject(limit=50)`) ở 3 lát cắt ngày UTC liên tiếp đạt `>= 10M`, `>= 50M` và `>= 100M+` sự kiện mà không thay đổi code (bỏ qua mọi mốc chưa đạt đủ ngưỡng, không gán nhãn sai lát cắt nhỏ). Đồng thời tối ưu `src/gh_ecosystem/silver/driver.py` để `make silver` chạy hoàn chỉnh ở mốc 102.6M+ sự kiện (khử trùng lặp 2 nhánh không hash/shuffle 99.9%+ dòng duy nhất, validate 1-pass + trích xuất 11 bảng typed bằng Spark SQL `from_json` native thay vì Python RDD, ghi streaming từng bảng bỏ giữ `DISK_ONLY` đồng thời, và cho phép các sự kiện GH Archive thật bị ẩn có `payload = '{}'` như `IssueCommentEvent event_id=34634096758` nhận `NULL` ở cột payload của bảng typed qua `ALTER TABLE ... DROP NOT NULL`). Toàn bộ số đo thực được nối vào `results/experiments.csv` (lượt chuẩn trên `gh_ecosystem.silver.events`: `run_id=3d60e4a1-3408-4485-b79f-1dbc42c56c05`, `recorded_at=2026-12-10T19:48:28.833772Z`, 60 dòng khớp 1-1 với `results/issue_23_scale_cluster.json`; và lượt baseline tài nguyên thấp trước tối ưu trên `gh_ecosystem.bronze.events`: `run_id=bfefdb10-b46c-4fcc-aab6-b991f6921de9`).
Why:
- **Pipeline toàn phần 102.6M+ sự kiện (`2024-01-01..2024-01-22`, 22 ngày, 528 giờ):** Sau tối ưu `silver/driver.py`, toàn bộ `bronze → silver → gold` chạy thành công trên cụm `k3d-gh` (2 `spark-worker`, mỗi pod `2` cores / `2g` RAM, `executor_memory=1536m`, `driver_memory=1g`, `shuffle_partitions=128`): `bronze.events = 102,592,512` → `silver.events = 102,592,407` (`105` bản ghi trùng đã khử, `0` xung đột, `67,841,930` `PushEvent`, đủ 11 bảng typed khớp Trino, `run_id=d0742e25-78a0-4e21-a2c2-7719026362c2`) → 8 bảng `gold` (`102,592,407` sự kiện, `330` dòng `gold.event_volume_daily`, khớp Trino, `run_id=cb886e31-1743-4a9f-b659-9c9a5ee7a817`).
- **Số liệu thực đo chuẩn trên `gh_ecosystem.silver.events` (`run_id=3d60e4a1-3408-4485-b79f-1dbc42c56c05`, 2 workers / 4 cores, `executor_memory=1536m`):**
  - `scale_10m` (`2024-01-01..2024-01-03`, 3 ngày, `12,998,995` sự kiện): `wall_seconds=8.78s` (`1,480,476` events/s), `files_scanned=32` (`4.02 GB`), `shuffle=121.16 MB`, `memory_spilled=0 B`, `disk_spilled=0 B`, `45` tasks (`p50=457 ms`, `max=2,533 ms`, `skew=5.54x`).
  - `scale_50m` (`2024-01-01..2024-01-12`, 12 ngày, `54,648,153` sự kiện): `wall_seconds=34.35s` (`1,590,792` events/s), `files_scanned=135` (`17.16 GB`), `shuffle=529.57 MB`, `memory_spilled=2.70 GB`, `disk_spilled=0.35 GB`, `145` tasks (`p50=335 ms`, `max=11,289 ms`, `skew=33.70x`).
  - `scale_100m` (`2024-01-01..2024-01-22`, 22 ngày, `102,592,407` sự kiện): `wall_seconds=46.69s` (`2,197,117` events/s), `files_scanned=247` (`31.29 GB`, chỉ đọc `644.5 MB` cột Parquet nhờ cắt `payload`), `shuffle=978.99 MB`, `memory_spilled=4.81 GB`, `disk_spilled=0.65 GB`, `262` tasks (`p50=319 ms`, `max=8,192 ms`, `skew=25.68x`).
- **Chi phí chi phối & kiểm chứng tối ưu bộ nhớ (so với baseline `512m` / 2 cores):** Plan AQE `finalPhysicalPlan()` gồm `BatchScan gh_ecosystem.silver.events` (4 cột nhẹ, đẩy lọc `created_at`) → 2 chặng `Exchange hashpartitioning(..., 128)` + `AQEShuffleRead coalesced` → 4 toán tử `HashAggregate` → `TakeOrderedAndProject(limit=50)`. Khi nâng cụm từ `2 cores / 512m` (`bronze.events`, `run_id=bfefdb10...`, `216.24s`, spill `9.58 GB` — chi phí chi phối là `spill`) lên `4 cores / 1536m` (`silver.events`, `run_id=3d60e4a1...`), thời gian chạy mốc `102.6M` giảm **`4.63×`** (`216.24s → 46.69s`), mốc `13.0M` triệt tiêu hoàn toàn spill (`0 B`), mốc `102.6M` giảm gần một nửa spill (`9.58 GB → 5.46 GB`) và chi phí chi phối dịch chuyển sang **2 chặng wide shuffle (`shuffle`, `978.99 MB` read/write)**.
- **Hành vi mở rộng quy mô (sublinear wall time = superlinear throughput):** Trên `silver.events`, khi lượng sự kiện tăng **`7.89×`** (`13.0M → 102.6M`), thời gian thực thi chỉ tăng **`5.32×`** (`8.78s → 46.69s`), tức thông lượng tăng **`1.48×`** (`1.48M → 2.20M` events/s, phân loại `near_linear_or_superlinear_throughput`), nhờ phân bổ chi phí cố định lập kế hoạch Iceberg/stage và AQE chia hạt mịn hơn (`11` task ở Stage 25, `5` task ở Stage 28 với độ lệch nội bộ chặng thấp `1.28×` và `1.09×`).
Rejected: Ước lượng hay ngoại suy thời gian từ mẫu nhỏ 1–3 giờ; gán nhãn sai lát cắt nhỏ là 10M/50M/100M; chạy trên 1 worker duy nhất; bỏ qua tầng `silver` ở mốc 100M+; hoặc ghi đè `results/experiments.csv` thay vì nối thêm qua `make exp`.

## D-029 — Thu gọn phạm vi AWS và bàn giao cục bộ

Giữ đúng một EC2, k3d/Spark Standalone, hai worker mặc định và đường MinIO hiện có. Giữ Bronze theo ngày và ingest tuần tự; đóng AWS-006/007 với mặc định, bỏ AWS-009 cùng các phụ thuộc chặn. Demo dùng JDBC catalog và warehouse có scope riêng, chia sẻ raw bất biến. Reset chỉ gỡ bảng demo bằng DROP TABLE không PURGE, giữ nguyên tệp S3; đánh đổi là tệp còn lưu đến khi chủ dự án dọn theo scope. Không yêu cầu SQL đồng thời, nhiều generation, ma trận A/B bắt buộc hoặc ngưỡng thời gian demo cứng.

AWS-010 dùng truy vấn tổng hợp hiện có để đo từng cấu hình worker. AWS-011 dùng phục hồi tự nhiên của Spark, xác minh task đang chạy trước khi xóa worker theo UID. Sáu nhóm thí nghiệm học thuật vẫn bắt buộc; tải lớn và bằng chứng phục hồi thật chờ AWS. AWS-013 nghiệm thu cục bộ và ghi rõ phần hoãn lại.

Giữ lịch sử main cục bộ, không tự tạo nhánh hoặc push. Sau AWS-013, chủ dự án tạo và push aws-deployment từ HEAD đã kiểm chứng; EC2 triển khai đúng nhánh và commit đó. Sửa lỗi cloud trên aws-deployment; chỉ merge main sau AWS-014/015 và phê duyệt của chủ dự án. Không thêm repository hay CI/CD.

## D-030 — Phân biệt nghiệm thu cục bộ và bootstrap AWS

Nghiệm thu cục bộ dùng bộ unit test không mạng, cấu hình render offline và fixture Spark nhỏ. Kiểm tra reset JDBC dùng PostgreSQL cùng kho tệp cục bộ để xác nhận DROP không PURGE giữ nguyên tệp; không coi đây là bằng chứng IAM hoặc S3 thật. Các cấu hình pipeline, demo và thí nghiệm phải là tệp đầy đủ vì load_config không merge overlay; ví dụ giữ giá trị chưa biết ở null để chặn chạy nhầm.

Kiểm toán mã xác nhận make up ở chế độ AWS chỉ render, doctor hiện dành cho local. Bootstrap host/cụm/dịch vụ, gắn PV/PVC EBS, Secrets/catalog và IAM theo scope còn thiếu; phải hoàn thiện, review trên aws-deployment trong AWS-014 trước khi chi tiền. Template hiện dùng một bucket với các prefix raw/main/demo và host role; không suy diễn rằng đã có quyền reader/writer riêng hay raw bất biến ở cấp policy. Chỉ thực hiện cloud sau phê duyệt của chủ dự án.

## D-031 — Bootstrap AWS tối thiểu, kiểm chứng offline trước khi cấp tài nguyên

AWS-014 bổ sung các target Make render host installer, policy IAM, yêu cầu Secret và manifest dịch vụ; apply chỉ chạy trên EC2 với đúng nhánh, commit và UUID filesystem. Giữ PV/PVC state theo Retain, PostgreSQL catalog riêng, hai worker main và pool demo tắt mặc định, Trino đọc hai catalog và Superset lưu state. Không format hay chọn EBS theo dung lượng; chủ dự án xác minh volume mới và chuẩn bị filesystem theo phê duyệt riêng.

Secret thật chỉ nằm trong tệp private hoặc Kubernetes; các template công khai chứa null. Trino nhận session base riêng chỉ assume reader role, không nhận quyền host/writer và không fallback IMDS. Policy chỉ được sinh offline, quyền thật và cloud smoke chưa kiểm chứng. Theo chỉ dẫn giới hạn quota mới, chỉ chạy test bị ảnh hưởng và tự review một lượt; AWS-014 giữ trạng thái hoàn thành một phần đến khi nghiệm thu cloud. Không gọi AWS, cấp tài nguyên, push hay merge trong bước này.

## D-032 — Hoàn thiện AWS-014 theo môi trường Sydney

Sydney là vùng triển khai đã được chủ dự án duyệt; không chuyển tài nguyên về Singapore. Đồng bộ định nghĩa bucket/endpoint policy và phạm vi budget theo cấu hình đã báo cáo, nhưng chỉ áp dụng sau review drift/change set riêng. Email budget được phép bỏ trống: vẫn giữ budget, không tạo email notification và không coi budget là giới hạn chi tiêu cứng.

Giữ image theo repository digest bất biến, ưu tiên bản local đã xác minh và kiểm tra lại trên từng node sau import; không đổi sang tag hoặc image ID. Checkout chạy root phải thuộc root và không cho group/world ghi. Mount EBS theo UUID trước khi khởi động runtime; không tự di chuyển hay xóa dữ liệu cũ. Backfill chạy batch giới hạn với checkpoint, kiểm tra TTL trước mỗi batch và từng Spark job; refresh credentials và rollout là thao tác riêng của chủ dự án. AWS-014 tiếp tục hoàn thành một phần đến khi kiểm chứng runtime cloud thành công; AWS-015 dành cho pilot.

## D-033 — Đóng băng đường thực thi AWS-014

Chặn fallback credentials ở mọi đường raw AWS; dùng session ingest tạm thời có expiry rõ ràng, không đọc profile mặc định hay metadata. Runner root-owned được ghim commit và cấu hình, SSM document không nhận lệnh hoặc credentials tùy ý. Owner cấp session workload và mã hóa bundle bằng OpenSSL CMS trước khi tải lên đúng một key trong bucket hiện có; host chỉ cần đọc ciphertext tại key đó, khóa giải mã giữ root-only. Không đưa plaintext credentials vào tham số SSM hoặc log.

Polling cần GetCommandInvocation với resource wildcard giới hạn vùng; không cấp quyền liệt kê command. Ghi rõ giới hạn IAM này cho owner, không giả định đã khóa đọc kết quả theo instance. Script chỉ xuất phase/status đã định nghĩa. Đóng băng kiến trúc sau kiểm thử liên quan; bước kế tiếp là dựng Kubernetes và smoke một giờ khi có phê duyệt cùng credentials, chỉ mở lại vấn đề bảo mật nếu gặp blocker runtime hoặc lỗ hổng nghiêm trọng. AWS-014 vẫn hoàn thành một phần đến khi kiểm chứng cloud thành công.


## D-034 — Phiên AWS tự gia hạn và checkpoint theo stage

Giữ luồng session tường minh của D-033 cho bootstrap ngắn và rollback. Chế độ `rotating-profile` dùng IAM role đã ghim của EC2 để gia hạn bốn phiên workload hiện có. Spark và Trino đọc phiên qua profile riêng được mount theo namespace. Ingest đọc profile chỉ root truy cập trên host. Việc gia hạn cập nhật các Secret riêng của profile, giữ mật khẩu ứng dụng trong Secret hiện có. Nghiệm thu cloud phải kiểm tra ứng dụng đang chạy vượt thời điểm hết hạn của phiên ban đầu.

`make backfill` chốt checkpoint sau khi mỗi batch Bronze qua đối chiếu Trino, rồi chạy Silver và Gold khi đã đủ phạm vi. `make aws-cache` đối chiếu UUID scratch và checksum khi sao chép cache. Phép đo capacity dùng một archive UTC trong warehouse demo và một Iceberg snapshot cố định.

## D-035 — Mở dashboard qua cổng loopback

Dùng `make dashboard` cho laptop. Cụm k3d cục bộ chuyển tiếp thẳng qua kubectl. Với AWS, laptop mở tunnel Session Manager và `make dashboard-host` trên EC2 quản lý tiến trình kubectl bằng unit systemd tạm, tự khởi động lại khi kết nối tới pod bị ngắt. Unit chỉ lắng nghe loopback và cần khởi động lại sau reboot.


## D-036  Chờ executor thay thế trong demo lỗi worker

Demo fault dùng cùng truy vấn và snapshot với baseline. Sau khi truy vấn hoàn thành, chỉ nhánh có gây lỗi chờ đủ executor đăng ký lại, trong giới hạn timeout của job đã cấu hình. Thời gian chờ không cộng vào thời gian query collect; thời gian phục hồi đầu-cuối vẫn bao gồm việc worker thay thế đăng ký với Spark Master. Benchmark thông thường tiếp tục kiểm tra placement ngay lập tức.

Giữ nguyên đối soát digest, bằng chứng executor bị mất, task được chạy lại và UID worker thay thế. Nếu driver thất bại, lưu trạng thái Job và phần cuối log vào evidence trước khi xóa đúng Job do harness tạo. Không ghi lần thất bại thành phép đo thành công.
