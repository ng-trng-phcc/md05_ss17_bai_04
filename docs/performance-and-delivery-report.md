# Báo cáo hiệu năng và mức độ giao log

Kết quả định lượng chuẩn cuối được sinh bởi `scripts/benchmark-logging-backpressure.py` và lưu ở `docs/evidence/`. Tài liệu này không dùng số của lượt chạy nháp; chỉ tóm tắt lại JSON được ghi ngay sau lượt cuối.

## Ba cấu hình

A. `docs/legacy/logback-baseline.xml`: native TCP appender, không outer AsyncAppender; ring 8,192 mặc định.
B. `docs/experiments/logback-blocking.xml`: outer queue 64, `neverBlock=false`; inner ring 64 và finite `appendTimeout=3 seconds`, cố ý tạo blocking test, không phải mặc định baseline.
C. `application/src/main/resources/logback-spring.xml`: outer nonblocking wrapper, `discardingThreshold=0`, ring inner 8,192 bình thường; bài chạy thêm 64/64 để tạo saturation hữu hạn.

## Số đo chính — lượt chuẩn đã thực thi

Mỗi workload A/B/C: 1,600 genuine SLF4J events, payload 8,192 byte/event, một producer, receiver loopback pause-read 4 giây. HTTP round-trip gồm cả process `curl`/HTTP overhead; handler time là đo trong controller. Log-call duration chỉ cộng thời gian SLF4J call, khác end-to-end request.

| Cấu hình | Handler ms | Tổng logging-call ms | HTTP round-trip ms | Unique/attempt | Missing | Duplicates |
|---|---:|---:|---:|---:|---:|---:|
| A native TCP (8192 ring) | 32.458 | 26.513 | from JSON | 1600/1600 | 0 | 0 |
| B blocking (64 outer + 64 ring) | 4073.849 | 4069.169 | from JSON | 1599/1600 | 1 | 0 |
| C required wrapper (8192 + 8192) | 25.120 | 20.548 | from JSON | 1600/1600 | 0 | 0 |
| Saturation C test override (64 + 64), 600 events | 18.150 | 14.285 | from JSON | 112/600 | 488 | 0 |
| Within-capacity C, 40 events × 256 bytes | 2.530 | 1.953 | from JSON | 40/40 | 0 | 0 |

B snapshot trong pause: outer=64, queued=64, remaining=0, neverBlock=false; attempted tại snapshot=432 và writer sent=299. Chọn blocking outer + inner `appendTimeout=3 seconds` gây chờ tới khi receiver đọc lại; không phải tính chất “TCP đồng bộ nguyên bản”. Final listener B ghi 1 inner append rejection, giải thích 1 missing ở deadline, dù đang dùng queue blocking bên ngoài.

Saturation: delivery ratio **112/600 = 18.6667%**, missing ratio **488/600 = 81.3333%**. Listener xác nhận **461 inner append rejections**; **27 missing còn lại không có drop-counter trực tiếp của outer**. Không đổi 27 thành số drop khẳng định: stock AsyncAppender không expose direct offer-failure counter, inner pending chính xác cũng không expose; reconciliation ghi `unaccounted_missing_beyond_confirmed_inner_rejections=27`. Đây là nonblocking overload test được phép mất event, không phải zero-loss claim.

Các run A/C baseline có cùng ring mặc định; wrapper không chứng minh hiệu năng tốt hơn native TCP: trong lượt này C chậm hơn A. Khác biệt thấp cần nhiều repetition/CPU profiling mới có thể khái quát.

## Phân phối latency — 6 request cho mỗi policy

Mỗi request: 800 events × 8 KiB, producer concurrency=1, receiver ngừng đọc 1 giây trước burst, bounded drain trước lượt kế tiếp. Nguồn: [policy-latency-distributions.json](evidence/policy-latency-distributions.json). A/B/C đều 4,800/4,800, missing=0, duplicates=0. Percentile nearest-rank trên **6 sample**, p95 chính là max trong sample nhỏ này, không đại diện production tail.

| Policy | Handler min ms | Handler p50 ms | Handler p95/max ms |
|---|---:|---:|---:|
| A-native | 6.734 | 13.751 | 20.552 |
| B-blocking | 972.557 | 1036.107 | 1046.647 |
| C-wrapper | 7.452 | 14.890 | 20.772 |

C không nhanh hơn A ở các sample này. B gần 1 giây do selected queue-full wait policy, không vì TCP luôn block producer.

## Responsiveness, buffering, shutdown và real ingestion

- C final default capacities có preload 1,600 × 8KiB rồi **6 request burst riêng** (20 event × 256 byte/request) ngay trong khoảng receiver pause. HTTP round-trip p50 **67.718 ms**, p95/max **76.224 ms**, min **63.142 ms**. Tất cả 1,720/1,720 IDs được nhận, missing/duplicates=0.
- Health trong default final pause: **11/11**, p95 **3.806 ms**. B: 16/16, p95 **4.306 ms**; small-queue saturation C: 16/16, p95 **4.552 ms**. Health khác endpoint burst, không tự chứng minh mọi app request bị cô lập tuyệt đối.
- Trước resume receiver thật sự dừng đọc TCP; sau resume + shutdown A/C receiver có đủ toàn bộ 1,600 IDs. Public API không expose occupancy chính xác; ID accounting + listener callbacks và pause/resume thể hiện backlog drain.
- Các JVM chỉ được quiesce rồi SIGTERM theo PID riêng; callback `LAB_FINAL_COUNTERS` lưu counters sau inner stop. Lượt chính: shutdown native 264.505 ms, B 63.728 ms, C 164.300 ms, saturation 64.162 ms, within-capacity 64.032 ms; không forced kill, deadline 18 giây. Mã thoát 143 là SIGTERM bình thường của JVM/Spring, không crash hay chứng minh lossless.
- Real final app → TCP `127.0.0.1:15004` → Logstash input 5000 `json_lines` → Elasticsearch: **40/40 IDs**, metadata/JSON valid, no duplicates, dynamic index **order-service-2026.12.26**. Fresh Logstash startup logs confirm TCP listener and pipeline, with Monitoring API snapshot available. UTC timestamp 26-12 dù workstation ở UTC+7 ngày 27-12; index dùng event UTC, không phải gán tay ngày screenshot.
- Không pause Logstash container thực trong bài; congestion reproduction là receiver test. Real Logstash chỉ được xác minh ingestion bình thường. Không claim real downstream congestion của Elastic đã được tái hiện.

## Throughput và giới hạn môi trường

Không thực hiện target 10,000 EPS trên workstation dùng chung. `receiver_active_eps` là tốc độ nhận/drain của receiver, khác producer rate cố định và có thể chứa pause interval; không dùng nó để claim 10k/s production. Native baseline attempted producer rate tính 1,600 / 0.032458 ≈ 49k events/s ngắn trong handler cũng **không** là sustained indexed throughput hay rate-controlled benchmark. Các giá trị chính xác bytes/timestamps/EPS nằm trong JSON.

Docker rootless có cgroup v2 nhưng user slice chỉ delegated `pids`; Docker cảnh báo thiếu CPU/memory quota. Base Compose đặt pids_limit=256 và kiểm chứng `pids.max`=256 cho cả hai containers. CPU/memory cgroup quota không khả dụng. Workload dùng Java heaps 384 MiB/service, direct-memory 128 MiB, ActiveProcessorCount=2, app heap tối đa 320 MiB; `scripts/resource-guard.py` còn đo MemAvailable, process-tree RSS/CPU và runtime. Không claim kernel hard quota. `docker stats` memory=0B/0B không là RSS bằng 0; resource evidence có host memory/process-tree measurements. Dữ liệu volume riêng, port loopback, không tác động hạ tầng khác.

Continuation đã bổ sung guard đo RSS/`MemAvailable` và dừng đúng các tiến trình/container lab nếu vượt ngưỡng. Guard được gọi xấp xỉ mỗi giây, tripping thresholds 3 GiB free host, 3 GiB assignment process-tree RSS, 6 CPU cores sample và 420 s runtime. Đây không phải throttle/hard enforcement kernel; ghi rõ trong `resource-guard-results.json`, `container-limit-verification.json` và `container-pids-verification.json`.

Trong congestion run receiver ngưng đọc socket trước `recv()` 4 giây, sau đó resume; workloads A/B/C so cùng 1,600 events, payload 8 KiB, một producer và cùng receiver. Thứ tự sequential, do đó CPU/cache/GC/warm-up vẫn là limitation. Health được poll trong B và C. Receiver không phải Logstash.

## Đọc số liệu

Xem các artefact JSON cho request/logging-call durations, outer queue occupancy/capacity, listener callback counts, unique IDs, duplicate IDs, missing IDs, receiver mode/bytes/throughput, shutdown timing, node stats và Elasticsearch search. `missing` tại drain deadline nghĩa là chưa được nhận trong khoảng quan sát; không tự động chứng minh permanent loss. Drop xác nhận phải nêu source riêng (encoder `eventAppendFailed` hoặc status warning “Dropped … ring buffer at max capacity”). Outer queue metric được lấy qua `AsyncAppender`; encoder 8.1 không expose public ring occupancy.

Blocking policy có thể delay producer chỉ khi **outer queue full**; thêm `neverBlock=false` không đồng nghĩa mọi call bị chậm. Native encoder cũng chỉ block khi inner ring full với appendTimeout dương/âm. Công thức so sánh không gán latency chậm cho TCP một cách chung chung.

## Dung lượng tình huống 10k/s (lý thuyết)

```text
max(0, producer rate - consumer rate) × burst seconds
=(10,000 - 6,000) × 5 = 20,000 events backlog
```

Đây là phép tính lý thuyết, không phải workstation benchmark. Planning còn cần kích thước event trung bình/tệ nhất, heap/object overhead, **cả hai queue**, burst duration, drain/shutdown, loss/latency SLO và heap trống. Không queue finite nào hấp thụ mọi sale-period.

## Cải thiện độ bền

Rolling file có ích với disk-full/network outage nhưng không tự phát lại TCP. Agent log shipping phải có cấu hình disk-backed queue/retry, checkpoint/replay và quản trị retention. Logstash `queue.type: persisted`, `queue.max_bytes` (ví dụ 128mb cần disk đủ) bảo vệ event đã được input accepted và queue ghi theo durability/checkpoint; TCP producer không có ACK, nên PQ không khôi phục event application drop/chưa nhận. Theo dõi outer remaining capacity, encoder drop warnings/listener failures, Logstash `queue.events_count`, `queue_push_duration_in_millis`, pipeline flow/worker metrics; giảm log volume, mở rộng ingestion/output hoặc downstream capacity theo phép đo.
