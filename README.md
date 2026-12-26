# Rikkei DevOps — Module 05 · Session 17 · Exercise 04

## Logging Backpressure — AsyncAppender, Queue Management và phân tích log thất lạc

Repo là phòng thí nghiệm Java 21 / Spring Boot 3.5.16 / Logback / encoder 8.1 với receiver TCP chậm cục bộ và Elastic Stack 7.17.0 tách biệt. Chỉ dùng log tổng hợp giới hạn; không gửi traffic production/customer data.

> **Hiệu chỉnh kỹ thuật trọng yếu:** `LogstashTcpSocketAppender` của encoder 8.1 đã asynchronous: LMAX Disruptor ring mặc định 8,192, writer thread riêng và `appendTimeout=0` mặc định bỏ event khi đầy. AsyncAppender bên ngoài vẫn được cấu hình vì bài yêu cầu, nhưng là lớp buffer thứ hai, không phải điều kiện để TCP I/O chạy nền.

## Artefact chính

- [Final AsyncAppender XML](application/src/main/resources/logback-spring.xml)
- [Legacy fragment nguyên bản](docs/legacy/logback-spring.xml)
- [Baseline executable, native TCP](docs/legacy/logback-baseline.xml)
- [Controlled blocking experiment](docs/experiments/logback-blocking.xml)
- [Phân tích backpressure](docs/logging-backpressure-analysis.md)
- [Kiến trúc/giải thích queue](docs/async-appender-architecture.md)
- [Ghi chú tài liệu/source](docs/research-notes.md)
- [Báo cáo hiệu năng và delivery](docs/performance-and-delivery-report.md)
- [Kết quả xác minh](docs/verification-results.md)
- [14 screenshot assignment](homework/session_17/exercise_04/)

### Kết quả đo thật

| Cấu hình | Handler 1,600 events (ms) | Unique/attempt |
|---|---:|---:|
| Native TCP (đã async) | 32.458 | 1600/1600 |
| Controlled blocking 64/64 | 4073.849 | 1599/1600 |
| Required AsyncAppender | 25.120 | 1600/1600 |

Saturation 64/64: 112/600 unique, 488 missing ở deadline, 461 inner rejections xác nhận, 27 missing chưa có direct outer-drop counter; duplicates=0. Within-capacity 40/40 và real Logstash → Elasticsearch 40/40. Sáu request/policy bổ sung: p50 handler native **13.751 ms**, blocking **1036.107 ms**, wrapper **14.890 ms**; mỗi policy nhận 4,800/4,800. Wrapper không cải thiện latency so với native ở mẫu này. [Đầy đủ số đo, health, distributions, giới hạn](docs/performance-and-delivery-report.md).

## Hành vi chính

Final XML tham chiếu `LOGSTASH` chỉ thông qua `ASYNC_LOGSTASH`; console WARN+ được giữ lại, JSON có `app_name=order-service`, `env=production`, timestamp/level/message và MDC `run_id`, `event_id`, `request_id`, `instance_id`. Final chọn `queueSize=8192`, `discardingThreshold=0`, `neverBlock=true`, `maxFlushTime=15000 ms`, `includeCallerData=false`, inner ring 8192, `appendTimeout=0 milliseconds`, TCP appender grace 15 giây. Đây là lab tuning, không phải sizing phổ quát.

Probe HTTP chỉ bật với profile `lab`, chỉ bind loopback, giới hạn 24k/request, 32k/JVM, payload tối đa 8 KiB và concurrency hai request. Endpoint nhẹ `/health`; workload `POST /api/logs/burst?run_id=demo&count=100&payloadBytes=256`.

## Reproduce

```bash
export DOCKER_HOST="unix:///run/user/$(id -u)/docker.sock" # rootless Tumbleweed, nếu dùng
mvn -B -f application/pom.xml clean verify
./scripts/verify-async-logging.sh --events 600 --payload 4096 --drain-seconds 5
```

Script build app, `docker compose -p rikkei-ss17-bai04 up -d --wait`, chạy slow TCP server loopback 15104, cấu hình A/B/C, kiểm tra latency/queue/ID, bounded shutdown, within-capacity receiver check, rồi chạy riêng final XML → Logstash 15004 → Elasticsearch 19204. Control port 15114 chỉ loopback. Logstash API 19604 loopback. Dữ liệu Elasticsearch/Logstash ở volume `rikkei-ss17-bai04-*`. Script không chạy global Docker cleanup.

Cuối script còn gọi `scripts/supplement-latency-distributions.py` để đo 6 request/policy và `scripts/check-evidence.py` để kiểm tra điều kiện thật. Chụp evidence bằng `python3 scripts/capture-screenshots.py`, rồi `python3 scripts/check-evidence.py --screenshots`. Resource investigation: user cgroup chỉ delegate `pids`; Compose kernel cap `pids.max=256` được xác minh cho 2 containers. CPU/memory kernel quota không có. Guard đo MemAvailable/process RSS/CPU theo chu kỳ với ngưỡng trip; nó không phải kernel enforcement. Evidence phân biệt rõ các cơ chế này.

Dừng lab (không xóa volume): `docker compose -p rikkei-ss17-bai04 stop -t 30`. Không `down -v`/prune. Các assignment trước chỉ đọc committed blobs với SHA nguồn ở [source-provenance.json](docs/evidence/source-provenance.json), không sửa working tree của chúng.

Tham số workload script được chặn: 100–8,000 bão hoà event, 256–8,192 byte, drain deadline cấu hình 1–12 giây (ngoài ra bộ tương quan chờ tối đa 30 giây). Benchmark 10,000 event/s chỉ mang tính tình huống; không phát workload này trên máy.

## Kết luận vận hành

Bounded nonblocking queues thiên về latency nhưng drop được phép khi đầy. Một log call return không chứng minh event được receiver đọc, Logstash nhận hoặc Elasticsearch index. Nếu cần durability/replay, cân nhắc rolling local file **cùng** agent có disk queue/retry, persistent queue Logstash và monitoring/scaling; TCP input không ACK nên PQ không thể phục hồi event bị ứng dụng loại bỏ/chưa nhận.

Xem số đo và giới hạn thực nghiệm ở báo cáo; không suy rộng thông lượng/sizing production từ loopback workstation.
