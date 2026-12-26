# Ghi chú nghiên cứu và đối chiếu tài liệu

Ngày tra cứu: 27-12-2026. Mã được kiểm thử với Spring Boot 3.5.16, Java 21, Logback 1.5.34, `logstash-logback-encoder` 8.1 và Elastic Stack 7.17.0.

## Hiệu chỉnh giả định của đề

Đề gọi `LogstashTcpSocketAppender` là synchronous. Đây không phải mô tả đúng cho encoder 8.1 được kế thừa. README và source `AsyncDisruptorAppender` / `AbstractLogstashTcpSocketAppender` của tag `logstash-logback-encoder-8.1` xác nhận TCP appender đã đặt event vào LMAX Disruptor RingBuffer; một writer thread riêng lo encode và TCP. Mặc định ring buffer 8,192 phần tử; `appendTimeout` mặc định 0 ms: nếu ring đầy, bỏ event ngay thay vì đợi. Kích thước phải là số dương và lũy thừa của hai. Do đó không có nghĩa mọi lệnh SLF4J trực tiếp thực hiện I/O TCP, và “không có Logback AsyncAppender” không phải chứng minh gọi log là synchronous.

Mã nguồn 8.1 (`AsyncDisruptorAppender#setRingBufferSize`, `setAppendTimeout`, `eventAppendFailed`, `eventAppended`, `stop`) cũng cung cấp listener công khai để đếm append success/failure; `TcpAppenderListener` cung cấp `eventSent`/`eventSendFailure`. API không cung cấp occupancy hiện tại của Disruptor ring. Không suy diễn `accepted - sent` thành occupancy: các callback có thể chạy ở thread/ranh giới khác nhau.

## Hành vi Logback 1.5.34

- `AsyncAppender` dùng `ArrayBlockingQueue`; `queueSize` tính theo số event, mặc định upstream là 256.
- `discardingThreshold=0` tắt proactive threshold drop của DEBUG/INFO/TRACE khi queue thấp dung lượng. Nó không tạo dung lượng và không chặn drop khi queue thật sự đầy cùng `neverBlock=true`.
- `neverBlock=true`: khi queue đầy, producer thử offer và event có thể bị bỏ; không chờ queue.
- `neverBlock=false`: producer chờ chỗ trống ở queue ngoài; sẽ truyền backpressure tới thread logging/request. Đây không phải native mặc định của TCP appender.
- `maxFlushTime` là số millisecond; final chọn 15,000 để giới hạn thời gian join khi dừng AsyncAppender, không phải xác nhận Logstash/Elasticsearch đã ACK. Không dùng 0 vì Logback diễn giải 0 là đợi đến khi flush hết.
- `includeCallerData=false`: caller data không được trích xuất/copy khi event vào queue ngoài; MDC và dữ liệu “rẻ” được copy. Bật caller data có chi phí; appender consumer thread không thể tái dựng caller stack gốc sau đó.

## Encoder 8.1 và thời lượng

Duration dùng cú pháp Logback: `5 seconds`, `1 second`, `0 milliseconds`. `appendTimeout < 0` đợi không thời hạn cho ring có chỗ; `0` bỏ ngay khi full (mặc định); `>0` retry tối đa khoảng thời lượng cấu hình. Laboratory final đặt rõ `0 milliseconds`; blocking comparison dùng 3 seconds hữu hạn. Encoder `shutdownGracePeriod` bounds thời gian ring drain trước `disruptor.halt()`. Source 8.1 `AbstractLogstashTcpSocketAppender.stop()` cũng gọi executor `awaitTermination` với hằng số một phút; đây là giới hạn riêng, không đổi bằng `shutdownGracePeriod`. Tổng thời gian không biến thành cam kết giao bền vững.

## Elastic

`tcp` input coi mỗi dòng là một event; pipeline dùng `json_lines` và Elasticsearch output theo index động `%{[app_name]}-%{+YYYY.MM.dd}`. Logstash Persistent Queue là queue nằm giữa input và filter, có thể lưu event đã được chấp nhận; TCP input không có protocol ACK để đảm bảo rằng event mà sender đã ghi vào socket được Logstash nhận/lưu. PQ không phục hồi event bị drop trước khi tới Logstash, và disk queue đầy vẫn truyền backpressure.

## Nguồn chính thức

1. Encoder 8.1 README và source tag: <https://github.com/logfellow/logstash-logback-encoder/tree/logstash-logback-encoder-8.1> ; <https://github.com/logfellow/logstash-logback-encoder/blob/logstash-logback-encoder-8.1/src/main/java/net/logstash/logback/appender/AsyncDisruptorAppender.java> ; <https://github.com/logfellow/logstash-logback-encoder/blob/logstash-logback-encoder-8.1/src/main/java/net/logstash/logback/appender/listener/TcpAppenderListener.java>.
2. Logback AsyncAppender: <https://logback.qos.ch/manual/appenders-async-sift.html>.
3. Logstash persistent queue: <https://www.elastic.co/guide/en/logstash/current/persistent-queues.html>.
4. Logstash tuning/flow metrics: <https://www.elastic.co/guide/en/logstash/current/tuning-logstash.html>.
5. Logstash TCP input: <https://www.elastic.co/guide/en/logstash/current/plugins-inputs-tcp.html>.

Tài liệu current có thể mô tả tính năng mới không hiện diện 7.17.0 (ví dụ Flow Metrics mới, PQ compression mới); không dùng các setting đó tại đây. Đã đối chiếu thêm [Logstash 7.17 PQ](https://www.elastic.co/guide/en/logstash/7.17/persistent-queues.html), [7.17 tuning](https://www.elastic.co/guide/en/logstash/7.17/tuning-logstash.html), [Logback 1.5.34 AsyncAppenderBase source](https://github.com/qos-ch/logback/blob/v_1.5.34/logback-core/src/main/java/ch/qos/logback/core/AsyncAppenderBase.java). Source excerpts, line numbers và SHA-256 document fetch ở `docs/evidence/version-matched-source-checks.json`. Phiên bản plugin thực tế được lưu ở `docs/evidence/elastic-plugin-versions.txt`.

## Rootless Docker cgroup investigation (continuation)

Actual selected CLI context was `default`, which by itself targets `/var/run/docker.sock` and does not work. The running daemon is separately accessed with `DOCKER_HOST=unix:///run/user/1000/docker.sock`; it reported CgroupDriver=systemd, CgroupVersion=2. Host fs is `cgroup2fs`; host root controller list includes `cpu cpuset io memory pids`. `user@1000.service` has `Delegate=yes`, but its effective `/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/cgroup.controllers` and `cgroup.subtree_control` each contain only `pids`. Docker then warns no memory limit, no CPU CFS quota/period/shares, no cpuset, and no I/O controller support. The base `docker-compose.yml` declares memory/CPU/PID requests; `docker-compose.rootless-bounded.yml` uses Compose `!reset` only for unsupported memory/CPU limits and retains the supported PID cap. The effective rootless config and actual cgroup file are checked. Docker stats reports 0B/0B because no memory accounting/limit support; it is not evidence of no RSS.

`systemctl --user show docker.service` says inactive, with empty control group/drop-ins. `systemctl --user cat docker.service` found no unit file. The live rootlesskit/dockerd PIDs were started from a Kitty scope. No existing `user@*.service` delegation drop-ins were present. Thus enabling controllers at the host user-manager level requires an admin `user@.service` override, daemon-reload and user-session re-login/restart to transfer ownership; it is deliberately not applied because the Docker daemon/user session is shared with other coursework.

Resolution chosen for this run: Option B, strict bounded lab plus `scripts/resource-guard.py`; it samples MemAvailable and the process trees rooted in exact SS17-Bai04 container init PIDs + only receiver/application PIDs registered by this run. Thresholds: host available must stay >=3 GiB, observed assignment RSS <=3 GiB, sustained sampled CPU <=6 cores, wall deadline 420 sec. On threshold breach **or loss of watchdog observation**, it SIGTERMs only registered application/receiver PIDs and runs `docker compose -p rikkei-ss17-bai04 stop` (never global cleanup). Failure to observe expected exact containers after startup aborts. Systemd has delegated `pids` only, and Compose `pids_limit=256` remains in the base file; `verify-container-pids.py` verifies each actual pids.max. CPU and memory limits remain unavailable. This is userspace fail-closed memory/CPU monitoring and can react after a brief spike; it is not kernel CPU/memory enforcement. JVM heaps/direct-memory caps, finite test bounds and this tripwire are supplementary only.

The checked-in `docker-compose.resource-limits.yml` is an opt-in overlay only; it is applied solely if the runtime reports delegated CPU+memory+PIDs and `scripts/verify-container-limits.py` can match `HostConfig` to actual cgroup `memory.max`, `cpu.max`, and `pids.max`. Current run does not apply it.

### Minimal permanent administrator fix (not applied)

If desired, first audit whether `/etc/systemd/system/user@.service.d/delegate.conf` or an equivalent drop-in appeared. If absent, exact scope from Docker’s official guide is:

Path: `/etc/systemd/system/user@.service.d/delegate.conf`

```ini
[Service]
Delegate=cpu cpuset io memory pids
```

Requires administrator approval/credentials. Admin then runs `sudo mkdir -p /etc/systemd/system/user@.service.d`, writes that file, and `sudo systemctl daemon-reload`. It does not retroactively assign controllers to the already active user manager. A new login/user session (the upstream rootless-containers guide recommends re-login or reboot) is required. Do **not** restart `user@1000.service` or rootless Docker while other agents/workloads might be active. After a separately scheduled safe re-login, confirm controller files; start the existing rootless daemon explicitly, verify `docker info`, then run the overlay and cgroup-file verification. Do not reboot automatically.

Rollback after an approved safe maintenance window: remove only `/etc/systemd/system/user@.service.d/delegate.conf`, `sudo systemctl daemon-reload`, and take effect at a later user-session restart. Removing delegation changes resource-limit capability; it does not modify assignment files/volumes. Do not restart any shared service without explicit coordination.
