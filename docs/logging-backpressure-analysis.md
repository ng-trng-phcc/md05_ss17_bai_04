# Phân tích backpressure và khả năng mất log

## Chuỗi đầy đủ

```text
Application logging producers
            |
            v
TCP appender internal ring buffer (encoder 8.1; Disruptor, mặc định 8192)
            |
            v
TCP writer thread
            |
            v
Socket / network buffers
            |
            v
Logstash TCP input (json_lines)
            |
            v
Logstash processing queue (memory mặc định; có thể persistent queue)
            |
            v
Elasticsearch bulk indexing
```

Wrapper yêu cầu của bài thêm queue độc lập: producer → Logback `AsyncAppender` queue → appender TCP (inner Disruptor). Hai dung lượng không cộng thành bảo đảm lossless; mỗi hàng đợi có producer/consumer và chính sách riêng.

Nếu Elasticsearch chậm, Logstash pipeline workers/output chậm theo, Logstash queue tăng, input chịu áp lực. TCP receive window và socket write chậm lại; writer TCP bị giữ ở write, ring Disruptor tăng. Nếu có outer wrapper, consumer outer queue cũng chậm khi gọi `LOGSTASH.doAppend`. Khi queue hữu hạn hết chỗ:

- inner `appendTimeout=0`: native appender bỏ event; listener `eventAppendFailed`/status warning là bằng chứng drop tại ranh giới inner.
- outer `neverBlock=true`: producer không đợi khi queue outer đầy; event có thể mất ở outer queue.
- outer `neverBlock=false`: producer chờ slot và request thread có thể bị ảnh hưởng; nếu call tới inner ring bị từ chối thì vẫn mất.
- outer `discardingThreshold=0` chỉ tắt threshold discard ưu tiên thấp; không vô hiệu hóa overflow drop.

```text
Nonblocking producers + finite memory queues + sustained downstream congestion = possible log loss
```

Tăng queue chỉ đẩy thời điểm đầy ra sau, dùng heap nhiều hơn, tăng drain/shutdown và không sửa chênh lệch producer-consumer kéo dài.

## Các mốc không đồng nghĩa

1. **Request latency**: thời gian HTTP handler trả response.
2. **Logging call latency**: thời gian bên trong mỗi SLF4J call, đo tại producer.
3. **Queue insertion**: enqueue thành công vào outer/inner queue; callback `eventAppended` là ranh giới inner.
4. **TCP send**: callback `eventSent` của writer; không phải delivery ACK của peer.
5. **Logstash reception**: event decode từ TCP input; JSON/TCP không có end-to-end acknowledgement về Java app.
6. **Elasticsearch indexing**: document truy vấn được trong index; đây mới là bằng chứng kiểm tra trực tiếp ở bài.
7. **Durable preservation**: cần storage/ack policy cụ thể; TCP socket send hay HTTP 200 từ logging probe không xác nhận độ bền.

Logback API queue capacity/remain cho outer được probe đọc trực tiếp. Public encoder 8.1 không expose ring occupancy, do vậy báo rõ giới hạn; listener và warning được dùng thay vì số đo bịa.

## Chính sách

| Policy | Ảnh hưởng app | Trade-off giao log |
|---|---|---|
| Queue hữu hạn nonblocking | Ưu tiên responsiveness | Có thể bỏ event ở queue full |
| Queue blocking | Backpressure lên caller/request | Có thể tăng latency, giữ thread |
| Durable buffering | Tăng khả năng hồi phục | Cần storage, replay/agent và vận hành |

Logstash PQ có thể bảo vệ event đã được accepted/ghi queue theo checkpoint setting; TCP không có ACK protocol, nên nó không thể khôi phục log bị ứng dụng drop hay chưa tới input. Local rolling file cũng không tự replay TCP. Cần agent (ví dụ Filebeat) có disk queue/retry và thiết kế identity/replay thực sự nếu cần vận chuyển lại.
