# Kiến trúc cấu hình AsyncAppender

`application/src/main/resources/logback-spring.xml` là configuration cuối. Root chỉ tham chiếu `CONSOLE` và `ASYNC_LOGSTASH`; root không tham chiếu đồng thời `LOGSTASH`, do vậy không có duplicate TCP delivery. Wrapper tên `ASYNC_LOGSTASH` trỏ một lần tới appender độc lập `LOGSTASH`.

```xml
<appender name="LOGSTASH" class="net.logstash.logback.appender.LogstashTcpSocketAppender">
  <destination>${LOGSTASH_DESTINATION}</destination>
  <ringBufferSize>${RING_SIZE}</ringBufferSize>
  <appendTimeout>0 milliseconds</appendTimeout>
  <shutdownGracePeriod>15 seconds</shutdownGracePeriod>
  <encoder class="net.logstash.logback.encoder.LogstashEncoder">
    <customFields>{"app_name":"${APP_NAME}","env":"production"}</customFields>
  </encoder>
</appender>
<appender name="ASYNC_LOGSTASH" class="ch.qos.logback.classic.AsyncAppender">
  <queueSize>${OUTER_SIZE}</queueSize>
  <discardingThreshold>0</discardingThreshold>
  <neverBlock>true</neverBlock>
  <maxFlushTime>15000</maxFlushTime>
  <includeCallerData>false</includeCallerData>
  <appender-ref ref="LOGSTASH"/>
</appender>
<root level="INFO"><appender-ref ref="CONSOLE"/><appender-ref ref="ASYNC_LOGSTASH"/></root>
```

Mặc định lab final outer=8,192; inner=8,192; giá trị configurable qua `APP_LOGGING_OUTER_SIZE`/`APP_LOGGING_RING_SIZE`. Đây là khởi điểm lab, không khuyến nghị production cho mọi tải. Ring phải là lũy thừa 2. Payload, MDC, exception/caller data và object overhead làm heap thật khác với byte payload. Appender console chỉ WARN+ để giới hạn nhiễu terminal; JSON metadata giống TCP.

## Tham số

- **queueSize**: giới hạn số event outer, không phải byte; RAM phụ thuộc event graph/payload/MDC/throwable.
- **discardingThreshold**: ngưỡng proactive discard TRACE/DEBUG/INFO mặc định khi gần đầy; 0 tắt hành vi đó. Queue full vẫn có overflow.
- **neverBlock**: true nghĩa là producer không chờ chỗ outer queue và có thể mất event; false nghĩa là chờ slot, kéo backpressure tới request thread.
- **ringBufferSize**: inner Disruptor của encoder, cấu trúc khác outer. Version 8.1 bắt buộc power-of-two dương.
- **appendTimeout**: `<0` chờ vô hạn; `0` fail fast/drop; `>0` retry đến hết duration hữu hạn. Final chọn 0 để ưu tiên latency.
- **maxFlushTime**: millisecond; outer stop chờ tối đa 15,000 ms rồi bỏ phần chưa xử lý; không hứa indexing. TCP child có `shutdownGracePeriod` riêng 15 giây.
- **includeCallerData**: default false, caller stack đắt và phải capture đồng bộ trước khi async dispatch; worker thread không đại diện caller.

Application shutdown hook của Spring Boot đóng logging context theo lifecycle; script gửi SIGTERM, đo bounded exit và sau đó đối chiếu receiver/Elasticsearch. Mỗi callback có semantics riêng; `eventSent` chỉ ghi nhận writer send thành công theo appender, không chứng minh Logstash đã index.

Các giới hạn shutdown không phải cộng đơn giản thành một deadline duy nhất: outer `maxFlushTime` bounds worker join, TCP `shutdownGracePeriod` bounds ring draining; source encoder 8.1 còn có executor awaitTermination cố định tối đa một phút. Laboratory script dùng 18 giây process deadline và sẽ ghi forced-kill nếu không thoát. Những run đã ghi đều đóng trong deadline sau resume, không cần kill; không khẳng định bound này áp dụng cho mọi outage. Graceful shutdown không recover event trước đó bị queue reject.
