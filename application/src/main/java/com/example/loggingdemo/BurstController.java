package com.example.loggingdemo;

import ch.qos.logback.classic.AsyncAppender;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.core.Appender;
import ch.qos.logback.classic.spi.ILoggingEvent;
import java.time.Instant;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** Loopback-only, lab-profile-only probe; <=32,000 events and 8 KiB each per JVM. */
@RestController
@Profile("lab")
public class BurstController {
    private static final Logger LOG = LoggerFactory.getLogger(BurstController.class);
    private final AtomicLong attempted = new AtomicLong();
    private final AtomicLong reserved = new AtomicLong();
    private final Semaphore concurrency = new Semaphore(2);
    private final Set<String> runs = new HashSet<>();
    private volatile boolean accepting = true;

    @PostMapping("/api/logs/burst")
    public Map<String, Object> burst(@RequestParam String run_id,
                                   @RequestParam(defaultValue="100") int count,
                                   @RequestParam(defaultValue="128") int payloadBytes,
                                   @RequestParam(defaultValue="0") int rate) {
        long start = System.nanoTime();
        if (!accepting || !run_id.matches("[A-Za-z0-9-]{1,90}") || count < 1 || count > 24000
                || payloadBytes < 0 || payloadBytes > 8192 || rate < 0 || rate > 10000) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Outside bounded laboratory workload");
        }
        if (!concurrency.tryAcquire()) throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS);
        try {
            synchronized (runs) {
                if (runs.contains(run_id) || reserved.get() + count > 32000)
                    throw new ResponseStatusException(HttpStatus.CONFLICT, "Duplicate run or JVM budget exceeded");
                runs.add(run_id);
                reserved.addAndGet(count);
            }
            String payload = "x".repeat(payloadBytes);
            long callNanos = 0;
            long paceStart = System.nanoTime();
            for (int i = 0; i < count; i++) {
                MDC.put("run_id", run_id);
                MDC.put("event_id", run_id + "-" + i);
                MDC.put("request_id", run_id);
                MDC.put("instance_id", HealthController.INSTANCE);
                long before = System.nanoTime();
                attempted.incrementAndGet();
                LOG.info("BACKPRESSURE_PROBE sequence={} payload={}", i, payload);
                callNanos += System.nanoTime() - before;
                if (rate > 0) {
                    long remaining = paceStart + (i + 1L) * 1_000_000_000L / rate - System.nanoTime();
                    if (remaining > 0) java.util.concurrent.locks.LockSupport.parkNanos(remaining);
                }
            }
            return Map.of("run_id", run_id, "attempted", count, "payload_bytes", payloadBytes,
                    "logging_call_ms", callNanos / 1e6, "handler_ms", (System.nanoTime()-start)/1e6,
                    "instance", HealthController.INSTANCE, "timestamp", Instant.now().toString(),
                    "target_rate", rate);
        } finally {
            MDC.clear();
            concurrency.release();
        }
    }

    @GetMapping("/api/logs/metrics")
    public Map<String, Object> metrics() {
        Map<String, Object> result = new LinkedHashMap<>(DeliveryMetrics.snapshot());
        result.put("attempted", attempted.get());
        result.put("timestamp", Instant.now().toString());
        LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
        Appender<ILoggingEvent> appender = context.getLogger(Logger.ROOT_LOGGER_NAME).getAppender("ASYNC_LOGSTASH");
        if (appender == null) appender = context.getLogger(Logger.ROOT_LOGGER_NAME).getAppender("BLOCKING_ASYNC");
        if (appender instanceof AsyncAppender async) {
            result.put("outer_capacity", async.getQueueSize());
            result.put("outer_queued", async.getNumberOfElementsInQueue());
            result.put("outer_remaining", async.getRemainingCapacity());
            result.put("outer_never_block", async.isNeverBlock());
            result.put("outer_discarding_threshold", async.getDiscardingThreshold());
            if ("BLOCKING_ASYNC".equals(async.getName())) result.put("outer_policy", "blocking when full; controlled comparison only");
        } else result.put("outer_capacity", 0);
        return result;
    }

    @PostMapping("/api/logs/quiesce")
    public Map<String, Object> quiesce() {
        accepting = false;
        return metrics();
    }
}
