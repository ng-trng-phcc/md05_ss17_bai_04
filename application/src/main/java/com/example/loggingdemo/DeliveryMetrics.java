package com.example.loggingdemo;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import java.net.Socket;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import net.logstash.logback.appender.listener.TcpAppenderListener;

/** Public encoder 8.1 listener API. Counters concern probe events only, not startup logs. */
public class DeliveryMetrics implements TcpAppenderListener<ILoggingEvent> {
    private static final AtomicLong accepted = new AtomicLong();
    private static final AtomicLong rejected = new AtomicLong();
    private static final AtomicLong sent = new AtomicLong();
    private static final AtomicLong sendFailures = new AtomicLong();

    private static boolean probe(ILoggingEvent event) {
        return event.getMDCPropertyMap().containsKey("event_id");
    }

    @Override public void eventAppended(Appender<ILoggingEvent> appender, ILoggingEvent event, long nanos) {
        if (probe(event)) accepted.incrementAndGet();
    }
    @Override public void eventAppendFailed(Appender<ILoggingEvent> appender, ILoggingEvent event, Throwable reason) {
        if (probe(event)) rejected.incrementAndGet();
    }
    @Override public void eventSent(Appender<ILoggingEvent> appender, Socket socket, ILoggingEvent event, long nanos) {
        if (probe(event)) sent.incrementAndGet();
    }
    @Override public void eventSendFailure(Appender<ILoggingEvent> appender, ILoggingEvent event, Throwable reason) {
        if (probe(event)) sendFailures.incrementAndGet();
    }
    @Override public void appenderStopped(Appender<ILoggingEvent> appender) {
        // Diagnostic stdout, not another logging event or a queue-occupancy claim.
        try {
            System.out.println("LAB_FINAL_COUNTERS " + new com.fasterxml.jackson.databind.ObjectMapper()
                    .writeValueAsString(snapshot()));
        } catch (java.io.IOException exception) {
            System.err.println("LAB_FINAL_COUNTERS_SERIALIZATION_FAILED " + exception.getClass().getSimpleName());
        }
    }
    public static Map<String, Object> snapshot() {
        return Map.of("inner_accepted", accepted.get(), "inner_append_failed", rejected.get(),
                "tcp_event_sent_callbacks", sent.get(), "tcp_send_failure_callbacks", sendFailures.get(),
                "inner_occupancy", "not exposed by public encoder 8.1 API; accepted-sent is not exact occupancy");
    }
}
