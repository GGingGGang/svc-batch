package cloud.ggang.app;

import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapGetter;
import org.springframework.beans.factory.annotation.Autowired;
import io.nats.client.Message;
import io.nats.client.MessageHandler;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.CannotCreateTransactionException;

// durable consumer batch-reminders (NatsStreamBootstrap), AckPolicy.Explicit —
// DB 트랜잭션 커밋 후에만 msg.ack() 호출.
// DB 일시 장애는 지연 재전달, 역직렬화 실패는 즉시 DLQ, 나머지 처리 실패는 3회 시도 후 DLQ.
@Component
public class ScheduleEventConsumer implements MessageHandler {

    private static final int MAX_ATTEMPTS = 3;
    private static final Duration DB_RETRY_DELAY = Duration.ofSeconds(30);
    private static final Pattern TRACEPARENT = Pattern.compile("(?i)^[0-9a-f]{2}-([0-9a-f]{32})-[0-9a-f]{16}-[0-9a-f]{2}$");
    private static final Logger log = LoggerFactory.getLogger(ScheduleEventConsumer.class);

    private final ObjectMapper objectMapper;
    private final ScheduleReconcileService reconcileService;
    private final DlqPublisher dlqPublisher;
    private final MeterRegistry meterRegistry;
    private final io.opentelemetry.api.OpenTelemetry openTelemetry;
    private final Tracer tracer;
    private final AtomicLong lastDlqFailureEpochSeconds = new AtomicLong();

    @Autowired
    public ScheduleEventConsumer(
            ObjectMapper objectMapper,
            ScheduleReconcileService reconcileService,
            DlqPublisher dlqPublisher,
            MeterRegistry meterRegistry,
            io.opentelemetry.api.OpenTelemetry openTelemetry,
            Tracer tracer) {
        this.objectMapper = objectMapper;
        this.reconcileService = reconcileService;
        this.dlqPublisher = dlqPublisher;
        this.meterRegistry = meterRegistry;
        this.openTelemetry = openTelemetry;
        this.tracer = tracer;
        meterRegistry.gauge("schedule_events_dlq_last_failure_epoch_seconds", lastDlqFailureEpochSeconds);
    }

    ScheduleEventConsumer(ObjectMapper objectMapper, ScheduleReconcileService reconcileService,
            DlqPublisher dlqPublisher, MeterRegistry meterRegistry) {
        this(objectMapper, reconcileService, dlqPublisher, meterRegistry,
                io.opentelemetry.api.OpenTelemetry.noop(),
                io.opentelemetry.api.OpenTelemetry.noop().getTracer("cloud.ggang.svc-batch"));
    }

    @Override
    public void onMessage(Message msg) {
        String subject = msg.getSubject();
        meterRegistry.counter("schedule_events_consumed_total", "subject", subject).increment();
        Context parent = openTelemetry.getPropagators().getTextMapPropagator().extract(
                Context.current(), msg.getHeaders(), new TextMapGetter<io.nats.client.impl.Headers>() {
                    @Override
                    public Iterable<String> keys(io.nats.client.impl.Headers carrier) {
                        return carrier == null ? java.util.List.of() : carrier.keySet();
                    }

                    @Override
                    public String get(io.nats.client.impl.Headers carrier, String key) {
                        return carrier == null ? null : carrier.getFirst(key);
                    }
                });
        Span span = tracer.spanBuilder("process " + subject)
                .setParent(parent)
                .setSpanKind(SpanKind.CONSUMER)
                .startSpan();
        try (Scope ignored = span.makeCurrent()) {
            span.setAttribute("messaging.system", "nats");
            span.setAttribute("messaging.destination.name", subject);
            processMessage(msg, subject);
        } catch (RuntimeException ex) {
            span.setStatus(StatusCode.ERROR);
            throw ex;
        } finally {
            span.end();
        }
    }

    private void processMessage(Message msg, String subject) {
        if (NatsSubjects.SCHEDULE_CREATED.equals(subject) || NatsSubjects.SCHEDULE_UPDATED.equals(subject)) {
            process(msg, ScheduleEventPayload.class,
                    (payload, eventSubject) -> reconcileService.upsert(
                            payload, NatsSubjects.SCHEDULE_CREATED.equals(eventSubject)));
        } else if (NatsSubjects.SCHEDULE_DELETED.equals(subject)) {
            process(msg, ScheduleDeletedPayload.class, (payload, ignored) -> reconcileService.delete(payload));
        } else {
            log.warn("unexpected subject={}", subject);
            msg.ack();
        }
    }

    private <T> void process(Message msg, Class<T> payloadType, BiConsumer<T, String> handler) {
        String errorId = errorId(msg);
        T payload;
        try {
            // Legacy schedule snapshots can omit all_day or provide null. Keep Jackson 2's primitive
            // defaults on this event stream without changing validation on unrelated HTTP requests.
            payload = objectMapper.readerFor(payloadType)
                    .without(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
                    .readValue(msg.getData());
        } catch (Exception ex) {
            log.warn("deserialize failed error_id={} subject={} error={}", errorId, msg.getSubject(), ex.getClass().getSimpleName());
            sendToDlq(msg, "deserialize: " + ex.getClass().getSimpleName(), errorId);
            return;
        }

        Exception lastFailure = null;
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            try {
                handler.accept(payload, msg.getSubject());
            } catch (Exception ex) {
                if (isRetryableDatabaseFailure(ex)) {
                    Span.current().setStatus(StatusCode.ERROR);
                    meterRegistry.counter("schedule_events_db_retries_total", "subject", msg.getSubject()).increment();
                    log.warn("database retry scheduled error_id={} subject={} error={}",
                            errorId, msg.getSubject(), ex.getClass().getSimpleName());
                    msg.nakWithDelay(DB_RETRY_DELAY);
                    return;
                }
                lastFailure = ex;
                log.warn("process failed error_id={} attempt={} subject={} error={}",
                        errorId, attempt, msg.getSubject(), ex.getClass().getSimpleName());
                continue;
            }
            // ACK failures after commit must not turn a successfully applied event into a DLQ record.
            msg.ack();
            return;
        }
        sendToDlq(msg, "processing failed after " + MAX_ATTEMPTS
                + " attempts: " + lastFailure.getClass().getSimpleName(), errorId);
    }

    private static boolean isRetryableDatabaseFailure(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof TransientDataAccessException || cause instanceof RecoverableDataAccessException
                    || cause instanceof DataAccessResourceFailureException || cause instanceof CannotCreateTransactionException
                    || cause instanceof SQLTransientException || cause instanceof SQLRecoverableException
                    || (cause instanceof SQLException sql && sql.getSQLState() != null && sql.getSQLState().startsWith("08"))) {
                return true;
            }
        }
        return false;
    }

    private void sendToDlq(Message msg, String reason, String errorId) {
        Span.current().setStatus(StatusCode.ERROR);
        if (dlqPublisher.publish(msg, reason, errorId)) {
            meterRegistry.counter("schedule_events_dlq_total", "subject", msg.getSubject()).increment();
            msg.ack();
        } else {
            meterRegistry.counter("schedule_events_dlq_failures_total", "subject", msg.getSubject())
                    .increment();
            lastDlqFailureEpochSeconds.set(Instant.now().getEpochSecond());
            // Leave unacked: the durable consumer redelivers after its 30-second ack wait.
        }
    }

    private String errorId(Message msg) {
        if (msg.getHeaders() == null) {
            return UUID.randomUUID().toString();
        }
        String requestId = msg.getHeaders().getFirst("x-request-id");
        if (requestId != null) {
            try {
                UUID parsed = UUID.fromString(requestId);
                if (parsed.toString().equalsIgnoreCase(requestId)) {
                    return parsed.toString();
                }
            } catch (IllegalArgumentException ignored) {
                // Untrusted headers are never copied into logs or DLQ identifiers.
            }
        }
        String traceparent = msg.getHeaders().getFirst("traceparent");
        Matcher match = traceparent == null ? null : TRACEPARENT.matcher(traceparent);
        return match != null && match.matches() ? match.group(1).toLowerCase() : UUID.randomUUID().toString();
    }
}
