package cloud.ggang.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import tools.jackson.databind.json.JsonMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.nats.client.Message;
import io.nats.client.impl.Headers;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.time.Instant;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.transaction.CannotCreateTransactionException;

class ScheduleEventConsumerTest {

    static Stream<RuntimeException> databaseOutages() {
        return Stream.of(new CannotAcquireLockException("deadlock"),
                new CannotGetJdbcConnectionException("unavailable"),
                new CannotCreateTransactionException("pool timeout", new SQLTransientConnectionException()),
                new IllegalStateException(new SQLException("connection lost", "08S01")));
    }

    @ParameterizedTest
    @MethodSource("databaseOutages")
    void databaseOutageDelaysRedeliveryAndAcksOnlyAfterRecovery(RuntimeException failure) {
        Message message = mock(Message.class);
        when(message.getSubject()).thenReturn(NatsSubjects.SCHEDULE_CREATED);
        when(message.getData()).thenReturn("{}".getBytes(StandardCharsets.UTF_8));
        var reconcile = mock(ScheduleReconcileService.class);
        doThrow(failure).doNothing().when(reconcile).upsert(any(), eq(true));
        var dlq = mock(DlqPublisher.class);
        var meters = new SimpleMeterRegistry();
        try {
            var consumer = new ScheduleEventConsumer(JsonMapper.builder().build(), reconcile, dlq, meters);
            consumer.onMessage(message);
            verify(reconcile).upsert(any(), eq(true));
            verify(message).nakWithDelay(Duration.ofSeconds(30));
            verify(message, never()).ack();
            consumer.onMessage(message);
            verify(reconcile, times(2)).upsert(any(), eq(true));
            verify(message).ack();
            verifyNoInteractions(dlq);
            assertThat(meters.get("schedule_events_db_retries_total").counter().count()).isEqualTo(1);
            assertThat(meters.find("schedule_events_dlq_total").counter()).isNull();
        } finally {
            meters.close();
        }
    }

    @Test
    void permanentDataErrorStillUsesConfirmedDlqAndAck() {
        Message message = mock(Message.class);
        when(message.getSubject()).thenReturn(NatsSubjects.SCHEDULE_DELETED);
        when(message.getData()).thenReturn("{}".getBytes(StandardCharsets.UTF_8));
        var reconcile = mock(ScheduleReconcileService.class);
        doThrow(new DataIntegrityViolationException("invalid data")).when(reconcile).delete(any());
        var dlq = mock(DlqPublisher.class);
        when(dlq.publish(any(), any(), any())).thenReturn(true);
        var meters = new SimpleMeterRegistry();
        try {
            new ScheduleEventConsumer(JsonMapper.builder().build(), reconcile, dlq, meters).onMessage(message);
            verify(reconcile, times(3)).delete(any());
            var order = org.mockito.Mockito.inOrder(dlq, message);
            order.verify(dlq).publish(eq(message), any(), any());
            order.verify(message).ack();
            verify(message, never()).nakWithDelay(any(Duration.class));
            assertThat(meters.get("schedule_events_dlq_total").counter().count()).isEqualTo(1);
        } finally {
            meters.close();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "\"all_day\":null,"})
    void legacyScheduleAcceptsAbsentOrNullAllDayAndUnknownFields(String allDay) {
        Message message = mock(Message.class);
        when(message.getSubject()).thenReturn(NatsSubjects.SCHEDULE_UPDATED);
        when(message.getData()).thenReturn("""
                {"schedule_id":"25f9b7d0-f0ee-48f3-a839-a33547630e31",
                 "user_id":"a12abcd0-f0ee-48f3-a839-a33547630e31",
                 "title":"Meeting","source":"manual","status":"confirmed",
                 %s"start_at":"2026-05-01T00:00:00.123Z","end_at":null,
                 "occurred_at":"2026-04-01T00:00:00Z","revision":null,
                 "reminders":[{"minutes_before":5,"channel":"telegram","future_flag":true}],
                 "future_field":{"extra":1}}
                """.formatted(allDay).getBytes(StandardCharsets.UTF_8));
        var reconcile = mock(ScheduleReconcileService.class);
        var meters = new SimpleMeterRegistry();
        try {
            new ScheduleEventConsumer(JsonMapper.builder().build(), reconcile, mock(DlqPublisher.class), meters)
                    .onMessage(message);
        } finally {
            meters.close();
        }
        var event = ArgumentCaptor.forClass(ScheduleEventPayload.class);
        verify(reconcile).upsert(event.capture(), eq(false));
        verify(message).ack();
        assertThat(event.getValue().allDay()).isFalse();
        assertThat(event.getValue().revision()).isNull();
        assertThat(event.getValue().endAt()).isNull();
        assertThat(event.getValue().timezone()).isEqualTo("UTC");
        assertThat(event.getValue().startAt()).isEqualTo(Instant.parse("2026-05-01T00:00:00.123Z"));
        assertThat(event.getValue().reminders()).containsExactly(new ReminderPayload(5, "telegram"));
    }

    @Test
    void failureDiagnosticsDoNotExposePayloadOrExceptionMessage() {
        String secret = "private-schedule-title";
        Message message = mock(Message.class);
        when(message.getSubject()).thenReturn(NatsSubjects.SCHEDULE_CREATED);
        when(message.getHeaders()).thenReturn(new Headers()
                .add("x-request-id", "123e4567-e89b-12d3-a456-426614174000")
                .add("traceparent", "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"));
        when(message.getData()).thenReturn(
                ("{\"title\":\"" + secret + "\",").getBytes(StandardCharsets.UTF_8),
                ("{\"title\":\"" + secret + "\"}").getBytes(StandardCharsets.UTF_8));
        ScheduleReconcileService reconcile = mock(ScheduleReconcileService.class);
        doThrow(new IllegalStateException(secret)).when(reconcile).upsert(any(), anyBoolean());
        DlqPublisher dlq = mock(DlqPublisher.class);
        when(dlq.publish(any(), any(), any())).thenReturn(true);
        Logger logger = (Logger) LoggerFactory.getLogger(ScheduleEventConsumer.class);
        ListAppender<ILoggingEvent> logs = new ListAppender<>();
        logs.start();
        logger.addAppender(logs);
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        try {
            ScheduleEventConsumer consumer = new ScheduleEventConsumer(
                    JsonMapper.builder().build(), reconcile, dlq, meters);
            consumer.onMessage(message);
            consumer.onMessage(message);

            ArgumentCaptor<String> reasons = ArgumentCaptor.forClass(String.class);
            verify(dlq, times(2)).publish(eq(message), reasons.capture(), eq("123e4567-e89b-12d3-a456-426614174000"));
            assertThat(reasons.getAllValues()).allSatisfy(reason -> assertThat(reason).doesNotContain(secret));
            assertThat(reasons.getAllValues().getFirst()).matches("deserialize: [A-Za-z]+Exception");
            assertThat(reasons.getAllValues().getLast()).endsWith(": IllegalStateException");
            assertThat(logs.list).allSatisfy(event -> {
                assertThat(event.getFormattedMessage()).doesNotContain(secret);
                assertThat(event.getFormattedMessage()).contains("error_id=123e4567-e89b-12d3-a456-426614174000");
                assertThat(event.getThrowableProxy()).isNull();
            });
            verify(message, times(2)).ack();
        } finally {
            meters.close();
            logger.detachAppender(logs);
            logs.stop();
        }
    }

    @Test
    void failedDlqPublishLeavesOriginalUnackedForRedelivery() {
        Message message = mock(Message.class);
        when(message.getSubject()).thenReturn(NatsSubjects.SCHEDULE_CREATED);
        when(message.getData()).thenReturn("{".getBytes(StandardCharsets.UTF_8));
        DlqPublisher dlq = mock(DlqPublisher.class);
        when(dlq.publish(any(), any(), any())).thenReturn(false);
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        try {
            ScheduleEventConsumer consumer = new ScheduleEventConsumer(
                    JsonMapper.builder().build(), mock(ScheduleReconcileService.class), dlq, meters);
            consumer.onMessage(message);

            verify(message, never()).ack();
            assertThat(meters.counter("schedule_events_dlq_failures_total", "subject", NatsSubjects.SCHEDULE_CREATED)
                            .count())
                    .isEqualTo(1);
            assertThat(meters.counter("schedule_events_dlq_total", "subject", NatsSubjects.SCHEDULE_CREATED)
                            .count())
                    .isZero();
            assertThat(meters.get("schedule_events_dlq_last_failure_epoch_seconds").gauge().value())
                    .isPositive();
        } finally {
            meters.close();
        }
    }

    @Test
    void untrustedRequestIdIsNotCopiedIntoErrorIdentifier() {
        Message message = mock(Message.class);
        when(message.getSubject()).thenReturn(NatsSubjects.SCHEDULE_CREATED);
        when(message.getData()).thenReturn("{".getBytes(StandardCharsets.UTF_8));
        when(message.getHeaders()).thenReturn(new Headers().add("x-request-id", "private-schedule-title"));
        DlqPublisher dlq = mock(DlqPublisher.class);
        when(dlq.publish(any(), any(), any())).thenReturn(true);
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        try {
            new ScheduleEventConsumer(JsonMapper.builder().build(), mock(ScheduleReconcileService.class), dlq, meters)
                    .onMessage(message);
            ArgumentCaptor<String> ids = ArgumentCaptor.forClass(String.class);
            verify(dlq).publish(eq(message), any(), ids.capture());
            assertThat(ids.getValue()).matches("[0-9a-f-]{36}").doesNotContain("private");
        } finally {
            meters.close();
        }
    }
}
