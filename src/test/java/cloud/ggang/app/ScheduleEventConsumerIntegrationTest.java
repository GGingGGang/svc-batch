package cloud.ggang.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import tools.jackson.databind.ObjectMapper;
import io.nats.client.Connection;
import io.nats.client.ConsumerContext;
import io.nats.client.JetStream;
import io.nats.client.JetStreamManagement;
import io.nats.client.Message;
import io.nats.client.Nats;
import io.nats.client.StreamContext;
import io.nats.client.api.AckPolicy;
import io.nats.client.api.ConsumerConfiguration;
import io.nats.client.api.DiscardPolicy;
import io.nats.client.api.StorageType;
import io.nats.client.api.StreamConfiguration;
import io.nats.client.impl.Headers;
import io.nats.client.impl.NatsMessage;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.LinkedMultiValueMap;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

// NATS consumer reconcile 검증 — 실스트림 불요(testcontainers 공식 nats 이미지, org.testcontainers 전용
// 모듈 부재라 GenericContainer 로 직접 기동). svc-batch/PLAN.md §4 / 전체문서 §7 DoD: 중복/역순/삭제-후-갱신.
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@Tag("integration")
class ScheduleEventConsumerIntegrationTest {

    @Container
    static final MySQLContainer MYSQL =
            new MySQLContainer(DockerImageName.parse("mysql:8.0"))
                    .withDatabaseName("batch")
                    .withUsername("app_batch")
                    .withPassword("app_batch_pw")
                    .withCopyFileToContainer(
                            MountableFile.forClasspathResource("db/testcontainers-init.sql"),
                            "/docker-entrypoint-initdb.d/01-batch-meta.sql");

    @Container
    static final GenericContainer<?> NATS =
            new GenericContainer<>(DockerImageName.parse("nats:2.14.2-alpine"))
                    .withExposedPorts(4222)
                    .withCommand("-js")
                    .waitingFor(Wait.forLogMessage(".*Server is ready.*\\n", 1));

    // 테스트 전용 producer/inspector 커넥션 — 앱 내부의 NatsConnectionHolder(비동기 접속) 배선과는
    // 무관하게 독립적으로 발행/조회한다(구 Kafka 테스트의 별도 KafkaProducer/KafkaConsumer 와 동형).
    private static Connection testConnection;
    private static JetStream testJetStream;

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) throws Exception {
        registry.add(
                "spring.datasource.url",
                () -> MYSQL.getJdbcUrl() + "?sslMode=REQUIRED&serverTimezone=UTC&characterEncoding=utf8");
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
        registry.add("spring.data.redis.url", () -> "redis://localhost:6379/2");
        registry.add("app.reminder-scan.initial-delay-ms", () -> "3600000");
        registry.add("app.reminder-scan.interval-ms", () -> "3600000");
        registry.add("app.internal.token", () -> "test-only");

        String natsUrl = "nats://" + NATS.getHost() + ":" + NATS.getMappedPort(4222);
        registry.add("app.nats.url", () -> natsUrl);
        registry.add("app.nats.bootstrap-retry-ms", () -> "3600000");

        testConnection = Nats.connect(natsUrl);
        testJetStream = testConnection.jetStream();
        JetStreamManagement jsm = testConnection.jetStreamManagement();

        // APP_SCHEDULES 는 실 운영에서 core 소유(전체문서 PLAN.md §7.2) — batch 단독 테스트라
        // core 역할을 대신해 컨텍스트 기동 전에 미리 선언해둔다.
        jsm.addStream(
                StreamConfiguration.builder()
                        .name(NatsSubjects.STREAM_SCHEDULES)
                        .subjects(
                                NatsSubjects.SCHEDULE_CREATED,
                                NatsSubjects.SCHEDULE_UPDATED,
                                NatsSubjects.SCHEDULE_DELETED)
                        .storageType(StorageType.File)
                        .maxAge(Duration.ofDays(7))
                        .maxBytes(1024L * 1024 * 1024)
                        .discardPolicy(DiscardPolicy.Old)
                        .build());
    }

    @AfterAll
    static void closeTestConnection() throws Exception {
        if (testConnection != null) {
            testConnection.close();
        }
    }

    @Autowired private JdbcTemplate jdbcTemplate;
    @Autowired private ObjectMapper objectMapper;
    @Autowired private ScheduleReconcileService reconcileService;
    @Autowired private NatsStreamBootstrap natsStreamBootstrap;
    @Autowired private ReminderHistoryController history;
    @Autowired private ReminderScanJob scan;
    @Autowired private ReminderValidityController validity;
    @Autowired private ReminderResultConsumer results;

    @Test
    void durableScheduleConsumerDoesNotExhaustRedeliveriesDuringOutage() throws Exception {
        await().atMost(Duration.ofSeconds(20)).until(natsStreamBootstrap::isStarted);
        var config = testConnection.jetStreamManagement()
                .getConsumerInfo(NatsSubjects.STREAM_SCHEDULES, NatsSubjects.CONSUMER_NAME)
                .getConsumerConfiguration();
        assertThat(config.getMaxDeliver()).isEqualTo(-1);
        assertThat(config.getAckPolicy()).isEqualTo(AckPolicy.Explicit);
    }

    @ParameterizedTest
    @CsvSource({"cancelled,false,false", "skipped,true,false", "cancelled,true,true", "skipped,false,true"})
    @Transactional
    void dispatchSkipIsCountedOnceRegardlessOfResultOrder(String status, boolean deleted, boolean resultFirst)
            throws Exception {
        UUID schedule = UUID.randomUUID();
        UUID user = UUID.randomUUID();
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        String event = TelegramScheduleFixture.event(schedule, user, now.plusSeconds(3600), now);
        reconcileService.upsert(objectMapper.readValue(event, ScheduleEventPayload.class), false);
        byte[] id = reminderDispatchId(schedule);
        jdbcTemplate.update("UPDATE reminder_dispatch SET next_attempt_at=UTC_TIMESTAMP(3) WHERE id=?", id);
        scan.scanOnce();
        assertThat(reminderStatus(schedule)).isEqualTo("dispatching");
        long before = totalSkipped();
        Message result = org.mockito.Mockito.mock(Message.class);
        org.mockito.Mockito.when(result.getData()).thenReturn(objectMapper.writeValueAsBytes(
                new ReminderDeliveryResult(UuidBytes.fromBytes(id).toString(), 1, status, "stale_dispatch", null, now)));
        if (resultFirst) results.onMessage(result);
        if (deleted) {
            reconcileService.delete(new ScheduleDeletedPayload(schedule.toString(), user.toString(), 3L, now));
        } else {
            String cancelled = event.replace("confirmed", "cancelled").replace("\"revision\":2", "\"revision\":3");
            reconcileService.upsert(objectMapper.readValue(cancelled, ScheduleEventPayload.class), false);
        }
        if (!resultFirst) results.onMessage(result);
        results.onMessage(result);
        org.mockito.Mockito.verify(result, org.mockito.Mockito.times(2)).ack();
        assertThat(reminderStatus(schedule)).isEqualTo("skipped");
        assertThat(jdbcTemplate.queryForObject("SELECT status FROM reminder_attempt "
                + "WHERE dispatch_id=? AND attempt=1 AND result_at IS NOT NULL", String.class, id)).isEqualTo(status);
        assertThat(totalSkipped()).isEqualTo(before + 1);
    }

    private long totalSkipped() {
        return jdbcTemplate.queryForObject("SELECT COALESCE(SUM(reminders_skipped),0) FROM daily_schedule_stats", Long.class);
    }

    @Test
    void telegramSnapshotFlowsThroughUpcomingQueuedAttemptAndValidity() throws Exception {
        await().atMost(Duration.ofSeconds(20)).until(natsStreamBootstrap::isStarted);
        UUID schedule = UUID.randomUUID();
        UUID user = UUID.randomUUID();
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        Instant start = now.plus(Duration.ofHours(1));
        Instant due = start.minus(Duration.ofMinutes(30));
        String event = TelegramScheduleFixture.event(schedule, user, start, now);
        send(NatsSubjects.SCHEDULE_UPDATED, event);
        awaitReminderCount(schedule, 1);

        byte[] id = reminderDispatchId(schedule);
        String dispatch = UuidBytes.fromBytes(id).toString();
        String auth = "Bearer test-only";
        var params = new LinkedMultiValueMap<String, String>();
        params.add("view", "upcoming");
        params.add("schedule_id", schedule.toString());
        var page = history.history(user.toString(), now, start, 10, params, auth);
        assertThat(page.reminders()).singleElement().satisfies(row -> {
            assertThat(row.dispatchId()).isEqualTo(dispatch);
            assertThat(row.channel()).isEqualTo("telegram");
            assertThat(row.scheduledAt()).isEqualTo(due);
        });
        assertThat(validity.validity(dispatch, 1, auth).valid()).isFalse();

        // Make the test row eligible immediately without changing its canonical reminder instant.
        // scanOnce stages the outbox only and never publishes to the delivery subject.
        jdbcTemplate.update("UPDATE reminder_dispatch SET next_attempt_at=UTC_TIMESTAMP(3) WHERE id=?", id);
        scan.scanOnce();
        assertThat(history.history(user.toString(), now, start, 10, params, auth).reminders()).isEmpty();
        String payload = jdbcTemplate.queryForObject("SELECT payload FROM reminder_attempt "
                + "WHERE dispatch_id=? AND attempt=1 AND channel='telegram' AND status='queued'", String.class, id);
        var expected = objectMapper.readTree("""
                {"dispatch_id":"%s","attempt":1,"user_id":"%s","schedule_id":"%s","title":"Team meeting",
                 "start_at":"%s","remind_at":"%s","minutes_before":30,"channel":"telegram",
                 "timezone":"Asia/Seoul","all_day":false,"start_date":null,"end_date":null,"schedule_revision":2}
                """.formatted(dispatch, user, schedule, start, due));
        assertThat(objectMapper.readTree(payload)).isEqualTo(expected);
        var snapshot = validity.validity(dispatch, 1, auth);
        assertThat(snapshot.valid()).isTrue();
        assertThat(snapshot.channel()).isEqualTo("telegram");
        assertThat(snapshot.revision()).isEqualTo(2L);
        assertThat(snapshot.remindAt()).isEqualTo(due);
        assertThat(snapshot.scheduleId()).isEqualTo(schedule.toString());
        assertThat(snapshot.userId()).isEqualTo(user.toString());
        assertThat(validity.validity(dispatch, 2, auth).valid()).isFalse();

        send(NatsSubjects.SCHEDULE_UPDATED, event.replace("confirmed", "cancelled").replace("\"revision\":2", "\"revision\":3"));
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(validity.validity(dispatch, 1, auth).valid()).isFalse());
    }

    @Test
    void pastReminderStartsSkippedWithoutDelivery() {
        UUID scheduleId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        Instant occurredAt = Instant.parse("2026-01-04T00:00:00Z");
        Instant startAt = occurredAt.minus(Duration.ofDays(1));
        List<ReminderPayload> reminders = List.of(new ReminderPayload(30, "push"));

        reconcileService.upsert(new ScheduleEventPayload(scheduleId.toString(), userId.toString(),
                "past meeting", startAt, null, false, "manual", "confirmed",
                1L, reminders, occurredAt));
        byte[] originalDispatchId = reminderDispatchId(scheduleId);
        assertThat(jdbcTemplate.queryForObject("SELECT last_error FROM reminder_dispatch WHERE schedule_id = ?",
                String.class, toBytes(scheduleId))).isNull();

        reconcileService.upsert(new ScheduleEventPayload(scheduleId.toString(), userId.toString(),
                "past meeting", startAt, null, false, "manual", "confirmed",
                2L, reminders, occurredAt.plusMillis(1)));

        assertThat(reminderDispatchId(scheduleId)).isEqualTo(originalDispatchId);
        assertThat(jdbcTemplate.queryForObject("SELECT schedule_revision FROM reminder_dispatch WHERE schedule_id = ?",
                Long.class, toBytes(scheduleId))).isEqualTo(2L);
        assertThat(reminderStatus(scheduleId)).isEqualTo("skipped");
        assertThat(jdbcTemplate.queryForObject("SELECT sent_at FROM reminder_dispatch WHERE schedule_id = ?",
                java.time.LocalDateTime.class, toBytes(scheduleId))).isNull();
        assertThat(jdbcTemplate.queryForObject(
                "SELECT reminders_sent FROM daily_schedule_stats WHERE stat_date = '2026-01-04'",
                Integer.class)).isZero();
        assertThat(jdbcTemplate.queryForObject(
                "SELECT reminders_skipped FROM daily_schedule_stats WHERE stat_date = '2026-01-04'",
                Integer.class)).isEqualTo(1);
    }

    @Test
    void aiAndManualCreationsHaveSeparateCounts() {
        Instant occurredAt = Instant.parse("2026-03-02T00:00:00Z");
        for (String source : List.of("ai", "manual")) {
            reconcileService.upsert(new ScheduleEventPayload(UUID.randomUUID().toString(),
                    UUID.randomUUID().toString(), "meeting", occurredAt.plus(Duration.ofDays(1)),
                    null, false, source, "confirmed", 1L, List.of(), occurredAt));
        }

        Map<String, Object> stats = jdbcTemplate.queryForMap(
                "SELECT schedules_created, schedules_created_ai, schedules_created_manual "
                        + "FROM daily_schedule_stats WHERE stat_date = '2026-03-02'");
        assertThat(stats).containsEntry("schedules_created", 2)
                .containsEntry("schedules_created_ai", 1)
                .containsEntry("schedules_created_manual", 1);
    }

    @Test
    void icsCreatedAndUpdatedEventsReconcileWithoutMislabelingCreationStats() throws Exception {
        UUID scheduleId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        Instant occurredAt = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        Instant startAt = occurredAt.plus(Duration.ofDays(2));
        List<Map<String, Object>> reminders = List.of(Map.of("minutes_before", 30, "channel", "push"));
        String statDate = java.time.LocalDate.now(java.time.ZoneOffset.UTC).toString();
        await().atMost(Duration.ofSeconds(20)).until(natsStreamBootstrap::isStarted);

        send(NatsSubjects.SCHEDULE_CREATED, upsertJson(
                scheduleId, userId, "ICS import", startAt, "ics", reminders, occurredAt, "confirmed", 1L));
        awaitReminderCount(scheduleId, 1);

        send(NatsSubjects.SCHEDULE_UPDATED, upsertJson(
                scheduleId, userId, "ICS import updated", startAt, "ics", reminders,
                occurredAt.plusMillis(1), "confirmed", 2L));
        await()
                .atMost(Duration.ofSeconds(20))
                .untilAsserted(() -> assertThat(jdbcTemplate.queryForObject(
                        "SELECT title FROM reminder_dispatch WHERE schedule_id = ?",
                        String.class, toBytes(scheduleId))).isEqualTo("ICS import updated"));

        Map<String, Object> stats = jdbcTemplate.queryForMap(
                "SELECT schedules_created, schedules_created_ai, schedules_created_manual "
                        + "FROM daily_schedule_stats WHERE stat_date = ?", statDate);
        assertThat(stats).containsEntry("schedules_created", 1)
                .containsEntry("schedules_created_ai", 0)
                .containsEntry("schedules_created_manual", 0);
    }

    @Test
    void queuedEventIsConsumedAfterWorkerRestarts() throws Exception {
        UUID scheduleId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        await().atMost(Duration.ofSeconds(20)).until(natsStreamBootstrap::isStarted);
        natsStreamBootstrap.shutdown();
        assertThat(natsStreamBootstrap.isStarted()).isFalse();

        send(NatsSubjects.SCHEDULE_CREATED, upsertJson(scheduleId, userId, "meeting",
                now.plus(Duration.ofDays(2)), "manual",
                List.of(Map.of("minutes_before", 30, "channel", "push")), now));
        assertThat(reminderCount(scheduleId)).isZero();

        natsStreamBootstrap.bootstrap(testConnection);
        awaitReminderCount(scheduleId, 1);
        assertThat(reminderStatus(scheduleId)).isEqualTo("pending");
    }

    @Test
    void cancellingAndReconfirmingReopensOnlyFutureReminder() {
        UUID scheduleId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        Instant startAt = now.plus(Duration.ofDays(2));
        List<ReminderPayload> reminders = List.of(new ReminderPayload(30, "push"));

        reconcileService.upsert(new ScheduleEventPayload(scheduleId.toString(), userId.toString(),
                "meeting", startAt, null, false, "manual", "confirmed", 1L, reminders, now));
        assertThat(reminderStatus(scheduleId)).isEqualTo("pending");
        byte[] originalDispatchId = reminderDispatchId(scheduleId);

        reconcileService.upsert(new ScheduleEventPayload(scheduleId.toString(), userId.toString(),
                "meeting", startAt, null, false, "manual", "cancelled", 2L, reminders, now));
        assertThat(reminderStatus(scheduleId)).isEqualTo("skipped");
        assertThat(jdbcTemplate.queryForObject(
                "SELECT reminders_skipped FROM daily_schedule_stats WHERE stat_date = UTC_DATE()",
                Integer.class)).isGreaterThanOrEqualTo(1);

        reconcileService.upsert(new ScheduleEventPayload(scheduleId.toString(), userId.toString(),
                "meeting", startAt, null, false, "manual", "confirmed", 3L, reminders, now));
        assertThat(reminderCount(scheduleId)).isEqualTo(1);
        assertThat(reminderStatus(scheduleId)).isEqualTo("pending");
        assertThat(reminderDispatchId(scheduleId)).isNotEqualTo(originalDispatchId);

        jdbcTemplate.update("UPDATE reminder_dispatch SET attempt_count = 2, last_error = 'old' "
                + "WHERE schedule_id = ?", toBytes(scheduleId));
        reconcileService.upsert(new ScheduleEventPayload(scheduleId.toString(), userId.toString(),
                "meeting", startAt, null, false, "manual", "cancelled", 4L, reminders, now));
        reconcileService.upsert(new ScheduleEventPayload(scheduleId.toString(), userId.toString(),
                "meeting", startAt.plus(Duration.ofHours(1)), null, false, "manual", "confirmed", 5L,
                reminders, now));
        assertThat(reminderStatus(scheduleId)).isEqualTo("pending");
        assertThat(jdbcTemplate.queryForObject(
                "SELECT attempt_count FROM reminder_dispatch WHERE schedule_id = ?",
                Integer.class, toBytes(scheduleId))).isZero();
        assertThat(jdbcTemplate.queryForObject(
                "SELECT last_error FROM reminder_dispatch WHERE schedule_id = ?",
                String.class, toBytes(scheduleId))).isNull();
        assertThat(jdbcTemplate.queryForObject(
                "SELECT remind_at FROM reminder_dispatch WHERE schedule_id = ?",
                java.time.LocalDateTime.class, toBytes(scheduleId)))
                .isEqualTo(startAt.plus(Duration.ofMinutes(30)).atZone(ZoneOffset.UTC).toLocalDateTime());
    }

    @Test
    void tentativeScheduleSkipsPendingReminderUntilConfirmed() {
        UUID scheduleId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        Instant startAt = now.plus(Duration.ofDays(2));
        List<ReminderPayload> reminders = List.of(new ReminderPayload(30, "push"));

        reconcileService.upsert(new ScheduleEventPayload(scheduleId.toString(), userId.toString(),
                "meeting", startAt, null, false, "manual", "tentative", 1L, reminders, now));
        assertThat(reminderStatus(scheduleId)).isEqualTo("skipped");
        assertThat(jdbcTemplate.queryForObject(
                "SELECT reminders_skipped FROM daily_schedule_stats WHERE stat_date = UTC_DATE()",
                Integer.class)).isGreaterThanOrEqualTo(1);

        reconcileService.upsert(new ScheduleEventPayload(scheduleId.toString(), userId.toString(),
                "meeting", startAt, null, false, "manual", "confirmed", 2L, reminders, now.plusMillis(1)));
        assertThat(reminderStatus(scheduleId)).isEqualTo("pending");
    }

    @Test
    void creationStatsFollowCreatedFactRegardlessOfProjectionOrder() {
        UUID userId = UUID.randomUUID();
        Instant startAt = Instant.now().plus(Duration.ofDays(2));
        Instant createdAt = Instant.parse("2026-01-11T12:00:00Z");
        int createdBefore = createdCount(createdAt);
        UUID createdThenUpdated = UUID.randomUUID();
        reconcileService.upsert(event(createdThenUpdated, userId, "created", createdAt, startAt, 1L), true);
        reconcileService.upsert(
                event(createdThenUpdated, userId, "updated", createdAt.plusSeconds(60), startAt, 2L), false);
        reconcileService.upsert(
                event(createdThenUpdated, userId, "created replay", createdAt, startAt, 1L), true);
        assertThat(createdCount(createdAt)).isEqualTo(createdBefore + 1);

        Instant updatedAt = Instant.parse("2026-02-11T12:00:00Z");
        Instant lateCreatedAt = updatedAt.minus(Duration.ofDays(1));
        int lateCreatedBefore = createdCount(lateCreatedAt);
        UUID updatedThenCreated = UUID.randomUUID();
        reconcileService.upsert(
                event(updatedThenCreated, userId, "updated first", updatedAt, startAt, 2L), false);
        reconcileService.upsert(
                event(updatedThenCreated, userId, "created late", lateCreatedAt, startAt, 1L), true);
        assertThat(createdCount(lateCreatedAt)).isEqualTo(lateCreatedBefore + 1);
        assertThat(reminderTitle(updatedThenCreated)).isEqualTo("updated first");

        Instant deletedCreatedAt = Instant.parse("2026-03-11T12:00:00Z");
        int deletedCreatedBefore = createdCount(deletedCreatedAt);
        UUID deletedThenCreated = UUID.randomUUID();
        reconcileService.delete(new ScheduleDeletedPayload(
                deletedThenCreated.toString(), userId.toString(), 2L, deletedCreatedAt.plusSeconds(60)));
        reconcileService.upsert(
                event(deletedThenCreated, userId, "created after delete", deletedCreatedAt, startAt, 1L), true);
        assertThat(createdCount(deletedCreatedAt)).isEqualTo(deletedCreatedBefore + 1);
        assertThat(reminderCount(deletedThenCreated)).isZero();
        assertThat(jdbcTemplate.queryForObject(
                "SELECT is_deleted FROM schedule_event_state WHERE schedule_id = ?", Boolean.class,
                toBytes(deletedThenCreated))).isTrue();

        Instant legacyCreatedAt = Instant.parse("2026-04-11T12:00:00Z");
        int legacyBefore = createdCount(legacyCreatedAt);
        UUID legacyState = UUID.randomUUID();
        jdbcTemplate.update(
                "INSERT INTO schedule_event_state (schedule_id, user_id, last_event_at, last_revision, is_deleted) "
                        + "VALUES (?, ?, ?, 1, 0)",
                toBytes(legacyState), toBytes(userId),
                legacyCreatedAt.atZone(ZoneOffset.UTC).toLocalDateTime());
        reconcileService.upsert(event(legacyState, userId, "legacy", legacyCreatedAt, startAt, 2L), true);
        assertThat(createdCount(legacyCreatedAt)).isEqualTo(legacyBefore);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT creation_accounted FROM schedule_event_state WHERE schedule_id = ?", Boolean.class,
                toBytes(legacyState))).isTrue();
    }

    @Test
    void consumerUsesCreatedSubjectForStatsAndUpdatedSubjectOnlyForProjection() throws Exception {
        UUID scheduleId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        Instant createdAt = now.minus(Duration.ofDays(1));
        Instant updatedAt = now;
        Instant startAt = now.plus(Duration.ofDays(2));
        int createdBefore = createdCount(createdAt);
        int updatedBefore = createdCount(updatedAt);

        send(NatsSubjects.SCHEDULE_UPDATED, upsertJson(
                scheduleId, userId, "updated first", startAt, "manual",
                List.of(Map.of("minutes_before", 30, "channel", "push")), updatedAt, "confirmed", 2L));
        awaitReminderCount(scheduleId, 1);
        assertThat(createdCount(updatedAt)).isEqualTo(updatedBefore);

        String created = upsertJson(
                scheduleId, userId, "created late", startAt, "manual",
                List.of(Map.of("minutes_before", 30, "channel", "push")), createdAt, "confirmed", 1L);
        send(NatsSubjects.SCHEDULE_CREATED, created);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(
                () -> assertThat(createdCount(createdAt)).isEqualTo(createdBefore + 1));
        send(NatsSubjects.SCHEDULE_CREATED, created);
        Thread.sleep(1500);
        assertThat(createdCount(createdAt)).isEqualTo(createdBefore + 1);
        assertThat(reminderTitle(scheduleId)).isEqualTo("updated first");
    }

    private ScheduleEventPayload event(UUID scheduleId, UUID userId, String title,
            Instant occurredAt, Instant startAt, long revision) {
        return new ScheduleEventPayload(scheduleId.toString(), userId.toString(), title,
                startAt, null, false, "manual", "confirmed", revision,
                List.of(new ReminderPayload(30, "push")), occurredAt);
    }

    private int createdCount(Instant occurredAt) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COALESCE((SELECT schedules_created FROM daily_schedule_stats WHERE stat_date = ?), 0)",
                Integer.class, occurredAt.atZone(ZoneOffset.UTC).toLocalDate());
        return count;
    }

    @Test
    void duplicateCreatedEventIsIdempotent() throws Exception {
        UUID scheduleId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        Instant startAt = Instant.parse("2026-08-01T03:00:00Z");
        Instant occurredAt = Instant.parse("2026-07-21T00:00:00Z");
        String json =
                upsertJson(
                        scheduleId,
                        userId,
                        "회의",
                        startAt,
                        "manual",
                        List.of(Map.of("minutes_before", 30, "channel", "push")),
                        occurredAt);

        send(NatsSubjects.SCHEDULE_CREATED, json);
        send(NatsSubjects.SCHEDULE_CREATED, json);

        awaitReminderCount(scheduleId, 1);

        // 두 번째 전달이 반영될 시간을 더 준 뒤에도 결과가 그대로인지 재확인.
        Thread.sleep(2000);
        assertThat(reminderCount(scheduleId)).isEqualTo(1);
        Integer created =
                jdbcTemplate.queryForObject(
                        "SELECT schedules_created FROM daily_schedule_stats WHERE stat_date = ?",
                        Integer.class,
                        occurredAt.atZone(ZoneOffset.UTC).toLocalDate());
        assertThat(created).isEqualTo(1);
    }

    @Test
    void outOfOrderUpdatedThenCreatedIsHarmless() throws Exception {
        UUID scheduleId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        Instant startAtOld = Instant.parse("2026-08-01T03:00:00Z");
        Instant startAtNew = Instant.parse("2026-08-02T03:00:00Z");
        Instant occurredOld = Instant.parse("2026-07-21T00:00:00Z");
        Instant occurredNew = Instant.parse("2026-07-21T00:05:00Z");

        String updatedJson =
                upsertJson(
                        scheduleId,
                        userId,
                        "회의(변경)",
                        startAtNew,
                        "manual",
                        List.of(Map.of("minutes_before", 10, "channel", "push")),
                        occurredNew);
        String createdJson =
                upsertJson(
                        scheduleId,
                        userId,
                        "회의",
                        startAtOld,
                        "manual",
                        List.of(Map.of("minutes_before", 30, "channel", "push")),
                        occurredOld);

        // updated(최신) 먼저, created(과거) 나중 도착 — 역순.
        send(NatsSubjects.SCHEDULE_UPDATED, updatedJson);
        awaitReminderCount(scheduleId, 1);
        send(NatsSubjects.SCHEDULE_CREATED, createdJson);

        // 과거 이벤트가 나중에 와도 무해해야 하므로, 처리 유예 시간 후에도 최신 상태 유지를 확인.
        Thread.sleep(2000);
        await()
                .atMost(Duration.ofSeconds(20))
                .untilAsserted(
                        () -> {
                            assertThat(reminderCount(scheduleId)).isEqualTo(1);
                            assertThat(reminderTitle(scheduleId)).isEqualTo("회의(변경)");
                            assertThat(reminderMinutesBefore(scheduleId)).isEqualTo(10);
                        });
        assertThat(lastEventAt(scheduleId)).isEqualTo(occurredNew.atZone(ZoneOffset.UTC).toLocalDateTime());
    }

    @Test
    void deletedThenUpdatedIsIgnored() throws Exception {
        UUID scheduleId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        Instant startAt = Instant.parse("2026-08-01T03:00:00Z");
        Instant occurredCreated = Instant.parse("2026-07-21T00:00:00Z");
        Instant occurredDeleted = Instant.parse("2026-07-21T00:05:00Z");
        Instant occurredLateUpdate = Instant.parse("2026-07-21T00:10:00Z");

        String createdJson =
                upsertJson(
                        scheduleId,
                        userId,
                        "회의",
                        startAt,
                        "manual",
                        List.of(Map.of("minutes_before", 30, "channel", "push")),
                        occurredCreated);
        send(NatsSubjects.SCHEDULE_CREATED, createdJson);
        awaitReminderCount(scheduleId, 1);

        String deleteJsonBody = deletedJson(scheduleId, userId, occurredDeleted);
        send(NatsSubjects.SCHEDULE_DELETED, deleteJsonBody);

        await()
                .atMost(Duration.ofSeconds(20))
                .untilAsserted(() -> assertThat(reminderStatus(scheduleId)).isEqualTo("skipped"));

        // Core outbox는 무기한 재시도하므로 오래된 삭제 tombstone도 재처리 방어에 필요하다.
        jdbcTemplate.update(
                "UPDATE schedule_event_state SET updated_at = UTC_TIMESTAMP(3) - INTERVAL 46 DAY WHERE schedule_id = ?",
                toBytes(scheduleId));

        // occurred_at 이 delete 보다 더 최신인 updated 가 나중에 와도 delete 는 terminal — 무시되어야 함.
        String lateUpdateJson =
                upsertJson(
                        scheduleId,
                        userId,
                        "부활 시도",
                        startAt,
                        "manual",
                        List.of(Map.of("minutes_before", 15, "channel", "push")),
                        occurredLateUpdate);
        send(NatsSubjects.SCHEDULE_UPDATED, lateUpdateJson);

        Thread.sleep(3000);
        assertThat(reminderCount(scheduleId)).isEqualTo(1);
        assertThat(reminderStatus(scheduleId)).isEqualTo("skipped");
        assertThat(reminderTitle(scheduleId)).isEqualTo("회의");
        Boolean deletedFlag =
                jdbcTemplate.queryForObject(
                        "SELECT is_deleted FROM schedule_event_state WHERE schedule_id = ?",
                        Boolean.class,
                        toBytes(scheduleId));
        assertThat(deletedFlag).isTrue();
    }

    @Test
    void malformedPayloadGoesToDlqWithHeaders() throws Exception {
        String badJson = "{not-valid-json";
        String requestId = UUID.randomUUID().toString();
        Logger logger = (Logger) LoggerFactory.getLogger(ScheduleEventConsumer.class);
        ListAppender<ILoggingEvent> logs = new ListAppender<>();
        logs.start();
        logger.addAppender(logs);
        try {
            testJetStream.publish(NatsMessage.builder()
                    .subject(NatsSubjects.SCHEDULE_CREATED)
                    .headers(new Headers().add("x-request-id", requestId))
                    .data(badJson.getBytes(StandardCharsets.UTF_8))
                    .build());

            Message dlqMessage = awaitDlqMessage(NatsSubjects.dlqSubject(NatsSubjects.SCHEDULE_CREATED));

            assertThat(new String(dlqMessage.getData(), StandardCharsets.UTF_8)).isEqualTo(badJson);
            assertThat(headerValue(dlqMessage, "x-original-subject")).isEqualTo(NatsSubjects.SCHEDULE_CREATED);
            assertThat(headerValue(dlqMessage, "x-error-id")).isEqualTo(requestId);
            assertThat(headerValue(dlqMessage, "x-failure-reason")).isNotBlank();
            assertThat(headerValue(dlqMessage, "x-failure-ts")).isNotBlank();
            assertThat(logs.list).anySatisfy(event -> assertThat(event.getFormattedMessage())
                    .contains("error_id=" + requestId).doesNotContain(badJson));
        } finally {
            logger.detachAppender(logs);
            logs.stop();
        }
    }

    // durable consumer(batch-reminders) 기동이 CONNECTED 이벤트 콜백에서 비동기로 이뤄지고,
    // APP_SCHEDULES_DLQ stream 도 그 기동 절차의 일부라 아직 안 만들어졌을 수 있어 전체를 재시도로 감싼다.
    private Message awaitDlqMessage(String dlqSubject) throws Exception {
        AtomicReference<Message> found = new AtomicReference<>();
        await()
                .atMost(Duration.ofSeconds(20))
                .until(natsStreamBootstrap::isStarted);
        StreamContext dlqStream = testConnection.getStreamContext(NatsSubjects.STREAM_SCHEDULES_DLQ);
        ConsumerContext consumerContext = dlqStream.createOrUpdateConsumer(
                ConsumerConfiguration.builder()
                        .durable("test-schedule-created-dlq")
                        .filterSubject(dlqSubject)
                        .ackPolicy(AckPolicy.Explicit)
                        .build());
        await()
                .atMost(Duration.ofSeconds(30))
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(() -> {
                    Message msg = consumerContext.next(Duration.ofSeconds(2));
                    assertThat(msg).as("dlq message on " + dlqSubject).isNotNull();
                    found.set(msg);
                });
        found.get().ack();
        return found.get();
    }

    private String headerValue(Message message, String headerName) {
        String value = message.getHeaders().getFirst(headerName);
        assertThat(value).as("header " + headerName).isNotNull();
        return value;
    }

    private void send(String subject, String json) throws Exception {
        testJetStream.publish(subject, json.getBytes(StandardCharsets.UTF_8));
    }

    private String upsertJson(
            UUID scheduleId,
            UUID userId,
            String title,
            Instant startAt,
            String source,
            List<Map<String, Object>> reminders,
            Instant occurredAt)
            throws Exception {
        return upsertJson(scheduleId, userId, title, startAt, source, reminders, occurredAt, null, null);
    }

    private String upsertJson(
            UUID scheduleId,
            UUID userId,
            String title,
            Instant startAt,
            String source,
            List<Map<String, Object>> reminders,
            Instant occurredAt,
            String status,
            Long revision)
            throws Exception {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("schedule_id", scheduleId.toString());
        payload.put("user_id", userId.toString());
        payload.put("title", title);
        payload.put("start_at", startAt.toString());
        payload.put("end_at", null);
        payload.put("all_day", false);
        payload.put("source", source);
        payload.put("status", status);
        payload.put("revision", revision);
        payload.put("reminders", reminders);
        payload.put("occurred_at", occurredAt.toString());
        return objectMapper.writeValueAsString(payload);
    }

    private String deletedJson(UUID scheduleId, UUID userId, Instant occurredAt) throws Exception {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("schedule_id", scheduleId.toString());
        payload.put("user_id", userId.toString());
        payload.put("occurred_at", occurredAt.toString());
        return objectMapper.writeValueAsString(payload);
    }

    private void awaitReminderCount(UUID scheduleId, int expected) {
        await()
                .atMost(Duration.ofSeconds(20))
                .untilAsserted(() -> assertThat(reminderCount(scheduleId)).isEqualTo(expected));
    }

    private int reminderCount(UUID scheduleId) {
        Integer count =
                jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM reminder_dispatch WHERE schedule_id = ?",
                        Integer.class,
                        toBytes(scheduleId));
        return count == null ? 0 : count;
    }

    private byte[] reminderDispatchId(UUID scheduleId) {
        return jdbcTemplate.queryForObject("SELECT id FROM reminder_dispatch WHERE schedule_id = ?",
                byte[].class, toBytes(scheduleId));
    }

    private String reminderTitle(UUID scheduleId) {
        return jdbcTemplate.queryForObject(
                "SELECT title FROM reminder_dispatch WHERE schedule_id = ?",
                String.class,
                toBytes(scheduleId));
    }

    private String reminderStatus(UUID scheduleId) {
        return jdbcTemplate.queryForObject(
                "SELECT status FROM reminder_dispatch WHERE schedule_id = ?",
                String.class,
                toBytes(scheduleId));
    }

    private Integer reminderMinutesBefore(UUID scheduleId) {
        return jdbcTemplate.queryForObject(
                "SELECT minutes_before FROM reminder_dispatch WHERE schedule_id = ?",
                Integer.class,
                toBytes(scheduleId));
    }

    private java.time.LocalDateTime lastEventAt(UUID scheduleId) {
        return jdbcTemplate.queryForObject(
                "SELECT last_event_at FROM schedule_event_state WHERE schedule_id = ?",
                java.time.LocalDateTime.class,
                toBytes(scheduleId));
    }

    private byte[] toBytes(UUID uuid) {
        return UuidBytes.toBytes(uuid);
    }
}
