package cloud.ggang.app;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;
import net.javacrumbs.shedlock.core.LockConfiguration;
import net.javacrumbs.shedlock.core.LockProvider;
import net.javacrumbs.shedlock.core.SimpleLock;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.LinkedMultiValueMap;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

// 리마인더 스캔 잡 검증 — 발송 비활성 시 skipped 처리, FOR UPDATE SKIP LOCKED 행 단위 경쟁 회피,
// ShedLock 의 replica 간 중복 실행 방지. 실제 알림 채널은 다루지 않는다.
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@Tag("integration")
class ReminderScanJobIntegrationTest {

    @Container
    static final MySQLContainer<?> MYSQL =
            new MySQLContainer<>(DockerImageName.parse("mysql:8.0"))
                    .withDatabaseName("batch")
                    .withUsername("app_batch")
                    .withPassword("app_batch_pw")
                    .withCopyFileToContainer(
                            MountableFile.forClasspathResource("db/testcontainers-init.sql"),
                            "/docker-entrypoint-initdb.d/01-batch-meta.sql");

    @Container
    static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7-alpine")).withExposedPorts(6379);

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add(
                "spring.datasource.url",
                () -> MYSQL.getJdbcUrl() + "?sslMode=REQUIRED&serverTimezone=UTC&characterEncoding=utf8");
        registry.add("spring.datasource.username", MYSQL::getUsername);
        registry.add("spring.datasource.password", MYSQL::getPassword);
        registry.add(
                "spring.data.redis.url",
                () -> "redis://" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379) + "/2");
        // @Scheduled 기본 동작(기동 시 1회 즉시 발화)이 테스트의 수동 scan()/scanOnce() 호출과
        // 경합하지 않도록 초기 지연 + 반복 주기를 테스트 시간보다 넉넉히 늦춘다.
        registry.add("app.reminder-scan.initial-delay-ms", () -> "3600000");
        registry.add("app.reminder-scan.interval-ms", () -> "3600000");
    }

    @Autowired private JdbcTemplate jdbcTemplate;
    @Autowired private DataSource dataSource;
    @Autowired private ReminderScanJob reminderScanJob;
    @Autowired private LockProvider lockProvider;

    // 정적 testcontainers(MySQL) 는 테스트 메서드 간 공유되므로 매 테스트 전 관련 테이블을 비워
    // 순서 무관하게 독립적으로 검증되도록 한다.
    @BeforeEach
    void cleanState() {
        jdbcTemplate.update("DELETE FROM reminder_dispatch");
        jdbcTemplate.update("DELETE FROM daily_schedule_stats");
    }

    @Test
    @Transactional
    void telegramTimesGroupsExactInstantsOnlyForEligibleOwnerDispatches() {
        UUID user = UUID.randomUUID();
        UUID other = UUID.randomUUID();
        UUID first = UUID.randomUUID();
        UUID second = UUID.randomUUID();
        UUID foreign = UUID.randomUUID();
        UUID stale = UUID.randomUUID();
        Instant from = Instant.parse("2026-05-01T00:00:00Z");
        Instant to = from.plusSeconds(60);
        for (UUID owner : new UUID[]{user, other}) {
            jdbcTemplate.update("INSERT INTO account_lifecycle_guard(user_hash) VALUES (UNHEX(SHA2(?,256)))",
                    UuidBytes.toBytes(owner));
        }
        insertScheduleState(first, user, 2L);
        insertScheduleState(second, user, 2L);
        insertScheduleState(foreign, other, 2L);
        insertScheduleState(stale, user, 3L);
        insertHistory(1, first, user, from.plusMillis(1));
        insertHistory(2, first, user, from);
        insertHistory(3, second, user, from);
        insertHistory(4, first, user, to);
        insertHistory(5, first, user, from.minusMillis(1));
        insertHistory(6, foreign, other, from);
        insertHistory(7, stale, user, from);
        insertHistory(8, second, user, from);
        insertHistory(9, second, user, from);
        insertHistory(10, second, user, from);
        insertHistory(11, second, user, from);
        jdbcTemplate.update("UPDATE reminder_dispatch SET schedule_revision=2, channel=CASE minutes_before "
                + "WHEN 8 THEN 'push' WHEN 9 THEN 'email' ELSE 'telegram' END");
        jdbcTemplate.update("UPDATE reminder_dispatch SET status='skipped' WHERE minutes_before=10");
        jdbcTemplate.update("UPDATE reminder_dispatch SET attempt_count=1, next_attempt_at=remind_at WHERE minutes_before=11");

        var history = new ReminderHistoryController(jdbcTemplate);
        ReflectionTestUtils.setField(history, "internalToken", "test-only");
        var params = new LinkedMultiValueMap<String, String>();
        params.add("from", from.toString());
        params.add("to", to.toString());
        assertThat(history.telegramTimes(user.toString(), params, "Bearer test-only").times()).containsExactly(
                new ReminderHistoryController.TimeCount(from, 2),
                new ReminderHistoryController.TimeCount(from.plusMillis(1), 1));
        params.set("from", from.plusNanos(1).toString());
        assertThat(history.telegramTimes(user.toString(), params, "Bearer test-only").times())
                .containsExactly(new ReminderHistoryController.TimeCount(from.plusMillis(1), 1));
        jdbcTemplate.update("UPDATE schedule_event_state SET is_deleted=1 WHERE schedule_id=?", UuidBytes.toBytes(first));
        assertThat(history.telegramTimes(user.toString(), params, "Bearer test-only").times()).isEmpty();
        params.set("from", from.toString());
        jdbcTemplate.update("UPDATE account_lifecycle_guard SET is_deleted=1 WHERE user_hash=UNHEX(SHA2(?,256))",
                UuidBytes.toBytes(user));
        assertThat(history.telegramTimes(user.toString(), params, "Bearer test-only").times()).isEmpty();
    }

    @Test
    @Transactional
    void upcomingContinuesAcrossTiesAfterLastDispatchIsDeleted() {
        UUID user = UUID.randomUUID();
        UUID other = UUID.randomUUID();
        UUID schedule = UUID.randomUUID();
        UUID foreign = UUID.randomUUID();
        UUID inactive = UUID.randomUUID();
        Instant from = Instant.parse("2026-05-01T00:00:00Z");
        Instant to = from.plusSeconds(60);
        for (UUID owner : new UUID[]{user, other}) {
            jdbcTemplate.update("INSERT INTO account_lifecycle_guard(user_hash) VALUES (UNHEX(SHA2(?,256)))",
                    UuidBytes.toBytes(owner));
        }
        for (int i = 100; i >= 1; i--) {
            UUID id = UUID.randomUUID();
            insertScheduleState(id, user, null);
            insertHistory(i, id, user, from);
        }
        insertScheduleState(foreign, other, null);
        insertScheduleState(inactive, user, null);
        insertScheduleState(schedule, user, null);
        insertHistory(101, foreign, other, from);
        insertHistory(102, inactive, user, from);
        insertHistory(103, schedule, user, from);
        insertHistory(104, schedule, user, from);
        insertHistory(0, schedule, user, to.minusMillis(1));
        insertHistory(105, schedule, user, to);

        var history = new ReminderHistoryController(jdbcTemplate);
        ReflectionTestUtils.setField(history, "internalToken", "test-only");
        var params = new LinkedMultiValueMap<String, String>();
        params.add("view", "upcoming");
        var first = history.history(user.toString(), from, to, 100, params, "Bearer test-only");
        assertThat(first.hasMore()).isTrue();
        assertThat(first.reminders()).hasSize(100);
        var last = first.reminders().getLast();
        assertThat(last.dispatchId()).isEqualTo(new UUID(0, 100).toString());
        jdbcTemplate.update("DELETE FROM reminder_dispatch WHERE id=?", UuidBytes.toBytes(UUID.fromString(last.dispatchId())));
        jdbcTemplate.update("UPDATE schedule_event_state SET is_deleted=1 WHERE schedule_id=?", UuidBytes.toBytes(inactive));
        params.add("after_at", last.scheduledAt().toString());
        params.add("after_dispatch_id", last.dispatchId());
        var next = history.history(user.toString(), from, to, 2, params, "Bearer test-only");
        assertThat(next.hasMore()).isTrue();
        assertThat(next.reminders()).extracting(ReminderHistoryController.ReminderHistory::dispatchId)
                .containsExactly(new UUID(0, 103).toString(), new UUID(0, 104).toString());
        params.set("after_dispatch_id", next.reminders().getLast().dispatchId());
        var end = history.history(user.toString(), from, to, 1, params, "Bearer test-only");
        assertThat(end.hasMore()).isFalse();
        assertThat(end.reminders()).extracting(ReminderHistoryController.ReminderHistory::dispatchId)
                .containsExactly(new UUID(0, 0).toString());
        params.set("after_dispatch_id", last.dispatchId());
        params.set("schedule_id", foreign.toString());
        assertThat(history.history(user.toString(), from, to, 1, params, "Bearer test-only").reminders()).isEmpty();
    }

    @Test
    @Transactional
    void upcomingReturnsOnlyCurrentUnattemptedRemindersInHalfOpenWindow() {
        UUID user = UUID.randomUUID();
        UUID other = UUID.randomUUID();
        UUID schedule = UUID.randomUUID();
        UUID second = UUID.randomUUID();
        UUID foreign = UUID.randomUUID();
        Instant from = Instant.parse("2026-05-01T00:00:00Z");
        Instant to = from.plusSeconds(60);
        for (UUID owner : new UUID[]{user, other}) {
            jdbcTemplate.update("INSERT INTO account_lifecycle_guard(user_hash) VALUES (UNHEX(SHA2(?,256)))",
                    UuidBytes.toBytes(owner));
        }
        insertScheduleState(schedule, user, 7L);
        insertScheduleState(second, user, null);
        insertScheduleState(foreign, other, 7L);
        insertHistory(1, schedule, user, from.minusMillis(1));
        insertHistory(2, schedule, user, to);
        insertHistory(3, foreign, other, from);
        insertHistory(4, second, user, from);
        insertHistory(5, schedule, user, from);
        insertHistory(6, schedule, user, from);
        insertHistory(7, schedule, user, from);
        insertHistory(8, schedule, user, from);
        insertHistory(9, schedule, user, to.minusMillis(1));
        insertHistory(11, schedule, user, from);
        insertHistory(10, schedule, user, from);
        insertHistory(12, UUID.randomUUID(), user, from);
        insertHistory(13, foreign, user, from);
        jdbcTemplate.update("UPDATE reminder_dispatch SET schedule_revision=7 WHERE minutes_before<>4");
        jdbcTemplate.update("UPDATE reminder_dispatch SET status='skipped', last_error='schedule_inactive' WHERE minutes_before=5");
        jdbcTemplate.update("UPDATE reminder_dispatch SET schedule_revision=6 WHERE minutes_before=6");
        jdbcTemplate.update("UPDATE reminder_dispatch SET attempt_count=1, next_attempt_at=remind_at WHERE minutes_before=7");
        jdbcTemplate.update("UPDATE reminder_dispatch SET status='dispatching' WHERE minutes_before=8");

        ReminderHistoryController history = new ReminderHistoryController(jdbcTemplate);
        ReflectionTestUtils.setField(history, "internalToken", "test-only");
        var params = new LinkedMultiValueMap<String, String>();
        params.add("view", "upcoming");
        var all = history.history(user.toString(), from, to, 4, params, "Bearer test-only");
        assertThat(all.hasMore()).isFalse();
        assertThat(all.reminders()).extracting(ReminderHistoryController.ReminderHistory::dispatchId)
                .containsExactly(new UUID(0, 4).toString(), new UUID(0, 10).toString(),
                        new UUID(0, 11).toString(), new UUID(0, 9).toString());
        params.add("schedule_id", schedule.toString());
        var scoped = history.history(user.toString(), from, to, 2, params, "Bearer test-only");
        assertThat(scoped.hasMore()).isTrue();
        assertThat(scoped.reminders()).extracting(ReminderHistoryController.ReminderHistory::dispatchId)
                .containsExactly(new UUID(0, 10).toString(), new UUID(0, 11).toString());
        params.add("after_at", scoped.reminders().getLast().scheduledAt().toString());
        params.add("after_dispatch_id", scoped.reminders().getLast().dispatchId());
        var continued = history.history(user.toString(), from, to, 1, params, "Bearer test-only");
        assertThat(continued.hasMore()).isFalse();
        assertThat(continued.reminders()).extracting(ReminderHistoryController.ReminderHistory::dispatchId)
                .containsExactly(new UUID(0, 9).toString());
        params.remove("after_at");
        params.remove("after_dispatch_id");
        assertThat(statusOf(UuidBytes.toBytes(new UUID(0, 10)))).isEqualTo("pending");
        jdbcTemplate.update("UPDATE schedule_event_state SET is_deleted=1 WHERE schedule_id=?", UuidBytes.toBytes(schedule));
        assertThat(history.history(user.toString(), from, to, 2, params, "Bearer test-only").reminders()).isEmpty();
        params.remove("schedule_id");
        jdbcTemplate.update("UPDATE account_lifecycle_guard SET is_deleted=1 WHERE user_hash=UNHEX(SHA2(?,256))",
                UuidBytes.toBytes(user));
        assertThat(history.history(user.toString(), from, to, 2, params, "Bearer test-only").reminders()).isEmpty();
    }

    private void insertScheduleState(UUID schedule, UUID user, Long revision) {
        jdbcTemplate.update("INSERT INTO schedule_event_state(schedule_id,user_id,last_event_at,last_revision) "
                        + "VALUES (?,?,UTC_TIMESTAMP(3),?)",
                UuidBytes.toBytes(schedule), UuidBytes.toBytes(user), revision);
    }

    @Test
    @Transactional
    void recentContinuesDescendingWithoutLookingUpDeletedBoundaryOrLeakingOtherScopes() {
        UUID user = UUID.randomUUID();
        UUID other = UUID.randomUUID();
        UUID schedule = UUID.randomUUID();
        Instant from = Instant.parse("2026-05-01T00:00:00Z");
        Instant to = from.plusSeconds(60);
        Instant tied = to.minusMillis(1);
        for (int i = 5; i <= 104; i++) insertHistory(i, UUID.randomUUID(), user, tied);
        insertHistory(4, schedule, other, tied);
        insertHistory(3, UUID.randomUUID(), user, tied);
        insertHistory(2, schedule, user, tied);
        insertHistory(1, schedule, user, tied);
        insertHistory(105, schedule, user, from);
        insertHistory(106, schedule, user, to);
        insertHistory(107, schedule, user, from.minusMillis(1));
        jdbcTemplate.update("UPDATE reminder_dispatch SET status='failed',last_error='private provider message' "
                + "WHERE minutes_before=2");
        jdbcTemplate.update("UPDATE reminder_dispatch SET status='skipped',last_error='schedule_deleted' "
                + "WHERE minutes_before=1");
        var history = new ReminderHistoryController(jdbcTemplate);
        ReflectionTestUtils.setField(history, "internalToken", "test-only");
        var params = new LinkedMultiValueMap<String, String>();
        params.add("view", "recent");
        params.add("from", from.toString());
        params.add("to", to.toString());
        String auth = "Bearer test-only";
        var first = history.history(user.toString(), from, to, 100, params, auth);
        assertThat(first.hasMore()).isTrue();
        assertThat(first.reminders()).hasSize(100);
        for (int i = 0; i < 100; i++) {
            assertThat(first.reminders().get(i).dispatchId()).isEqualTo(new UUID(0, 104 - i).toString());
        }
        var last = first.reminders().getLast();
        jdbcTemplate.update("DELETE FROM reminder_dispatch WHERE id=?", UuidBytes.toBytes(UUID.fromString(last.dispatchId())));
        params.add("before_at", last.scheduledAt().toString());
        params.add("before_dispatch_id", last.dispatchId());
        var next = history.history(user.toString(), from, to, 4, params, auth);
        assertThat(next.hasMore()).isFalse();
        assertThat(next.reminders()).extracting(ReminderHistoryController.ReminderHistory::dispatchId)
                .containsExactly(new UUID(0, 3).toString(), new UUID(0, 2).toString(),
                        new UUID(0, 1).toString(), new UUID(0, 105).toString());

        params.add("schedule_id", schedule.toString());
        var scoped = history.history(user.toString(), from, to, 2, params, auth);
        assertThat(scoped.hasMore()).isTrue();
        assertThat(scoped.reminders()).extracting(ReminderHistoryController.ReminderHistory::reasonCode)
                .containsExactly("permanent_failure", "schedule_deleted");
        params.set("before_dispatch_id", scoped.reminders().getLast().dispatchId());
        var end = history.history(user.toString(), from, to, 1, params, auth);
        assertThat(end.hasMore()).isFalse();
        assertThat(end.reminders()).extracting(ReminderHistoryController.ReminderHistory::scheduledAt).containsExactly(from);
        params.set("before_at", from.toString());
        params.set("before_dispatch_id", end.reminders().getLast().dispatchId());
        assertThat(history.history(user.toString(), from, to, 1, params, auth).reminders()).isEmpty();
        params.remove("before_at");
        params.remove("before_dispatch_id");
        params.remove("view");
        var legacy = history.history(user.toString(), from, to, 100, params, auth);
        assertThat(legacy.reminders().getFirst().scheduledAt()).isEqualTo(to);
        assertThat(legacy.reminders().subList(1, 3)).isEqualTo(scoped.reminders());
    }

    @Test
    void historyFiltersBeforeLimitAndBreaksTimestampTiesByDispatchId() {
        UUID user = UUID.randomUUID();
        UUID schedule = UUID.randomUUID();
        Instant from = Instant.parse("2026-05-01T00:00:00Z");
        Instant to = from.plusSeconds(60);
        insertHistory(1, schedule, user, from);
        insertHistory(2, schedule, user, from);
        insertHistory(3, schedule, UUID.randomUUID(), to);
        insertHistory(4, UUID.randomUUID(), user, to);
        insertHistory(5, schedule, user, to.plusSeconds(1));
        insertHistory(6, schedule, user, from.minusSeconds(1));

        ReminderHistoryController history = new ReminderHistoryController(jdbcTemplate);
        ReflectionTestUtils.setField(history, "internalToken", "test-only");
        var params = new LinkedMultiValueMap<String, String>();
        params.add("schedule_id", schedule.toString());
        assertThat(history.history(user.toString(), from, to, 1, params, "Bearer test-only").reminders())
                .extracting(ReminderHistoryController.ReminderHistory::dispatchId)
                .containsExactly(new UUID(0, 2).toString());
        assertThat(history.history(user.toString(), from, to, 100, params, "Bearer test-only").reminders())
                .extracting(ReminderHistoryController.ReminderHistory::dispatchId)
                .containsExactly(new UUID(0, 2).toString(), new UUID(0, 1).toString());
    }

    private void insertHistory(int id, UUID schedule, UUID user, Instant time) {
        jdbcTemplate.update("INSERT INTO reminder_dispatch "
                        + "(id,schedule_id,user_id,title,minutes_before,start_at,remind_at) VALUES (?,?,?,'test',?,?,?)",
                UuidBytes.toBytes(new UUID(0, id)), UuidBytes.toBytes(schedule), UuidBytes.toBytes(user),
                id, Timestamp.from(time.plusSeconds(id * 60L)), Timestamp.from(time));
    }

    @Test
    void dueReminderWithinGraceIsQueuedForDispatch() {
        byte[] id = insertDueReminder(UUID.randomUUID(), UUID.randomUUID(), "5분 지난 리마인더", "-5");

        int processed = reminderScanJob.scanOnce();

        assertThat(processed).isEqualTo(1);
        assertThat(statusOf(id)).isEqualTo("dispatching");
        assertThat(sentAtOf(id)).isNull();
        assertThat(todayStat("reminders_skipped")).isZero();
        assertThat(todayStat("reminders_sent")).isZero();
        assertThat(reminderScanJob.scanOnce()).isZero();
        assertThat(todayStat("reminders_skipped")).isZero();
    }

    @Test
    void dueReminderPastGraceIsMarkedSkippedAndStatsIncremented() {
        byte[] id = insertDueReminder(UUID.randomUUID(), UUID.randomUUID(), "40분 지난 리마인더", "-40");

        int processed = reminderScanJob.scanOnce();

        assertThat(processed).isEqualTo(1);
        assertThat(statusOf(id)).isEqualTo("skipped");
        assertThat(sentAtOf(id)).isNull();
        assertThat(todayStat("reminders_skipped")).isGreaterThanOrEqualTo(1);
    }

    @Test
    void futureReminderIsUntouched() {
        byte[] id = insertReminderWithOffset(UUID.randomUUID(), UUID.randomUUID(), "미래 리마인더", "+10");

        int processed = reminderScanJob.scanOnce();

        assertThat(processed).isEqualTo(0);
        assertThat(statusOf(id)).isEqualTo("pending");
    }

    @Test
    void skipLockedAvoidsLockedRowAndProcessesOthers() throws Exception {
        byte[] lockedId = insertDueReminder(UUID.randomUUID(), UUID.randomUUID(), "잠긴 리마인더", "-5");
        byte[] freeId = insertDueReminder(UUID.randomUUID(), UUID.randomUUID(), "자유 리마인더", "-5");

        try (Connection holder = dataSource.getConnection()) {
            holder.setAutoCommit(false);
            try (PreparedStatement ps =
                    holder.prepareStatement("SELECT id FROM reminder_dispatch WHERE id = ? FOR UPDATE")) {
                ps.setBytes(1, lockedId);
                ps.executeQuery();
            }

            int processed = reminderScanJob.scanOnce();

            assertThat(processed).isEqualTo(1);
            assertThat(statusOf(freeId)).isEqualTo("dispatching");
            assertThat(statusOf(lockedId)).isEqualTo("pending");

            holder.rollback();
        }

        int processedAfterRelease = reminderScanJob.scanOnce();
        assertThat(processedAfterRelease).isEqualTo(1);
        assertThat(statusOf(lockedId)).isEqualTo("dispatching");
    }

    @Test
    void shedLockBlocksConcurrentScanExecution() {
        byte[] id = insertDueReminder(UUID.randomUUID(), UUID.randomUUID(), "락 경쟁 리마인더", "-5");

        // lockAtLeastFor=ZERO — unlock() 호출 즉시 실제로 풀려야 두 번째 scan() 호출이 막히지 않는다
        // (lockAtLeastFor > 0 이면 unlock() 이후에도 그 시간까지는 락이 유지되는 ShedLock 표준 동작).
        Optional<SimpleLock> heldByOtherReplica =
                lockProvider.lock(
                        new LockConfiguration(
                                Instant.now(),
                                "batch:lock:reminder-scan",
                                Duration.ofMinutes(2),
                                Duration.ZERO));
        assertThat(heldByOtherReplica).isPresent();

        // 다른 replica 가 락을 쥔 상태 — 이번 scan() 호출은 본문이 실행되지 않아야 한다.
        reminderScanJob.scan();
        assertThat(statusOf(id)).isEqualTo("pending");

        heldByOtherReplica.get().unlock();

        reminderScanJob.scan();
        assertThat(statusOf(id)).isEqualTo("dispatching");
    }

    private byte[] insertDueReminder(UUID scheduleId, UUID userId, String title, String minutesOffset) {
        return insertReminderWithOffset(scheduleId, userId, title, minutesOffset);
    }

    private byte[] insertReminderWithOffset(
            UUID scheduleId, UUID userId, String title, String minutesOffset) {
        byte[] id = UuidBytes.toBytes(Uuid7Generator.generate());
        jdbcTemplate.update(
                "INSERT INTO reminder_dispatch "
                        + "(id, schedule_id, user_id, title, minutes_before, channel, start_at, remind_at, status) "
                        + "VALUES (?, ?, ?, ?, 10, 'push', "
                        + "UTC_TIMESTAMP(3) + INTERVAL 1 HOUR, "
                        + "UTC_TIMESTAMP(3) + INTERVAL "
                        + minutesOffset
                        + " MINUTE, 'pending')",
                id,
                UuidBytes.toBytes(scheduleId),
                UuidBytes.toBytes(userId),
                title);
        return id;
    }

    private String statusOf(byte[] id) {
        return jdbcTemplate.queryForObject(
                "SELECT status FROM reminder_dispatch WHERE id = ?", String.class, id);
    }

    private Object sentAtOf(byte[] id) {
        return jdbcTemplate.queryForObject(
                "SELECT sent_at FROM reminder_dispatch WHERE id = ?", Object.class, id);
    }

    private int todayStat(String column) {
        Integer value =
                jdbcTemplate.queryForObject(
                        "SELECT COALESCE((SELECT " + column
                                + " FROM daily_schedule_stats WHERE stat_date = UTC_DATE()), 0)",
                        Integer.class);
        return value == null ? 0 : value;
    }
}
