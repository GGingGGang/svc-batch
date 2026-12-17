package cloud.ggang.app;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.test.json.JsonCompareMode;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class ReminderHistoryControllerTest {

    private static final String TOKEN = "01234567890123456789012345678901";
    private static final String USER = "25f9b7d0-f0ee-48f3-a839-a33547630e31";
    private static final String SCHEDULE = "A12ABCD0-F0EE-48F3-A839-A33547630E31";
    private static final String DISPATCH = "F012ABCD-4040-7A11-8D45-678901ABCDEF";
    private static final String TIMES = "/internal/users/{user}/reminders/telegram-times";
    private static final Instant FROM = Instant.parse("2026-05-01T00:00:00Z");
    private static final Instant TO = FROM.plus(Duration.ofDays(30));

    private final JdbcTemplate jdbc = mock(JdbcTemplate.class);
    private final ReminderHistoryController controller = new ReminderHistoryController(jdbc);
    private MockMvc mvc;

    @BeforeEach
    void setup() {
        ReflectionTestUtils.setField(controller, "internalToken", TOKEN);
        mvc = MockMvcBuilders.standaloneSetup(controller).build();
    }

    private MockHttpServletRequestBuilder request(Instant from, Instant to) {
        return get("/internal/users/{user}/reminders", USER)
                .param("from", from.toString()).param("to", to.toString());
    }

    private MockHttpServletRequestBuilder authorized() {
        return request(FROM, TO).header("Authorization", "Bearer " + TOKEN);
    }

    private MockHttpServletRequestBuilder telegramTimes() {
        return get(TIMES, USER.toUpperCase()).header("Authorization", "Bearer " + TOKEN)
                .param("from", FROM.toString()).param("to", TO.toString());
    }

    @Test
    void telegramTimesRequiresServiceAuthBeforeAnyRead() throws Exception {
        mvc.perform(get(TIMES, USER)).andExpect(status().isUnauthorized());
        mvc.perform(get(TIMES, USER).header("Authorization", "Bearer wrong")).andExpect(status().isUnauthorized());
        mvc.perform(get(TIMES, "1-2-3-4-5").header("Authorization", "Bearer " + TOKEN)
                .param("from", FROM.toString()).param("to", TO.toString())).andExpect(status().isBadRequest());
        ReflectionTestUtils.setField(controller, "internalToken", "");
        mvc.perform(telegramTimes()).andExpect(status().isServiceUnavailable());
        verifyNoInteractions(jdbc);
    }

    @Test
    void telegramTimesAcceptsOnlyOnePairOfOrderedUtcBounds() throws Exception {
        for (String key : List.of("from", "to")) {
            mvc.perform(get(TIMES, USER).header("Authorization", "Bearer " + TOKEN).param(key, FROM.toString()))
                    .andExpect(status().isBadRequest());
            mvc.perform(telegramTimes().param(key, FROM.toString())).andExpect(status().isBadRequest());
        }
        for (String end : List.of("", " ", "invalid", "2026-05-02T00:00:00", "2026-05-02T01:00:00+01:00",
                FROM.toString(), FROM.minusSeconds(1).toString(), TO.plusNanos(1).toString())) {
            mvc.perform(get(TIMES, USER).header("Authorization", "Bearer " + TOKEN)
                    .param("from", FROM.toString()).param("to", end)).andExpect(status().isBadRequest());
        }
        mvc.perform(telegramTimes().param("limit", "1")).andExpect(status().isBadRequest());
        mvc.perform(telegramTimes().param("schedule_id", SCHEDULE)).andExpect(status().isBadRequest());
        verifyNoInteractions(jdbc);
    }

    @Test
    void telegramTimesReturnsOnlyUtcCountsAndScopeFromOneQuery() throws Exception {
        var times = List.of(new ReminderHistoryController.TimeCount(FROM.plusMillis(1), 6000L));
        when(jdbc.query(contains("AND d.channel='telegram' GROUP BY d.remind_at ORDER BY d.remind_at ASC LIMIT ?"),
                any(RowMapper.class), eq(UuidBytes.toBytes(UUID.fromString(USER))),
                eq(Timestamp.from(FROM)), eq(Timestamp.from(TO)), eq(5001))).thenReturn(times);
        mvc.perform(telegramTimes()).andExpect(status().isOk()).andExpect(content().json("""
                {"view":"telegram_times","user_id":"25f9b7d0-f0ee-48f3-a839-a33547630e31",
                 "from":"2026-05-01T00:00:00Z","to":"2026-05-31T00:00:00Z",
                 "times":[{"scheduled_at":"2026-05-01T00:00:00.001Z","count":6000}]}
                """, JsonCompareMode.STRICT));
        verify(jdbc).query(contains("SELECT d.remind_at,COUNT(*) AS reminder_count FROM reminder_dispatch"),
                any(RowMapper.class), any(Object[].class));
        verifyNoMoreInteractions(jdbc);
    }

    @Test
    void telegramTimesRejectsOverflowWithoutReturningPartialData() throws Exception {
        var rows = IntStream.range(0, 5001)
                .mapToObj(i -> new ReminderHistoryController.TimeCount(FROM.plusMillis(i), 1)).toList();
        when(jdbc.query(contains("GROUP BY d.remind_at"), any(RowMapper.class), any(Object[].class)))
                .thenReturn(rows.subList(0, 5000)).thenReturn(rows);
        mvc.perform(telegramTimes()).andExpect(status().isOk()).andExpect(jsonPath("$.times.length()").value(5000));
        mvc.perform(telegramTimes()).andExpect(status().isUnprocessableContent()).andExpect(content().string(""));
    }

    @Test
    void authenticatesBeforeValidatingScheduleAndFailsClosed() throws Exception {
        mvc.perform(request(FROM, TO).param("schedule_id", "")).andExpect(status().isUnauthorized());
        mvc.perform(request(FROM, TO).header("Authorization", "Bearer wrong").param("schedule_id", SCHEDULE))
                .andExpect(status().isUnauthorized());
        ReflectionTestUtils.setField(controller, "internalToken", "");
        mvc.perform(authorized().param("schedule_id", SCHEDULE)).andExpect(status().isServiceUnavailable());
        verifyNoInteractions(jdbc);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "not-a-uuid", "1-2-3-4-5", " " + SCHEDULE, SCHEDULE + "," + SCHEDULE})
    void rejectsMalformedSchedule(String value) throws Exception {
        mvc.perform(authorized().param("schedule_id", value)).andExpect(status().isBadRequest());
        verifyNoInteractions(jdbc);
    }

    @Test
    void rejectsDuplicatesAndInvalidBounds() throws Exception {
        mvc.perform(authorized().param("schedule_id", SCHEDULE, SCHEDULE)).andExpect(status().isBadRequest());
        for (String limit : new String[]{"0", "101"}) {
            mvc.perform(authorized().param("schedule_id", SCHEDULE).param("limit", limit))
                    .andExpect(status().isBadRequest());
        }
        for (Instant end : new Instant[]{FROM.minusSeconds(1), TO.plusSeconds(1)}) {
            mvc.perform(request(FROM, end).header("Authorization", "Bearer " + TOKEN).param("schedule_id", SCHEDULE))
                    .andExpect(status().isBadRequest());
        }
        verifyNoInteractions(jdbc);
    }

    @Test
    void recentFirstPageUsesHistoryReasonsAndExclusiveEndWithLookahead() throws Exception {
        mvc.perform(authorized().param("view", "recent"))
                .andExpect(status().isOk()).andExpect(content().json("""
                        {"view":"recent","user_id":"25f9b7d0-f0ee-48f3-a839-a33547630e31",
                         "has_more":false,"reminders":[]}
                        """, JsonCompareMode.STRICT));
        verify(jdbc).query(contains("AS attempt_reason FROM reminder_dispatch d WHERE d.user_id=? "
                        + "AND d.remind_at>=? AND d.remind_at<? ORDER BY d.remind_at DESC,d.id DESC LIMIT ?"),
                any(RowMapper.class), eq(UuidBytes.toBytes(UUID.fromString(USER))),
                eq(Timestamp.from(FROM)), eq(Timestamp.from(TO)), eq(101));
        verifyNoMoreInteractions(jdbc);
    }

    @Test
    void recentContinuationIsStrictlyDescendingAndEchoesOnlyBeforePair() throws Exception {
        Instant at = TO.minusMillis(1);
        var row = new ReminderHistoryController.ReminderHistory(USER, SCHEDULE.toLowerCase(), "telegram", "failed",
                "permanent_failure", 1, FROM, FROM);
        when(jdbc.query(contains("WHERE d.user_id=? AND d.schedule_id=? AND d.remind_at>=? AND d.remind_at<? "
                        + "AND (d.remind_at < ? OR (d.remind_at = ? AND d.id < ?)) "
                        + "ORDER BY d.remind_at DESC,d.id DESC LIMIT ?"),
                any(RowMapper.class), eq(UuidBytes.toBytes(UUID.fromString(USER))),
                eq(UuidBytes.toBytes(UUID.fromString(SCHEDULE))), eq(Timestamp.from(FROM)), eq(Timestamp.from(TO)),
                eq(Timestamp.from(at)), eq(Timestamp.from(at)), eq(UuidBytes.toBytes(UUID.fromString(DISPATCH))),
                eq(2))).thenReturn(List.of(row, row));
        mvc.perform(authorized().param("view", "recent").param("schedule_id", SCHEDULE).param("limit", "1")
                        .param("before_at", at.toString()).param("before_dispatch_id", DISPATCH))
                .andExpect(status().isOk()).andExpect(jsonPath("$.view").value("recent"))
                .andExpect(jsonPath("$.has_more").value(true))
                .andExpect(jsonPath("$.schedule_id").value(SCHEDULE.toLowerCase()))
                .andExpect(jsonPath("$.before_at").value(at.toString()))
                .andExpect(jsonPath("$.before_dispatch_id").value(DISPATCH.toLowerCase()))
                .andExpect(jsonPath("$.after_at").doesNotExist()).andExpect(jsonPath("$.after_dispatch_id").doesNotExist())
                .andExpect(jsonPath("$.reminders.length()").value(1))
                .andExpect(jsonPath("$.reminders[0].reason_code").value("permanent_failure"));
    }

    @Test
    void recentRequiresAuthAndRejectsMixedOrAmbiguousQueries() throws Exception {
        mvc.perform(request(FROM, TO).param("view", "recent")).andExpect(status().isUnauthorized());
        for (String key : List.of("before_at", "before_dispatch_id")) {
            String value = key.equals("before_at") ? FROM.toString() : DISPATCH;
            mvc.perform(authorized().param(key, value)).andExpect(status().isBadRequest());
            mvc.perform(authorized().param("view", "upcoming").param(key, value)).andExpect(status().isBadRequest());
            mvc.perform(authorized().param("view", "recent").param(key, value)).andExpect(status().isBadRequest());
            mvc.perform(authorized().param("view", "recent").param("before_at", FROM.toString())
                    .param("before_dispatch_id", DISPATCH).param(key, value)).andExpect(status().isBadRequest());
        }
        for (String key : List.of("after_at", "after_dispatch_id", "user_id", "unknown", "view", "from", "to")) {
            mvc.perform(authorized().param("view", "recent").param(key, FROM.toString())).andExpect(status().isBadRequest());
        }
        for (String limit : List.of("", "0", "101", " 2", "+5")) {
            mvc.perform(authorized().param("view", "recent").param("limit", limit)).andExpect(status().isBadRequest());
        }
        for (String id : List.of("", "1-2-3-4-5", "invalid")) {
            mvc.perform(authorized().param("view", "recent").param("before_at", FROM.toString())
                    .param("before_dispatch_id", id)).andExpect(status().isBadRequest());
            mvc.perform(authorized().param("view", "recent").param("schedule_id", id)).andExpect(status().isBadRequest());
        }
        verifyNoInteractions(jdbc);
    }

    @Test
    void recentRejectsInvalidWindowAndBeforeTime() throws Exception {
        for (String time : List.of("", "bad", FROM.minusMillis(1).toString(), TO.toString(),
                "2026-05-01T00:00:00.000001Z", "2026-05-01T01:00:00+01:00")) {
            mvc.perform(authorized().param("view", "recent").param("before_at", time)
                    .param("before_dispatch_id", DISPATCH)).andExpect(status().isBadRequest());
        }
        for (String end : List.of("", FROM.toString(), FROM.minusMillis(1).toString(), TO.plusNanos(1).toString(),
                "2026-05-02T01:00:00+01:00")) {
            mvc.perform(get("/internal/users/{user}/reminders", USER).header("Authorization", "Bearer " + TOKEN)
                    .param("view", "recent").param("from", FROM.toString()).param("to", end))
                    .andExpect(status().isBadRequest());
        }
        verifyNoInteractions(jdbc);
    }

    @Test
    void upcomingRequiresAuthAndRejectsInvalidModesAndWindows() throws Exception {
        mvc.perform(request(FROM, TO).param("view", "upcoming")).andExpect(status().isUnauthorized());
        for (String value : List.of("", " ", "UPCOMING", "history", "upcoming,upcoming")) {
            mvc.perform(authorized().param("view", value)).andExpect(status().isBadRequest());
        }
        for (Instant end : List.of(FROM, FROM.minusSeconds(1), TO.plusNanos(1))) {
            mvc.perform(request(FROM, end).param("view", "upcoming").header("Authorization", "Bearer " + TOKEN))
                    .andExpect(status().isBadRequest());
        }
        verifyNoInteractions(jdbc);
    }

    @Test
    void upcomingRejectsAmbiguousFiltersAndInvalidLimits() throws Exception {
        for (String key : List.of("view", "from", "to", "limit", "schedule_id")) {
            mvc.perform(authorized().param("view", "upcoming").param("schedule_id", SCHEDULE).param("limit", "1")
                    .param(key, switch (key) {
                        case "view" -> "upcoming";
                        case "from" -> FROM.toString();
                        case "to" -> TO.toString();
                        case "schedule_id" -> SCHEDULE;
                        default -> "1";
                    })).andExpect(status().isBadRequest());
        }
        for (String value : List.of("", " ", "0", "101", "+1", "1.5")) {
            mvc.perform(authorized().param("view", "upcoming").param("limit", value))
                    .andExpect(status().isBadRequest());
        }
        mvc.perform(authorized().param("view", "upcoming").param("schedule_id", "1-2-3-4-5"))
                .andExpect(status().isBadRequest());
        mvc.perform(authorized().param("view", "upcoming").param("user_id", SCHEDULE))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(jdbc);
    }

    @Test
    void upcomingUsesExclusiveEndAndLooksAheadByOneWithoutWriting() throws Exception {
        mvc.perform(request(FROM.plusNanos(1), TO.plusNanos(1)).param("view", "upcoming")
                        .header("Authorization", "Bearer " + TOKEN))
                .andExpect(status().isOk()).andExpect(content().json("""
                        {"view":"upcoming","user_id":"25f9b7d0-f0ee-48f3-a839-a33547630e31",
                         "has_more":false,"reminders":[]}
                        """, JsonCompareMode.STRICT));
        verify(jdbc).query(contains("AND d.remind_at>=? AND d.remind_at<? ORDER BY d.remind_at ASC,d.id ASC LIMIT ?"),
                any(RowMapper.class), eq(UuidBytes.toBytes(UUID.fromString(USER))),
                eq(Timestamp.from(FROM.plusMillis(1))), eq(Timestamp.from(TO.plusMillis(1))), eq(101));
        verifyNoMoreInteractions(jdbc);
    }

    @Test
    void upcomingContinuationBindsBothKeysAfterScopeAndBeforeLimit() throws Exception {
        Instant at = TO.minusMillis(1);
        mvc.perform(authorized().param("view", "upcoming").param("schedule_id", SCHEDULE).param("limit", "2")
                        .param("after_at", at.toString()).param("after_dispatch_id", DISPATCH))
                .andExpect(status().isOk()).andExpect(content().json("""
                        {"view":"upcoming","user_id":"25f9b7d0-f0ee-48f3-a839-a33547630e31",
                         "schedule_id":"a12abcd0-f0ee-48f3-a839-a33547630e31","has_more":false,"reminders":[],
                         "after_at":"2026-05-30T23:59:59.999Z","after_dispatch_id":"f012abcd-4040-7a11-8d45-678901abcdef"}
                        """, JsonCompareMode.STRICT));
        verify(jdbc).query(contains("AND d.remind_at>=? AND d.remind_at<? "
                        + "AND (d.remind_at > ? OR (d.remind_at = ? AND d.id > ?)) "
                        + "ORDER BY d.remind_at ASC,d.id ASC LIMIT ?"),
                any(RowMapper.class), eq(UuidBytes.toBytes(UUID.fromString(USER))),
                eq(UuidBytes.toBytes(UUID.fromString(SCHEDULE))), eq(Timestamp.from(FROM)), eq(Timestamp.from(TO)),
                eq(Timestamp.from(at)), eq(Timestamp.from(at)), eq(UuidBytes.toBytes(UUID.fromString(DISPATCH))), eq(3));
        verifyNoMoreInteractions(jdbc);
    }

    @Test
    void continuationRequiresAuthAndExactlyOnePairInUpcomingOnly() throws Exception {
        mvc.perform(request(FROM, TO).param("view", "upcoming").param("after_at", FROM.toString())
                .param("after_dispatch_id", DISPATCH)).andExpect(status().isUnauthorized());
        for (String key : List.of("after_at", "after_dispatch_id")) {
            String value = key.equals("after_at") ? FROM.toString() : DISPATCH;
            mvc.perform(authorized().param(key, value)).andExpect(status().isBadRequest());
            mvc.perform(authorized().param("view", "upcoming").param(key, value)).andExpect(status().isBadRequest());
            mvc.perform(authorized().param("view", "upcoming").param("after_at", FROM.toString())
                    .param("after_dispatch_id", DISPATCH).param(key, value)).andExpect(status().isBadRequest());
        }
        mvc.perform(authorized().param("after_at", FROM.toString()).param("after_dispatch_id", DISPATCH))
                .andExpect(status().isBadRequest());
        for (String id : List.of("", "bad", "1-2-3-4-5", DISPATCH + " ")) {
            mvc.perform(authorized().param("view", "upcoming").param("after_at", FROM.toString())
                    .param("after_dispatch_id", id)).andExpect(status().isBadRequest());
        }
        verifyNoInteractions(jdbc);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "bad", "2026-04-30T23:59:59.999Z", "2026-05-31T00:00:00Z",
            "2026-05-32T00:00:00Z", "2026-05-01T24:00:00Z", "2026-05-01T01:00:00+01:00",
            "2026-05-01T00:00:00", "2026-05-01T00:00:00.000001Z"})
    void continuationRejectsMalformedImpreciseAndOutOfWindowTimes(String at) throws Exception {
        mvc.perform(authorized().param("view", "upcoming").param("after_at", at)
                .param("after_dispatch_id", DISPATCH)).andExpect(status().isBadRequest());
        verifyNoInteractions(jdbc);
    }

    @Test
    void upcomingEchoesScopeAndTrimsLookahead() throws Exception {
        var row = new ReminderHistoryController.ReminderHistory(USER, SCHEDULE.toLowerCase(), "push", "pending",
                "pending", 0, FROM.plusMillis(123), FROM);
        when(jdbc.query(contains("WHERE d.user_id=? AND d.schedule_id=? AND d.status='pending'"),
                any(RowMapper.class), eq(UuidBytes.toBytes(UUID.fromString(USER))),
                eq(UuidBytes.toBytes(UUID.fromString(SCHEDULE))), eq(Timestamp.from(FROM)), eq(Timestamp.from(TO)),
                eq(2))).thenReturn(List.of(row, row));
        mvc.perform(authorized().param("view", "upcoming").param("schedule_id", SCHEDULE).param("limit", "1"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.has_more").value(true))
                .andExpect(jsonPath("$.schedule_id").value(SCHEDULE.toLowerCase()))
                .andExpect(jsonPath("$.reminders.length()").value(1))
                .andExpect(jsonPath("$.reminders[0].dispatch_id").value(USER))
                .andExpect(jsonPath("$.reminders[0].scheduled_at").value("2026-05-01T00:00:00.123Z"))
                .andExpect(jsonPath("$.reminders[0].created_at").value("2026-05-01T00:00:00Z"))
                .andExpect(jsonPath("$.reminders[0].status").value("pending"));
    }

    @Test
    void omittedSchedulePreservesWindowOrderAndDefaultLimit() throws Exception {
        mvc.perform(authorized()).andExpect(status().isOk()).andExpect(content().json("{\"reminders\":[]}", JsonCompareMode.STRICT));
        verify(jdbc).query(contains("WHERE d.user_id=? AND d.remind_at>=? AND d.remind_at<=? "
                        + "ORDER BY d.remind_at DESC,d.id DESC LIMIT ?"),
                any(RowMapper.class), eq(UuidBytes.toBytes(UUID.fromString(USER))),
                eq(Timestamp.from(FROM)), eq(Timestamp.from(TO)), eq(100));
    }

    @Test
    void bindsBothScopesBeforeOrderingAndLimiting() throws Exception {
        mvc.perform(authorized().param("schedule_id", SCHEDULE).param("limit", "1"))
                .andExpect(status().isOk()).andExpect(content().json("""
                        {"reminders":[],"schedule_id":"a12abcd0-f0ee-48f3-a839-a33547630e31"}
                        """, JsonCompareMode.STRICT));
        verify(jdbc).query(contains("WHERE d.user_id=? AND d.schedule_id=? AND d.remind_at>=? AND d.remind_at<=? "
                        + "ORDER BY d.remind_at DESC,d.id DESC LIMIT ?"),
                any(RowMapper.class), eq(UuidBytes.toBytes(UUID.fromString(USER))),
                eq(UuidBytes.toBytes(UUID.fromString(SCHEDULE))), eq(Timestamp.from(FROM)), eq(Timestamp.from(TO)), eq(1));
    }
}
