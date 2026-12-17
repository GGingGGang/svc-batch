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
    void upcomingEchoesScopeAndTrimsLookahead() throws Exception {
        var row = new ReminderHistoryController.ReminderHistory(USER, SCHEDULE.toLowerCase(), "push", "pending",
                "pending", 0, FROM, FROM);
        when(jdbc.query(contains("WHERE d.user_id=? AND d.schedule_id=? AND d.status='pending'"),
                any(RowMapper.class), eq(UuidBytes.toBytes(UUID.fromString(USER))),
                eq(UuidBytes.toBytes(UUID.fromString(SCHEDULE))), eq(Timestamp.from(FROM)), eq(Timestamp.from(TO)),
                eq(2))).thenReturn(List.of(row, row));
        mvc.perform(authorized().param("view", "upcoming").param("schedule_id", SCHEDULE).param("limit", "1"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.has_more").value(true))
                .andExpect(jsonPath("$.schedule_id").value(SCHEDULE.toLowerCase()))
                .andExpect(jsonPath("$.reminders.length()").value(1))
                .andExpect(jsonPath("$.reminders[0].dispatch_id").value(USER))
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
