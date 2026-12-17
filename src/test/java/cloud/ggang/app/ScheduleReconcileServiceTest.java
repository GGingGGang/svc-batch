package cloud.ggang.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

class ScheduleReconcileServiceTest {
    @ParameterizedTest
    @ValueSource(strings = {"telegram", "push", "email"})
    void preservesCoreChannelAndRevisionInProjection(String channel) throws Exception {
        UUID schedule = UUID.randomUUID();
        UUID user = UUID.randomUUID();
        Instant start = Instant.parse("2099-10-30T01:00:00Z");
        String json = TelegramScheduleFixture.event(schedule, user, start, start.minusSeconds(3600))
                .replace("telegram", channel);
        var event = new ObjectMapper().findAndRegisterModules().readValue(json, ScheduleEventPayload.class);
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        new ScheduleReconcileService(jdbc).upsert(event, false);
        ArgumentCaptor<Object[]> values = ArgumentCaptor.forClass(Object[].class);
        verify(jdbc).update(contains("INSERT INTO reminder_dispatch"), values.capture());
        assertThat((byte[]) values.getValue()[0]).hasSize(16);
        assertThat(values.getValue()).hasSize(14).endsWith(UuidBytes.toBytes(schedule),
                UuidBytes.toBytes(user), "Team meeting", 30, channel, LocalDateTime.of(2099, 10, 30, 1, 0),
                LocalDateTime.of(2099, 10, 30, 0, 30), "pending", "Asia/Seoul", false, null, null, 2L);
    }

    @Test
    void unsupportedChannelStillFailsValidation() throws Exception {
        String json = TelegramScheduleFixture.event(UUID.randomUUID(), UUID.randomUUID(), Instant.now(), Instant.now())
                .replace("telegram", "sms");
        var event = new ObjectMapper().findAndRegisterModules().readValue(json, ScheduleEventPayload.class);
        var service = new ScheduleReconcileService(mock(JdbcTemplate.class));
        assertThatThrownBy(() -> service.upsert(event, false)).isInstanceOf(IllegalArgumentException.class)
                .hasMessage("invalid reminder configuration");
    }

    @Test void allDayReminderUsesNineAmInScheduleTimezone() {
        JdbcTemplate jdbc=mock(JdbcTemplate.class);
        when(jdbc.queryForObject(contains("account_lifecycle_guard"),eq(Boolean.class),any(byte[].class)))
                .thenReturn(false);
        when(jdbc.query(anyString(),any(RowMapper.class),any(Object[].class))).thenReturn(List.of());
        ScheduleEventPayload event=new ScheduleEventPayload(UUID.randomUUID().toString(),UUID.randomUUID().toString(),
                "title",null,null,true,"manual","confirmed",1L,List.of(new ReminderPayload(30,"push")),
                Instant.parse("2026-10-01T00:00:00Z"),"Asia/Seoul",LocalDate.of(2026,10,30),LocalDate.of(2026,10,31));

        new ScheduleReconcileService(jdbc).upsert(event,false);

        ArgumentCaptor<Object[]> values=ArgumentCaptor.forClass(Object[].class);
        verify(jdbc).update(contains("INSERT INTO reminder_dispatch"),values.capture());
        assertThat(values.getValue()[6]).isEqualTo(LocalDateTime.of(2026,10,30,0,0));
        assertThat(values.getValue()[7]).isEqualTo(LocalDateTime.of(2026,10,29,23,30));
    }
}
