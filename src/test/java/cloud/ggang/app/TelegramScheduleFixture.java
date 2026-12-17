package cloud.ggang.app;

import java.time.Instant;
import java.util.UUID;

// Raw svc-core ScheduleEvent JSON, independent of batch's Jackson annotations.
final class TelegramScheduleFixture {
    private TelegramScheduleFixture() {}

    static String event(UUID schedule, UUID user, Instant start, Instant occurred) {
        return """
                {"schedule_id":"%s","user_id":"%s","title":"Team meeting",
                 "start_at":"%s","end_at":null,"all_day":false,"timezone":"Asia/Seoul",
                 "start_date":null,"end_date":null,"source":"manual","status":"confirmed",
                 "revision":2,"reminders":[{"minutes_before":30,"channel":"telegram"}],
                 "occurred_at":"%s"}
                """.formatted(schedule, user, start, occurred);
    }
}
