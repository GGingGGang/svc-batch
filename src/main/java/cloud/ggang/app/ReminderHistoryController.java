package cloud.ggang.app;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.util.MultiValueMap;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/internal/users")
public class ReminderHistoryController {

    private static final Set<String> UPCOMING_PARAMS = Set.of(
            "view", "from", "to", "limit", "schedule_id", "after_at", "after_dispatch_id");
    private static final Set<String> RECENT_PARAMS = Set.of(
            "view", "from", "to", "limit", "schedule_id", "before_at", "before_dispatch_id");
    private static final int MAX_TIME_GROUPS = 5000;
    private static final Duration MAX_WINDOW = Duration.ofDays(30);

    private final JdbcTemplate jdbc;

    @Value("${app.internal.token:}")
    private String internalToken;

    public ReminderHistoryController(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @GetMapping("/{userId}/reminders/telegram-times")
    public TelegramTimes telegramTimes(@PathVariable String userId,
            @RequestParam MultiValueMap<String, String> params,
            @RequestHeader(value = "Authorization", required = false) String authorization) {
        requireToken(authorization);
        UUID owner = canonicalId(userId);
        if (!params.keySet().equals(Set.of("from", "to"))
                || params.values().stream().anyMatch(values -> values.size() != 1)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        Instant from = utcInstant(params.getFirst("from"), 9);
        Instant to = utcInstant(params.getFirst("to"), 9);
        if (!from.isBefore(to) || Duration.between(from, to).compareTo(MAX_WINDOW) > 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        List<TimeCount> times = jdbc.query("SELECT d.remind_at,COUNT(*) AS reminder_count "
                        + upcomingScope(false) + "AND d.channel='telegram' "
                        + "GROUP BY d.remind_at ORDER BY d.remind_at ASC LIMIT ?",
                (rs, row) -> new TimeCount(rs.getTimestamp("remind_at").toInstant(), rs.getLong("reminder_count")),
                UuidBytes.toBytes(owner), ceilingMillis(from), ceilingMillis(to), MAX_TIME_GROUPS + 1);
        if (times.size() > MAX_TIME_GROUPS) throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_CONTENT);
        return new TelegramTimes("telegram_times", owner, from, to, times);
    }

    public record TelegramTimes(String view, @JsonProperty("user_id") UUID userId,
            @JsonFormat(shape = JsonFormat.Shape.STRING) Instant from,
            @JsonFormat(shape = JsonFormat.Shape.STRING) Instant to, List<TimeCount> times) {}

    public record TimeCount(@JsonProperty("scheduled_at") @JsonFormat(shape = JsonFormat.Shape.STRING) Instant scheduledAt,
            long count) {}

    private static Instant utcInstant(String value, int fractionalDigits) {
        String format = "[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]{1," + fractionalDigits + "})?Z";
        if (value == null || !value.matches(format)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        try {
            return OffsetDateTime.parse(value).toInstant();
        } catch (DateTimeParseException ex) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
    }

    @GetMapping("/{userId}/reminders")
    public ReminderHistoryResponse history(@PathVariable String userId,
            @RequestParam Instant from, @RequestParam Instant to,
            @RequestParam(defaultValue = "100") int limit,
            @RequestParam MultiValueMap<String, String> params,
            @RequestHeader(value = "Authorization", required = false) String authorization) {
        requireToken(authorization);
        UUID owner = canonicalId(userId);
        boolean upcoming = "upcoming".equals(params.getFirst("view"));
        boolean recent = "recent".equals(params.getFirst("view"));
        if (!upcoming && !recent && (params.containsKey("view") || params.containsKey("before_at")
                || params.containsKey("before_dispatch_id") || params.containsKey("after_at")
                || params.containsKey("after_dispatch_id"))) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        if ((upcoming || recent) && (!(recent ? RECENT_PARAMS : UPCOMING_PARAMS).containsAll(params.keySet())
                || params.values().stream().anyMatch(values -> values.size() != 1
                        || values.getFirst() == null || values.getFirst().isBlank())
                || (params.containsKey("limit") && !params.getFirst("limit").matches("[0-9]{1,3}")))) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        List<String> schedules = params.get("schedule_id");
        if (schedules != null && schedules.size() != 1) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        if (from == null || to == null || from.isAfter(to) || Duration.between(from, to).compareTo(MAX_WINDOW) > 0
                || limit < 1 || limit > 100) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        UUID schedule = schedules == null ? null : canonicalId(schedules.getFirst());
        if ((upcoming || recent) && from.equals(to)) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        if (upcoming) {
            return upcoming(owner, schedule, from, to, limit, position(params, from, to, "after"));
        }
        if (recent && (!utcInstant(params.getFirst("from"), 9).equals(from)
                || !utcInstant(params.getFirst("to"), 9).equals(to))) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        Position before = recent ? position(params, from, to, "before") : null;
        Object[] args = queryArgs(owner, schedule, from, to, limit, before, recent);
        List<ReminderHistory> reminders = jdbc.query("SELECT d.id,d.schedule_id,d.channel,d.status,d.last_error,d.attempt_count,d.remind_at,d.created_at,"
                        + "(SELECT a.reason_code FROM reminder_attempt a WHERE a.dispatch_id=d.id "
                        + "AND a.user_id=d.user_id AND a.schedule_id=d.schedule_id "
                        + "ORDER BY a.attempt DESC LIMIT 1) AS attempt_reason "
                        + "FROM reminder_dispatch d WHERE d.user_id=? "
                        + (schedule == null ? "" : "AND d.schedule_id=? ")
                        + (recent ? "AND d.remind_at>=? AND d.remind_at<? " : "AND d.remind_at>=? AND d.remind_at<=? ")
                        + (before == null ? "" : "AND (d.remind_at < ? OR (d.remind_at = ? AND d.id < ?)) ")
                        + "ORDER BY d.remind_at DESC,d.id DESC LIMIT ?",
                (rs, row) -> new ReminderHistory(
                        UuidBytes.fromBytes(rs.getBytes("id")).toString(),
                        UuidBytes.fromBytes(rs.getBytes("schedule_id")).toString(), rs.getString("channel"),
                        rs.getString("status"), safeReason(rs.getString("last_error"), rs.getString("attempt_reason"),
                                rs.getString("status")), rs.getInt("attempt_count"),
                        rs.getTimestamp("remind_at").toInstant(), rs.getTimestamp("created_at").toInstant()),
                args);
        if (!recent) return new ReminderHistoryResponse(reminders, schedule, null, null, null, null, null, null, null);
        boolean hasMore = reminders.size() > limit;
        return new ReminderHistoryResponse(hasMore ? reminders.subList(0, limit) : reminders, schedule, "recent",
                owner, hasMore, null, null, before == null ? null : before.at(), before == null ? null : before.dispatchId());
    }

    private record Position(Instant at, UUID dispatchId) {}

    private static Position position(MultiValueMap<String, String> params, Instant from, Instant to, String prefix) {
        String time = params.getFirst(prefix + "_at");
        String id = params.getFirst(prefix + "_dispatch_id");
        if (time == null && id == null) return null;
        if (time == null || id == null) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        Instant at = utcInstant(time, 3);
        if (at.isBefore(from) || !at.isBefore(to)) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        return new Position(at, canonicalId(id));
    }

    private static Object[] queryArgs(UUID owner, UUID schedule, Instant from, Instant to, int limit,
            Position position, boolean paged) {
        List<Object> args = new ArrayList<>();
        args.add(UuidBytes.toBytes(owner));
        if (schedule != null) args.add(UuidBytes.toBytes(schedule));
        args.add(paged ? ceilingMillis(from) : Timestamp.from(from));
        args.add(paged ? ceilingMillis(to) : Timestamp.from(to));
        if (position != null) {
            // Bind the last sort key directly, even when the original dispatch no longer exists.
            args.add(Timestamp.from(position.at()));
            args.add(Timestamp.from(position.at()));
            args.add(UuidBytes.toBytes(position.dispatchId()));
        }
        args.add(paged ? limit + 1 : limit);
        return args.toArray();
    }

    private ReminderHistoryResponse upcoming(UUID owner, UUID schedule, Instant from, Instant to, int limit, Position after) {
        String continuation = after == null ? "" : "AND (d.remind_at > ? OR (d.remind_at = ? AND d.id > ?)) ";
        List<ReminderHistory> rows = jdbc.query("SELECT d.id,d.schedule_id,d.channel,d.remind_at,d.created_at "
                        + upcomingScope(schedule != null) + continuation
                        + "ORDER BY d.remind_at ASC,d.id ASC LIMIT ?",
                (rs, row) -> new ReminderHistory(
                        UuidBytes.fromBytes(rs.getBytes("id")).toString(),
                        UuidBytes.fromBytes(rs.getBytes("schedule_id")).toString(),
                        rs.getString("channel"), "pending", "pending", 0,
                        rs.getTimestamp("remind_at").toInstant(), rs.getTimestamp("created_at").toInstant()),
                queryArgs(owner, schedule, from, to, limit, after, true));
        boolean hasMore = rows.size() > limit;
        return new ReminderHistoryResponse(hasMore ? rows.subList(0, limit) : rows, schedule, "upcoming", owner, hasMore,
                after == null ? null : after.at(), after == null ? null : after.dispatchId(), null, null);
    }

    // Only the first, unattempted dispatch for the active projection. Legacy revisions can both be NULL.
    private static String upcomingScope(boolean scopedToSchedule) {
        return "FROM reminder_dispatch d JOIN schedule_event_state s "
                + "ON s.schedule_id=d.schedule_id AND s.user_id=d.user_id "
                + "AND s.is_deleted=0 AND s.last_revision <=> d.schedule_revision "
                + "JOIN account_lifecycle_guard a ON a.user_hash=UNHEX(SHA2(d.user_id,256)) AND a.is_deleted=0 "
                + "WHERE d.user_id=? " + (scopedToSchedule ? "AND d.schedule_id=? " : "")
                + "AND d.status='pending' AND d.attempt_count=0 AND d.next_attempt_at IS NULL "
                + "AND d.sent_at IS NULL AND d.last_error IS NULL "
                + "AND d.remind_at>=? AND d.remind_at<? ";
    }

    // DATETIME(3) stores whole milliseconds. Round both ends upward to preserve [from, to).
    private static Timestamp ceilingMillis(Instant instant) {
        Instant floor = instant.truncatedTo(ChronoUnit.MILLIS);
        return Timestamp.from(floor.equals(instant) ? floor : floor.plusMillis(1));
    }

    private static UUID canonicalId(String value) {
        try {
            UUID id = UUID.fromString(value);
            if (id.toString().equalsIgnoreCase(value)) return id;
        } catch (IllegalArgumentException ignored) {
            // Reject invalid UUIDs as well as abbreviated forms accepted by UUID.fromString.
        }
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    }

    private void requireToken(String authorization) {
        if (internalToken == null || internalToken.isBlank())
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
        byte[] expected = ("Bearer " + internalToken).getBytes(StandardCharsets.UTF_8);
        byte[] supplied = authorization == null ? new byte[0] : authorization.getBytes(StandardCharsets.UTF_8);
        if (!MessageDigest.isEqual(expected, supplied)) throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
    }

    private String safeReason(String dispatchReason, String attemptReason, String status) {
        String value = dispatchReason != null ? dispatchReason : attemptReason;
        if (value != null && value.matches("[A-Za-z0-9_.-]{1,64}")) return value;
        return switch (status) {
            case "pending", "dispatching" -> "pending";
            case "sent" -> "accepted";
            case "failed" -> "permanent_failure";
            case "unknown" -> "unknown";
            case "skipped" -> "skipped";
            default -> "unspecified";
        };
    }

    public record ReminderHistory(@JsonProperty("dispatch_id") String dispatchId,
            @JsonProperty("schedule_id") String scheduleId, String channel, String status,
            @JsonProperty("reason_code") String reasonCode,
            @JsonProperty("attempt_count") int attemptCount,
            @JsonProperty("scheduled_at") Instant scheduledAt,
            @JsonProperty("created_at") Instant createdAt) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ReminderHistoryResponse(List<ReminderHistory> reminders,
            @JsonProperty("schedule_id") UUID scheduleId, String view,
            @JsonProperty("user_id") UUID userId, @JsonProperty("has_more") Boolean hasMore,
            @JsonFormat(shape = JsonFormat.Shape.STRING) @JsonProperty("after_at") Instant afterAt,
            @JsonProperty("after_dispatch_id") UUID afterDispatchId,
            @JsonFormat(shape = JsonFormat.Shape.STRING) @JsonProperty("before_at") Instant beforeAt,
            @JsonProperty("before_dispatch_id") UUID beforeDispatchId) {}
}
