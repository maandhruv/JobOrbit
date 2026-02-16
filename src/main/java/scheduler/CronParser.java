package scheduler;

import java.time.*;
import java.time.temporal.ChronoField;
import java.util.*;
import java.util.logging.Logger;

/**
 * Minimal cron expression parser supporting 5-field cron:
 *   minute  hour  dayOfMonth  month  dayOfWeek
 *
 * Supports: *, specific values, ranges (1-5), steps (∗/15), lists (1,3,5).
 *
 * Example:  "0 * * * *"   → every hour
 *           "∗/5 * * * *" → every 5 minutes
 *           "0 2 * * 1"   → 2 AM every Monday
 */
public class CronParser {

    private static final Logger LOG = Logger.getLogger(CronParser.class.getName());

    private final Set<Integer> minutes;
    private final Set<Integer> hours;
    private final Set<Integer> daysOfMonth;
    private final Set<Integer> months;
    private final Set<Integer> daysOfWeek;

    public CronParser(String expression) {
        String[] parts = expression.trim().split("\\s+");
        if (parts.length != 5) {
            throw new IllegalArgumentException("Cron expression must have 5 fields: " + expression);
        }
        this.minutes     = parseField(parts[0], 0, 59);
        this.hours       = parseField(parts[1], 0, 23);
        this.daysOfMonth = parseField(parts[2], 1, 31);
        this.months      = parseField(parts[3], 1, 12);
        this.daysOfWeek  = parseField(parts[4], 0, 6); // 0=Sunday
    }

    /** Does the given instant match this cron schedule? */
    public boolean matches(Instant instant) {
        ZonedDateTime zdt = instant.atZone(ZoneOffset.UTC);
        return minutes.contains(zdt.getMinute())
            && hours.contains(zdt.getHour())
            && daysOfMonth.contains(zdt.getDayOfMonth())
            && months.contains(zdt.getMonthValue())
            && daysOfWeek.contains(zdt.getDayOfWeek().getValue() % 7);
    }

    /**
     * Compute the next execution time at or after the given instant.
     */
    public Instant nextExecution(Instant after) {
        ZonedDateTime zdt = after.atZone(ZoneOffset.UTC).withSecond(0).withNano(0).plusMinutes(1);
        // brute-force: scan forward minute-by-minute (max ~2 years)
        int maxIterations = 366 * 24 * 60;
        for (int i = 0; i < maxIterations; i++) {
            if (matches(zdt.toInstant())) {
                return zdt.toInstant();
            }
            zdt = zdt.plusMinutes(1);
        }
        throw new IllegalStateException("Could not find next execution within scan window");
    }

    // ─── field parser ───

    private Set<Integer> parseField(String field, int min, int max) {
        Set<Integer> values = new TreeSet<>();
        for (String part : field.split(",")) {
            if (part.equals("*")) {
                for (int i = min; i <= max; i++) values.add(i);
            } else if (part.contains("/")) {
                String[] split = part.split("/");
                int start = split[0].equals("*") ? min : Integer.parseInt(split[0]);
                int step = Integer.parseInt(split[1]);
                for (int i = start; i <= max; i += step) values.add(i);
            } else if (part.contains("-")) {
                String[] split = part.split("-");
                int from = Integer.parseInt(split[0]);
                int to   = Integer.parseInt(split[1]);
                for (int i = from; i <= to; i++) values.add(i);
            } else {
                values.add(Integer.parseInt(part));
            }
        }
        return values;
    }
}
