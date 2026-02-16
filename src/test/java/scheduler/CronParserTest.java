package scheduler;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.time.*;

import static org.junit.jupiter.api.Assertions.*;

class CronParserTest {

    // ─── matches() ───

    @Test
    @DisplayName("Every minute matches any time")
    void everyMinute() {
        CronParser cron = new CronParser("* * * * *");
        // 2025-06-15 14:30 UTC (Sunday)
        Instant t = ZonedDateTime.of(2025, 6, 15, 14, 30, 0, 0, ZoneOffset.UTC).toInstant();
        assertTrue(cron.matches(t));
    }

    @Test
    @DisplayName("Specific minute and hour matches correctly")
    void specificTime() {
        CronParser cron = new CronParser("30 14 * * *");
        Instant match = ZonedDateTime.of(2025, 6, 15, 14, 30, 0, 0, ZoneOffset.UTC).toInstant();
        Instant noMatch = ZonedDateTime.of(2025, 6, 15, 14, 31, 0, 0, ZoneOffset.UTC).toInstant();

        assertTrue(cron.matches(match));
        assertFalse(cron.matches(noMatch));
    }

    @Test
    @DisplayName("Step expression */15 matches every 15 minutes")
    void stepExpression() {
        CronParser cron = new CronParser("*/15 * * * *");

        assertTrue(cron.matches(time(2025, 1, 1, 10, 0)));
        assertTrue(cron.matches(time(2025, 1, 1, 10, 15)));
        assertTrue(cron.matches(time(2025, 1, 1, 10, 30)));
        assertTrue(cron.matches(time(2025, 1, 1, 10, 45)));
        assertFalse(cron.matches(time(2025, 1, 1, 10, 7)));
    }

    @Test
    @DisplayName("Range expression 1-5 matches weekdays (Mon-Fri)")
    void rangeExpression() {
        // dayOfWeek field: 1-5 = Mon-Fri
        CronParser cron = new CronParser("0 9 * * 1-5");

        // 2025-06-16 is Monday (dayOfWeek=1)
        assertTrue(cron.matches(time(2025, 6, 16, 9, 0)));
        // 2025-06-20 is Friday (dayOfWeek=5)
        assertTrue(cron.matches(time(2025, 6, 20, 9, 0)));
        // 2025-06-15 is Sunday (dayOfWeek=0)
        assertFalse(cron.matches(time(2025, 6, 15, 9, 0)));
        // 2025-06-21 is Saturday (dayOfWeek=6)
        assertFalse(cron.matches(time(2025, 6, 21, 9, 0)));
    }

    @Test
    @DisplayName("List expression 1,15 matches 1st and 15th of month")
    void listExpression() {
        CronParser cron = new CronParser("0 0 1,15 * *");

        assertTrue(cron.matches(time(2025, 3, 1, 0, 0)));
        assertTrue(cron.matches(time(2025, 3, 15, 0, 0)));
        assertFalse(cron.matches(time(2025, 3, 2, 0, 0)));
    }

    @Test
    @DisplayName("Specific month matching")
    void specificMonth() {
        // Only in December
        CronParser cron = new CronParser("0 0 25 12 *");

        assertTrue(cron.matches(time(2025, 12, 25, 0, 0)));
        assertFalse(cron.matches(time(2025, 11, 25, 0, 0)));
    }

    // ─── nextExecution() ───

    @Test
    @DisplayName("nextExecution finds the next matching minute")
    void nextExecutionBasic() {
        CronParser cron = new CronParser("30 * * * *");
        Instant after = time(2025, 1, 1, 10, 0);
        Instant next = cron.nextExecution(after);

        ZonedDateTime zdt = next.atZone(ZoneOffset.UTC);
        assertEquals(30, zdt.getMinute());
        assertEquals(10, zdt.getHour());
    }

    @Test
    @DisplayName("nextExecution rolls to next hour if minute has passed")
    void nextExecutionRollsOver() {
        CronParser cron = new CronParser("15 * * * *");
        Instant after = time(2025, 1, 1, 10, 20);
        Instant next = cron.nextExecution(after);

        ZonedDateTime zdt = next.atZone(ZoneOffset.UTC);
        assertEquals(15, zdt.getMinute());
        assertEquals(11, zdt.getHour());
    }

    @Test
    @DisplayName("nextExecution for daily cron at 2 AM")
    void nextExecutionDaily() {
        CronParser cron = new CronParser("0 2 * * *");
        Instant after = time(2025, 1, 1, 3, 0);  // already past 2 AM
        Instant next = cron.nextExecution(after);

        ZonedDateTime zdt = next.atZone(ZoneOffset.UTC);
        assertEquals(0, zdt.getMinute());
        assertEquals(2, zdt.getHour());
        assertEquals(2, zdt.getDayOfMonth()); // rolled to next day
    }

    // ─── Edge cases ───

    @Test
    @DisplayName("Invalid cron expression throws")
    void invalidExpression() {
        assertThrows(IllegalArgumentException.class,
            () -> new CronParser("* * *")); // only 3 fields
        assertThrows(IllegalArgumentException.class,
            () -> new CronParser("* * * * * *")); // 6 fields
    }

    @Test
    @DisplayName("Complex combined expression works")
    void complexExpression() {
        // Every 10 minutes during business hours (9-17) on weekdays
        CronParser cron = new CronParser("*/10 9-17 * * 1-5");

        // Monday 10:20
        assertTrue(cron.matches(time(2025, 6, 16, 10, 20)));
        // Monday 10:23 (not on */10 boundary)
        assertFalse(cron.matches(time(2025, 6, 16, 10, 23)));
        // Monday 18:00 (after business hours)
        assertFalse(cron.matches(time(2025, 6, 16, 18, 0)));
        // Sunday 10:00 (weekend)
        assertFalse(cron.matches(time(2025, 6, 15, 10, 0)));
    }

    // ─── Helper ───

    private Instant time(int year, int month, int day, int hour, int minute) {
        return ZonedDateTime.of(year, month, day, hour, minute, 0, 0, ZoneOffset.UTC).toInstant();
    }
}
