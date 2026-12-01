import assert from "node:assert/strict";
import {
  activity_day_count,
  activityDayForKey,
  buildActivityCalendar,
} from "./activity-calendar";

const now = new Date("2026-12-02T00:01:00Z");
const calendar = buildActivityCalendar(
  [
    { day: "2026-11-27", requests: 16 },
    { day: "2026-11-28", requests: 4 },
    { day: "2026-11-29", requests: 1 },
    { day: "2026-12-01", requests: 3 },
    { day: "2026-12-03", requests: 200 },
    { day: "2025-12-02", requests: 200 },
  ],
  now,
);
assert.equal(calendar.days.length, activity_day_count);
assert.deepEqual(calendar.days[0], {
  day: "2025-12-03",
  requests: 0,
  weekday: 3,
  week: 0,
  level: 0,
});
assert.equal(calendar.days.at(-1)?.day, "2026-12-02");
assert.equal(calendar.weeks, 53);
assert.equal(calendar.current_streak, 1);
assert.equal(calendar.longest_streak, 3);
assert.equal(calendar.has_activity, true);
assert.equal(calendar.days.find((day) => day.day === "2026-11-27")?.level, 4);

const today_active = buildActivityCalendar(
  [
    { day: "2026-11-29", requests: 2 },
    { day: "2026-11-30", requests: 1 },
    { day: "2026-12-01", requests: 3 },
    { day: "2026-12-02", requests: 1 },
  ],
  now,
);
assert.equal(today_active.current_streak, 4);
assert.equal(today_active.longest_streak, 4);

const older = buildActivityCalendar([{ day: "2026-11-30", requests: 3 }], now);
assert.equal(older.current_streak, 0);
assert.equal(older.longest_streak, 1);

const empty = buildActivityCalendar([], new Date("2024-03-01T00:00:00Z"));
assert.equal(empty.current_streak, 0);
assert.equal(empty.longest_streak, 0);
assert.equal(empty.has_activity, false);
assert.equal(empty.days.at(-2)?.day, "2024-02-29");

assert.equal(activityDayForKey(9, 5, "ArrowLeft"), 2);
assert.equal(activityDayForKey(9, 5, "ArrowRight"), 16);
assert.equal(activityDayForKey(9, 5, "ArrowUp"), 8);
assert.equal(activityDayForKey(9, 5, "ArrowDown"), 10);
assert.equal(activityDayForKey(9, 5, "Home"), 0);
assert.equal(activityDayForKey(9, 5, "End"), 364);
assert.equal(activityDayForKey(9, 5, "Tab"), null);
assert.equal(activityDayForKey(3, 6, "ArrowDown"), 3);
assert.equal(activityDayForKey(4, 0, "ArrowUp"), 4);
assert.equal(activityDayForKey(0, 3, "ArrowLeft"), 0);
assert.equal(activityDayForKey(364, 3, "ArrowRight"), 364);

console.log("Activity calendar tests passed");
