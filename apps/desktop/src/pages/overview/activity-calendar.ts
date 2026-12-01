import type { DailyActivity } from "../../lib/types";

export const activity_day_count = 365;
const day_ms = 86_400_000;
const month_name = new Intl.DateTimeFormat(undefined, {
  month: "short",
  timeZone: "UTC",
});

export function buildActivityCalendar(rows: DailyActivity[], now = new Date()) {
  const counts = new Map(rows.map(({ day, requests }) => [day, requests]));
  const today = Date.parse(now.toISOString().slice(0, 10));
  const first = today - (activity_day_count - 1) * day_ms;
  const first_weekday = new Date(first).getUTCDay();
  const months: { label: string; week: number }[] = [];

  let run = 0;
  let longest_streak = 0;
  let max_requests = 0;
  const days = Array.from({ length: activity_day_count }, (_, index) => {
    const date = new Date(first + index * day_ms);
    const day = date.toISOString().slice(0, 10);
    const requests = counts.get(day) ?? 0;
    const week = Math.floor((first_weekday + index) / 7);

    if (date.getUTCDate() === 1) {
      months.push({ label: month_name.format(date), week });
    }
    if (requests > 0) {
      run++;
      max_requests = Math.max(max_requests, requests);
    } else if (index !== activity_day_count - 1) {
      // Keep yesterday's streak alive while today is still open.
      run = 0;
    }
    longest_streak = Math.max(longest_streak, run);
    return { day, requests, week, weekday: date.getUTCDay() };
  });
  const max_scale = Math.log1p(max_requests);
  return {
    days: days.map((day) => ({
      ...day,
      level:
        day.requests > 0
          ? Math.ceil((Math.log1p(day.requests) / max_scale) * 4)
          : 0,
    })),
    months,
    weeks: days[days.length - 1].week + 1,
    current_streak: run,
    longest_streak,
    has_activity: max_requests > 0,
  };
}

export function activityDayForKey(index: number, weekday: number, key: string) {
  let next = index;
  switch (key) {
    case "ArrowLeft":
      next -= 7;
      break;
    case "ArrowRight":
      next += 7;
      break;
    case "ArrowUp":
      if (weekday > 0) next--;
      break;
    case "ArrowDown":
      if (weekday < 6) next++;
      break;
    case "Home":
      next = 0;
      break;
    case "End":
      next = activity_day_count - 1;
      break;
    default:
      return null;
  }
  return next >= 0 && next < activity_day_count ? next : index;
}
