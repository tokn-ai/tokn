import {
  useEffect,
  useMemo,
  useRef,
  useState,
  type CSSProperties,
  type KeyboardEvent,
} from "react";
import { ArrowUpRight } from "lucide-react";
import type { DailyActivity } from "../../lib/types";
import { activityDayForKey, buildActivityCalendar } from "./activity-calendar";

const date_label = new Intl.DateTimeFormat(undefined, {
  dateStyle: "medium",
  timeZone: "UTC",
});
const number_label = new Intl.NumberFormat();

export function ActivityCalendar({
  rows,
  onOpenDay,
}: {
  rows: DailyActivity[];
  onOpenDay: (day: string) => void;
}) {
  const today = new Date().toISOString().slice(0, 10);
  const calendar = useMemo(
    () => buildActivityCalendar(rows, new Date(today)),
    [rows, today],
  );
  const [selected_day, setSelectedDay] = useState<string>();
  const buttons = useRef<Array<HTMLButtonElement | null>>([]);
  const scroller = useRef<HTMLDivElement>(null);
  const index = calendar.days.findIndex((day) => day.day === selected_day);
  const selected_index = index < 0 ? calendar.days.length - 1 : index;
  const selected = calendar.days[selected_index];

  useEffect(() => {
    if (scroller.current) {
      scroller.current.scrollLeft = scroller.current.scrollWidth;
    }
  }, []);

  function navigate(event: KeyboardEvent<HTMLButtonElement>, index: number) {
    if (event.altKey || event.ctrlKey || event.metaKey) return;
    const next = activityDayForKey(
      index,
      calendar.days[index].weekday,
      event.key,
    );
    if (next === null) return;
    event.preventDefault();
    setSelectedDay(calendar.days[next].day);
    buttons.current[next]?.focus();
  }

  return (
    <div className="activity-card">
      <dl className="activity-streaks">
        <div>
          <dt title="Consecutive active days ending today or yesterday">
            Current streak
          </dt>
          <dd>
            <strong>{number_label.format(calendar.current_streak)}</strong>{" "}
            {calendar.current_streak === 1 ? "day" : "days"}
          </dd>
        </div>
        <div>
          <dt>Longest streak</dt>
          <dd>
            <strong>{number_label.format(calendar.longest_streak)}</strong>{" "}
            {calendar.longest_streak === 1 ? "day" : "days"}
          </dd>
        </div>
      </dl>
      <p className="sr-only" id="activity-calendar-keys">
        Use the arrow keys to move between dates. Home and End go to the first
        and last date.
      </p>
      <div className="activity-calendar-scroll" ref={scroller}>
        <div
          className="activity-calendar"
          style={{ "--activity-weeks": calendar.weeks } as CSSProperties}
        >
          <div className="activity-months" aria-hidden="true">
            {calendar.months.map(({ label, week }) => (
              <span
                key={week}
                style={{
                  gridColumn: week + 1,
                  justifySelf: week + 1 === calendar.weeks ? "end" : undefined,
                }}
              >
                {label}
              </span>
            ))}
          </div>
          <div className="activity-weekdays" aria-hidden="true">
            <span>Mon</span>
            <span>Wed</span>
            <span>Fri</span>
          </div>
          <div
            className="activity-days"
            role="group"
            aria-label="Daily model request attempts"
            aria-describedby="activity-calendar-keys"
          >
            {calendar.days.map((day, index) => {
              const count = number_label.format(day.requests);
              const label = `${date_label.format(new Date(day.day))}: ${count} ${day.requests === 1 ? "request attempt" : "request attempts"}`;
              return (
                <button
                  key={day.day}
                  type="button"
                  className="activity-day"
                  data-level={day.level}
                  aria-label={label}
                  aria-pressed={index === selected_index}
                  title={label}
                  tabIndex={index === selected_index ? 0 : -1}
                  style={{ gridRow: day.weekday + 1, gridColumn: day.week + 1 }}
                  ref={(element) => {
                    buttons.current[index] = element;
                  }}
                  onClick={(event) => {
                    setSelectedDay(day.day);
                    event.currentTarget.focus();
                  }}
                  onKeyDown={(event) => navigate(event, index)}
                />
              );
            })}
          </div>
        </div>
      </div>
      <div className="activity-card-footer">
        <div className="activity-selection">
          <span className="activity-selection-count">
            <time dateTime={selected.day}>
              {date_label.format(new Date(selected.day))}
            </time>
            <span>
              {number_label.format(selected.requests)}{" "}
              {selected.requests === 1 ? "request attempt" : "request attempts"}
            </span>
          </span>
          {selected.requests > 0 && (
            <button
              className="activity-open-day"
              type="button"
              onClick={() => onOpenDay(selected.day)}
            >
              Open day <ArrowUpRight size={13} aria-hidden="true" />
            </button>
          )}
        </div>
        {calendar.has_activity && (
          <div className="activity-legend" aria-hidden="true">
            <span>Less</span>
            {[0, 1, 2, 3, 4].map((level) => (
              <span
                className="activity-legend-cell"
                data-level={level}
                key={level}
              />
            ))}
            <span>More</span>
          </div>
        )}
      </div>
      {!calendar.has_activity && (
        <p className="activity-empty">No model request attempts recorded.</p>
      )}
    </div>
  );
}
