use std::collections::BTreeSet;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Datelike, Timelike, Utc};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CronSchedule {
    Every(Duration),
    Fields(FiveFieldCron),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FiveFieldCron {
    minutes: BTreeSet<u32>,
    hours: BTreeSet<u32>,
    days_of_month: BTreeSet<u32>,
    months: BTreeSet<u32>,
    days_of_week: BTreeSet<u32>,
    dom_wildcard: bool,
    dow_wildcard: bool,
}

impl CronSchedule {
    pub fn parse(raw: &str) -> Result<Self> {
        let expr = raw.trim();
        if expr.is_empty() {
            bail!("cron schedule cannot be empty");
        }
        if let Some(rest) = expr.strip_prefix("@every") {
            let dur_str = rest.trim();
            if dur_str.is_empty() {
                bail!("@every schedule requires a duration such as '@every 5s' or '@every 1m'");
            }
            let dur = parse_every_duration(dur_str)?;
            return Ok(Self::Every(dur));
        }

        let normalized = match expr {
            "@hourly" => "0 * * * *",
            "@daily" | "@midnight" => "0 0 * * *",
            "@weekly" => "0 0 * * 0",
            "@monthly" => "0 0 1 * *",
            "@yearly" | "@annually" => "0 0 1 1 *",
            other => other,
        };

        let parts: Vec<&str> = normalized.split_whitespace().collect();
        if parts.len() != 5 {
            bail!(
                "expected '@every <duration>' or standard 5-field cron (min hour dom month dow), got '{}'",
                raw
            );
        }

        let minutes = parse_cron_field(parts[0], 0, 59, false).context("invalid minute field")?;
        let hours = parse_cron_field(parts[1], 0, 23, false).context("invalid hour field")?;
        let days_of_month =
            parse_cron_field(parts[2], 1, 31, false).context("invalid day-of-month field")?;
        let months = parse_cron_field(parts[3], 1, 12, false).context("invalid month field")?;
        let days_of_week =
            parse_cron_field(parts[4], 0, 7, true).context("invalid day-of-week field")?;

        Ok(Self::Fields(FiveFieldCron {
            minutes,
            hours,
            days_of_month,
            months,
            days_of_week,
            dom_wildcard: parts[2] == "*",
            dow_wildcard: parts[4] == "*",
        }))
    }

    pub fn matches_datetime(&self, dt: DateTime<Utc>) -> bool {
        match self {
            Self::Every(_) => true,
            Self::Fields(f) => f.matches(dt),
        }
    }

    /// Returns `Some(slot_timestamp)` if the schedule should fire at `now`.
    /// - For `@every <dur>`: fires whenever `now - baseline >= dur`, where `baseline` is
    ///   `last_slot.unwrap_or(created_at)`.
    /// - For 5-field cron: truncates `now` to the minute boundary; fires if `now` matches
    ///   the 5 fields and `last_slot` is not already in the same UTC minute.
    pub fn check_due(
        &self,
        now: DateTime<Utc>,
        last_slot: Option<DateTime<Utc>>,
        created_at: DateTime<Utc>,
    ) -> Option<DateTime<Utc>> {
        match self {
            Self::Every(interval) => {
                let baseline = last_slot.unwrap_or(created_at);
                let elapsed_ms = now.signed_duration_since(baseline).num_milliseconds();
                let required_ms = interval.as_millis() as i64;
                if elapsed_ms >= required_ms {
                    Some(now)
                } else {
                    None
                }
            }
            Self::Fields(cron) => {
                let minute_slot = truncate_to_minute(now)?;
                if !cron.matches(minute_slot) {
                    return None;
                }
                if let Some(prev) = last_slot {
                    if truncate_to_minute(prev) == Some(minute_slot) {
                        return None;
                    }
                }
                Some(minute_slot)
            }
        }
    }
}

impl FiveFieldCron {
    pub fn matches(&self, dt: DateTime<Utc>) -> bool {
        if !self.minutes.contains(&dt.minute())
            || !self.hours.contains(&dt.hour())
            || !self.months.contains(&dt.month())
        {
            return false;
        }
        let dom_match = self.days_of_month.contains(&dt.day());
        let dow = dt.weekday().num_days_from_sunday();
        let dow_match = self.days_of_week.contains(&dow);

        // Standard Vixie/Kubernetes cron semantics: if both DOM and DOW are restricted (non-'*'),
        // fire when EITHER matches; otherwise both must match.
        if !self.dom_wildcard && !self.dow_wildcard {
            dom_match || dow_match
        } else {
            dom_match && dow_match
        }
    }
}

fn truncate_to_minute(dt: DateTime<Utc>) -> Option<DateTime<Utc>> {
    dt.with_second(0)?.with_nanosecond(0)
}

fn parse_every_duration(s: &str) -> Result<Duration> {
    let s = s.trim();
    let (num_part, factor_ms) = if let Some(v) = s.strip_suffix("ms") {
        (v, 1u64)
    } else if let Some(v) = s.strip_suffix('s') {
        (v, 1_000u64)
    } else if let Some(v) = s.strip_suffix('m') {
        (v, 60_000u64)
    } else if let Some(v) = s.strip_suffix('h') {
        (v, 3_600_000u64)
    } else {
        bail!(
            "unsupported @every duration '{}' (expected suffix ms, s, m, or h, e.g. '@every 5s')",
            s
        );
    };

    let n: u64 = num_part
        .trim()
        .parse()
        .with_context(|| format!("invalid duration number in '@every {}'", s))?;
    if n == 0 {
        bail!("@every duration must be greater than zero");
    }
    Ok(Duration::from_millis(
        n.checked_mul(factor_ms)
            .context("@every duration overflow")?,
    ))
}

fn parse_cron_field(
    field: &str,
    min: u32,
    max: u32,
    normalize_sunday_seven: bool,
) -> Result<BTreeSet<u32>> {
    let mut set = BTreeSet::new();
    for item in field.split(',') {
        let item = item.trim();
        if item.is_empty() {
            bail!("empty list item in cron field '{}'", field);
        }
        let (range_part, step) = match item.split_once('/') {
            Some((r, step_str)) => {
                let step: u32 = step_str
                    .parse()
                    .with_context(|| format!("invalid step '{}' in '{}'", step_str, field))?;
                if step == 0 {
                    bail!("cron step cannot be 0 in '{}'", field);
                }
                (r, step)
            }
            None => (item, 1),
        };

        let (start, end) = if range_part == "*" {
            (min, if normalize_sunday_seven { 6 } else { max })
        } else if let Some((a_str, b_str)) = range_part.split_once('-') {
            let a: u32 = a_str
                .parse()
                .with_context(|| format!("invalid range start '{}' in '{}'", a_str, field))?;
            let b: u32 = b_str
                .parse()
                .with_context(|| format!("invalid range end '{}' in '{}'", b_str, field))?;
            if a < min || b > max || a > b {
                bail!("cron range '{}-{}' out of bounds ({}..={})", a, b, min, max);
            }
            (a, b)
        } else {
            let val: u32 = range_part
                .parse()
                .with_context(|| format!("invalid value '{}' in '{}'", range_part, field))?;
            if val < min || val > max {
                bail!("cron value '{}' out of bounds ({}..={})", val, min, max);
            }
            if item.contains('/') {
                (val, if normalize_sunday_seven { 6 } else { max })
            } else {
                (val, val)
            }
        };

        let mut v = start;
        while v <= end {
            let normalized = if normalize_sunday_seven && v == 7 {
                0
            } else {
                v
            };
            set.insert(normalized);
            match v.checked_add(step) {
                Some(next) => v = next,
                None => break,
            }
        }
    }

    if set.is_empty() {
        bail!("cron field '{}' matched no values", field);
    }
    Ok(set)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn parses_every_schedules_and_checks_due() {
        let s = CronSchedule::parse("@every 5s").expect("parse @every 5s");
        let created = Utc.with_ymd_and_hms(2026, 12, 26, 12, 0, 0).unwrap();
        let t4 = Utc.with_ymd_and_hms(2026, 12, 26, 12, 0, 4).unwrap();
        let t5 = Utc.with_ymd_and_hms(2026, 12, 26, 12, 0, 5).unwrap();
        let t9 = Utc.with_ymd_and_hms(2026, 12, 26, 12, 0, 9).unwrap();
        let t10 = Utc.with_ymd_and_hms(2026, 12, 26, 12, 0, 10).unwrap();

        assert_eq!(s.check_due(t4, None, created), None);
        assert_eq!(s.check_due(t5, None, created), Some(t5));
        assert_eq!(s.check_due(t9, Some(t5), created), None);
        assert_eq!(s.check_due(t10, Some(t5), created), Some(t10));
    }

    #[test]
    fn parses_five_field_cron_and_prevents_duplicate_minute_fire() {
        let s = CronSchedule::parse("*/5 9-17 * * 1-6").expect("parse 5-field cron");
        // 2026-12-26 is Saturday (dow = 6)
        let created = Utc.with_ymd_and_hms(2026, 12, 26, 10, 0, 0).unwrap();
        let hit_a = Utc.with_ymd_and_hms(2026, 12, 26, 10, 15, 12).unwrap();
        let hit_b = Utc.with_ymd_and_hms(2026, 12, 26, 10, 15, 48).unwrap();
        let miss = Utc.with_ymd_and_hms(2026, 12, 26, 10, 16, 0).unwrap();

        let slot = s
            .check_due(hit_a, None, created)
            .expect("should match 10:15");
        assert_eq!(slot, Utc.with_ymd_and_hms(2026, 12, 26, 10, 15, 0).unwrap());
        assert_eq!(s.check_due(hit_b, Some(slot), created), None);
        assert_eq!(s.check_due(miss, Some(slot), created), None);
    }

    #[test]
    fn rejects_invalid_cron_expressions() {
        assert!(CronSchedule::parse("@every 0s").is_err());
        assert!(CronSchedule::parse("60 * * * *").is_err());
        assert!(CronSchedule::parse("* * * *").is_err());
    }
}
