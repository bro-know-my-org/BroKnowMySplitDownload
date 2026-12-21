use anyhow::{Context, Result, ensure};
use chrono::{Datelike, Local, NaiveDate, TimeZone};
use clap::ValueEnum;

use super::store::Span;
use crate::i18n::I18n;

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum Period {
    Today,
    Yesterday,
    Week,
    Month,
    Year,
    Total,
}

impl Period {
    pub fn range(self, from: Option<NaiveDate>, to: Option<NaiveDate>, i18n: I18n) -> Result<Span> {
        if from.is_some() || to.is_some() {
            ensure!(
                from.zip(to).is_none_or(|(from, to)| from <= to),
                i18n.text("cli.stats.date.order")
            );
            return span(
                from,
                to.map(|to| {
                    to.succ_opt()
                        .context(i18n.text("cli.stats.date.out_of_range"))
                })
                .transpose()?,
                i18n,
            );
        }
        let today = Local::now().date_naive();
        let from = match self {
            Self::Today => today,
            Self::Yesterday => today
                .pred_opt()
                .context(i18n.text("cli.stats.date.out_of_range"))?,
            Self::Week => today - chrono::Days::new(today.weekday().num_days_from_monday().into()),
            Self::Month => today.with_day(1).unwrap(),
            Self::Year => NaiveDate::from_ymd_opt(today.year(), 1, 1).unwrap(),
            Self::Total => return span(None, None, i18n),
        };
        let to = if matches!(self, Self::Yesterday) {
            today
        } else {
            today
                .succ_opt()
                .context(i18n.text("cli.stats.date.out_of_range"))?
        };
        span(Some(from), Some(to), i18n)
    }
}

fn span(from: Option<NaiveDate>, to: Option<NaiveDate>, i18n: I18n) -> Result<Span> {
    Ok(Span {
        from: from.map(|date| midnight(&Local, date, i18n)).transpose()?,
        to: to.map(|date| midnight(&Local, date, i18n)).transpose()?,
    })
}

fn midnight(zone: &impl TimeZone, date: NaiveDate, i18n: I18n) -> Result<i64> {
    let start = date
        .and_hms_opt(0, 0, 0)
        .context(i18n.text("cli.stats.date.invalid"))?;
    // Some zones skip midnight or even an entire date. Take the earliest valid instant.
    for minute in 0..=1440 {
        let Some(candidate) = start.checked_add_signed(chrono::Duration::minutes(minute)) else {
            break;
        };
        if let Some(value) = zone.from_local_datetime(&candidate).earliest() {
            if minute > 0 {
                for second in (1..60).rev() {
                    if let Some(prior) = candidate
                        .checked_sub_signed(chrono::Duration::seconds(second))
                        .and_then(|prior| zone.from_local_datetime(&prior).earliest())
                    {
                        return Ok(prior.timestamp());
                    }
                }
            }
            return Ok(value.timestamp());
        }
    }
    anyhow::bail!(i18n.text("cli.stats.date.boundary"))
}

pub fn display(timestamp: i64) -> String {
    Local
        .timestamp_opt(timestamp, 0)
        .single()
        .map(|time| time.format("%F %T %:z").to_string())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{LocalResult, NaiveDateTime, TimeZone, Utc, offset::FixedOffset};

    // A synthetic local zone that skips midnight at the start of one date.
    #[derive(Clone)]
    struct MidnightShift;
    impl TimeZone for MidnightShift {
        type Offset = FixedOffset;
        fn from_offset(_: &FixedOffset) -> Self {
            Self
        }
        fn offset_from_local_date(&self, date: &NaiveDate) -> LocalResult<FixedOffset> {
            self.offset_from_local_datetime(&date.and_hms_opt(0, 0, 0).unwrap())
        }
        fn offset_from_local_datetime(&self, date: &NaiveDateTime) -> LocalResult<FixedOffset> {
            if *date >= start() && *date < start() + chrono::Duration::hours(1) {
                return LocalResult::None;
            }
            LocalResult::Single(
                FixedOffset::east_opt(if *date >= start() { 3600 } else { 0 }).unwrap(),
            )
        }
        fn offset_from_utc_date(&self, date: &NaiveDate) -> FixedOffset {
            self.offset_from_utc_datetime(&date.and_hms_opt(0, 0, 0).unwrap())
        }
        fn offset_from_utc_datetime(&self, date: &NaiveDateTime) -> FixedOffset {
            FixedOffset::east_opt(if *date >= start() { 3600 } else { 0 }).unwrap()
        }
    }
    fn start() -> NaiveDateTime {
        NaiveDate::from_ymd_opt(2026, 3, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap()
    }
    #[test]
    fn day_boundary_can_skip_midnight() {
        let day = start().date();
        let start = midnight(&MidnightShift, day, I18n::default()).unwrap();
        assert_eq!(
            start,
            Utc.from_utc_datetime(&day.and_hms_opt(0, 0, 0).unwrap())
                .timestamp()
        );
        assert_eq!(
            midnight(&MidnightShift, day.succ_opt().unwrap(), I18n::default()).unwrap() - start,
            23 * 3600
        );
    }
}
