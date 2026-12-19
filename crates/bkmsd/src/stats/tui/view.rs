use std::collections::BTreeMap;

use ratatui::{
    Frame,
    layout::{Constraint, Rect},
    style::{Color, Modifier, Style},
    symbols::Marker,
    text::{Line, Span},
    widgets::{Axis, Block, Chart, Clear, Dataset, GraphType, Paragraph, Row, Table, Wrap},
};

use super::{
    Data, LiveStatus, Page, State,
    display::{bytes, clean, percent, speed, uptime},
    rows::Rows,
};

const HELP: &str = "1–7 / Tab / Shift+Tab    Switch pages\n↑ ↓ / j k / PgUp PgDn   Move or scroll\nEnter / Esc             Details / back\n/                       Search rows\ns / f                   Cycle sort / filter\np / Space               Pause or resume polling\nr                       Refresh live and history\n? / F1                  Help\nq / Ctrl+C              Quit";

fn live_label(status: &LiveStatus, count: usize) -> String {
    match status {
        LiveStatus::Pending => "Reading live data…".into(),
        LiveStatus::Ready if count == 0 => "No live instances · history mode".into(),
        LiveStatus::Ready => format!("Live · {count}"),
        LiveStatus::Partial => format!("IPC partial · {count} responding"),
        LiveStatus::Cached => format!("IPC unavailable · {count} cached"),
        LiveStatus::Unavailable => "IPC unavailable".into(),
    }
}

pub(super) fn render(frame: &mut Frame, state: &mut State, data: &Data, color: bool) {
    let area = frame.area();
    let accent = if color {
        Style::default().fg(Color::Cyan)
    } else {
        Style::default()
    };
    let heading = accent.add_modifier(Modifier::BOLD);
    let page = state.availability();
    let live_status = live_label(&state.live_status, data.live.len());
    let status = if state.paused {
        format!("Paused · {live_status}")
    } else {
        live_status
    };
    let history_warning = if !page.failed || state.page() == Page::Active {
        None
    } else if page.loaded {
        Some("History refresh failed · cached data")
    } else {
        Some("Historical data unavailable")
    };
    let tabs = if area.width >= 89 {
        Line::from(
            Page::TITLES
                .iter()
                .enumerate()
                .map(|(index, title)| {
                    let style = if index == state.tab {
                        heading.add_modifier(Modifier::REVERSED)
                    } else {
                        Style::default()
                    };
                    Span::styled(format!(" {} {title} ", index + 1), style)
                })
                .collect::<Vec<_>>(),
        )
    } else {
        Line::styled(
            format!(
                "BKMSD  {} {}   [Tab]",
                state.tab + 1,
                Page::TITLES[state.tab]
            ),
            heading,
        )
    };
    frame.render_widget(tabs, row(area, 0));
    if area.height < 3 {
        let status = if history_warning.is_some() {
            format!("History failed · {status}")
        } else {
            status
        };
        frame.render_widget(Paragraph::new(status), row(area, 1));
        return;
    }
    let footer = if state.searching {
        format!("/ {}▏", clean(&state.query))
    } else if !state.query.is_empty() {
        format!("/ {}  |  {status}", clean(&state.query))
    } else if area.width >= 60 {
        format!("{status}  |  ? help  r refresh  p pause  q quit")
    } else {
        format!("{status}   ? Help")
    };
    frame.render_widget(
        Paragraph::new(footer).style(accent),
        row(area, area.height - 1),
    );
    let mut body = slice(area, 1, area.height - 2);
    if let Some(warning) = history_warning
        && (page.loaded || state.page() == Page::Overview)
    {
        frame.render_widget(Paragraph::new(warning).style(heading), row(body, 0));
        body = slice(body, 1, body.height - 1);
    }
    if state.page() == Page::Overview {
        overview(frame, body, state, data, heading);
    } else if !page.loaded {
        let message = if let Some(warning) = history_warning {
            warning
        } else if page.failed {
            "Live data unavailable"
        } else if state.paused {
            "Refresh or resume to load this page"
        } else {
            "Waiting for page data…"
        };
        frame.render_widget(Paragraph::new(message), body);
    } else {
        table(frame, body, state, data, heading);
    }
    if state.help {
        overlay(
            frame,
            body,
            " Help ",
            HELP,
            &mut state.detail_scroll,
            heading,
        );
    } else if let Some(detail) = &state.detail {
        overlay(
            frame,
            body,
            " Details · Esc ",
            &detail.join("\n"),
            &mut state.detail_scroll,
            heading,
        );
    }
}

fn overview(frame: &mut Frame, area: Rect, state: &mut State, data: &Data, heading: Style) {
    let sum = |get: fn(&super::Snapshot) -> u64| {
        data.live.iter().map(get).fold(0u64, u64::saturating_add)
    };
    let traffic = |m: super::Metrics| {
        let down = m.upstream_bytes.saturating_add(m.tunnel_download_bytes);
        let up = m
            .upstream_upload_bytes
            .saturating_add(m.tunnel_upload_bytes);
        format!("↓ {}  ↑ {}", bytes(down), bytes(up))
    };
    let mut lines = vec![Line::styled("Traffic · payload and tunnel bytes", heading)];
    if state.availability().loaded {
        lines.extend([
            Line::raw(format!("Today      {}", traffic(data.today))),
            Line::raw(format!("All time   {}", traffic(data.total))),
            Line::raw(format!(
                "Today segmented share  {}",
                share(data.today.segment_bytes, data.today.stream_bytes)
            )),
            Line::raw(format!(
                "Today  {} retries · {} limits · {} errors",
                data.today.retry_requests, data.today.rate_limits, data.today.errors
            )),
            Line::raw(format!(
                "Dropped statistics records  {}",
                data.total.dropped_records
            )),
        ]);
    } else {
        lines.push(Line::raw("Today and all time   N/A"));
    }
    if !data.live.is_empty() {
        let shortest = data
            .live
            .iter()
            .map(|item| item.uptime_secs)
            .min()
            .unwrap_or(0);
        let longest = data
            .live
            .iter()
            .map(|item| item.uptime_secs)
            .max()
            .unwrap_or(0);
        let elapsed = if shortest == longest {
            uptime(shortest)
        } else {
            format!("{} – {}", uptime(shortest), uptime(longest))
        };
        lines.splice(
            0..0,
            [
                Line::styled(
                    if state.live_status == LiveStatus::Cached {
                        format!("Cached uptime {elapsed}")
                    } else {
                        format!("Running · uptime {elapsed}")
                    },
                    heading,
                ),
                Line::raw(format!(
                    "↓ {}  ↑ {}",
                    speed(sum(|item| item.speed.download_bytes_per_sec)),
                    speed(sum(|item| item.speed.upload_bytes_per_sec))
                )),
                Line::raw(format!(
                    "{} tasks · {} connections · {} tunnels",
                    sum(|item| item.active_tasks),
                    sum(|item| item.active_connections),
                    sum(|item| item.active_tunnels)
                )),
                Line::raw(""),
            ],
        );
    }
    let chart_height = if !data.live.is_empty() && area.height >= 17 && area.width >= 44 {
        (area.height - 10).min(15)
    } else {
        0
    };
    let text_height = (area.height - chart_height).min(lines.len() as u16);
    state.selected = state
        .selected
        .min(lines.len().saturating_sub(text_height as usize));
    frame.render_widget(
        Paragraph::new(lines).scroll((state.selected as u16, 0)),
        slice(area, 0, text_height),
    );
    if chart_height > 0 {
        trend(frame, slice(area, text_height, chart_height), data, heading);
    }
}

fn trend(frame: &mut Frame, area: Rect, data: &Data, style: Style) {
    let Some(last) = data
        .live
        .iter()
        .flat_map(|item| &item.trend)
        .map(|sample| sample.at)
        .max()
    else {
        frame.render_widget(Paragraph::new("Waiting for speed samples"), area);
        return;
    };
    let first = last.saturating_sub(59);
    let mut samples = BTreeMap::<i64, (u64, u64)>::new();
    for instance in &data.live {
        // Interpolate the last observation on a one-second grid. Avoid extending a stale series.
        let mut points = instance.trend.iter().peekable();
        let mut current = None;
        for at in first..=last {
            while points.peek().is_some_and(|point| point.at <= at) {
                current = points.next();
            }
            if let Some(point) = current.filter(|point| at - point.at <= 15) {
                let total = samples.entry(at).or_default();
                total.0 = total.0.saturating_add(point.download_bytes_per_sec);
                total.1 = total.1.saturating_add(point.upload_bytes_per_sec);
            }
        }
    }
    let max = samples
        .values()
        .map(|&(a, b)| a.max(b))
        .max()
        .unwrap_or(0)
        .max(1);
    type Points = Vec<(f64, f64)>;
    let mut runs = Vec::<(Points, Points)>::new();
    let mut previous = None;
    for (at, (down, up)) in samples {
        if previous.is_none_or(|last| at > last + 1) {
            runs.push((Vec::new(), Vec::new()));
        }
        if let Some((down_run, up_run)) = runs.last_mut() {
            let x = (at - first) as f64;
            down_run.push((x, down as f64));
            up_run.push((x, up as f64));
        }
        previous = Some(at);
    }
    let datasets = runs
        .iter()
        .flat_map(|(down, up)| {
            [
                Dataset::default()
                    .marker(Marker::Braille)
                    .graph_type(GraphType::Line)
                    .style(style)
                    .data(down),
                Dataset::default()
                    .marker(Marker::Dot)
                    .graph_type(GraphType::Line)
                    .data(up),
            ]
        })
        .collect();
    let chart = Chart::new(datasets)
        .block(Block::bordered().title(" Speed · last 60s   ⠉ Down  • Up "))
        .legend_position(None)
        .x_axis(Axis::default().bounds([0., 59.]).labels(["−59s", "now"]))
        .y_axis(
            Axis::default()
                .bounds([0., max as f64])
                .labels(["0".to_owned(), speed(max)]),
        );
    frame.render_widget(chart, area);
}

fn table(frame: &mut Frame, area: Rect, state: &mut State, data: &Data, style: Style) {
    let page = state.page();
    let rows = Rows::new(state, data);
    let mut top = match page {
        Page::Active => vec![format!(
            "{} tracked rows · {} connections · {} tunnels",
            rows.items.len(),
            data.live
                .iter()
                .map(|item| item.active_connections)
                .fold(0u64, u64::saturating_add),
            data.live
                .iter()
                .map(|item| item.active_tunnels)
                .fold(0u64, u64::saturating_add)
        )],
        Page::Acceleration if data.acceleration.reasons.is_empty() => {
            vec!["No recorded reasons for bypass or fallback".into()]
        }
        Page::Service => vec![format!(
            "BKMSD {} · {}",
            env!("CARGO_PKG_VERSION"),
            live_label(&state.live_status, data.live.len())
        )],
        _ => Vec::new(),
    };
    let searching = !state.query.is_empty() || (!rows.filter.is_empty() && rows.filter != "All");
    if !rows.sort.is_empty() {
        top.push(format!(
            "Sort  {}   Filter  {}   ·   {} rows",
            rows.sort,
            rows.filter,
            rows.items.len()
        ));
    }
    let keep = area.height.saturating_sub(3) as usize;
    top.truncate(keep);
    let offset = top.len() as u16;
    frame.render_widget(Paragraph::new(top.join("\n")), slice(area, 0, offset));
    let area = slice(area, offset, area.height - offset);
    if rows.items.is_empty() {
        let empty = if searching {
            "No matches in the loaded rows"
        } else {
            match page {
                Page::Active if data.live.is_empty() => "No live instances",
                Page::Active => "No tracked activity",
                Page::History => "No recorded downloads",
                Page::Domains => "No recorded domains",
                Page::Acceleration => "No recorded decision reasons",
                Page::Errors => "No recorded errors",
                _ => "No service information",
            }
        };
        frame.render_widget(Paragraph::new(empty), area);
        state.selected = 0;
        return;
    }

    state.selected = state.selected.min(rows.items.len() - 1);
    if area.height == 1 {
        let cells = rows.items[state.selected].cells(false, page);
        frame.render_widget(Paragraph::new(cells.join(" · ")).style(style), area);
        return;
    }
    let columns: &[(&str, u16)] = match page {
        Page::Active => &[
            ("Task / domain", 0),
            ("Speed", 12),
            ("Progress", 28),
            ("Method", 10),
            ("Seg / max", 9),
            ("Elapsed", 8),
            ("State", 8),
        ],
        Page::History | Page::Errors => &[
            ("Task / domain", 0),
            ("Status", 13),
            ("Delivered", 10),
            ("Ended", 18),
            ("Elapsed", 8),
            ("Average", 12),
            ("Method", 10),
        ],
        Page::Domains => &[
            ("Domain", 0),
            ("Download", 10),
            ("Upload", 10),
            ("Requests", 8),
            ("Files", 5),
            ("Accel", 6),
            ("Retry/req", 9),
            ("Limits", 6),
        ],
        Page::Acceleration => &[
            ("Measurement / decision reason", area.width / 2),
            ("Value", 0),
        ],
        _ => &[("Item", area.width / 3), ("Value", 0)],
    };
    let mut count = 1;
    let mut remaining = area
        .width
        .saturating_sub(if page == Page::Service { 14 } else { 16 });
    for &(_, width) in &columns[1..] {
        if width + 1 > remaining {
            break;
        }
        remaining -= width + 1;
        count += 1;
    }
    let columns = &columns[..count];
    let header = Row::new(columns.iter().map(|&(title, _)| title)).style(style);
    let height = area.height.saturating_sub(1).max(1) as usize;
    let first = state.selected.saturating_add(1).saturating_sub(height);
    let visible = rows
        .items
        .iter()
        .enumerate()
        .skip(first)
        .take(height)
        .map(|(index, item)| {
            let cells = item.cells(count > 3, page).into_iter().take(count);
            let selected = if index == state.selected {
                Style::default().add_modifier(Modifier::REVERSED)
            } else {
                Style::default()
            };
            Row::new(cells).style(selected)
        });
    let widths = columns.iter().map(|&(_, width)| {
        if width == 0 || count == 1 {
            Constraint::Fill(1)
        } else {
            Constraint::Length(width)
        }
    });
    frame.render_widget(Table::new(visible, widths).header(header), area);
}

fn share(segment: u64, stream: u64) -> String {
    percent(segment, segment.saturating_add(stream))
}

fn overlay(frame: &mut Frame, area: Rect, title: &str, text: &str, scroll: &mut u16, style: Style) {
    let width = area.width.min(84);
    let dialog = Rect::new(
        area.x + (area.width - width) / 2,
        area.y,
        width,
        area.height,
    );
    frame.render_widget(Clear, dialog);
    let block = if dialog.width >= 10 && dialog.height >= 3 {
        Block::bordered().title(Line::styled(title, style))
    } else {
        Block::default()
    };
    let inner = block.inner(dialog);
    let paragraph = Paragraph::new(text).wrap(Wrap { trim: false });
    let lines = paragraph.line_count(inner.width.max(1));
    *scroll = (*scroll).min(
        lines
            .saturating_sub(inner.height as usize)
            .min(u16::MAX as usize) as u16,
    );
    let paragraph = paragraph.scroll((*scroll, 0)).block(block);
    frame.render_widget(paragraph, dialog);
}

fn row(area: Rect, index: u16) -> Rect {
    slice(area, index, 1)
}

fn slice(area: Rect, start: u16, height: u16) -> Rect {
    Rect::new(
        area.x,
        area.y.saturating_add(start),
        area.width,
        height.min(area.height.saturating_sub(start)),
    )
}
