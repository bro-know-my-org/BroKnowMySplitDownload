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
    Data, I18n, LiveStatus, Page, State,
    display::{bytes, clean, percent, speed, uptime},
    rows::Rows,
};

const HELP: [(&str, &str); 10] = [
    ("1–7/Tab/Shift+Tab", "tui.help.pages"),
    ("L", "tui.help.language"),
    ("↑/↓ j/k PgUp/PgDn", "tui.help.move"),
    ("Enter / Esc", "tui.help.details"),
    ("/", "tui.help.search"),
    ("s / f", "tui.help.sort_filter"),
    ("p / Space", "tui.help.pause"),
    ("r", "tui.help.refresh"),
    ("? / F1", "tui.help.open"),
    ("q / Ctrl+C", "tui.help.quit"),
];

fn live_label(i18n: I18n, status: &LiveStatus, count: usize) -> String {
    match status {
        LiveStatus::Pending => i18n.text("tui.live.pending").into(),
        LiveStatus::Ready if count == 0 => i18n.text("tui.live.empty").into(),
        LiveStatus::Ready => message!(i18n, "tui.live.ready", count = count),
        LiveStatus::Partial => message!(i18n, "tui.live.partial", count = count),
        LiveStatus::Cached => message!(i18n, "tui.live.cached", count = count),
        LiveStatus::Unavailable => i18n.text("tui.live.unavailable").into(),
    }
}

pub(super) fn render(frame: &mut Frame, state: &mut State, data: &Data, color: bool) {
    let area = frame.area();
    let i18n = state.i18n;
    let accent = if color {
        Style::default().fg(Color::Cyan)
    } else {
        Style::default()
    };
    let heading = accent.add_modifier(Modifier::BOLD);
    let page = state.availability();
    let live_status = live_label(i18n, &state.live_status, data.live.len());
    let status = if state.paused {
        message!(i18n, "tui.live.paused", status = live_status)
    } else {
        live_status
    };
    let history_warning = if !page.failed || state.page() == Page::Active {
        None
    } else if page.loaded {
        Some(i18n.text("tui.history.cached"))
    } else {
        Some(i18n.text("tui.history.unavailable"))
    };
    frame.render_widget(tabs(state, area.width, heading), row(area, 0));
    if area.height < 3 {
        let status = if history_warning.is_some() {
            message!(i18n, "tui.history.failed", status = status)
        } else {
            status
        };
        frame.render_widget(Paragraph::new(status), row(area, 1));
        return;
    }
    let footer = row(area, area.height - 1);
    if state.searching || !state.query.is_empty() {
        let query = clean(&state.query);
        let footer_text = if state.searching {
            format!("/ {query}▏")
        } else {
            format!("/ {query}  |  {status}")
        };
        frame.render_widget(Paragraph::new(footer_text).style(accent), footer);
    } else {
        let shortcuts = Line::styled(i18n.text("tui.footer.shortcuts"), accent);
        let shortcuts = if Line::raw(&status).width() + 2 + shortcuts.width() <= area.width as usize
        {
            shortcuts
        } else {
            Line::styled("?  L", accent)
        };
        let hint_width = (shortcuts.width() as u16).min(footer.width);
        let status_width = footer.width.saturating_sub(hint_width + 1);
        frame.render_widget(
            Line::styled(status, accent),
            Rect {
                width: status_width,
                ..footer
            },
        );
        frame.render_widget(
            shortcuts,
            Rect {
                x: footer.right() - hint_width,
                width: hint_width,
                ..footer
            },
        );
    }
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
            i18n.text("tui.live.failed")
        } else if state.paused {
            i18n.text("tui.page.paused")
        } else {
            i18n.text("tui.page.waiting")
        };
        frame.render_widget(Paragraph::new(message), body);
    } else {
        table(frame, body, state, data, heading);
    }
    if state.help {
        help(frame, body, i18n, &mut state.detail_scroll, heading);
    } else if let Some(detail) = &state.detail {
        overlay(
            frame,
            body,
            i18n.text("tui.dialog.details"),
            detail.detail(i18n),
            &mut state.detail_scroll,
            heading,
        );
    }
}

fn tabs(state: &State, width: u16, heading: Style) -> Line<'static> {
    let spans: Vec<_> = Page::TITLE_KEYS
        .iter()
        .enumerate()
        .map(|(index, key)| {
            let style = if index == state.tab {
                heading.add_modifier(Modifier::REVERSED)
            } else {
                Style::default()
            };
            Span::styled(format!(" {} {} ", index + 1, state.i18n.text(key)), style)
        })
        .collect();
    let line = Line::from(spans);
    if line.width() <= width as usize {
        line
    } else {
        Line::styled(
            format!(
                "BKMSD  {} {}   [Tab / L]",
                state.tab + 1,
                state.i18n.text(Page::TITLE_KEYS[state.tab])
            ),
            heading,
        )
    }
}

fn overview(frame: &mut Frame, area: Rect, state: &mut State, data: &Data, heading: Style) {
    let i18n = state.i18n;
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
    let mut lines = vec![Line::styled(i18n.text("tui.overview.traffic"), heading)];
    if state.availability().loaded {
        lines.extend([
            Line::raw(message!(
                i18n,
                "tui.overview.today",
                traffic = traffic(data.today)
            )),
            Line::raw(message!(
                i18n,
                "tui.overview.total",
                traffic = traffic(data.total)
            )),
            Line::raw(message!(
                i18n,
                "tui.overview.segment_share",
                share = percent(
                    i18n,
                    data.today.segment_bytes,
                    data.today
                        .segment_bytes
                        .saturating_add(data.today.stream_bytes)
                )
            )),
            Line::raw(message!(
                i18n,
                "tui.overview.events",
                retries = data.today.retry_requests,
                limits = data.today.rate_limits,
                errors = data.today.errors
            )),
            Line::raw(message!(
                i18n,
                "tui.overview.dropped",
                count = data.total.dropped_records
            )),
        ]);
    } else {
        lines.push(Line::raw(i18n.text("tui.overview.unavailable")));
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
                        message!(i18n, "tui.overview.cached_uptime", elapsed = elapsed)
                    } else {
                        message!(i18n, "tui.overview.uptime", elapsed = elapsed)
                    },
                    heading,
                ),
                Line::raw(format!(
                    "↓ {}  ↑ {}",
                    speed(sum(|item| item.speed.download_bytes_per_sec)),
                    speed(sum(|item| item.speed.upload_bytes_per_sec))
                )),
                Line::raw(message!(
                    i18n,
                    "tui.live.activity",
                    tasks = sum(|item| item.active_tasks),
                    connections = sum(|item| item.active_connections),
                    tunnels = sum(|item| item.active_tunnels)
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
        trend(
            frame,
            slice(area, text_height, chart_height),
            data,
            i18n,
            heading,
        );
    }
}

fn trend(frame: &mut Frame, area: Rect, data: &Data, i18n: I18n, style: Style) {
    let Some(last) = data
        .live
        .iter()
        .flat_map(|item| &item.trend)
        .map(|sample| sample.at)
        .max()
    else {
        frame.render_widget(Paragraph::new(i18n.text("tui.chart.waiting")), area);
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
        .block(Block::bordered().title(i18n.text("tui.chart.title")))
        .legend_position(None)
        .x_axis(
            Axis::default()
                .bounds([0., 59.])
                .labels(["−59s", i18n.text("tui.chart.now")]),
        )
        .y_axis(
            Axis::default()
                .bounds([0., max as f64])
                .labels(["0".to_owned(), speed(max)]),
        );
    frame.render_widget(chart, area);
}

fn table(frame: &mut Frame, area: Rect, state: &mut State, data: &Data, style: Style) {
    let page = state.page();
    let i18n = state.i18n;
    let rows = Rows::new(state, data);
    let mut top = match page {
        Page::Active => vec![message!(
            i18n,
            "tui.active.summary",
            rows = rows.items.len(),
            connections = data
                .live
                .iter()
                .map(|item| item.active_connections)
                .fold(0u64, u64::saturating_add),
            tunnels = data
                .live
                .iter()
                .map(|item| item.active_tunnels)
                .fold(0u64, u64::saturating_add)
        )],
        Page::Acceleration if data.acceleration.reasons.is_empty() => {
            vec![i18n.text("tui.acceleration.no_reasons").into()]
        }
        Page::Service => vec![message!(
            i18n,
            "tui.service.summary",
            version = env!("CARGO_PKG_VERSION"),
            status = live_label(i18n, &state.live_status, data.live.len())
        )],
        _ => Vec::new(),
    };
    let searching = !state.query.is_empty() || rows.filter_active;
    if let (Some(sort), Some(filter)) = (rows.sort, rows.filter) {
        let labels = message!(
            i18n,
            "tui.table.selection",
            sort = sort,
            filter = filter,
            count = rows.items.len()
        );
        let labels = if Line::raw(&labels).width() <= area.width as usize {
            labels
        } else {
            message!(
                i18n,
                "tui.table.selection_compact",
                sort = sort,
                filter = filter
            )
        };
        top.push(labels);
    }
    let keep = area.height.saturating_sub(3) as usize;
    top.truncate(keep);
    let offset = top.len() as u16;
    frame.render_widget(Paragraph::new(top.join("\n")), slice(area, 0, offset));
    let area = slice(area, offset, area.height - offset);
    if rows.items.is_empty() {
        let empty = if searching {
            i18n.text("tui.empty.matches")
        } else {
            match page {
                Page::Active if data.live.is_empty() => i18n.text("tui.empty.instances"),
                Page::Active => i18n.text("tui.empty.activity"),
                Page::History => i18n.text("tui.empty.downloads"),
                Page::Domains => i18n.text("tui.empty.domains"),
                Page::Acceleration => i18n.text("tui.empty.decisions"),
                Page::Errors => i18n.text("tui.empty.errors"),
                _ => i18n.text("tui.empty.service"),
            }
        };
        frame.render_widget(Paragraph::new(empty), area);
        state.selected = 0;
        return;
    }

    state.selected = state.selected.min(rows.items.len() - 1);
    if area.height == 1 {
        let cells = rows.items[state.selected].cells(i18n, 3, false, page);
        frame.render_widget(Paragraph::new(cells.join(" · ")).style(style), area);
        return;
    }
    let columns: &[(&str, u16)] = match page {
        Page::Active => &[
            ("tui.column.task", 0),
            ("tui.column.speed", 12),
            (
                "tui.column.progress",
                if area.width >= 60 { 28 } else { 14 },
            ),
            ("tui.column.method", 10),
            ("tui.column.concurrency", 9),
            ("tui.column.elapsed", 8),
            ("tui.column.state", 8),
        ],
        Page::History | Page::Errors => &[
            ("tui.column.task", 0),
            ("tui.column.status", 13),
            ("tui.column.delivered", 10),
            ("tui.column.ended", 18),
            ("tui.column.elapsed", 8),
            ("tui.column.average", 12),
            ("tui.column.method", 10),
        ],
        Page::Domains => &[
            ("tui.column.domain", 0),
            ("tui.column.download", 10),
            ("tui.column.upload", 10),
            ("tui.column.requests", 8),
            ("tui.column.files", 5),
            ("tui.column.accelerated", 6),
            ("tui.column.retry_share", 9),
            ("tui.column.limits", 6),
        ],
        Page::Acceleration => &[
            ("tui.column.measurement", area.width / 2),
            ("tui.column.value", 0),
        ],
        _ => &[("tui.column.item", area.width / 3), ("tui.column.value", 0)],
    };
    let columns: Vec<_> = columns
        .iter()
        .map(|&(key, width)| {
            let title = i18n.text(key);
            let width = if width == 0 {
                0
            } else {
                width.max(Line::raw(title).width() as u16)
            };
            (title, width)
        })
        .collect();
    let mut count = 1;
    let mut remaining = area.width.saturating_sub(12);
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
            let cells = item
                .cells(i18n, count, area.width >= 60, page)
                .into_iter()
                .take(count);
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

fn help(frame: &mut Frame, area: Rect, i18n: I18n, scroll: &mut u16, style: Style) {
    let (dialog, block) = dialog(frame, area, i18n.text("tui.dialog.help"), style);
    let inner = block.inner(dialog);
    frame.render_widget(block, dialog);
    *scroll = (*scroll).min((HELP.len() as u16).saturating_sub(inner.height.max(1)));
    let keys = HELP
        .iter()
        .map(|(keys, _)| Line::raw(*keys).width())
        .max()
        .unwrap_or(0) as u16;
    let widths = [
        Constraint::Length(keys.min(inner.width / 2)),
        Constraint::Fill(1),
    ];
    let rows = HELP
        .iter()
        .skip(*scroll as usize)
        .map(|&(keys, key)| Row::new([keys, i18n.text(key)]));
    frame.render_widget(Table::new(rows, widths), inner);
}

fn dialog(frame: &mut Frame, area: Rect, title: &str, style: Style) -> (Rect, Block<'static>) {
    let width = area.width.min(84);
    let dialog = Rect::new(
        area.x + (area.width - width) / 2,
        area.y,
        width,
        area.height,
    );
    frame.render_widget(Clear, dialog);
    let block = if dialog.width >= 10 && dialog.height >= 3 {
        Block::bordered().title(Line::styled(title.to_owned(), style))
    } else {
        Block::default()
    };
    (dialog, block)
}

fn overlay(
    frame: &mut Frame,
    area: Rect,
    title: &str,
    lines: Vec<String>,
    scroll: &mut u16,
    style: Style,
) {
    let (dialog, block) = dialog(frame, area, title, style);
    let inner = block.inner(dialog);
    let paragraph = Paragraph::new(lines.into_iter().map(Line::raw).collect::<Vec<_>>())
        .wrap(Wrap { trim: false });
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
