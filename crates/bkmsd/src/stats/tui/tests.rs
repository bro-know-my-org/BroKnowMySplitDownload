use crossterm::event::KeyEvent;
use ratatui::{Terminal, backend::TestBackend, text::Line};

use super::*;
use crate::{
    i18n::Language,
    stats::model::{ActiveTask, ErrorKind, Method, Outcome, Speed},
};

fn press(state: &mut State, data: &Data, code: KeyCode) -> Action {
    state.event(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)), data)
}

fn draw(state: &mut State, data: &Data, width: u16, height: u16) -> Vec<String> {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
    terminal
        .draw(|frame| view::render(frame, state, data, false))
        .unwrap();
    terminal
        .backend()
        .buffer()
        .content
        .chunks(width as usize)
        .map(|row| {
            let mut text = String::new();
            let mut index = 0;
            while index < row.len() {
                let symbol = row[index].symbol();
                let width = Line::raw(symbol).width().max(1);
                let end = index + width;
                assert!(end <= row.len(), "clipped wide cell at {index}");
                for cell in &row[index + 1..end] {
                    assert_eq!(cell.symbol(), " ");
                }
                text.push_str(symbol);
                index = end;
            }
            text
        })
        .collect()
}

fn task(filename: &str, delivered_bytes: u64) -> TaskRecord {
    TaskRecord {
        filename: Some(filename.into()),
        domain: Some("assets.test".into()),
        method: Method::Segmented,
        outcome: Outcome::Completed,
        detailed: true,
        delivered_bytes,
        size_bytes: Some(4096),
        ..TaskRecord::default()
    }
}

fn fixture() -> Data {
    let download = task("下载{count}.zip", 2048);
    let speed = Speed {
        at: 60,
        download_bytes_per_sec: 1024,
        upload_bytes_per_sec: 0,
    };
    Data {
        live: vec![Snapshot {
            schema_version: crate::stats::model::VERSION,
            pid: 17,
            entry: Default::default(),
            listen: Some("127.0.0.1:8080".parse().unwrap()),
            started_at: 10,
            uptime_secs: 50,
            mode: Mode::Detailed,
            metrics: Metrics::default(),
            active_tasks: 1,
            active_connections: 2,
            active_tunnels: 0,
            speed: speed.clone(),
            peak_download_bytes_per_sec: 1024,
            peak_upload_bytes_per_sec: 0,
            trend: vec![speed],
            active: vec![ActiveTask {
                id: 4,
                task: download.clone(),
                bytes_per_sec: 1024,
            }],
            storage: Default::default(),
        }],
        today: Metrics {
            upstream_bytes: 2048,
            ..Default::default()
        },
        history: vec![download.clone(), task("newer.zip", 4096)],
        errors: vec![TaskRecord {
            outcome: Outcome::Failed,
            error: Some(ErrorKind::Timeout),
            ..download
        }],
        domains: vec![DomainView {
            domain: "assets.test".into(),
            download_bytes: 2048,
            ..Default::default()
        }],
        acceleration: AccelerationView {
            reasons: vec![
                (DecisionReason::BelowThreshold, 4),
                (DecisionReason::Disabled, 1),
            ],
            estimate: Some(AccelerationEstimate {
                samples: 2,
                baseline_bytes_per_sec: 1024,
                actual_bytes_per_sec: 2048,
                speedup: 2.0,
                saved_seconds: 3.5,
            }),
            ..Default::default()
        },
        service: vec![
            ServiceRow::Version,
            ServiceRow::Mode(Mode::Detailed),
            ServiceRow::Database {
                state: DatabaseState::Ready,
                size: "2.0 KiB".into(),
            },
            ServiceRow::Sampling {
                sample: 2,
                flush: 3,
            },
        ],
        ..Default::default()
    }
}

fn loaded(language: Language) -> State {
    State {
        i18n: I18n::new(language),
        pages: [Availability {
            loaded: true,
            failed: false,
        }; 7],
        live_status: LiveStatus::Ready,
        ..Default::default()
    }
}

#[test]
fn all_pages_render_both_languages_at_supported_widths() {
    let data = fixture();
    let pages = [
        ("Traffic", "流量"),
        ("Speed", "速度"),
        ("Completed", "已完成"),
        ("Download", "下载量"),
        ("Segmented / stream", "分段 / 流式"),
        ("Timeout", "超时"),
        ("Database", "数据库"),
    ];
    for language in [Language::En, Language::Zh] {
        for (width, height) in [(40, 10), (80, 24), (132, 32)] {
            for (tab, (en, zh)) in pages.into_iter().enumerate() {
                let mut state = State {
                    tab,
                    ..loaded(language)
                };
                let lines = draw(&mut state, &data, width, height);
                let body = lines[1..lines.len() - 1].join("\n");
                let expected = if language == Language::En { en } else { zh };
                assert!(
                    body.contains(expected),
                    "{language:?} {width} {tab}: {body}"
                );
                assert!(lines[0].contains(state.i18n.text(Page::TITLE_KEYS[tab])));
                assert!(lines.last().unwrap().contains('?'));
                if (width, tab) == (40, 1) {
                    assert!(body.contains("1.0 KiB/s") && body.contains("50%"));
                }
            }
        }
    }
}

#[test]
fn tab_bar_uses_display_columns_in_both_languages() {
    let data = fixture();
    for language in [Language::En, Language::Zh] {
        let mut state = loaded(language);
        let full_width: usize = Page::TITLE_KEYS
            .iter()
            .map(|key| Line::raw(state.i18n.text(key)).width() + 4)
            .sum();
        let narrow = draw(&mut state, &data, full_width as u16 - 1, 10);
        assert!(narrow[0].contains("[Tab / L]"));
        let exact = draw(&mut state, &data, full_width as u16, 10);
        assert!(exact[0].contains(state.i18n.text(Page::TITLE_KEYS[6])));
        assert!(!exact[0].contains("BKMSD"));
    }
}

#[test]
fn visible_history_end_time_column_has_values_at_the_width_boundary() {
    let mut data = fixture();
    let ended = 1_760_000_000;
    for task in data.history.iter_mut().chain(&mut data.errors) {
        task.ended_at = ended;
    }
    let shown = super::display::timestamp(ended, true);
    for language in [Language::En, Language::Zh] {
        for page in [Page::History, Page::Errors] {
            for width in [56, 59] {
                let mut state = loaded(language);
                state.tab = Page::ALL
                    .iter()
                    .position(|candidate| *candidate == page)
                    .unwrap();
                let lines = draw(&mut state, &data, width, 10).join("\n");
                let header = state.i18n.text("tui.column.ended");
                assert!(lines.contains(header) && lines.contains(&shown), "{lines}");
            }
        }
    }
}

#[test]
fn language_switch_preserves_a_paused_detail_and_navigation_state() {
    let mut data = fixture();
    let mut state = State {
        tab: 2,
        selected: 1,
        query: "assets.test".into(),
        sort: 2,
        filter: 4,
        paused: true,
        ..loaded(Language::En)
    };
    assert_eq!(press(&mut state, &data, KeyCode::Enter), Action::None);
    let detail = draw(&mut state, &data, 80, 24).join("\n");
    assert!(detail.contains("下载{count}.zip") && detail.contains("Delivered 2.0 KiB"));
    data.history = vec![task("replacement.zip", 8192), task("different.zip", 4096)];
    state.detail_scroll = 3;
    assert_eq!(press(&mut state, &data, KeyCode::Char('L')), Action::None);
    assert_eq!(state.detail_scroll, 3);
    assert!(state.paused);
    assert_eq!(
        (state.tab, state.selected, state.sort, state.filter),
        (2, 1, 2, 4)
    );
    assert_eq!(state.query, "assets.test");
    let detail = draw(&mut state, &data, 80, 24).join("\n");
    assert_eq!(state.detail_scroll, 0);
    assert!(detail.contains("下载{count}.zip") && detail.contains("已传输 2.0 KiB"));
    assert!(!detail.contains("replacement.zip") && !detail.contains("Delivered"));
}

#[test]
fn help_and_search_handle_language_keys() {
    let data = fixture();
    let mut state = loaded(Language::En);
    assert_eq!(
        press(&mut state, &data, KeyCode::Char('2')),
        Action::Navigate
    );
    assert_eq!(press(&mut state, &data, KeyCode::Char('/')), Action::None);
    assert_eq!(press(&mut state, &data, KeyCode::Char('L')), Action::None);
    assert_eq!(state.query, "L");
    assert_eq!(state.i18n.language(), Language::En);
    press(&mut state, &data, KeyCode::Esc);
    press(&mut state, &data, KeyCode::F(1));
    for kind in [KeyEventKind::Repeat, KeyEventKind::Release] {
        state.event(
            Event::Key(KeyEvent::new_with_kind(
                KeyCode::Char('L'),
                KeyModifiers::SHIFT,
                kind,
            )),
            &data,
        );
        assert_eq!(state.i18n.language(), Language::En);
    }
    assert_eq!(press(&mut state, &data, KeyCode::Char('L')), Action::None);
    assert!(state.help);
    let lines = draw(&mut state, &data, 40, 10);
    assert!(
        lines
            .iter()
            .any(|line| line.contains('L') && line.contains("切换语言"))
    );
    press(&mut state, &data, KeyCode::PageDown);
    let lines = draw(&mut state, &data, 40, 10);
    assert!(
        lines
            .iter()
            .any(|line| line.contains("Ctrl+C") && line.contains("退出"))
    );
}

#[test]
fn search_and_sort_keep_stable_values_after_switching() {
    let data = fixture();
    let mut state = State {
        tab: 4,
        query: "e".into(),
        sort: 1,
        ..loaded(Language::En)
    };
    let reasons = |state: &State| {
        rows::Rows::new(state, &data)
            .items
            .into_iter()
            .filter_map(|item| match item {
                rows::Item::Reason(reason, _) => Some(reason),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    let before = reasons(&state);
    assert_eq!(
        before,
        [DecisionReason::Disabled, DecisionReason::BelowThreshold]
    );
    press(&mut state, &data, KeyCode::Char('L'));
    assert_eq!(reasons(&state), before);
}

#[test]
fn live_and_history_statuses_distinguish_cached_data() {
    let mut data = fixture();
    let mut state = State {
        tab: 1,
        ..loaded(Language::Zh)
    };
    state.live_status = LiveStatus::Pending;
    let display = |state: &mut State, data: &Data| draw(state, data, 40, 10).join("\n");
    assert!(display(&mut state, &data).contains("正在读取实时数据"));
    state.live_updated(false, &[], &[]);
    assert!(display(&mut state, &Data::default()).contains("无实时实例 · 历史模式"));
    state.live_updated(true, &data.live, &[]);
    assert!(display(&mut state, &data).contains("IPC 部分响应"));
    let failed = Data {
        live_warning: true,
        history_warning: true,
        ..Default::default()
    };
    state.live_updated(failed.live_warning, &failed.live, &data.live);
    data.update(failed, Page::History, true);
    assert!(display(&mut state, &data).contains("1 个缓存实例"));
    assert_eq!(data.live.len(), 1);
    assert_eq!(data.history.len(), 2);
    press(&mut state, &data, KeyCode::Char('3'));
    state.pages[2].failed = true;
    assert!(display(&mut state, &data).contains("历史刷新失败 · 显示缓存数据"));
    state.pages[2].loaded = false;
    assert!(display(&mut state, &data).contains("历史数据不可用"));
    press(&mut state, &data, KeyCode::Char('2'));
    state.live_updated(true, &[], &[]);
    assert!(display(&mut state, &Data::default()).contains("实时数据不可用"));
}
