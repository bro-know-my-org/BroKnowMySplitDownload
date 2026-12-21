use std::io::{self, IsTerminal, Stdout};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use bkmsd_core::DecisionReason;
use crossterm::{
    cursor::Show,
    event::{Event, EventStream, KeyCode, KeyEventKind, KeyModifiers},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use futures_util::StreamExt;
use ratatui::{Terminal, backend::CrosstermBackend};
use tokio::time::{Instant, sleep_until};

use super::model::{Metrics, Mode, Snapshot, TaskRecord};
use crate::i18n::I18n;

macro_rules! message {
    ($i18n:expr, $key:literal, $($name:ident = $value:expr),+ $(,)?) => {
        $i18n.format($key, &[$((stringify!($name), &$value)),+])
    };
}

mod display;
mod rows;
#[cfg(test)]
mod tests;
mod view;

use super::labels::{entry, error, method, mode, outcome, reason};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Page {
    Overview,
    Active,
    History,
    Domains,
    Acceleration,
    Errors,
    Service,
}

impl Page {
    const ALL: [Self; 7] = [
        Self::Overview,
        Self::Active,
        Self::History,
        Self::Domains,
        Self::Acceleration,
        Self::Errors,
        Self::Service,
    ];
    const TITLE_KEYS: [&str; 7] = [
        "tui.page.overview",
        "tui.page.active",
        "tui.page.history",
        "tui.page.domains",
        "tui.page.acceleration",
        "tui.page.errors",
        "tui.page.service",
    ];
}

#[derive(Default)]
pub struct Data {
    pub live_warning: bool,
    pub history_warning: bool,
    pub live: Vec<Snapshot>,
    pub today: Metrics,
    pub total: Metrics,
    pub history: Vec<TaskRecord>,
    pub domains: Vec<DomainView>,
    pub acceleration: AccelerationView,
    pub errors: Vec<TaskRecord>,
    pub service: Vec<ServiceRow>,
}

#[derive(Clone, Debug)]
pub enum ServiceRow {
    Version,
    Mode(Mode),
    Database { state: DatabaseState, size: String },
    Sampling { sample: u64, flush: u64 },
    Diagnostic(super::doctor::CaDiagnostic),
}

#[derive(Clone, Copy, Debug)]
pub enum DatabaseState {
    Ready,
    Absent,
    Unavailable,
}

#[derive(Clone, Default)]
pub struct DomainView {
    pub domain: String,
    pub download_bytes: u64,
    pub upload_bytes: u64,
    pub requests: u64,
    pub downloads: u64,
    pub accelerated_downloads: u64,
    pub retries: u64,
    pub rate_limits: u64,
}

#[derive(Default)]
pub struct AccelerationView {
    pub segmented_bytes: u64,
    pub stream_bytes: u64,
    pub segmented_tasks: u64,
    pub completed_segmented_tasks: u64,
    pub probe_bytes: u64,
    pub retry_bytes: u64,
    pub discarded_segment_bytes: u64,
    pub peak_concurrency: Option<u64>,
    pub reasons: Vec<(DecisionReason, u64)>,
    pub estimate: Option<AccelerationEstimate>,
}

#[derive(Clone, Copy)]
pub struct AccelerationEstimate {
    pub samples: u64,
    pub baseline_bytes_per_sec: u64,
    pub actual_bytes_per_sec: u64,
    pub speedup: f64,
    pub saved_seconds: f64,
}

impl Data {
    fn update(&mut self, data: Self, page: Page, history: bool) {
        if !data.live_warning || !data.live.is_empty() {
            self.live = data.live;
        }
        if history && !data.history_warning {
            match page {
                Page::Overview => {
                    self.today = data.today;
                    self.total = data.total;
                }
                Page::History => self.history = data.history,
                Page::Domains => self.domains = data.domains,
                Page::Acceleration => self.acceleration = data.acceleration,
                Page::Errors => self.errors = data.errors,
                Page::Service => self.service = data.service,
                Page::Active => {}
            }
        }
    }
}

#[derive(Default)]
struct State {
    i18n: I18n,
    tab: usize,
    selected: usize,
    sort: usize,
    filter: usize,
    query: String,
    searching: bool,
    paused: bool,
    help: bool,
    detail: Option<rows::Item<'static>>,
    detail_scroll: u16,
    pages: [Availability; 7],
    live_status: LiveStatus,
}

#[derive(Clone, Copy, Default)]
struct Availability {
    loaded: bool,
    failed: bool,
}

#[derive(Default, PartialEq, Eq)]
enum LiveStatus {
    #[default]
    Pending,
    Ready,
    Partial,
    Cached,
    Unavailable,
}

#[derive(Debug, PartialEq)]
enum Action {
    None,
    Refresh,
    Navigate,
    Quit,
}

impl State {
    fn page(&self) -> Page {
        Page::ALL[self.tab]
    }

    fn availability(&self) -> Availability {
        if self.page() == Page::Active {
            Availability {
                loaded: matches!(
                    self.live_status,
                    LiveStatus::Ready | LiveStatus::Partial | LiveStatus::Cached
                ),
                failed: self.live_status == LiveStatus::Unavailable,
            }
        } else {
            self.pages[self.tab]
        }
    }

    fn live_updated(&mut self, warning: bool, fresh: &[Snapshot], cached: &[Snapshot]) {
        self.live_status = match (warning, fresh.is_empty(), cached.is_empty()) {
            (false, _, _) => LiveStatus::Ready,
            (true, false, _) => LiveStatus::Partial,
            (true, true, false) => LiveStatus::Cached,
            (true, true, true) => LiveStatus::Unavailable,
        };
    }

    fn event(&mut self, event: Event, data: &Data) -> Action {
        use KeyCode::*;
        let Event::Key(key) = event else {
            return Action::None;
        };
        if key.kind == KeyEventKind::Release {
            return Action::None;
        }
        if key.code == Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
            return Action::Quit;
        }
        if self.searching {
            match key.code {
                Esc => {
                    self.query.clear();
                    self.searching = false;
                }
                Enter => self.searching = false,
                Backspace => {
                    self.query.pop();
                }
                Char(c) if !c.is_control() && self.query.chars().count() < 256 => {
                    self.query.push(c)
                }
                _ => {}
            }
            self.selected = 0;
            return Action::None;
        }
        if key.code == Char('q') {
            return Action::Quit;
        }
        if key.code == Char('L') && key.kind == KeyEventKind::Press {
            self.i18n = self.i18n.toggle();
            return Action::None;
        }
        if self.help || self.detail.is_some() {
            match key.code {
                Esc | Char('?') => {
                    self.help = false;
                    self.detail = None;
                }
                Down | Char('j') => self.detail_scroll = self.detail_scroll.saturating_add(1),
                Up | Char('k') => self.detail_scroll = self.detail_scroll.saturating_sub(1),
                PageDown => self.detail_scroll = self.detail_scroll.saturating_add(10),
                PageUp => self.detail_scroll = self.detail_scroll.saturating_sub(10),
                _ => {}
            }
            return Action::None;
        }
        let tab = match key.code {
            Char(c @ '1'..='7') => c as usize - '1' as usize,
            Tab | Right => (self.tab + 1) % Page::ALL.len(),
            BackTab | Left => (self.tab + Page::ALL.len() - 1) % Page::ALL.len(),
            _ => self.tab,
        };
        if tab != self.tab {
            self.tab = tab;
            self.selected = 0;
            self.sort = 0;
            self.filter = 0;
            self.query.clear();
            return Action::Navigate;
        }
        match key.code {
            Char('?') | F(1) => {
                self.help = true;
                self.detail_scroll = 0;
            }
            Char('/') if self.page() != Page::Overview => {
                self.searching = true;
                self.query.clear();
            }
            Esc => {
                self.query.clear();
                self.selected = 0;
            }
            Char('s') => {
                self.sort += 1;
                self.selected = 0;
            }
            Char('f') => {
                self.filter += 1;
                self.selected = 0;
            }
            Char('p') | Char(' ') => {
                self.paused = !self.paused;
                if !self.paused {
                    return Action::Refresh;
                }
            }
            Char('r') => return Action::Refresh,
            Down | Char('j') => self.selected = self.selected.saturating_add(1),
            Up | Char('k') => self.selected = self.selected.saturating_sub(1),
            PageDown => self.selected = self.selected.saturating_add(10),
            PageUp => self.selected = self.selected.saturating_sub(10),
            Home => self.selected = 0,
            Enter if self.availability().loaded => {
                self.detail = rows::Rows::new(self, data)
                    .items
                    .get(self.selected)
                    .map(rows::Item::snapshot);
                self.detail_scroll = 0;
            }
            _ => {}
        }
        Action::None
    }
}

struct RestoreTerminal;
impl Drop for RestoreTerminal {
    fn drop(&mut self) {
        let _ = execute!(io::stdout(), LeaveAlternateScreen, Show);
        let _ = disable_raw_mode();
    }
}

/// Every load supplies live snapshots. Historical refreshes also supply data
/// for the selected page, including the service and CA summary.
pub async fn run(
    refresh_secs: u64,
    mut load: impl AsyncFnMut(Page, bool) -> Result<Data>,
    i18n: I18n,
) -> Result<()> {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        bail!("{}", i18n.text("tui.error.terminal_required"));
    }
    enable_raw_mode()?;
    let _restore = RestoreTerminal;
    execute!(io::stdout(), EnterAlternateScreen)?;
    let mut terminal = Terminal::new(CrosstermBackend::new(io::stdout()))?;
    let mut events = EventStream::new();
    let interrupt = shutdown();
    tokio::pin!(interrupt);
    let mut state = State {
        i18n,
        ..State::default()
    };
    let mut data = Data::default();
    let mut force = true;
    let mut tick = Instant::now();
    let mut next_history = [tick; 7];
    let refresh = Duration::from_secs(refresh_secs.max(1));
    let color = std::env::var_os("NO_COLOR").is_none();

    loop {
        draw(&mut terminal, &mut state, &data, color)?;
        if !force {
            tokio::select! {
                result = &mut interrupt => return Ok(result?),
                event = events.next() => match action(event, &mut state, &data)? {
                    Action::Quit => return Ok(()),
                    Action::Refresh => { force = true; continue; }
                    Action::Navigate => {
                        if !state.paused { tick = Instant::now(); }
                        continue;
                    }
                    Action::None => continue,
                },
                _ = sleep_until(tick), if !state.paused => {}
            }
        }
        let page = state.page();
        let page_index = state.tab;
        let historical =
            page != Page::Active && (force || Instant::now() >= next_history[page_index]);
        force = false;
        let request = load(page, historical);
        tokio::pin!(request);
        loop {
            tokio::select! {
                result = &mut interrupt => return Ok(result?),
                event = events.next() => {
                    match action(event, &mut state, &data)? {
                        Action::Quit => return Ok(()),
                        Action::Refresh => force = true,
                        Action::Navigate | Action::None => {}
                    }
                    draw(&mut terminal, &mut state, &data, color)?;
                }
                result = &mut request => {
                    match result {
                        Ok(fresh) => {
                            state.live_updated(fresh.live_warning, &fresh.live, &data.live);
                            if historical {
                                state.pages[page_index].failed = fresh.history_warning;
                                state.pages[page_index].loaded |= !fresh.history_warning;
                            }
                            data.update(fresh, page, historical);
                        }
                        Err(_) => {
                            state.live_updated(true, &[], &data.live);
                            if historical { state.pages[page_index].failed = true; }
                        }
                    }
                    if historical {
                        next_history[page_index] = Instant::now() + Duration::from_secs(10);
                    }
                    tick = if !state.paused && state.tab != page_index {
                        Instant::now()
                    } else {
                        Instant::now().checked_add(refresh).context(state.i18n.text("tui.error.refresh_interval"))?
                    };
                    break;
                }
            }
        }
    }
}

async fn shutdown() -> io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}

fn action(event: Option<io::Result<Event>>, state: &mut State, data: &Data) -> Result<Action> {
    Ok(match event.transpose()? {
        Some(event) => state.event(event, data),
        None => Action::Quit,
    })
}

fn draw(
    terminal: &mut Terminal<CrosstermBackend<Stdout>>,
    state: &mut State,
    data: &Data,
    color: bool,
) -> Result<()> {
    terminal.draw(|frame| view::render(frame, state, data, color))?;
    Ok(())
}
