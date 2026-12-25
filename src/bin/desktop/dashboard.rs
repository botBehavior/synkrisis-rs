//! Presentation only. Group failures by the next useful action. Retain
//! original reports for inspection without fitting them into a table cell.
use super::*;
use iced::widget::column;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Cause {
    Source,
    Access,
    Missing,
    Storage,
    Integrity,
    Limit,
    Network,
    Interrupted,
    Other,
}
impl Cause {
    fn classify(message: &str) -> Self {
        let s = message.to_ascii_lowercase();
        let any = |terms: &[&str]| terms.iter().any(|t| s.contains(t));
        if any(&["fresh url", "fresh source"]) {
            Self::Source
        } else if any(&[
            "no space left",
            "insufficient space",
            "insufficient disk",
            "disk full",
            "os error 28",
            "disk quota",
        ]) {
            Self::Storage
        } else if any(&[
            "403 forbidden",
            "401 unauthorized",
            "http 403",
            "http 401",
            "access denied",
            "permission denied",
        ]) {
            Self::Access
        } else if any(&["404 not found", "http 404", "410 gone"]) {
            Self::Missing
        } else if any(&["429 too many", "http 429", "rate limit"]) {
            Self::Limit
        } else if any(&[
            "mismatch",
            "digest did not match",
            "hash check failed",
            "checksum failed",
        ]) {
            Self::Integrity
        } else if any(&[
            "timed out",
            "timeout",
            "connection refused",
            "connection reset",
            "dns error",
            "network is unreachable",
        ]) {
            Self::Network
        } else {
            Self::Other
        }
    }
    fn title(self) -> &'static str {
        match self {
            Self::Source => "New URL required",
            Self::Access => "Access denied",
            Self::Missing => "Source unavailable",
            Self::Storage => "Disk full",
            Self::Integrity => "Verification failed",
            Self::Limit => "Rate limited",
            Self::Network => "Connection problem",
            Self::Interrupted => "Process interrupted",
            Self::Other => "Transfer failed",
        }
    }
    fn help(self) -> &'static str {
        match self {
            Self::Source => "Enter a fresh source URL in New before resuming.",
            Self::Access => "Check permissions and whether the download link has expired.",
            Self::Missing => "Check the revision and file path, or choose another mirror.",
            Self::Storage => "Free space on the destination volume before retrying.",
            Self::Integrity => "Check the expected digest and source revision before retrying.",
            Self::Limit => "Wait for the source’s retry interval before trying again.",
            Self::Network => "Check the connection or try an available mirror.",
            Self::Interrupted => "The process stopped before reporting completion.",
            Self::Other => "Open the report for the original error.",
        }
    }
}

impl Entry<'_> {
    fn failures(&self) -> usize {
        match &self.origin {
            Origin::Cli(r) => r
                .run
                .jobs
                .iter()
                .filter(|j| j.state == runs::State::Failed)
                .count(),
            Origin::Queue(jobs) => jobs.iter().filter(|j| j.status == Status::Failed).count(),
            _ => 0,
        }
    }
    pub(super) fn needs_review(&self) -> bool {
        self.group == Filter::Issues || self.failures() > 0
    }
    fn cause(&self) -> Cause {
        let message = match &self.origin {
            Origin::Cli(r) if r.interrupted => return Cause::Interrupted,
            Origin::Cli(r) => r.run.jobs.iter().find_map(|j| j.error.as_deref()),
            Origin::Queue(rows) => rows
                .iter()
                .find(|j| j.status == Status::Failed)
                .and_then(|j| {
                    if j.needs_source {
                        Some("fresh url")
                    } else {
                        j.detail.as_deref()
                    }
                }),
            _ => None,
        };
        Cause::classify(message.unwrap_or_default())
    }
    pub(super) fn brief(&self) -> bool {
        self.count() == 1
            && (matches!(self.group, Filter::Done | Filter::Stopped)
                || self.total.is_some_and(|t| t <= 32 * 1024 * 1024))
    }
    fn file_label(&self) -> String {
        match self.count() {
            0 => scope(self).to_owned(),
            1 => "1 file".into(),
            n => format!("{n} files"),
        }
    }
    pub(super) fn issue_label(&self) -> String {
        match self.failures() {
            0 => self.state.to_owned(),
            1 => "1 failed file".into(),
            n => format!("{n} failed files"),
        }
    }
}

// The landing view is intentionally bounded. The full lists keep their
// windowed scroll and sorts. No transfer receives focus merely by polling.
pub(super) fn home(
    entries: &[Entry],
    wide: bool,
    compact: bool,
    head: Element<'static, Message>,
    selected: Option<&Target>,
) -> Element<'static, Message> {
    let mut stack = column![].spacing(5).width(Fill);
    let section = |label: &'static str, count: usize, filter: Filter, color: Color| {
        row![
            text(label).size(16).color(TEXT_PRIMARY),
            text(count.to_string()).size(14).color(color),
            space().width(Fill),
            button(text("View all  →").size(13).color(color))
                .style(button::text)
                .on_press(Message::Desk(Action::Filter(filter)))
        ]
        .spacing(10)
        .align_y(iced::Center)
        .height(39)
    };
    let count = |f: Filter| entries.iter().filter(|e| f.includes(e)).count();
    let active = count(Filter::Active);
    let issues = count(Filter::Issues);
    let history = count(Filter::History);
    let paused = count(Filter::Paused);
    let seeds = count(Filter::Seeding);
    if active > 0 {
        stack = stack
            .push(section("Active transfers", active, Filter::Active, SKY))
            .push(head);
        for e in entries.iter().filter(|e| e.group == Filter::Active).take(8) {
            stack = stack.push(table_row(e, selected == Some(&e.key), wide, compact, false))
        }
    } else {
        stack = stack.push(
            container(
                row![
                    text("No active downloads").size(17).width(Fill),
                    button(text("Add transfer").size(13))
                        .style(ghost_button)
                        .on_press(Message::ToggleAdd),
                    button(text("Discover").size(13))
                        .style(ghost_button)
                        .on_press(Message::SelectTab(NavTab::Discover))
                ]
                .spacing(10)
                .align_y(iced::Center),
            )
            .padding([14, 16])
            .style(card_style),
        );
    }
    for (title, n, f, color, max) in [
        ("Needs attention", issues, Filter::Issues, WARNING, 3),
        ("Paused", paused, Filter::Paused, TEXT_MUTED, 2),
        ("Seeding", seeds, Filter::Seeding, ACCENT, 2),
        ("Recent activity", history, Filter::History, TEXT_MUTED, 4),
    ] {
        if n == 0 {
            continue;
        }
        stack = stack
            .push(space().height(7))
            .push(section(title, n, f, color));
        for e in entries.iter().filter(|e| f.includes(e)).take(max) {
            stack = stack.push(summary(e, f, selected == Some(&e.key)));
        }
    }
    scrollable(stack.padding(iced::Padding::default().right(10)))
        .height(Fill)
        .id("queue")
        .into()
}
pub(super) fn summary(e: &Entry, f: Filter, selected: bool) -> Element<'static, Message> {
    let issue = f == Filter::Issues;
    let color = if issue { WARNING } else { e.color() };
    let status = if issue { e.cause().title() } else { e.state };
    let note = if issue {
        e.issue_label()
    } else if e.group == Filter::Seeding {
        format!("{} sent", human(e.sent))
    } else {
        e.file_label()
    };
    let label = if issue { "Review" } else { "Details" };
    let line = row![
        container(
            text(e.name.clone())
                .size(14)
                .color(TEXT_PRIMARY)
                .wrapping(iced::widget::text::Wrapping::None)
        )
        .width(Fill)
        .clip(true),
        text(if issue {
            human(e.bytes)
        } else {
            units(e.total)
        })
        .size(13)
        .width(102)
        .color(TEXT_MUTED),
        text(note).size(13).width(136).color(TEXT_MUTED),
        text(status).size(13).width(164).color(color),
        text(label)
            .size(13)
            .width(68)
            .align_x(iced::Right)
            .color(if issue { WARNING } else { SKY })
    ]
    .align_y(iced::Center)
    .spacing(8);
    button(line)
        .height(ROW)
        .width(Fill)
        .padding([9, 16])
        .clip(true)
        .style(move |_, s| button::Style {
            background: Some(Background::Color(if selected {
                Color::from_rgb8(32, 56, 82)
            } else if matches!(s, button::Status::Hovered) {
                BG_SUBCARD
            } else {
                BG_CARD
            })),
            ..Default::default()
        })
        .on_press(Message::Desk(if issue {
            Action::Review(e.key.clone())
        } else {
            Action::Select(e.key.clone())
        }))
        .into()
}
impl Filter {
    pub(super) fn includes(self, e: &Entry) -> bool {
        match self {
            Self::All | Self::Home => true,
            Self::Issues => e.needs_review(),
            Self::History => matches!(e.group, Self::Done | Self::Stopped),
            _ => self == e.group,
        }
    }
}
pub(super) fn reports(
    e: &Entry,
    files: &[File],
    expanded: Option<usize>,
) -> Element<'static, Message> {
    let mut groups = std::collections::BTreeMap::<Cause, Vec<usize>>::new();
    for (i, f) in files.iter().enumerate() {
        if !f.failed {
            continue;
        }
        groups
            .entry(Cause::classify(f.error.as_deref().unwrap_or_default()))
            .or_default()
            .push(i);
    }
    let mut list = column![].spacing(10);
    if groups.is_empty() {
        list = list.push(text(e.cause().help()).size(14).color(WARNING));
    }
    for (cause, indices) in groups {
        let i = indices[0];
        let open = expanded == Some(i);
        let count = indices.len();
        list = list.push(
            row![
                column![
                    text(format!(
                        "{}   ·   {count} {}",
                        cause.title(),
                        if count == 1 { "file" } else { "files" }
                    ))
                    .size(15)
                    .color(WARNING),
                    text(cause.help()).size(13).color(TEXT_MUTED)
                ]
                .spacing(4)
                .width(Fill),
                chip(
                    if open { "Hide report" } else { "View report" },
                    open,
                    Action::Report(i)
                )
            ]
            .align_y(iced::Center),
        );
        if open {
            list = list.push(raw(&files[i]));
        }
    }
    if files.len() > 1 {
        list = list.push(
            row![
                text("Review individual files and their available actions.")
                    .size(13)
                    .color(TEXT_MUTED)
                    .width(Fill),
                chip("Open files", false, Action::Panel(Tab::Files))
            ]
            .align_y(iced::Center),
        )
    }
    if matches!(e.origin, Origin::Cli(_)) {
        list = list.push(
            text("Started from the command line. Rerun the original command to retry.")
                .size(13)
                .color(TEXT_MUTED),
        );
    }
    list.into()
}
pub(super) fn raw(file: &File) -> Element<'static, Message> {
    let message = file
        .error
        .as_deref()
        .unwrap_or("No further details recorded.");
    let mut v: String = message.chars().take(4096).collect();
    if v.len() < message.len() {
        v.push_str("…  (display shortened)")
    }
    container(
        column![
            row![
                text(file.path.clone()).size(13).width(Fill),
                copy("report", message.into())
            ]
            .align_y(iced::Center),
            text(v).size(12).color(TEXT_PRIMARY)
        ]
        .spacing(8),
    )
    .padding(10)
    .style(subcard_style)
    .width(Fill)
    .into()
}
pub(super) fn summary_header(f: Filter, count: usize) -> Element<'static, Message> {
    let issue = f == Filter::Issues;
    container(
        row![
            text(format!("{count} TRANSFERS")).width(Fill).size(12),
            text(if issue { "RECEIVED" } else { "SIZE" })
                .size(12)
                .width(102),
            text("FILES").size(12).width(136),
            text(if issue { "REASON" } else { "STATE" })
                .size(12)
                .width(164),
            space().width(68)
        ]
        .spacing(8),
    )
    .padding([8, 16])
    .width(Fill)
    .style(subcard_style)
    .into()
}

#[test]
fn grouped_reports_are_opt_in_and_mixed_runs_stay_active() {
    use serde_json::json;
    let job = json!({"state":"failed","destination":"README.md","bytes":0,"total":1600,"reused_bytes":0,"bytes_per_second":0,"error":"HTTP 403 Forbidden private detail"});
    let mut listed = runs::Listed {
        interrupted:false,
        run: serde_json::from_value(json!({"version":1,"pid":1,"started":0,"updated":1,"name":"tiles","finished":true,"jobs":vec![job;96]})).unwrap()
    };
    let e = Entry::cli(&listed);
    assert!(Filter::Issues.includes(&e) && !e.brief());
    let mut sim = iced_test::simulator(reports(&e, &files(&e), None));
    assert!(sim.find("Access denied   ·   96 files").is_ok());
    assert!(sim.find("HTTP 403 Forbidden private detail").is_err());
    sim.click("View report").unwrap();
    assert!(matches!(
        sim.into_messages().next(),
        Some(Message::Desk(Action::Report(0)))
    ));
    listed.run.finished = false;
    listed.run.jobs[0].state = runs::State::Transferring;
    let e = Entry::cli(&listed);
    assert!(Filter::Active.includes(&e) && Filter::Issues.includes(&e));
    listed.run.jobs.truncate(1);
    listed.run.finished = true;
    listed.run.jobs[0].state = runs::State::Cancelled;
    let e = Entry::cli(&listed);
    assert!(e.brief() && Filter::History.includes(&e) && !Filter::Issues.includes(&e));
}
