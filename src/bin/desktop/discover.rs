//! Catalog view. Queries and parsing live in the library so every surface shares them.
use anyhow::Result;
pub use synkrisis::index::*;
#[derive(Default)]
pub struct Editor {
    open: bool,
    name: String,
    address: String,
    kind: Option<Kind>,
}
#[derive(Debug, Clone)]
pub enum Edit {
    Toggle,
    Name(String),
    Address(String),
    Kind(Kind),
    Add,
    Remove(usize),
    Save,
}
impl Desktop {
    pub(super) fn edit_index(&mut self, event: Edit) -> Result<()> {
        let edit = &mut self.editor;
        match event {
            Edit::Toggle => edit.open = !edit.open,
            Edit::Name(n) => edit.name = n,
            Edit::Address(a) => edit.address = a,
            Edit::Kind(k) => edit.kind = Some(k),
            Edit::Remove(i) => {
                if i < self.indexes.len() {
                    self.indexes.remove(i);
                    self.results = Results::default()
                }
            }
            Edit::Add => {
                let mut rows = self.indexes.clone();
                rows.push(Source {
                    name: edit.name.trim().into(),
                    endpoint: edit.address.trim().into(),
                    kind: edit.kind.unwrap_or(Kind::Torznab),
                    enabled: true,
                });
                validate(&rows)?;
                self.indexes = rows;
                edit.open = true;
                edit.name.clear();
                edit.address.clear();
            }
            Edit::Save => {
                validate(&self.indexes)?;
                let path = &self.discovery_path;
                // Never replace an unreadable or malformed source file.
                load(path)?;
                let tmp = path.with_extension(format!("{}.tmp", synkrisis::sharing::nonce()?));
                let mut file = std::fs::File::create_new(&tmp)?;
                use std::io::Write;
                file.write_all(&serde_json::to_vec_pretty(&self.indexes)?)?;
                file.sync_all()?;
                drop(file);
                std::fs::rename(tmp, path)?;
                self.copied_notice = Some("Discovery sources saved".into());
            }
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Order {
    #[default]
    Relevance,
    Seeds,
    Size,
    Personal,
}
use super::{
    ACCENT, Desktop, Message, TEXT_MUTED, WARNING, ghost_button, human, nav_button_style,
    primary_button, subcard_style,
};
use iced::{
    Element, Fill,
    widget::{button, checkbox, column, container, row, scrollable, space, text, text_input},
};

fn words(name: &str) -> impl Iterator<Item = String> + '_ {
    name.split(|c: char| !c.is_alphanumeric())
        .filter(|w| w.len() >= 3 && w.chars().any(char::is_alphabetic))
        .map(str::to_lowercase)
}
impl Desktop {
    pub(super) fn catalog_view(&self) -> Element<'_, Message> {
        let mut switches = row![].spacing(16).align_y(iced::Center);
        for (i, s) in self.indexes.iter().enumerate() {
            switches = switches.push(
                checkbox(s.enabled)
                    .label(s.name.as_str())
                    .on_toggle(move |v| Message::Source(i, v))
                    .size(15)
                    .text_size(14),
            );
        }
        let ready = !self.searching && self.indexes.iter().any(|s| s.enabled);
        let mut header = column![
            row![
                text("Discover").size(25),
                space().width(Fill),
                button(
                    text(if self.editor.open {
                        "Back to search"
                    } else {
                        "Manage sources"
                    })
                    .size(13)
                )
                .style(ghost_button)
                .on_press_maybe(
                    (!self.searching && !self.indexes.is_empty())
                        .then_some(Message::EditIndex(Edit::Toggle))
                )
            ]
            .align_y(iced::Center),
        ]
        .spacing(10);
        if self.editor.open || self.indexes.is_empty() {
            let ed = &self.editor;
            let mut list = column![].spacing(8);
            for (i, s) in self.indexes.iter().enumerate() {
                list = list.push(
                    row![
                        checkbox(s.enabled)
                            .label(s.name.as_str())
                            .on_toggle(move |v| Message::Source(i, v))
                            .width(180),
                        text(s.kind.to_string()).width(125).size(14),
                        text(&s.endpoint).size(13).width(Fill),
                        button("Remove")
                            .style(ghost_button)
                            .on_press(Message::EditIndex(Edit::Remove(i)))
                    ]
                    .align_y(iced::Center),
                );
            }
            return header.push(text("Your indexes").size(20))
        .push(text("Use a searchable index endpoint. A tracker announce URL alone has no catalog. Use public HTTPS addresses without keys or passwords.").size(14).color(TEXT_MUTED))
        .push(row![text_input("Name",&ed.name).width(160).on_input(|s|Message::EditIndex(Edit::Name(s))),iced::widget::pick_list([Kind::Torznab,Kind::Json,Kind::Hub,Kind::OpenFace,Kind::HuggingBay,Kind::NostrFace,Kind::BitFace],Some(ed.kind.unwrap_or(Kind::Torznab)),|k|Message::EditIndex(Edit::Kind(k))),text_input("https://…",&ed.address).on_input(|s|Message::EditIndex(Edit::Address(s))),button("Add").style(primary_button).on_press(Message::EditIndex(Edit::Add))].spacing(9))
        .push(text(format!("Changes apply to this session. Save to keep them in {}",self.discovery_path.display())).size(13).color(TEXT_MUTED))
        .push(row![button("Save sources").style(primary_button).on_press(Message::EditIndex(Edit::Save)),button("Reload from disk").style(ghost_button).on_press(Message::ReloadIndexes)].spacing(10))
        .push(scrollable(list).height(Fill)).into();
        }
        header=header.push(scrollable(switches).direction(scrollable::Direction::Horizontal(Default::default())).height(32))
 .push(row![text_input("Search selected catalogs and trackers",&self.query).padding(11).on_input(Message::Query).on_submit(Message::Search(false)),button(if self.searching{"Searching…"}else{"Search"}).style(primary_button).padding([11,18]).on_press_maybe((ready&&!self.query.trim().is_empty()).then_some(Message::Search(false))),button("Trending").style(ghost_button).padding([11,18]).on_press_maybe(ready.then_some(Message::Search(true)))].spacing(9))
 .push(text("Search and Trending contact checked sources. Personal ranking uses names in your library and recent transfers on this device.").size(13).color(TEXT_MUTED));
        let mut hits: Vec<_> = self
            .results
            .hits
            .iter()
            .filter(|h| {
                (!self.seeded_only || h.seeds.is_some_and(|n| n > 0))
                    && self.indexes.iter().any(|s| s.enabled && s.name == h.source)
            })
            .collect();
        let mut interests = std::collections::HashMap::<String, usize>::new();
        if self.order == Order::Personal || self.results.hits.is_empty() {
            for name in self
                .catalog
                .iter()
                .map(|c| {
                    c.name
                        .split_once("   ·   ")
                        .map_or(c.name.as_str(), |(name, _)| name)
                })
                .chain(self.runs.iter().map(|r| r.run.name.as_str()))
                .chain(
                    self.snapshot
                        .jobs
                        .iter()
                        .filter_map(|j| j.destination.file_name()?.to_str()),
                )
            {
                for w in words(name) {
                    *interests.entry(w).or_default() += 1
                }
            }
        }
        if self.results.hits.is_empty()
            && self.results.errors.is_empty()
            && self.results.term.is_empty()
            && !self.results.trending
        {
            let mut topics: Vec<_> = interests
                .into_iter()
                .filter(|(w, _)| {
                    !matches!(
                        w.as_str(),
                        "bin" | "safetensors" | "json" | "seed" | "http" | "https"
                    )
                })
                .collect();
            topics.sort_by_key(|(word, count)| (std::cmp::Reverse(*count), word.clone()));
            if topics.is_empty() {
                return header
                    .push(text("Try Trending for a snapshot of your selected catalogs.").size(16))
                    .into();
            }
            let mut list = column![].spacing(8);
            if self.catalog.iter().any(|r| !r.magnet.is_empty()) {
                list=list.push(text("Linked torrents").size(18)).push(text("Saved on this device. Open a record to review its folder and sharing controls.").size(13).color(TEXT_MUTED));
                for r in self.catalog.iter().filter(|r| !r.magnet.is_empty()).take(6) {
                    let details = format!(
                        "{}    /    {}    /    {}",
                        human(r.total_bytes),
                        r.info_hash.chars().take(12).collect::<String>(),
                        if r.torrent_path.is_some() {
                            "Check before seeding"
                        } else {
                            "Reference only"
                        }
                    );
                    list = list.push(
                        container(
                            row![
                                column![
                                    text(&r.name).size(15),
                                    text(details).size(12).color(ACCENT)
                                ]
                                .spacing(4)
                                .width(Fill),
                                button(text("Copy magnet").size(13))
                                    .style(ghost_button)
                                    .on_press(Message::CopyText("magnet".into(), r.magnet.clone())),
                                button(text("In Library").size(13))
                                    .style(ghost_button)
                                    .on_press(Message::OpenRecord(r.info_hash.clone()))
                            ]
                            .align_y(iced::Center)
                            .spacing(8),
                        )
                        .padding([9, 14])
                        .style(subcard_style),
                    )
                }
            }
            list = list
                .push(space().height(8))
                .push(text("From your library and recent transfers").size(18))
                .push(
                    text("Frequent terms on this device. Select one to fill the search box.")
                        .color(TEXT_MUTED)
                        .size(13),
                );
            for (word, count) in topics.into_iter().take(10) {
                list = list.push(
                    button(
                        row![
                            text(word.clone()).size(15).width(Fill),
                            text(format!("{count} mentions")).size(13).color(ACCENT)
                        ]
                        .align_y(iced::Center),
                    )
                    .width(Fill)
                    .padding([9, 14])
                    .style(ghost_button)
                    .on_press(Message::Query(word)),
                );
            }
            return header.push(scrollable(list).height(Fill)).into();
        }
        let affinity = |h: &Hit| {
            words(&h.name)
                .filter_map(|w| interests.get(&w))
                .sum::<usize>()
        };
        match self.order {
            Order::Personal => hits.sort_by_cached_key(|h| std::cmp::Reverse(affinity(h))),
            Order::Seeds => hits.sort_by_key(|h| std::cmp::Reverse(h.seeds)),
            Order::Size => hits.sort_by_key(|h| std::cmp::Reverse(h.size)),
            _ => (),
        }
        let mut groups = aggregate(&hits.into_iter().cloned().collect::<Vec<_>>());
        match self.order {
            Order::Seeds => groups.sort_by_key(|g| {
                std::cmp::Reverse(
                    g.platforms
                        .iter()
                        .filter_map(|p| p.seeds)
                        .max()
                        .unwrap_or(0),
                )
            }),
            Order::Size => groups.sort_by_key(|g| {
                std::cmp::Reverse(g.platforms.iter().filter_map(|p| p.size).max().unwrap_or(0))
            }),
            Order::Personal => groups.sort_by_cached_key(|g| {
                std::cmp::Reverse(
                    words(&g.name)
                        .filter_map(|w| interests.get(&w))
                        .sum::<usize>(),
                )
            }),
            _ => (),
        }
        let platforms: std::collections::HashSet<&str> = groups
            .iter()
            .flat_map(|g| g.platforms.iter().map(|p| p.source.as_str()))
            .collect();
        let mut controls = row![
            text(format!(
                "{} releases across {} sources   ·   {}",
                groups.len(),
                platforms.len(),
                if self.results.trending {
                    "Trending"
                } else {
                    &self.results.term
                }
            ))
            .width(Fill)
            .size(15)
        ]
        .spacing(8)
        .align_y(iced::Center);
        for (order, label) in [
            (Order::Relevance, "Default"),
            (Order::Seeds, "Most seeds"),
            (Order::Size, "Largest"),
            (Order::Personal, "For me"),
        ] {
            controls = controls.push(
                button(text(label).size(13))
                    .style(nav_button_style(order == self.order))
                    .on_press(Message::Order(order)),
            );
        }
        controls = controls.push(
            checkbox(self.seeded_only)
                .label("Has seeds")
                .size(15)
                .text_size(13)
                .on_toggle(Message::Seeded),
        );
        let mut list = column![].spacing(3);
        for e in &self.results.errors {
            list = list.push(text(e).size(13).color(WARNING));
        }
        if self.results.trending {
            list=list.push(text("Each platform keeps its own metrics — seed counts, trend scores and sizes are shown per source, never blended.").size(13).color(TEXT_MUTED));
        }
        let known: std::collections::HashSet<_> = self
            .catalog
            .iter()
            .map(|r| r.info_hash.to_ascii_lowercase())
            .collect();
        for g in groups {
            let mut lines = column![].spacing(2);
            for p in &g.platforms {
                let mut bits = vec![p.source.clone()];
                if let Some(n) = p.seeds {
                    bits.push(format!("{n} seeds"))
                }
                if let Some(n) = p.size {
                    bits.push(human(n))
                }
                if let Some(n) = p.trend {
                    bits.push(format!("Trend {n}"))
                }
                if let Some(n) = p.downloads {
                    bits.push(format!("{n} downloads"))
                }
                lines = lines.push(text(bits.join("    /    ")).size(12).color(ACCENT))
            }
            if self.order == Order::Personal {
                let match_count = words(&g.name)
                    .filter_map(|w| interests.get(&w))
                    .sum::<usize>();
                lines = lines.push(
                    text(format!("Local match {match_count}"))
                        .size(12)
                        .color(ACCENT),
                )
            }
            let mut line = row![
                column![text(g.name.clone()).size(15), lines]
                    .spacing(4)
                    .width(Fill)
            ]
            .align_y(iced::Center)
            .spacing(8);
            if let Some((hash, magnet)) = g.platforms.iter().find_map(|p| p.magnet.as_ref()) {
                if known.contains(hash) {
                    line = line.push(
                        button(text("In Library").size(13))
                            .style(primary_button)
                            .on_press(Message::OpenRecord(hash.clone())),
                    );
                }
                line = line.push(
                    button(text("Copy magnet").size(13))
                        .style(ghost_button)
                        .on_press(Message::CopyText("magnet".into(), magnet.clone())),
                );
            }
            if let Some(hub) = g.platforms.iter().find(|p| p.kind == Kind::Hub) {
                line = line.push(
                    button(text("Browse files").size(13))
                        .style(ghost_button)
                        .on_press_maybe(
                            (!self.searching)
                                .then(|| Message::Inspect(g.name.clone(), hub.link.clone())),
                        ),
                );
            }
            if let Some(first) = g.platforms.first() {
                line = line.push(
                    button(
                        text(if first.kind == Kind::OpenFace {
                            "Copy torrent URL"
                        } else {
                            "Copy link"
                        })
                        .size(13),
                    )
                    .style(ghost_button)
                    .on_press(Message::CopyText("source link".into(), first.link.clone())),
                );
            }
            list = list.push(container(line).style(subcard_style).padding([9, 14]));
        }

        header
            .push(controls)
            .push(scrollable(list).id("results").height(Fill))
            .into()
    }
}
