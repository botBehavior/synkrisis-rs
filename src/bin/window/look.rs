//! The few styles every part of the window shares.
use iced::{
    Color, Element, Font, font,
    widget::{button, scrollable, text, text_input},
};

pub const GROUND: Color = Color::from_rgb(0.028, 0.031, 0.042);
pub const INK: Color = Color::from_rgb(0.93, 0.93, 0.92);
pub const SOFT: Color = Color::from_rgb(0.60, 0.62, 0.67);
pub const GOLD: Color = Color::from_rgb(1.0, 0.78, 0.38);
pub const TROUBLE: Color = Color::from_rgb(1.0, 0.47, 0.47);
pub const STRONG: Font = Font {
    weight: font::Weight::Semibold,
    ..Font::with_name("Adwaita Sans")
};

pub fn rail() -> scrollable::Direction {
    scrollable::Direction::Vertical(scrollable::Scrollbar::new().width(5).scroller_width(5))
}

pub fn quiet(lift: f32) -> button::Style {
    button::Style {
        background: (lift > 0.).then(|| Color::from_rgb(lift, lift + 0.004, lift + 0.016).into()),
        text_color: INK,
        border: iced::border::rounded(12),
        ..Default::default()
    }
}

pub fn field(status: text_input::Status) -> text_input::Style {
    text_input::Style {
        background: Color::from_rgb(0.068, 0.073, 0.092).into(),
        border: iced::border::rounded(10).width(1).color(
            if matches!(status, text_input::Status::Focused { .. }) {
                Color::from_rgb(0.42, 0.44, 0.50)
            } else {
                Color::from_rgb(0.14, 0.15, 0.18)
            },
        ),
        icon: SOFT,
        placeholder: SOFT,
        value: INK,
        selection: Color::from_rgb(0.28, 0.30, 0.38),
    }
}

fn filled<'a, M: Clone + 'a>(
    label: impl text::IntoFragment<'a>,
    press: Option<M>,
    [rest, hover, off]: [Color; 3],
    ink: Color,
) -> Element<'a, M> {
    button(text(label).size(14).wrapping(text::Wrapping::None))
        .padding([9, 15])
        .style(move |_, status| button::Style {
            background: Some(
                match status {
                    button::Status::Hovered | button::Status::Pressed => hover,
                    button::Status::Disabled => off,
                    _ => rest,
                }
                .into(),
            ),
            text_color: match status {
                button::Status::Disabled => SOFT,
                _ => ink,
            },
            border: iced::border::rounded(9),
            ..Default::default()
        })
        .on_press_maybe(press)
        .into()
}

const RAISED: Color = Color::from_rgb(0.092, 0.098, 0.122);

pub fn solid<'a, M: Clone + 'a>(
    label: impl text::IntoFragment<'a>,
    press: Option<M>,
) -> Element<'a, M> {
    filled(label, press, [INK, Color::WHITE, RAISED], GROUND)
}

pub fn plain<'a, M: Clone + 'a>(
    label: impl text::IntoFragment<'a>,
    press: Option<M>,
) -> Element<'a, M> {
    let hover = Color::from_rgb(0.145, 0.153, 0.185);
    filled(label, press, [RAISED, hover, RAISED], INK)
}

/// Marks what is online because of you.
pub fn golden<'a, M: Clone + 'a>(
    label: impl text::IntoFragment<'a>,
    press: Option<M>,
) -> Element<'a, M> {
    let rest = Color::from_rgb(0.17, 0.13, 0.06);
    let hover = Color::from_rgb(0.24, 0.18, 0.08);
    filled(label, press, [rest, hover, rest], GOLD)
}

pub fn tab<'a, M: Clone + 'a>(
    label: impl text::IntoFragment<'a>,
    on: bool,
    press: M,
) -> Element<'a, M> {
    button(text(label).size(16).font(if on {
        STRONG
    } else {
        Font::with_name("Adwaita Sans")
    }))
    .padding([6, 0])
    .style(move |_, status| button::Style {
        background: None,
        text_color: if on || matches!(status, button::Status::Hovered) {
            INK
        } else {
            SOFT
        },
        ..Default::default()
    })
    .on_press(press)
    .into()
}
