//! The comparison, drawn on the GPU: one lane per copy, one byte axis for all of them.
use std::sync::Arc;

use bytemuck::{Pod, Zeroable};
use iced::widget::shader::{self, Viewport};
use iced::{Event, Rectangle, mouse, wgpu};
use synkrisis::artifact::{Comparison, Verdict};

pub const LANES: usize = 14;
pub const YOURS: f32 = 58.;
pub const OTHER: f32 = 30.;
pub const GAP: f32 = 16.;
const MARK: usize = 7;

/// Where lanes sit. In a narrow window the words move from beside a lane to above it.
#[derive(Clone, Copy)]
pub struct Rack {
    pub narrow: bool,
}

impl Rack {
    pub const WORDS: f32 = 30.;
    fn lead(self) -> f32 {
        if self.narrow { Self::WORDS } else { 0. }
    }
    pub fn gap(self) -> f32 {
        if self.narrow { Self::WORDS } else { GAP }
    }
    /// Top and height of each lane once they are fully apart.
    pub fn place(self, index: usize) -> (f32, f32) {
        if index == 0 {
            (self.lead(), YOURS)
        } else {
            let step = OTHER + self.gap();
            let first = self.lead() + YOURS + self.gap();
            (first + (index - 1) as f32 * step, OTHER)
        }
    }
    pub fn height(self, lanes: usize) -> f32 {
        match lanes {
            0 => 0.,
            n => {
                let (top, tall) = self.place(n - 1);
                top + tall
            }
        }
    }
}

/// Texture with each value ranked against the rest, so structure shows whatever the format.
#[derive(Debug, Clone, Default)]
pub struct Texture(Arc<Vec<(u64, u8, u8)>>);

impl Texture {
    pub fn new(comparison: &Comparison) -> Self {
        let raw = &comparison.texture;
        let rank = |key: &dyn Fn(u32) -> u32| -> Vec<u8> {
            let mut sorted: Vec<u32> = raw.iter().map(|&(_, v)| key(v)).collect();
            sorted.sort_unstable();
            let last = sorted.len().saturating_sub(1).max(1);
            raw.iter()
                .map(|&(_, v)| {
                    let k = key(v);
                    let low = sorted.partition_point(|&s| s < k);
                    let high = sorted.partition_point(|&s| s <= k).max(1) - 1;
                    ((low + high) * 255 / 2 / last) as u8
                })
                .collect()
        };
        let fine = rank(&|v| (v >> 8 & 0xff) << 8 | (v & 0xff));
        // Colour follows the broad structure. What each cell adds to it becomes brightness.
        let reach = (fine.len() / 300).max(1);
        let sums: Vec<u64> = std::iter::once(0)
            .chain(fine.iter().scan(0u64, |sum, &v| {
                *sum += v as u64;
                Some(*sum)
            }))
            .collect();
        let broad: Vec<f32> = (0..fine.len())
            .map(|i| {
                let (a, b) = (i.saturating_sub(reach), (i + reach + 1).min(fine.len()));
                (sums[b] - sums[a]) as f32 / (b - a) as f32
            })
            .collect();
        let low = broad.iter().copied().fold(f32::MAX, f32::min);
        let span = (broad.iter().copied().fold(0., f32::max) - low).max(1.);
        Self(Arc::new(
            raw.iter()
                .zip(fine.iter().zip(&broad))
                .map(|(&(at, _), (&fine, &broad))| {
                    let tone = ((broad - low) / span * 255.) as u8;
                    (at, tone, (128. + (fine as f32 - broad) * 0.5) as u8)
                })
                .collect(),
        ))
    }
    fn at(&self, offset: u64) -> (u8, u8) {
        match self.0.partition_point(|&(at, ..)| at <= offset) {
            0 => (128, 128),
            i => (self.0[i - 1].1, self.0[i - 1].2),
        }
    }
}

fn weight(verdict: Verdict) -> u8 {
    match verdict {
        Verdict::Differs => 5,
        Verdict::Unknown => 4,
        Verdict::SizeOnly => 3,
        Verdict::Missing => 2,
        Verdict::Proven => 1,
    }
}

/// One value per lane and column. A column takes the worst news of every byte it covers,
/// and a conflict is never drawn thinner than `MARK` columns.
pub fn columns(c: &Comparison, texture: &Texture, view: (f64, f64), count: usize) -> Vec<u32> {
    let (from, to) = view;
    let width = (to - from) / count as f64;
    let mut edges = vec![false; count];
    for pair in c.files.windows(2) {
        // Marking tiny files would only smear the axis, so mark the ones with room.
        if pair.iter().all(|f| f.size as f64 / width > 5.) {
            let x = (pair[1].start as f64 - from) / width;
            if x >= 0. && x < count as f64 {
                edges[x as usize] = true
            }
        }
    }
    let mut out = Vec::with_capacity(count * c.lanes.len().min(LANES));
    for lane in c.lanes.iter().take(LANES) {
        let mut kinds = vec![Verdict::Unknown; count];
        let mut seen = vec![0u8; count];
        for span in &lane.spans {
            if (span.end as f64) <= from || (span.start as f64) >= to {
                continue;
            }
            let mut a = ((span.start as f64 - from) / width).floor().max(0.) as usize;
            let mut b = ((span.end as f64 - from) / width).ceil().min(count as f64) as usize;
            if span.verdict == Verdict::Differs && b - a < MARK {
                a = a.saturating_sub(MARK / 2).min(count.saturating_sub(MARK));
                b = (a + MARK).min(count);
            }
            let w = weight(span.verdict);
            for i in a..b {
                if w > seen[i] {
                    seen[i] = w;
                    kinds[i] = span.verdict
                }
            }
        }
        for (i, kind) in kinds.iter().enumerate() {
            let kind = match kind {
                Verdict::Unknown => 0,
                Verdict::Missing => 1,
                Verdict::SizeOnly => 2,
                Verdict::Proven => 3,
                Verdict::Differs => 4,
            };
            let (tone, grain) = texture.at((from + (i as f64 + 0.5) * width) as u64);
            out.push(kind | (edges[i] as u32) << 3 | (tone as u32) << 8 | (grain as u32) << 16);
        }
    }
    out
}

#[derive(Clone, Copy)]
pub struct Look {
    pub reveal: f32,
    pub split: f32,
    pub reading: f32,
    pub focus: Option<usize>,
    pub view: (f64, f64),
}

pub struct Stage<'a, M> {
    pub id: u64,
    pub comparison: &'a Comparison,
    pub texture: &'a Texture,
    pub look: Look,
    pub strip: bool,
    pub rack: Rack,
    pub on_hover: Option<fn(Option<f32>) -> M>,
}

impl<M> shader::Program<M> for Stage<'_, M> {
    type State = Option<f32>;
    type Primitive = Drawing;

    fn update(
        &self,
        state: &mut Self::State,
        event: &Event,
        bounds: Rectangle,
        cursor: mouse::Cursor,
    ) -> Option<shader::Action<M>> {
        let publish = self.on_hover?;
        if !matches!(event, Event::Mouse(_)) {
            return None;
        }
        let now = cursor
            .position_in(bounds)
            .map(|p| (p.x / bounds.width).clamp(0., 1.));
        if now == *state {
            return None;
        }
        *state = now;
        Some(shader::Action::publish(publish(now)))
    }

    fn draw(&self, state: &Self::State, _: mouse::Cursor, bounds: Rectangle) -> Drawing {
        let lanes = match self.comparison.lanes.len().min(LANES) {
            n if self.strip => n.min(1),
            n => n,
        };
        // Columns follow the widget's width. Two per point stays sharp on scaled displays.
        let count = ((bounds.width * 2.) as usize).clamp(64, 4096);
        let mut rows = [[0f32; 4]; 16];
        for (i, row) in rows.iter_mut().enumerate().take(lanes) {
            let (centre, half) = if self.strip {
                (bounds.height / 2., bounds.height / 2.)
            } else {
                let (top, tall) = self.rack.place(i);
                let s = self.look.split;
                let closed = self.rack.lead() + YOURS / 2. + i as f32 * 3.;
                (
                    closed + (top + tall / 2. - closed) * s,
                    tall / 2. * (0.55 + 0.45 * s),
                )
            };
            let dim = self.look.focus.is_some_and(|f| f != i) as u8 as f32;
            *row = [
                centre,
                half,
                self.comparison.lanes[i].yours as u8 as f32,
                dim,
            ];
        }
        let mut cells = columns(self.comparison, self.texture, self.look.view, count);
        if self.strip && cells.len() > count {
            // Closed, an artifact is your copy with every conflict cut into it.
            for i in 0..count {
                if (1..cells.len() / count).any(|lane| cells[lane * count + i] & 7 == 4) {
                    cells[i] = cells[i] & !7 | 4
                }
            }
            cells.truncate(count)
        }
        Drawing {
            id: self.id,
            cells,
            count: count as u32,
            lanes: lanes as u32,
            rows,
            hover: state.unwrap_or(-1.),
            look: (self.look.reveal, self.look.split, self.look.reading),
            calm: self.strip || self.rack.narrow,
        }
    }

    fn mouse_interaction(
        &self,
        state: &Self::State,
        _: Rectangle,
        _: mouse::Cursor,
    ) -> mouse::Interaction {
        if state.is_some() {
            mouse::Interaction::Crosshair
        } else {
            mouse::Interaction::default()
        }
    }
}

#[derive(Debug)]
pub struct Drawing {
    id: u64,
    cells: Vec<u32>,
    count: u32,
    lanes: u32,
    rows: [[f32; 4]; 16],
    hover: f32,
    look: (f32, f32, f32),
    calm: bool,
}

#[repr(C)]
#[derive(Clone, Copy, Pod, Zeroable)]
struct Scene {
    size: [f32; 2],
    time: f32,
    reveal: f32,
    hover: f32,
    reading: f32,
    lanes: u32,
    columns: u32,
    scale: f32,
    srgb: f32,
    calm: f32,
    split: f32,
    rows: [[f32; 4]; 16],
}

struct Slot {
    scene: wgpu::Buffer,
    cells: wgpu::Buffer,
    room: usize,
    group: wgpu::BindGroup,
    used: bool,
}

pub struct Pipeline {
    pipeline: wgpu::RenderPipeline,
    layout: wgpu::BindGroupLayout,
    srgb: bool,
    slots: std::collections::HashMap<u64, Slot>,
}

impl shader::Pipeline for Pipeline {
    fn new(device: &wgpu::Device, _: &wgpu::Queue, format: wgpu::TextureFormat) -> Self {
        let module = device.create_shader_module(wgpu::include_wgsl!("stage.wgsl"));
        let entry = |binding, ty, visibility| wgpu::BindGroupLayoutEntry {
            binding,
            visibility,
            ty: wgpu::BindingType::Buffer {
                ty,
                has_dynamic_offset: false,
                min_binding_size: None,
            },
            count: None,
        };
        let fragment = wgpu::ShaderStages::FRAGMENT;
        let layout = device.create_bind_group_layout(&wgpu::BindGroupLayoutDescriptor {
            label: Some("stage"),
            entries: &[
                entry(0, wgpu::BufferBindingType::Uniform, fragment),
                entry(
                    1,
                    wgpu::BufferBindingType::Storage { read_only: true },
                    fragment,
                ),
            ],
        });
        let pipeline_layout = device.create_pipeline_layout(&wgpu::PipelineLayoutDescriptor {
            label: Some("stage"),
            bind_group_layouts: &[&layout],
            push_constant_ranges: &[],
        });
        let pipeline = device.create_render_pipeline(&wgpu::RenderPipelineDescriptor {
            label: Some("stage"),
            layout: Some(&pipeline_layout),
            vertex: wgpu::VertexState {
                module: &module,
                entry_point: Some("vertex"),
                compilation_options: Default::default(),
                buffers: &[],
            },
            fragment: Some(wgpu::FragmentState {
                module: &module,
                entry_point: Some("fragment"),
                compilation_options: Default::default(),
                targets: &[Some(format.into())],
            }),
            primitive: Default::default(),
            depth_stencil: None,
            multisample: Default::default(),
            multiview: None,
            cache: None,
        });
        Self {
            pipeline,
            layout,
            srgb: format.is_srgb(),
            slots: Default::default(),
        }
    }

    fn trim(&mut self) {
        self.slots.retain(|_, slot| std::mem::take(&mut slot.used));
    }
}

impl shader::Primitive for Drawing {
    type Pipeline = Pipeline;

    fn prepare(
        &self,
        pipeline: &mut Pipeline,
        device: &wgpu::Device,
        queue: &wgpu::Queue,
        bounds: &Rectangle,
        viewport: &Viewport,
    ) {
        let bytes: &[u8] = bytemuck::cast_slice(&self.cells);
        let layout = &pipeline.layout;
        let make = || {
            let room = bytes.len().max(16);
            let buffer = |size, usage| {
                device.create_buffer(&wgpu::BufferDescriptor {
                    label: Some("stage"),
                    size,
                    usage: usage | wgpu::BufferUsages::COPY_DST,
                    mapped_at_creation: false,
                })
            };
            let scene = buffer(
                std::mem::size_of::<Scene>() as u64,
                wgpu::BufferUsages::UNIFORM,
            );
            let cells = buffer(room as u64, wgpu::BufferUsages::STORAGE);
            let group = device.create_bind_group(&wgpu::BindGroupDescriptor {
                label: Some("stage"),
                layout,
                entries: &[
                    wgpu::BindGroupEntry {
                        binding: 0,
                        resource: scene.as_entire_binding(),
                    },
                    wgpu::BindGroupEntry {
                        binding: 1,
                        resource: cells.as_entire_binding(),
                    },
                ],
            });
            Slot {
                scene,
                cells,
                room,
                group,
                used: true,
            }
        };
        let slot = pipeline.slots.entry(self.id).or_insert_with(make);
        if slot.room < bytes.len() {
            *slot = make();
        }
        slot.used = true;
        let scale = viewport.scale_factor() as f32;
        let mut rows = self.rows;
        for row in &mut rows {
            row[0] *= scale;
            row[1] *= scale;
        }
        rows[15] = [bounds.x * scale, bounds.y * scale, 0., 0.];
        let scene = Scene {
            size: [bounds.width * scale, bounds.height * scale],
            time: 0.,
            reveal: self.look.0,
            split: self.look.1,
            reading: self.look.2,
            hover: self.hover,
            lanes: self.lanes,
            columns: self.count,
            scale,
            srgb: pipeline.srgb as u8 as f32,
            calm: self.calm as u8 as f32,
            rows,
        };
        queue.write_buffer(&slot.scene, 0, bytemuck::bytes_of(&scene));
        queue.write_buffer(&slot.cells, 0, bytes);
    }

    fn draw(&self, pipeline: &Pipeline, pass: &mut wgpu::RenderPass<'_>) -> bool {
        if let Some(slot) = pipeline.slots.get(&self.id) {
            pass.set_pipeline(&pipeline.pipeline);
            pass.set_bind_group(0, &slot.group, &[]);
            pass.draw(0..3, 0..1);
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use synkrisis::artifact::{AxisFile, Lane, Span};

    /// One bad byte in a terabyte still has to be visible.
    #[test]
    fn a_conflict_never_disappears_into_a_column() {
        let total = 1_000_000_000_000;
        for at in [0, 1, total / 2, total - 1] {
            let span = |start, end, verdict| Span {
                start,
                end,
                verdict,
            };
            let spans = vec![
                span(0, at, Verdict::Proven),
                span(at, at + 1, Verdict::Differs),
                span(at + 1, total, Verdict::Proven),
            ];
            let c = Comparison {
                files: vec![AxisFile {
                    path: "a".into(),
                    start: 0,
                    size: total,
                }],
                total,
                lanes: vec![Lane {
                    copy: 0,
                    yours: false,
                    spans,
                    files: vec![Verdict::Differs],
                    note: String::new(),
                }],
                read: true,
                unread: false,
                elsewhere: (0, 0),
                headline: String::new(),
                texture: vec![],
            };
            let got = columns(&c, &Texture::new(&c), (0., total as f64), 900);
            assert_eq!(
                got.iter().filter(|&&v| v & 7 == 4).count(),
                MARK,
                "offset {at}"
            );
            assert_eq!(got.iter().filter(|&&v| v & 7 == 3).count(), 900 - MARK);
        }
    }
}
