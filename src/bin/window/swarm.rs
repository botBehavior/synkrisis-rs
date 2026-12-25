//! One release drawn as its swarm: your copy is the ring, each person seeding is a light.
use bytemuck::{Pod, Zeroable};
use iced::widget::shader::{self, Viewport};
use iced::{Rectangle, mouse, wgpu};

/// Past this many, more lights stop being countable. The words beside them stay exact.
const MOST: u64 = 260;
const GOLD: [f32; 3] = [1.0, 0.74, 0.30];
const OTHERS: [f32; 3] = [0.56, 0.72, 1.0];
const COPY: [f32; 3] = [0.80, 0.84, 0.92];

#[derive(Debug, Clone, Default)]
pub struct Swarm {
    /// Distinguishes this drawing from every other one on screen.
    pub id: u64,
    /// Places the lights. The same for the same release wherever it is drawn.
    pub seed: u64,
    pub lights: u64,
    /// You are seeding it.
    pub yours: bool,
    /// How full each arc is, and how recently it filled. Empty when you have no copy.
    pub cells: Vec<(f32, f32)>,
    /// Seconds, while something is moving. Zero stands still.
    pub time: f32,
}

impl Swarm {
    pub fn whole() -> Vec<(f32, f32)> {
        vec![(1., 0.)]
    }

    fn spots(&self, side: f32) -> Vec<Spot> {
        let middle = side / 2.;
        let ring = if self.yours { GOLD } else { COPY };
        let mut out = vec![Spot {
            place: [middle, middle, middle, self.yours as u8 as f32],
            color: [
                ring[0],
                ring[1],
                ring[2],
                match self.cells.len() {
                    0 => 0.3,
                    1 => 0.5,
                    _ => 1.,
                },
            ],
        }];
        let n = self.lights.min(MOST);
        let reach = middle * 0.64;
        // Crowds glow together, so each light gives up some of its halo.
        let halo = (middle * 0.62 / (n.max(1) as f32).powf(0.27)).max(3.5);
        let turn = (self.seed % 6283) as f32 / 1000.;
        for i in 0..n {
            let own = self.seed ^ i.wrapping_mul(0x9e37_79b9);
            // Spread evenly, then knocked loose, so a crowd reads as people, not a grid.
            let loose = |salt| chance(own ^ salt) - 0.5;
            let out_to = ((i as f32 + 0.75 + loose(1) * 0.9) / (n as f32 + 0.35))
                .clamp(0.02, 1.)
                .sqrt();
            // Near lights go round a little faster than far ones.
            let angle =
                turn + i as f32 * 2.399_963 + loose(2) * 1.1 + self.time * 0.16 / (0.35 + out_to);
            // Room in the middle for you.
            let inner = if self.yours { 0.3 } else { 0. };
            let far = reach * (inner + (1. - inner) * out_to);
            // A few are bright and most are faint, the way a sky is.
            let least = 0.34 + 0.5 / (n as f32).sqrt();
            let bright = least + (1. - least) * chance(own).powi(3);
            out.push(Spot {
                place: [
                    middle + far * angle.cos(),
                    middle + far * angle.sin(),
                    halo * (0.6 + 0.75 * chance(own ^ 3).powi(2)),
                    -1.,
                ],
                color: [OTHERS[0], OTHERS[1], OTHERS[2], bright],
            });
        }
        if self.yours {
            out.push(Spot {
                place: [middle, middle, middle * 0.5, -1.],
                color: [GOLD[0], GOLD[1], GOLD[2], 1.],
            });
        }
        out
    }
}

fn chance(seed: u64) -> f32 {
    let x = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    ((x ^ (x >> 31)) >> 40) as f32 / (1u64 << 24) as f32
}

/// A stable number for a name.
pub fn seed(name: &str) -> u64 {
    name.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ b.to_ascii_lowercase() as u64).wrapping_mul(0x0100_0000_01b3)
    })
}

impl<M> shader::Program<M> for Swarm {
    type State = ();
    type Primitive = Drawing;

    fn draw(&self, _: &(), _: mouse::Cursor, bounds: Rectangle) -> Drawing {
        Drawing {
            id: self.id,
            spots: self.spots(bounds.width.min(bounds.height)),
            cells: if self.cells.is_empty() {
                vec![[0., 0.]]
            } else {
                self.cells.iter().map(|&(a, b)| [a, b]).collect()
            },
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
struct Spot {
    /// Centre, half width, and either -1 for a light or the glow of a ring.
    place: [f32; 4],
    color: [f32; 4],
}

#[repr(C)]
#[derive(Clone, Copy, Pod, Zeroable)]
struct Scene {
    size: [f32; 2],
    scale: f32,
    srgb: f32,
    count: u32,
    pad: [u32; 3],
}

#[derive(Debug)]
pub struct Drawing {
    id: u64,
    spots: Vec<Spot>,
    cells: Vec<[f32; 2]>,
}

struct Slot {
    scene: wgpu::Buffer,
    cells: wgpu::Buffer,
    spots: wgpu::Buffer,
    room: (usize, usize),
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
        let module = device.create_shader_module(wgpu::include_wgsl!("swarm.wgsl"));
        let entry = |binding, ty| wgpu::BindGroupLayoutEntry {
            binding,
            visibility: wgpu::ShaderStages::VERTEX_FRAGMENT,
            ty: wgpu::BindingType::Buffer {
                ty,
                has_dynamic_offset: false,
                min_binding_size: None,
            },
            count: None,
        };
        let layout = device.create_bind_group_layout(&wgpu::BindGroupLayoutDescriptor {
            label: Some("swarm"),
            entries: &[
                entry(0, wgpu::BufferBindingType::Uniform),
                entry(1, wgpu::BufferBindingType::Storage { read_only: true }),
            ],
        });
        let pipeline_layout = device.create_pipeline_layout(&wgpu::PipelineLayoutDescriptor {
            label: Some("swarm"),
            bind_group_layouts: &[&layout],
            push_constant_ranges: &[],
        });
        let add = wgpu::BlendComponent {
            src_factor: wgpu::BlendFactor::One,
            dst_factor: wgpu::BlendFactor::One,
            operation: wgpu::BlendOperation::Add,
        };
        let pipeline = device.create_render_pipeline(&wgpu::RenderPipelineDescriptor {
            label: Some("swarm"),
            layout: Some(&pipeline_layout),
            vertex: wgpu::VertexState {
                module: &module,
                entry_point: Some("vertex"),
                compilation_options: Default::default(),
                buffers: &[wgpu::VertexBufferLayout {
                    array_stride: std::mem::size_of::<Spot>() as u64,
                    step_mode: wgpu::VertexStepMode::Instance,
                    attributes: &wgpu::vertex_attr_array![0 => Float32x4, 1 => Float32x4],
                }],
            },
            fragment: Some(wgpu::FragmentState {
                module: &module,
                entry_point: Some("fragment"),
                compilation_options: Default::default(),
                targets: &[Some(wgpu::ColorTargetState {
                    format,
                    blend: Some(wgpu::BlendState {
                        color: add,
                        alpha: add,
                    }),
                    write_mask: wgpu::ColorWrites::ALL,
                })],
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
        let layout = &pipeline.layout;
        let need = (self.spots.len(), self.cells.len());
        let make = || {
            let buffer = |size: usize, usage| {
                device.create_buffer(&wgpu::BufferDescriptor {
                    label: Some("swarm"),
                    size: size as u64,
                    usage: usage | wgpu::BufferUsages::COPY_DST,
                    mapped_at_creation: false,
                })
            };
            let scene = buffer(std::mem::size_of::<Scene>(), wgpu::BufferUsages::UNIFORM);
            let cells = buffer(need.1 * 8, wgpu::BufferUsages::STORAGE);
            let spots = buffer(
                need.0 * std::mem::size_of::<Spot>(),
                wgpu::BufferUsages::VERTEX,
            );
            let group = device.create_bind_group(&wgpu::BindGroupDescriptor {
                label: Some("swarm"),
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
                spots,
                room: need,
                group,
                used: true,
            }
        };
        let slot = pipeline.slots.entry(self.id).or_insert_with(make);
        // Exact sizes: each buffer's length is how much of it gets drawn.
        if slot.room != need {
            *slot = make();
        }
        slot.used = true;
        let scale = viewport.scale_factor() as f32;
        let scene = Scene {
            size: [bounds.width * scale, bounds.height * scale],
            scale,
            srgb: pipeline.srgb as u8 as f32,
            count: self.cells.len() as u32,
            pad: [0; 3],
        };
        queue.write_buffer(&slot.scene, 0, bytemuck::bytes_of(&scene));
        queue.write_buffer(&slot.cells, 0, bytemuck::cast_slice(&self.cells));
        queue.write_buffer(&slot.spots, 0, bytemuck::cast_slice(&self.spots));
    }

    fn draw(&self, pipeline: &Pipeline, pass: &mut wgpu::RenderPass<'_>) -> bool {
        if let Some(slot) = pipeline.slots.get(&self.id) {
            pass.set_pipeline(&pipeline.pipeline);
            pass.set_bind_group(0, &slot.group, &[]);
            pass.set_vertex_buffer(0, slot.spots.slice(..));
            pass.draw(0..6, 0..slot.room.0 as u32);
        }
        true
    }
}
