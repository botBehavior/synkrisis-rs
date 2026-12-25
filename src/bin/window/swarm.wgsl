// A release as a swarm. The ring is your copy, one arc per run of pieces, filling as they
// arrive. Every light inside is one person keeping it online. Gold is you.
struct Scene {
    size: vec2<f32>,   // physical pixels
    scale: f32,
    srgb: f32,
    count: u32,        // arcs in the ring
    pad0: u32, pad1: u32, pad2: u32,
};
@group(0) @binding(0) var<uniform> scene: Scene;
@group(0) @binding(1) var<storage, read> cells: array<vec2<f32>>; // how full, how fresh

struct Out {
    @builtin(position) at: vec4<f32>,
    @location(0) uv: vec2<f32>,
    @location(1) @interpolate(flat) spot: vec4<f32>,
    @location(2) @interpolate(flat) color: vec4<f32>,
};

@vertex
fn vertex(@builtin(vertex_index) i: u32, @location(0) spot: vec4<f32>, @location(1) color: vec4<f32>) -> Out {
    var corners = array<vec2<f32>, 6>(
        vec2(-1.0, -1.0), vec2(1.0, -1.0), vec2(-1.0, 1.0),
        vec2(-1.0, 1.0), vec2(1.0, -1.0), vec2(1.0, 1.0));
    let uv = corners[i];
    let p = (spot.xy + uv * spot.z) * scene.scale / scene.size;
    var out: Out;
    out.at = vec4<f32>(p.x * 2.0 - 1.0, 1.0 - p.y * 2.0, 0.0, 1.0);
    out.uv = uv;
    out.spot = spot;
    out.color = color;
    return out;
}

const TAU = 6.2831853;

fn light(in: Out) -> vec3<f32> {
    // A crisp heart about a sixth of the quad across, in a halo that reaches zero at its edge.
    let px = in.spot.z * scene.scale;
    let d = length(in.uv);
    let heart = 1.0 - smoothstep(-0.75, 0.75, d * px - clamp(px * 0.10, 0.55, 4.0));
    let halo = pow(max(1.0 - d, 0.0), 3.0);
    return mix(in.color.rgb, vec3<f32>(1.0), 0.55) * heart * in.color.a
         + in.color.rgb * halo * 0.5 * in.color.a;
}

fn ring(in: Out) -> vec3<f32> {
    let px = in.spot.z * scene.scale;
    let r = length(in.uv) * px;
    let radius = px * 0.84;
    let thick = max(px * 0.034 * in.color.a, 0.8);
    let off = abs(r - radius);
    let n = f32(scene.count);
    let turn = fract(atan2(in.uv.x, -in.uv.y) / TAU + 1.0) * n;
    let i = min(u32(turn), scene.count - 1u);
    let cell = cells[i];
    // Arcs separate only where there is room to see it.
    let arc = TAU * radius / n;
    let side = min(fract(turn), 1.0 - fract(turn)) * arc;
    let gap = select(1.0, smoothstep(0.2, 1.2, side), arc > 4.0 && n > 1.0);
    let band = (1.0 - smoothstep(-0.7, 0.7, off - thick)) * gap;
    let hot = exp(-off / (px * 0.05)) * cell.y;
    let body = in.color.rgb * mix(0.15, 0.95, cell.x);
    return body * band + vec3<f32>(0.75, 0.86, 1.0) * (band * cell.y * 0.9 + hot * 0.5)
         + in.color.rgb * exp(-off / (px * 0.045)) * in.spot.w * 0.28 * cell.x;
}

@fragment
fn fragment(in: Out) -> @location(0) vec4<f32> {
    var c: vec3<f32>;
    if (in.spot.w < 0.0) { c = light(in); } else { c = ring(in); }
    c = clamp(c, vec3<f32>(0.0), vec3<f32>(1.0));
    if (scene.srgb > 0.5) { c = pow(c, vec3<f32>(2.2)); }
    return vec4<f32>(c, 0.0);
}
