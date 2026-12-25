// Each lane is one copy, drawn along the same byte axis.
// Light means proven. Its colour is texture read from the bytes themselves, so lanes that
// hold the same bytes carry the same light. Fog means a size and nothing more.
struct Scene {
    size: vec2<f32>,      // physical pixels
    time: f32,
    reveal: f32,          // 0..1, light crossing the axis after a proof
    hover: f32,           // 0..1 along the axis, negative for none
    reading: f32,         // 0..1 progress of a read, negative for none
    lanes: u32,
    columns: u32,
    scale: f32,
    srgb: f32,
    calm: f32,            // 1 where nothing should show between lanes
    split: f32,           // 0..1, lanes separating as an artifact opens
    rows: array<vec4<f32>, 16>, // centre y, hh height, yours, dim
};
@group(0) @binding(0) var<uniform> scene: Scene;
@group(0) @binding(1) var<storage, read> cells: array<u32>;

@vertex
fn vertex(@builtin(vertex_index) i: u32) -> @builtin(position) vec4<f32> {
    let p = vec2<f32>(f32((i << 1u) & 2u), f32(i & 2u));
    return vec4<f32>(p * 2.0 - 1.0, 0.0, 1.0);
}

fn hash(p: vec2<f32>) -> f32 {
    var q = fract(vec3<f32>(p.xyx) * 0.1031);
    q += dot(q, q.yzx + 33.33);
    return fract((q.x + q.y) * q.z);
}

fn noise(p: vec2<f32>) -> f32 {
    let i = floor(p);
    let f = fract(p);
    let u = f * f * (3.0 - 2.0 * f);
    return mix(mix(hash(i), hash(i + vec2(1.0, 0.0)), u.x),
               mix(hash(i + vec2(0.0, 1.0)), hash(i + vec2(1.0, 1.0)), u.x), u.y);
}

// Dispersed light, from the low end of the byte texture to the high end.
fn spectrum(t: f32) -> vec3<f32> {
    let a = vec3<f32>(0.11, 0.13, 0.45);
    let b = vec3<f32>(0.29, 0.35, 0.88);
    let c = vec3<f32>(0.70, 0.78, 0.97);
    let d = vec3<f32>(1.00, 0.88, 0.68);
    let e = vec3<f32>(0.99, 0.60, 0.25);
    let x = clamp(t, 0.0, 1.0) * 4.0;
    if (x < 1.0) { return mix(a, b, x); }
    if (x < 2.0) { return mix(b, c, x - 1.0); }
    if (x < 3.0) { return mix(c, d, x - 2.0); }
    return mix(d, e, x - 3.0);
}

fn cell(lane: u32, x: f32) -> u32 {
    let c = u32(clamp(x * f32(scene.columns), 0.0, f32(scene.columns) - 1.0));
    return cells[lane * scene.columns + c];
}
fn verdict(v: u32) -> u32 { return v & 7u; }
fn edge(v: u32) -> bool { return (v & 8u) != 0u; }
fn tone(v: u32) -> f32 { return f32((v >> 8u) & 255u) / 255.0; }
fn grain(v: u32) -> f32 { return f32((v >> 16u) & 255u) / 255.0; }

fn light(v: u32) -> vec3<f32> {
    return spectrum(tone(v)) * (0.66 + 0.56 * grain(v));
}

// How far the light has travelled at x on this lane, 0 before and 1 after.
fn arrived(x: f32, lane: f32) -> f32 {
    let front = scene.reveal * (1.35 + 0.06 * f32(scene.lanes)) - 0.06 * lane;
    return smoothstep(0.0, 0.22, front - x);
}

@fragment
fn fragment(@builtin(position) at: vec4<f32>) -> @location(0) vec4<f32> {
    let origin = scene.rows[15].xy;
    let p = at.xy - origin;
    let x = p.x / scene.size.x;
    var color = vec3<f32>(0.0);
    var alpha = 0.0;
    let px = scene.scale;

    for (var i = 0u; i < scene.lanes; i++) {
        let row = scene.rows[i];
        let v = cell(i, x);
        let kind = verdict(v);
        let d = abs(p.y - row.x);
        let hh = row.y;
        // Rounded ends, so a lane reads as an object with a start and a finish.
        let corner = min(hh, 5.0 * px);
        let q = vec2<f32>(abs(p.x - scene.size.x * 0.5) - scene.size.x * 0.5 + corner, d - hh + corner);
        let sd = length(max(q, vec2(0.0))) + min(max(q.x, q.y), 0.0) - corner;
        let inside = 1.0 - smoothstep(-0.5, 0.5, sd);
        let across = clamp(d / hh, 0.0, 1.0);
        var c = vec3<f32>(0.0);
        var a = 0.0;

        // What fog looks like: matter with no signal in it.
        let fog = 0.085 + 0.075 * noise(vec2(p.x * 0.035 / px, p.y * 0.09 / px + f32(i) * 7.0))
                + 0.05 * (hash(floor(at.xy / px)) - 0.5);

        if (kind == 3u) {
            let here = arrived(x, f32(i));
            let glass = 0.70 + 0.30 * sqrt(max(1.0 - across * across, 0.0));
            let core = exp(-across * across * 9.0) * 0.16;
            let lit = light(v) * glass + vec3(core);
            let front = here * (1.0 - here) * 4.0;
            c = mix(vec3(fog), lit, here) + vec3(1.0, 0.96, 0.88) * front * 0.55;
            a = 1.0;
        } else if (kind == 2u) {
            c = vec3(fog) * vec3(0.93, 0.97, 1.06);
            a = 1.0;
        } else if (kind == 4u) {
            // Two gratings that don't agree beat against each other.
            let g1 = sin((p.x + p.y) / px * 1.05);
            let g2 = sin((p.x * 1.22 - p.y * 0.9) / px * 1.05);
            let beat = 0.5 + 0.5 * g1 * g2;
            c = mix(vec3(0.42, 0.02, 0.10), vec3(1.0, 0.23, 0.30), beat);
            a = 1.0;
        } else if (kind == 0u) {
            let dash = step(0.5, fract(p.x / (7.0 * px)));
            c = vec3(0.30, 0.32, 0.36);
            a = dash * (1.0 - smoothstep(0.5 * px, 1.0 * px, d));
        } else {
            c = vec3(0.16, 0.17, 0.20);
            a = 1.0 - smoothstep(0.4 * px, 0.9 * px, d);
        }

        // A read in progress: a bright head, and warmed matter behind it.
        if (scene.reading >= 0.0 && row.z > 0.5 && kind == 2u) {
            let behind = 1.0 - smoothstep(-0.001, 0.001, x - scene.reading);
            let head = exp(-abs(x - scene.reading) * scene.size.x / (9.0 * px));
            c += vec3(0.17, 0.165, 0.15) * behind + vec3(1.0, 0.93, 0.80) * head * 0.9;
        }
        if (edge(v) && kind != 0u && kind != 1u) { c *= 0.25; }
        c *= mix(1.0, 0.42, row.w);
        a *= inside;
        color = mix(color, c, a);
        alpha = max(alpha, a);

        // Between two lanes proven to be the same bytes, the light carries straight through.
        if (scene.calm < 0.5 && i + 1u < scene.lanes) {
            let next = scene.rows[i + 1u];
            let w = cell(i + 1u, x);
            let top = row.x + hh;
            let bottom = next.x - next.y;
            if (kind == 3u && verdict(w) == 3u && p.y > top && p.y < bottom) {
                let t = (p.y - top) / max(bottom - top, 1.0);
                let fade = 0.52 - 0.30 * sin(t * 3.14159);
                let here = arrived(x, f32(i) + t);
                let b = light(v) * fade * here;
                color += b * (1.0 - alpha);
                alpha = max(alpha, 0.0);
                color = max(color, b);
            }
        }
    }
    if (scene.hover >= 0.0) {
        let h = abs(p.x - scene.hover * scene.size.x);
        color += vec3(0.75) * (1.0 - smoothstep(0.5 * px, 1.1 * px, h));
    }
    let bg = vec3<f32>(0.035, 0.037, 0.043);
    var out = max(color, bg * (1.0 - alpha));
    out += (hash(at.xy) - 0.5) / 255.0;
    if (scene.srgb > 0.5) { 
        let v = max(out, vec3(0.0));
        out = select(pow((v + 0.055) / 1.055, vec3(2.4)), v / 12.92, v <= vec3(0.04045));
    }
    return vec4<f32>(out, 1.0);
}
