#include <metal_stdlib>
using namespace metal;

struct Quad {
    float4 rect;
    float4 uv;
    float4 color;
};

struct Vertex {
    float4 position [[position]];
    float2 uv;
    float4 color;
};

vertex Vertex terminal_vertex(uint id [[vertex_id]],
                              uint index [[instance_id]],
                              const device Quad *quads [[buffer(0)]],
                              constant float2 &size [[buffer(1)]]) {
    Quad q = quads[index];
    float2 corner = float2(id & 1u, id >> 1u);
    float2 p = (q.rect.xy + q.rect.zw * corner) / size;
    return {float4(2.0 * p.x - 1.0, 1.0 - 2.0 * p.y, 0.0, 1.0),
            mix(q.uv.xy, q.uv.zw, corner), q.color};
}

fragment float4 terminal_fragment(Vertex v [[stage_in]], texture2d<float> atlas [[texture(0)]]) {
    if (v.uv.x < 0.0) return v.color;
    constexpr sampler pixels(coord::pixel, filter::nearest, address::clamp_to_edge);
    float4 glyph = atlas.sample(pixels, v.uv);
    return glyph.r == glyph.g && glyph.g == glyph.b ? v.color * glyph.a : glyph;
}
