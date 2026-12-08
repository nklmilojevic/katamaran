// Adapted from Thurm (https://github.com/nklmilojevic/thurm), Apache-2.0.
import Foundation

struct BoxRect {
    var x: Int
    var y: Int
    var w: Int
    var h: Int
    var alpha: Float
    var arc: SIMD4<Float>? = nil
}

enum BoxDrawing {
    private static let armWeightsUpRightDownLeft: [String] = """
    0101 0202 1010 2020 - - - - - - - - \
    0110 0210 0120 0220 0011 0012 0021 0022 1100 1200 2100 2200 1001 1002 2001 2002 \
    1110 1210 2110 1120 2120 2210 1220 2220 1011 1012 2011 1021 2021 2012 1022 2022 \
    0111 0112 0211 0212 0121 0122 0221 0222 1101 1102 1201 1202 2101 2102 2201 2202 \
    1111 1112 1211 1212 2111 1121 2121 2112 2211 1122 1221 2212 1222 2122 2221 2222 \
    - - - - \
    0303 3030 0310 0130 0330 0013 0031 0033 1300 3100 3300 1003 3001 3003 1310 3130 \
    3330 1013 3031 3033 0313 0131 0333 1303 3101 3303 1313 3131 3333 \
    0110 0011 1001 1100 - - - \
    0001 1000 0100 0010 0002 2000 0200 0020 0201 1020 0102 2010
    """.split(separator: " ").map { String($0) }

    private enum ArmWeight: Int {
        case none = 0
        case light = 1
        case heavy = 2
        case double = 3
    }

    private static let nonArmGlyph = "-"

    private static let arms: [(up: ArmWeight, right: ArmWeight, down: ArmWeight, left: ArmWeight)?] =
        armWeightsUpRightDownLeft.map { entry in
            guard entry != nonArmGlyph else { return nil }
            let weights = entry.compactMap { $0.wholeNumberValue.flatMap(ArmWeight.init(rawValue:)) }
            guard weights.count == 4 else { return nil }
            return (up: weights[0], right: weights[1], down: weights[2], left: weights[3])
        }

    private static func dashed(_ ch: UInt32) -> (Bool, Bool, Int)? {
        switch ch {
        case 0x2504: return (true, false, 3)
        case 0x2505: return (true, true, 3)
        case 0x2506: return (false, false, 3)
        case 0x2507: return (false, true, 3)
        case 0x2508: return (true, false, 4)
        case 0x2509: return (true, true, 4)
        case 0x250A: return (false, false, 4)
        case 0x250B: return (false, true, 4)
        case 0x254C: return (true, false, 2)
        case 0x254D: return (true, true, 2)
        case 0x254E: return (false, false, 2)
        case 0x254F: return (false, true, 2)
        default: return nil
        }
    }

    static func isProcedural(_ ch: UInt32) -> Bool {
        if ch >= 0x2580 && ch <= 0x259F { return true }
        if dashed(ch) != nil || (ch >= 0x256D && ch <= 0x2570) { return true }
        if ch >= 0x2500 && ch <= 0x257F {
            let i = Int(ch - 0x2500)
            return i < arms.count && arms[i] != nil
        }
        return false
    }

    static func rects(for ch: UInt32, width: Int, height: Int, light: Int) -> [BoxRect] {
        if ch >= 0x2580 && ch <= 0x259F {
            return blockRects(ch, width, height)
        }
        guard ch >= 0x2500 && ch <= 0x257F else { return [] }
        if let (horizontal, heavy, n) = dashed(ch) {
            return dashRects(horizontal: horizontal, heavy: heavy, count: n, width, height, light)
        }
        if ch >= 0x256D && ch <= 0x2570 {
            return roundedCorner(ch, width, height, light)
        }
        let i = Int(ch - 0x2500)
        guard i < arms.count, let a = arms[i] else { return [] }
        return lineRects(up: a.up, right: a.right, down: a.down, left: a.left, width, height, light)
    }

    private static func lineRects(up: ArmWeight, right: ArmWeight, down: ArmWeight, left: ArmWeight,
                                  _ W: Int, _ H: Int, _ lightIn: Int) -> [BoxRect] {
        let l = max(1, min(lightIn, max(1, min(W, H) / 5)))
        let heavy = max(l + 1, l * 2)
        func span(_ w: ArmWeight) -> Int {
            switch w {
            case .none: return 0
            case .light: return l
            case .heavy: return heavy
            case .double: return 3 * l
            }
        }
        let cx = W / 2
        let cy = H / 2
        func start(_ c: Int, _ w: ArmWeight) -> Int { c - span(w) / 2 }

        let vSpan = max(span(up), span(down))
        let hSpan = max(span(left), span(right))
        let vStart = cx - vSpan / 2
        let hStart = cy - hSpan / 2

        let fullEndX = vSpan > 0 ? vStart + vSpan : cx + 1
        let fullStartX = vSpan > 0 ? vStart : cx
        let fullEndY = hSpan > 0 ? hStart + hSpan : cy + 1
        let fullStartY = hSpan > 0 ? hStart : cy
        func innerEndX(_ p: ArmWeight) -> Int { p == .double ? start(cx, .double) + l : start(cx, p) + span(p) }
        func innerStartX(_ p: ArmWeight) -> Int { p == .double ? start(cx, .double) + 2 * l : start(cx, p) }
        func innerEndY(_ p: ArmWeight) -> Int { p == .double ? start(cy, .double) + l : start(cy, p) + span(p) }
        func innerStartY(_ p: ArmWeight) -> Int { p == .double ? start(cy, .double) + 2 * l : start(cy, p) }

        var out: [BoxRect] = []
        func add(_ x0: Int, _ y0: Int, _ x1: Int, _ y1: Int) {
            let x = max(0, min(x0, x1)), y = max(0, min(y0, y1))
            let xe = min(W, max(x0, x1)), ye = min(H, max(y0, y1))
            if xe > x && ye > y { out.append(BoxRect(x: x, y: y, w: xe - x, h: ye - y, alpha: 1)) }
        }

        if left == .light || left == .heavy {
            let end = (up == .double && down == .double && right == .none) ? vStart + l : fullEndX
            let y = start(cy, left)
            add(0, y, end, y + span(left))
        } else if left == .double {
            let s = start(cy, .double)
            add(0, s, up != .none ? innerEndX(up) : fullEndX, s + l)
            add(0, s + 2 * l, down != .none ? innerEndX(down) : fullEndX, s + 3 * l)
        }
        if right == .light || right == .heavy {
            let begin = (up == .double && down == .double && left == .none) ? vStart + 2 * l : fullStartX
            let y = start(cy, right)
            add(begin, y, W, y + span(right))
        } else if right == .double {
            let s = start(cy, .double)
            add(up != .none ? innerStartX(up) : fullStartX, s, W, s + l)
            add(down != .none ? innerStartX(down) : fullStartX, s + 2 * l, W, s + 3 * l)
        }
        if up == .light || up == .heavy {
            let end = (left == .double && right == .double && down == .none) ? hStart + l : fullEndY
            let x = start(cx, up)
            add(x, 0, x + span(up), end)
        } else if up == .double {
            let s = start(cx, .double)
            add(s, 0, s + l, left != .none ? innerEndY(left) : fullEndY)
            add(s + 2 * l, 0, s + 3 * l, right != .none ? innerEndY(right) : fullEndY)
        }
        if down == .light || down == .heavy {
            let begin = (left == .double && right == .double && up == .none) ? hStart + 2 * l : fullStartY
            let x = start(cx, down)
            add(x, begin, x + span(down), H)
        } else if down == .double {
            let s = start(cx, .double)
            add(s, left != .none ? innerStartY(left) : fullStartY, s + l, H)
            add(s + 2 * l, right != .none ? innerStartY(right) : fullStartY, s + 3 * l, H)
        }
        return out
    }

    private static func lineWidth(_ W: Int, _ H: Int, _ light: Int, heavy: Bool) -> Int {
        let l = max(1, min(light, max(1, min(W, H) / 5)))
        return heavy ? max(l + 1, l * 2) : l
    }

    private static func dashRects(horizontal: Bool, heavy: Bool, count: Int,
                                  _ W: Int, _ H: Int, _ light: Int) -> [BoxRect] {
        let t = lineWidth(W, H, light, heavy: heavy)
        let length = horizontal ? W : H
        var out: [BoxRect] = []
        for i in 0..<count {
            let a = length * i / count
            let b = length * (i + 1) / count
            let gap = max(1, (b - a) / 3)
            let s = a + gap / 2
            let e = b - (gap - gap / 2)
            guard e > s else { continue }
            if horizontal {
                out.append(BoxRect(x: s, y: H / 2 - t / 2, w: e - s, h: t, alpha: 1))
            } else {
                out.append(BoxRect(x: W / 2 - t / 2, y: s, w: t, h: e - s, alpha: 1))
            }
        }
        return out
    }

    private static func roundedCorner(_ ch: UInt32, _ W: Int, _ H: Int, _ light: Int) -> [BoxRect] {
        let t = lineWidth(W, H, light, heavy: false)
        let cx = W / 2
        let cy = H / 2
        let lx = Float(cx - t / 2) + Float(t) / 2
        let ly = Float(cy - t / 2) + Float(t) / 2
        let r = Float(min(W, H)) / 2
        let right = ch == 0x256D || ch == 0x2570
        let down = ch == 0x256D || ch == 0x256E
        let ccx = right ? lx + r : lx - r
        let ccy = down ? ly + r : ly - r
        let half = Float(t) / 2 + 1
        let qx0 = right ? lx - half : ccx
        let qx1 = right ? ccx : lx + half
        let qy0 = down ? ly - half : ccy
        let qy1 = down ? ccy : ly + half
        var out: [BoxRect] = []
        let x0 = Int(floor(qx0)), y0 = Int(floor(qy0))
        let x1 = Int(ceil(qx1)), y1 = Int(ceil(qy1))
        out.append(BoxRect(x: x0, y: y0, w: x1 - x0, h: y1 - y0, alpha: 1,
                           arc: SIMD4<Float>(r, Float(t), ccx - Float(x0), ccy - Float(y0))))
        let hy = cy - t / 2
        let vx = cx - t / 2
        if right {
            let s = Int(ccx.rounded())
            if s < W { out.append(BoxRect(x: s, y: hy, w: W - s, h: t, alpha: 1)) }
        } else {
            let e = Int(ccx.rounded())
            if e > 0 { out.append(BoxRect(x: 0, y: hy, w: e, h: t, alpha: 1)) }
        }
        if down {
            let s = Int(ccy.rounded())
            if s < H { out.append(BoxRect(x: vx, y: s, w: t, h: H - s, alpha: 1)) }
        } else {
            let e = Int(ccy.rounded())
            if e > 0 { out.append(BoxRect(x: vx, y: 0, w: t, h: e, alpha: 1)) }
        }
        return out
    }

    private static func blockRects(_ ch: UInt32, _ W: Int, _ H: Int) -> [BoxRect] {
        func eighthsY(_ n: Int) -> Int { (H * n + 4) / 8 }
        func eighthsX(_ n: Int) -> Int { (W * n + 4) / 8 }
        let hx = (W + 1) / 2
        let hy = (H + 1) / 2
        func r(_ x: Int, _ y: Int, _ w: Int, _ h: Int, _ a: Float = 1) -> BoxRect {
            BoxRect(x: x, y: y, w: max(0, w), h: max(0, h), alpha: a)
        }
        func quadrants(_ mask: Int) -> [BoxRect] {
            var out: [BoxRect] = []
            if mask & 1 != 0 { out.append(r(0, 0, hx, hy)) }
            if mask & 2 != 0 { out.append(r(hx, 0, W - hx, hy)) }
            if mask & 4 != 0 { out.append(r(0, hy, hx, H - hy)) }
            if mask & 8 != 0 { out.append(r(hx, hy, W - hx, H - hy)) }
            return out
        }
        switch ch {
        case 0x2580: return [r(0, 0, W, hy)]
        case 0x2581...0x2587:
            let n = Int(ch - 0x2580)
            let h = eighthsY(n)
            return [r(0, H - h, W, h)]
        case 0x2588: return [r(0, 0, W, H)]
        case 0x2589...0x258F:
            let n = Int(0x2590 - ch)
            return [r(0, 0, eighthsX(n), H)]
        case 0x2590: return [r(hx, 0, W - hx, H)]
        case 0x2591: return [r(0, 0, W, H, 0.25)]
        case 0x2592: return [r(0, 0, W, H, 0.5)]
        case 0x2593: return [r(0, 0, W, H, 0.75)]
        case 0x2594: return [r(0, 0, W, max(1, eighthsY(1)))]
        case 0x2595:
            let w = max(1, eighthsX(1))
            return [r(W - w, 0, w, H)]
        case 0x2596: return quadrants(4)
        case 0x2597: return quadrants(8)
        case 0x2598: return quadrants(1)
        case 0x2599: return quadrants(1 | 4 | 8)
        case 0x259A: return quadrants(1 | 8)
        case 0x259B: return quadrants(1 | 2 | 4)
        case 0x259C: return quadrants(1 | 2 | 8)
        case 0x259D: return quadrants(2)
        case 0x259E: return quadrants(2 | 4)
        case 0x259F: return quadrants(2 | 4 | 8)
        default: return []
        }
    }
}
