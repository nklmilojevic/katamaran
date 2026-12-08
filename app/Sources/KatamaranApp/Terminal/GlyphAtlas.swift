// Adapted from Thurm (https://github.com/nklmilojevic/thurm), Apache-2.0.
import CoreGraphics
import CoreText
import Metal

final class GlyphAtlas {
    let device: MTLDevice
    let pixelFormat: MTLPixelFormat
    let bytesPerPixel: Int

    private(set) var texture: MTLTexture
    private(set) var width: Int
    private(set) var height: Int
    private var pixels: [UInt8]

    private var cursorX = 1
    private var cursorY = 1
    private var shelfHeight = 0

    private(set) var epoch = 0

    static let maxHeight = 8192
    let maxHeightLimit: Int

    init?(device: MTLDevice, pixelFormat: MTLPixelFormat, bytesPerPixel: Int, size: Int = 1024, maxHeight: Int = GlyphAtlas.maxHeight) {
        guard let tex = GlyphAtlas.makeTexture(device: device, format: pixelFormat, width: size, height: size) else {
            return nil
        }
        self.device = device
        self.pixelFormat = pixelFormat
        self.bytesPerPixel = bytesPerPixel
        self.maxHeightLimit = maxHeight
        self.texture = tex
        self.width = size
        self.height = size
        self.pixels = [UInt8](repeating: 0, count: size * size * bytesPerPixel)
    }

    private static func makeTexture(device: MTLDevice, format: MTLPixelFormat, width: Int, height: Int) -> MTLTexture? {
        let desc = MTLTextureDescriptor.texture2DDescriptor(pixelFormat: format, width: width, height: height,
                                                            mipmapped: false)
        desc.usage = [.shaderRead]
        return device.makeTexture(descriptor: desc)
    }

    func reserve(width w: Int, height h: Int) -> (x: Int, y: Int)? {
        guard w > 0, h > 0, w + 2 <= width, h + 2 <= maxHeightLimit else { return nil }
        if cursorX + w + 1 > width {
            cursorX = 1
            cursorY += shelfHeight + 1
            shelfHeight = 0
        }
        if cursorY + h + 1 > height {
            if !grow(toAtLeast: cursorY + h + 1) {
                wipe()
                guard h + 2 <= height else { return nil }
            }
        }
        let origin = (x: cursorX, y: cursorY)
        cursorX += w + 1
        shelfHeight = max(shelfHeight, h)
        return origin
    }

    func upload(x: Int, y: Int, width w: Int, height h: Int, bytes: [UInt8]) {
        let rowBytes = w * bytesPerPixel
        guard bytes.count >= rowBytes * h else { return }
        let atlasRowBytes = width * bytesPerPixel
        bytes.withUnsafeBufferPointer { src in
            pixels.withUnsafeMutableBufferPointer { dst in
                guard let s = src.baseAddress, let d = dst.baseAddress else { return }
                for row in 0..<h {
                    let dstOffset = (y + row) * atlasRowBytes + x * bytesPerPixel
                    (d + dstOffset).update(from: s + row * rowBytes, count: rowBytes)
                }
            }
        }
        bytes.withUnsafeBytes { raw in
            guard let base = raw.baseAddress else { return }
            texture.replace(region: MTLRegionMake2D(x, y, w, h), mipmapLevel: 0,
                            withBytes: base, bytesPerRow: rowBytes)
        }
    }

    private func grow(toAtLeast needed: Int) -> Bool {
        var newHeight = height
        while newHeight < needed { newHeight *= 2 }
        newHeight = min(newHeight, maxHeightLimit)
        guard newHeight >= needed, newHeight > height,
              let tex = GlyphAtlas.makeTexture(device: device, format: pixelFormat, width: width, height: newHeight)
        else { return false }
        pixels.append(contentsOf: [UInt8](repeating: 0, count: (newHeight - height) * width * bytesPerPixel))
        height = newHeight
        texture = tex
        let rowBytes = width * bytesPerPixel
        pixels.withUnsafeBytes { raw in
            guard let base = raw.baseAddress else { return }
            tex.replace(region: MTLRegionMake2D(0, 0, width, height), mipmapLevel: 0,
                        withBytes: base, bytesPerRow: rowBytes)
        }
        return true
    }

    private func wipe() {
        pixels = [UInt8](repeating: 0, count: pixels.count)
        cursorX = 1
        cursorY = 1
        shelfHeight = 0
        epoch += 1
        if let tex = GlyphAtlas.makeTexture(device: device, format: pixelFormat, width: width, height: height) {
            texture = tex
        } else {
            MetalContext.shared?.waitForGPU()
        }
    }
}

struct GlyphKey: Hashable {
    let font: Int
    let glyph: CGGlyph
    var span: UInt8 = 0
}

struct CellBox {
    let width: Int
    let height: Int
    let baseline: Int
}

struct GlyphEntry {
    let x: Float
    let y: Float
    let w: Float
    let h: Float
    let left: Float
    let top: Float
    let color: Bool

    var isEmpty: Bool { w <= 0 || h <= 0 }

    static let empty = GlyphEntry(x: 0, y: 0, w: 0, h: 0, left: 0, top: 0, color: false)
}

final class GlyphCache {
    let gray: GlyphAtlas
    let color: GlyphAtlas
    private var grayEntries: [GlyphKey: GlyphEntry] = [:]
    private var colorEntries: [GlyphKey: GlyphEntry] = [:]
    private var grayEpoch = 0
    private var colorEpoch = 0
    private let graySpace = CGColorSpace(name: CGColorSpace.linearGray) ?? CGColorSpaceCreateDeviceGray()
    private let rgbSpace = CGColorSpaceCreateDeviceRGB()

    init?(device: MTLDevice, atlasSize: Int = 1024, maxHeight: Int = GlyphAtlas.maxHeight) {
        guard let g = GlyphAtlas(device: device, pixelFormat: .r8Unorm, bytesPerPixel: 1, size: atlasSize, maxHeight: maxHeight),
              let c = GlyphAtlas(device: device, pixelFormat: .bgra8Unorm, bytesPerPixel: 4, size: atlasSize, maxHeight: maxHeight)
        else { return nil }
        gray = g
        color = c
    }

    var grayEntryCount: Int { grayEntries.count }
    var colorEntryCount: Int { colorEntries.count }

    func entry(for key: GlyphKey, font: CTFont, isColor: Bool, cell: CellBox? = nil) -> GlyphEntry {
        if isColor {
            if color.epoch != colorEpoch {
                colorEntries.removeAll()
                colorEpoch = color.epoch
            }
            if let e = colorEntries[key] { return e }
        } else {
            if gray.epoch != grayEpoch {
                grayEntries.removeAll()
                grayEpoch = gray.epoch
            }
            if let e = grayEntries[key] { return e }
        }
        let box = key.span > 0 ? cell.map { CellBox(width: $0.width * Int(key.span), height: $0.height,
                                                     baseline: $0.baseline) } : nil
        let e = rasterize(glyph: key.glyph, font: font, isColor: isColor, fit: box)
        if isColor {
            if color.epoch != colorEpoch {
                colorEntries.removeAll()
                colorEpoch = color.epoch
            }
            colorEntries[key] = e
        } else {
            if gray.epoch != grayEpoch {
                grayEntries.removeAll()
                grayEpoch = gray.epoch
            }
            grayEntries[key] = e
        }
        return e
    }

    private func rasterize(glyph: CGGlyph, font: CTFont, isColor: Bool, fit: CellBox?) -> GlyphEntry {
        var g = glyph
        var rect = CGRect.zero
        CTFontGetBoundingRectsForGlyphs(font, .horizontal, &g, &rect, 1)
        if rect.width <= 0 || rect.height <= 0 || !rect.origin.x.isFinite || !rect.origin.y.isFinite {
            return .empty
        }
        var scale: CGFloat = 1
        var target = rect
        if let box = fit {
            let bw = CGFloat(box.width) * 0.94
            let bh = CGFloat(box.height) * 0.88
            scale = min(bw / rect.width, bh / rect.height)
            let w = rect.width * scale
            let h = rect.height * scale
            let x = (CGFloat(box.width) - w) / 2
            let cellBottom = -CGFloat(box.height - box.baseline)
            let y = cellBottom + (CGFloat(box.height) - h) / 2
            target = CGRect(x: x, y: y, width: w, height: h)
        }
        let pad = 1
        let left = Int(floor(target.minX)) - pad
        let bottom = Int(floor(target.minY)) - pad
        let w = Int(ceil(target.maxX)) - left + pad
        let h = Int(ceil(target.maxY)) - bottom + pad
        guard w > 0, h > 0, w < 2048, h < 2048 else { return .empty }

        let atlas = isColor ? color : gray
        let bpp = atlas.bytesPerPixel
        var buffer = [UInt8](repeating: 0, count: w * h * bpp)
        let drew: Bool = buffer.withUnsafeMutableBytes { raw -> Bool in
            let info: UInt32
            let space: CGColorSpace
            if isColor {
                info = CGImageAlphaInfo.premultipliedFirst.rawValue | CGBitmapInfo.byteOrder32Little.rawValue
                space = rgbSpace
            } else {
                info = CGImageAlphaInfo.alphaOnly.rawValue
                space = graySpace
            }
            guard let ctx = CGContext(data: raw.baseAddress, width: w, height: h, bitsPerComponent: 8,
                                      bytesPerRow: w * bpp, space: space, bitmapInfo: info)
            else { return false }
            ctx.setAllowsAntialiasing(true)
            ctx.setShouldAntialias(true)
            ctx.setAllowsFontSubpixelPositioning(false)
            ctx.setShouldSubpixelPositionFonts(false)
            if !isColor {
                ctx.setAllowsFontSmoothing(false)
                ctx.setShouldSmoothFonts(false)
                ctx.setFillColor(gray: 1, alpha: 1)
            }
            ctx.translateBy(x: target.minX - CGFloat(left), y: target.minY - CGFloat(bottom))
            ctx.scaleBy(x: scale, y: scale)
            var position = CGPoint(x: -rect.minX, y: -rect.minY)
            CTFontDrawGlyphs(font, &g, &position, 1, ctx)
            return true
        }
        guard drew, let origin = atlas.reserve(width: w, height: h) else { return .empty }
        atlas.upload(x: origin.x, y: origin.y, width: w, height: h, bytes: buffer)
        return GlyphEntry(x: Float(origin.x), y: Float(origin.y), w: Float(w), h: Float(h),
                          left: Float(left), top: Float(bottom + h), color: isColor)
    }
}
