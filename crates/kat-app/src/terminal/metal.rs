use super::render::attrs;
use objc2::{AllocAnyThread, rc::Retained, runtime::ProtocolObject};
use objc2_app_kit::{
    NSBitmapImageRep, NSDeviceRGBColorSpace, NSFont, NSGraphicsContext, NSStringDrawing, NSView,
};
use objc2_foundation::{NSPoint, NSRect, NSSize, NSString, ns_string};
use objc2_metal::*;
use objc2_quartz_core::{CAMetalDrawable, CAMetalLayer, CATransaction};
use std::{collections::HashMap, ptr::NonNull};

type Object<T> = Retained<ProtocolObject<T>>;
const SIDE: usize = 2048;
const MAX_QUADS: usize = 256 * 1024;
const SOLID: [f32; 4] = [-1.; 4];

#[repr(C)]
struct Quad {
    rect: [f32; 4],
    uv: [f32; 4],
    color: [f32; 4],
}

const _: () = assert!(size_of::<Quad>() == 48);

pub struct Metal {
    layer: Retained<CAMetalLayer>,
    device: Object<dyn MTLDevice>,
    queue: Object<dyn MTLCommandQueue>,
    pipeline: Object<dyn MTLRenderPipelineState>,
    atlas: Object<dyn MTLTexture>,
    glyphs: [HashMap<String, [f32; 4]>; 4],
    next: [usize; 2],
    scale: f64,
    quads: Vec<Quad>,
}

fn atlas(device: &ProtocolObject<dyn MTLDevice>) -> Option<Object<dyn MTLTexture>> {
    let descriptor = unsafe {
        MTLTextureDescriptor::texture2DDescriptorWithPixelFormat_width_height_mipmapped(
            MTLPixelFormat::RGBA8Unorm,
            SIDE,
            SIDE,
            false,
        )
    };
    descriptor.setUsage(MTLTextureUsage::ShaderRead);
    descriptor.setStorageMode(MTLStorageMode::Shared);
    device.newTextureWithDescriptor(&descriptor)
}

impl Metal {
    pub fn new(view: &NSView, scale: f64) -> Option<Self> {
        let device = MTLCreateSystemDefaultDevice()?;
        let queue = device.newCommandQueue()?;
        let source = NSString::from_str(include_str!("terminal.metal"));
        let library = device
            .newLibraryWithSource_options_error(&source, None)
            .ok()?;
        let descriptor = MTLRenderPipelineDescriptor::new();
        descriptor.setVertexFunction(Some(
            &*library.newFunctionWithName(ns_string!("terminal_vertex"))?,
        ));
        descriptor.setFragmentFunction(Some(
            &*library.newFunctionWithName(ns_string!("terminal_fragment"))?,
        ));
        let color = unsafe { descriptor.colorAttachments().objectAtIndexedSubscript(0) };
        color.setPixelFormat(MTLPixelFormat::BGRA8Unorm);
        color.setBlendingEnabled(true);
        color.setSourceRGBBlendFactor(MTLBlendFactor::One);
        color.setDestinationRGBBlendFactor(MTLBlendFactor::OneMinusSourceAlpha);
        color.setSourceAlphaBlendFactor(MTLBlendFactor::One);
        color.setDestinationAlphaBlendFactor(MTLBlendFactor::OneMinusSourceAlpha);
        let pipeline = device
            .newRenderPipelineStateWithDescriptor_error(&descriptor)
            .ok()?;
        let atlas = atlas(&device)?;
        let layer = CAMetalLayer::new();
        layer.setDevice(Some(&device));
        layer.setPixelFormat(MTLPixelFormat::BGRA8Unorm);
        layer.setOpaque(true);
        layer.setContentsScale(scale);
        view.layer()?.insertSublayer_atIndex(&layer, 0);
        Some(Self {
            layer,
            device,
            queue,
            pipeline,
            atlas,
            glyphs: Default::default(),
            scale,
            next: [0, 0],
            quads: Vec::new(),
        })
    }

    pub fn hidden(&self, hidden: bool) {
        self.layer.setHidden(hidden);
    }

    pub fn begin(&mut self, bounds: NSRect) {
        self.quads.clear();
        CATransaction::begin();
        CATransaction::setDisableActions(true);
        self.layer.setFrame(bounds);
        self.layer.setDrawableSize(NSSize::new(
            (bounds.size.width * self.scale).round().max(1.),
            (bounds.size.height * self.scale).round().max(1.),
        ));
        CATransaction::commit();
    }

    fn push(&mut self, rect: NSRect, rgb: u32, uv: [f32; 4]) -> Option<()> {
        if self.quads.len() >= MAX_QUADS {
            return None;
        }
        let channel = |shift: u32| ((rgb >> shift) & 255) as f32 / 255.;
        let m = |x: f64| (x * self.scale).round() as f32;
        self.quads.push(Quad {
            rect: [
                m(rect.origin.x),
                m(rect.origin.y),
                m(rect.size.width),
                m(rect.size.height),
            ],
            uv,
            color: [channel(16), channel(8), channel(0), 1.],
        });
        Some(())
    }

    pub fn fill(&mut self, rgb: u32, rect: NSRect) -> Option<()> {
        self.push(rect, rgb, SOLID)
    }

    pub fn text(
        &mut self,
        rect: NSRect,
        style: usize,
        font: &NSFont,
        text: &str,
        fg: u32,
    ) -> Option<()> {
        if text.len() > 256 {
            return None;
        }
        let uv = if let Some(uv) = self.glyphs[style].get(text) {
            *uv
        } else {
            let width = (rect.size.width * self.scale).round() as usize;
            let height = (rect.size.height * self.scale).round() as usize;
            if width == 0 || width > SIDE || height == 0 || height > SIDE {
                return None;
            }
            let [mut x, mut y] = self.next;
            if x + width > SIDE {
                x = 0;
                y += height;
            }
            if y + height > SIDE || self.glyphs[style].len() >= 8192 {
                self.atlas = atlas(&self.device)?;
                self.glyphs = Default::default();
                self.next = [0, 0];
                return None;
            }
            let rep = unsafe {
                NSBitmapImageRep::initWithBitmapDataPlanes_pixelsWide_pixelsHigh_bitsPerSample_samplesPerPixel_hasAlpha_isPlanar_colorSpaceName_bytesPerRow_bitsPerPixel(NSBitmapImageRep::alloc(),std::ptr::null_mut(),width as isize,height as isize,8,4,true,false,NSDeviceRGBColorSpace,(4*width) as isize,32)
            }?;
            let pixels = NonNull::new(rep.bitmapData())?;
            unsafe {
                pixels.as_ptr().write_bytes(0, width * height * 4);
            }
            rep.setSize(rect.size);
            let context = NSGraphicsContext::graphicsContextWithBitmapImageRep(&rep)?;
            let attr = attrs(font, 0xffffff);
            let string = NSString::from_str(text);
            let size = unsafe { string.sizeWithAttributes(Some(&attr)) };
            NSGraphicsContext::saveGraphicsState_class();
            NSGraphicsContext::setCurrentContext(Some(&context));
            let point = NSPoint::new(0., (rect.size.height - size.height) * 0.5);
            unsafe {
                string.drawAtPoint_withAttributes(point, Some(&attr));
            }
            NSGraphicsContext::restoreGraphicsState_class();
            let region = MTLRegion {
                origin: MTLOrigin { x, y, z: 0 },
                size: MTLSize {
                    width,
                    height,
                    depth: 1,
                },
            };
            unsafe {
                self.atlas.replaceRegion_mipmapLevel_withBytes_bytesPerRow(
                    region,
                    0,
                    pixels.cast(),
                    width * 4,
                );
            }
            self.next = [x + width, y];
            let uv = [x as f32, y as f32, (x + width) as f32, (y + height) as f32];
            self.glyphs[style].insert(text.to_owned(), uv);
            uv
        };
        self.push(rect, fg, uv)
    }

    pub fn present(
        &self,
        background: u32,
        sample: Option<super::automation::Sample>,
    ) -> Option<()> {
        let size = self.layer.drawableSize();
        let viewport = [size.width as f32, size.height as f32];
        let drawable = self.layer.nextDrawable()?;
        let pass = MTLRenderPassDescriptor::new();
        let color = unsafe { pass.colorAttachments().objectAtIndexedSubscript(0) };
        color.setTexture(Some(&drawable.texture()));
        color.setLoadAction(MTLLoadAction::Clear);
        color.setStoreAction(MTLStoreAction::Store);
        let channel = |shift: u32| ((background >> shift) & 255) as f64 / 255.;
        color.setClearColor(MTLClearColor {
            red: channel(16),
            green: channel(8),
            blue: channel(0),
            alpha: 1.,
        });
        let command = self.queue.commandBuffer()?;
        let encoder = command.renderCommandEncoderWithDescriptor(&pass)?;
        encoder.setRenderPipelineState(&self.pipeline);
        if !self.quads.is_empty() {
            let buffer = unsafe {
                self.device.newBufferWithBytes_length_options(
                    NonNull::from(&self.quads[0]).cast(),
                    size_of_val(self.quads.as_slice()),
                    MTLResourceOptions::StorageModeShared,
                )
            }?;
            unsafe {
                encoder.setVertexBuffer_offset_atIndex(Some(&buffer), 0, 0);
                encoder.setVertexBytes_length_atIndex(
                    NonNull::from(&viewport).cast(),
                    size_of_val(&viewport),
                    1,
                );
                encoder.setFragmentTexture_atIndex(Some(&self.atlas), 0);
                encoder.drawPrimitives_vertexStart_vertexCount_instanceCount(
                    MTLPrimitiveType::TriangleStrip,
                    0,
                    4,
                    self.quads.len(),
                );
            }
        }
        encoder.endEncoding();
        if let Some(sample) = sample {
            let handler =
                block2::RcBlock::new(move |drawable: NonNull<ProtocolObject<dyn MTLDrawable>>| {
                    let end = unsafe { drawable.as_ref() }.presentedTime();
                    if end >= sample.start {
                        let _ = sample.sender.try_send((end - sample.start) * 1000.);
                    }
                });
            unsafe {
                drawable.addPresentedHandler(block2::RcBlock::as_ptr(&handler));
            }
        }
        command.presentDrawable(ProtocolObject::from_ref(&*drawable));
        command.commit();
        Some(())
    }
}

impl Drop for Metal {
    fn drop(&mut self) {
        self.layer.removeFromSuperlayer();
    }
}
