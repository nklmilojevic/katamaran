use super::*;
use objc2::{AnyThread, Message};

struct Artwork {
    tint: Retained<NSColor>,
    glyph: Option<Retained<NSImage>>,
    dimmed: bool,
    dot: Option<Retained<NSColor>>,
}

define_class!(
    #[unsafe(super = NSView)]
    #[thread_kind = MainThreadOnly]
    #[ivars = Artwork]
    struct IconTile;

    impl IconTile {
        #[unsafe(method(viewDidChangeEffectiveAppearance))]
        fn appearance_changed(&self) {
            unsafe {
                let _: () = msg_send![super(self), viewDidChangeEffectiveAppearance];
            }
            self.setNeedsDisplay(true);
        }

        #[unsafe(method(drawRect:))]
        fn draw(&self, _: NSRect) {
            let art = self.ivars();
            let side = self.bounds().size.width;
            let path = NSBezierPath::bezierPathWithRoundedRect_xRadius_yRadius(
                rect(0.5, 0.5, side - 1., side - 1.), side * 0.24, side * 0.24,
            );
            let muted = art.dimmed.then(|| art.tint.blendedColorWithFraction_ofColor(0.55, &NSColor::systemGrayColor())).flatten();
            let base = muted.as_deref().unwrap_or(&art.tint);
            let highlight = base.highlightWithLevel(0.18);
            if let Some(gradient) = NSGradient::initWithStartingColor_endingColor(
                NSGradient::alloc(), highlight.as_deref().unwrap_or(base), base,
            ) {
                gradient.drawInBezierPath_angle(&path, -90.);
            } else {
                base.setFill();
                path.fill();
            }
            if let Some(glyph) = &art.glyph {
                let size = glyph.size();
                glyph.drawInRect(rect((side - size.width) / 2., (side - size.height) / 2., size.width, size.height));
            }
            if let Some(dot) = &art.dot {
                let d = (side * 0.32).max(8.);
                let x = side - d + 2.;
                NSColor::windowBackgroundColor().setFill();
                NSBezierPath::bezierPathWithOvalInRect(rect(x - 1.5, -3.5, d + 3., d + 3.)).fill();
                dot.setFill();
                NSBezierPath::bezierPathWithOvalInRect(rect(x, -2., d, d)).fill();
            }
        }
    }
);

pub(super) fn tile(
    m: MainThreadMarker,
    frame: NSRect,
    symbol: &str,
    tint: &NSColor,
    dimmed: bool,
    dot: Option<&NSColor>,
) -> Retained<NSView> {
    let palette = NSImageSymbolConfiguration::configurationWithPaletteColors(
        &NSArray::from_retained_slice(&[NSColor::whiteColor()]),
    );
    let config = NSImageSymbolConfiguration::configurationWithPointSize_weight(
        frame.size.width * 0.46,
        unsafe { NSFontWeightSemibold },
    )
    .configurationByApplyingConfiguration(&palette);
    let glyph = NSImage::imageWithSystemSymbolName_accessibilityDescription(&ns(symbol), None)
        .or_else(|| {
            NSImage::imageWithSystemSymbolName_accessibilityDescription(
                &ns("shippingbox.fill"),
                None,
            )
        })
        .and_then(|symbol| symbol.imageWithSymbolConfiguration(&config));
    let this = IconTile::alloc(m).set_ivars(Artwork {
        tint: tint.retain(),
        glyph,
        dimmed,
        dot: dot.map(Message::retain),
    });
    let view: Retained<IconTile> = unsafe { msg_send![super(this), initWithFrame:frame] };
    view.setClipsToBounds(false);
    view.into_super()
}

fn base_name(image: &str) -> String {
    let path = image.split_once('@').map_or(image, |(path, _)| path);
    let name = path.rsplit_once('/').map_or(path, |(_, name)| name);
    name.split_once(':')
        .map_or(name, |(base, _)| base)
        .to_lowercase()
}

fn symbol(name: &str) -> &'static str {
    const KINDS: &[(&str, &[&str])] = &[
        (
            "cylinder.split.1x2.fill",
            &[
                "postgres",
                "mysql",
                "mariadb",
                "mongo",
                "redis",
                "valkey",
                "clickhouse",
                "cockroach",
                "cassandra",
                "couchdb",
                "elasticsearch",
                "opensearch",
                "memcached",
                "influxdb",
                "timescale",
                "keydb",
                "dragonfly",
                "sqlite",
                "neo4j",
            ],
        ),
        (
            "globe",
            &[
                "nginx", "traefik", "caddy", "httpd", "haproxy", "envoy", "apache", "whoami",
                "kong",
            ],
        ),
        (
            "arrow.left.arrow.right",
            &[
                "kafka",
                "zookeeper",
                "rabbitmq",
                "nats",
                "redpanda",
                "pulsar",
                "mosquitto",
                "emqx",
            ],
        ),
        (
            "chart.xyaxis.line",
            &[
                "grafana",
                "prometheus",
                "loki",
                "tempo",
                "jaeger",
                "victoria",
                "otel",
                "zipkin",
            ],
        ),
        (
            "externaldrive.fill",
            &["minio", "localstack", "azurite", "registry", "seaweedfs"],
        ),
        (
            "chevron.left.forwardslash.chevron.right",
            &[
                "node",
                "python",
                "golang",
                "ruby",
                "php",
                "openjdk",
                "rust",
                "eclipse-temurin",
                "bun",
                "deno",
                "dotnet",
                "gradle",
                "maven",
            ],
        ),
        ("envelope.fill", &["mailhog", "mailpit", "maildev", "smtp"]),
        (
            "terminal.fill",
            &[
                "alpine",
                "ubuntu",
                "debian",
                "busybox",
                "fedora",
                "centos",
                "archlinux",
                "amazonlinux",
            ],
        ),
    ];
    KINDS
        .iter()
        .find(|(_, aliases)| aliases.iter().any(|alias| name.contains(alias)))
        .map_or("shippingbox.fill", |(symbol, _)| *symbol)
}

const TINTS: &[fn() -> Retained<NSColor>] = &[
    NSColor::systemBlueColor,
    NSColor::systemPurpleColor,
    NSColor::systemPinkColor,
    NSColor::systemOrangeColor,
    NSColor::systemTealColor,
    NSColor::systemIndigoColor,
    NSColor::systemGreenColor,
    NSColor::systemRedColor,
    NSColor::systemCyanColor,
    NSColor::systemBrownColor,
    NSColor::systemMintColor,
    NSColor::systemYellowColor,
];

fn tint_index(name: &str) -> usize {
    let hash = name.bytes().fold(2166136261_u32, |h, b| {
        (h ^ u32::from(b)).wrapping_mul(16777619)
    });
    hash as usize % TINTS.len()
}

pub(super) fn image(
    m: MainThreadMarker,
    frame: NSRect,
    image: &str,
    dimmed: bool,
    dot: Option<&NSColor>,
) -> Retained<NSView> {
    let name = base_name(image);
    tile(
        m,
        frame,
        symbol(&name),
        &TINTS[tint_index(&name)](),
        dimmed,
        dot,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registries_versions_and_digests_do_not_change_identity() {
        for reference in [
            "postgres",
            "example:5000/team/Postgres:17@sha256:abc",
            "POSTGRES@sha256:def",
        ] {
            let name = base_name(reference);
            assert_eq!(name, "postgres");
            assert_eq!(symbol(&name), "cylinder.split.1x2.fill");
            assert_eq!(tint_index(&name), 10);
        }
        assert_eq!(tint_index("nginx"), 11);
        assert_eq!(tint_index("redis"), 4);
    }

    #[test]
    fn matches_image_families_in_original_precedence_order() {
        assert_eq!(symbol("clickhouse-server"), "cylinder.split.1x2.fill");
        assert_eq!(symbol("nginx-alpine"), "globe");
        assert_eq!(symbol("mailpit"), "envelope.fill");
        assert_eq!(symbol("internal-worker"), "shippingbox.fill");
    }
}
