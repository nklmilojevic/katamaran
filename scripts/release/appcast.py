#!/usr/bin/env python3
"""Build Katamaran's Sparkle appcast from its GitHub releases.

Every published release carries a `sparkle.json` asset written by
scripts/release/build-release.sh. The appcast is generated from those alone, so
it never drifts from what is published:

    scripts/release/appcast.py --repo OWNER/REPO --output docs/dist/appcast.xml

Uses the `gh` CLI (GH_TOKEN in CI).
"""

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.parse
from xml.sax.saxutils import escape, quoteattr

SPARKLE_NS = "http://www.andymatuschak.org/xml-namespaces/sparkle"


def gh(*args):
    return subprocess.run(["gh", *args], check=True, capture_output=True, text=True).stdout


def _has_invalid_xml_chars(text):
    for ch in text:
        code = ord(ch)
        if (
            code < 0x20 and code not in (0x09, 0x0A, 0x0D)
        ) or code in (0xFFFE, 0xFFFF):
            return True
    return False


def _require_xml_str(val, field, *, allow_empty=False):
    if not isinstance(val, str):
        raise ValueError(f"{field} must be a string")
    if _has_invalid_xml_chars(val):
        raise ValueError(f"{field} contains invalid XML control characters")
    if not allow_empty and not val.strip():
        raise ValueError(f"{field} must be non-empty")
    return val


def _parse_positive_int(val, field):
    if isinstance(val, bool):
        raise ValueError(f"{field} must be a positive integer, got bool")
    if isinstance(val, int):
        num = val
    elif isinstance(val, str):
        if not val.isascii() or not val.isdigit():
            raise ValueError(f"{field} must be a positive integer, got {val!r}")
        num = int(val)
    else:
        raise ValueError(f"{field} must be a positive integer, got {type(val).__name__}")
    if num <= 0:
        raise ValueError(f"{field} must be > 0, got {num}")
    return num


def validate_meta(m):
    """Validate sparkle.json metadata before rendering XML."""
    if not isinstance(m, dict):
        raise ValueError("sparkle metadata item must be an object")

    _parse_positive_int(m.get("version"), "version")
    _parse_positive_int(m.get("length"), "length")
    _require_xml_str(m.get("short_version"), "short_version")
    _require_xml_str(m.get("published"), "published")

    url = _require_xml_str(m.get("url"), "url")
    if any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in url):
        raise ValueError("url must not contain whitespace or control characters")
    parsed = urllib.parse.urlsplit(url)
    if (
        parsed.scheme != "https"
        or not parsed.netloc
        or not parsed.hostname
        or not parsed.path
        or parsed.path == "/"
    ):
        raise ValueError(f"url must be an https:// asset URL with host and path: {url!r}")

    sig = _require_xml_str(m.get("ed_signature"), "ed_signature")
    if sig != sig.strip() or any(
        ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in sig
    ):
        raise ValueError("ed_signature must not contain whitespace or control characters")

    for opt in ("channel", "minimum_system_version", "notes", "commit", "tag"):
        if opt in m and m[opt] is not None:
            _require_xml_str(m[opt], opt, allow_empty=True)


def download_meta(repo, tag, *, retries=3, backoff=1.0, sleep_fn=time.sleep):
    if retries < 1:
        raise ValueError("retries must be >= 1")
    last_err = None
    for attempt in range(retries):
        try:
            raw = gh(
                "release",
                "download",
                tag,
                "--repo",
                repo,
                "--pattern",
                "sparkle.json",
                "--output",
                "-",
            )
            meta = json.loads(raw)
        except (subprocess.CalledProcessError, json.JSONDecodeError) as e:
            last_err = e
            if attempt + 1 < retries and backoff > 0:
                sleep_fn(backoff * (2**attempt))
            continue
        if not isinstance(meta, dict):
            raise ValueError(f"sparkle.json for {tag} must be a JSON object")
        meta = dict(meta)
        meta["tag"] = tag
        validate_meta(meta)
        return meta

    detail = (
        last_err.stderr.strip()
        if isinstance(last_err, subprocess.CalledProcessError) and last_err.stderr
        else str(last_err)
    )
    raise RuntimeError(f"failed to download sparkle.json for {tag} after {retries} attempts: {detail}") from last_err


def flatten_releases(raw):
    """Accept either a flat release list or a `gh api --paginate --slurp` list of pages."""
    if raw and isinstance(raw[0], list):
        return [r for page in raw for r in page]
    return raw


def fetch_releases(repo):
    """Fetch all GitHub releases across every page."""
    raw = json.loads(
        gh("api", "--paginate", "--slurp", f"repos/{repo}/releases?per_page=100")
    )
    return flatten_releases(raw)


def sparkle_release_tags(releases, limit=None):
    """Tags of published non-draft, non-prerelease releases that carry sparkle.json."""
    if limit is not None and limit <= 0:
        raise ValueError("limit must be > 0")
    tags = [
        r["tag_name"]
        for r in releases
        if not r.get("draft")
        and not r.get("prerelease")
        and any(a.get("name") == "sparkle.json" for a in r.get("assets", []))
    ]
    return tags if limit is None else tags[:limit]


def collect(repo, limit, releases=None):
    """sparkle.json of the newest `limit` non-draft, non-prerelease releases."""
    if limit is not None and limit <= 0:
        raise ValueError("limit must be > 0")
    if releases is None:
        releases = fetch_releases(repo)
    tags = sparkle_release_tags(releases, limit=limit)
    return [download_meta(repo, t) for t in tags]


def cdata(text):
    return "<![CDATA[" + text.replace("]]>", "]]]]><![CDATA[>") + "]]>"


def render_item(m):
    validate_meta(m)
    version = _parse_positive_int(m["version"], "version")
    length = _parse_positive_int(m["length"], "length")
    title = f"Katamaran {m['short_version']}"
    lines = [
        "    <item>",
        f"      <title>{escape(title)}</title>",
        f"      <pubDate>{escape(m['published'])}</pubDate>",
        f"      <sparkle:version>{version}</sparkle:version>",
        f"      <sparkle:shortVersionString>{escape(m['short_version'])}</sparkle:shortVersionString>",
    ]
    if m.get("channel") and m["channel"] != "release":
        lines.append(f"      <sparkle:channel>{escape(m['channel'])}</sparkle:channel>")
    minimum = m.get("minimum_system_version") or "15.0"
    if minimum.count(".") == 1:
        minimum += ".0"
    lines += [
        f"      <sparkle:minimumSystemVersion>{escape(minimum)}</sparkle:minimumSystemVersion>",
        "      <sparkle:hardwareRequirements>arm64</sparkle:hardwareRequirements>",
    ]
    notes = m.get("notes") or ""
    if not notes.strip() and m.get("commit"):
        notes = f"Built from `{m['commit'][:7]}`."
    if notes.strip():
        lines.append(f'      <description sparkle:format="markdown">{cdata(notes)}</description>')
    lines += [
        "      <enclosure url={} length={} type=\"application/octet-stream\" sparkle:edSignature={}/>".format(
            quoteattr(m["url"]), quoteattr(str(length)), quoteattr(m["ed_signature"])
        ),
        "    </item>",
    ]
    return "\n".join(lines)


def render(items, title="Katamaran"):
    _require_xml_str(title, "title")
    for m in items:
        validate_meta(m)
    items = sorted(items, key=lambda m: _parse_positive_int(m["version"], "version"), reverse=True)
    body = "\n".join(render_item(m) for m in items)
    return (
        '<?xml version="1.0" encoding="utf-8"?>\n'
        f'<rss version="2.0" xmlns:sparkle="{SPARKLE_NS}">\n'
        "  <channel>\n"
        f"    <title>{escape(title)}</title>\n"
        f"{body}\n"
        "  </channel>\n"
        "</rss>\n"
    )


def write_atomic(output_path, content):
    out_dir = os.path.dirname(os.path.abspath(output_path)) or "."
    os.makedirs(out_dir, exist_ok=True)
    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=out_dir,
            prefix=".appcast.",
            suffix=".tmp",
            delete=False,
        ) as f:
            tmp_path = f.name
            f.write(content)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, output_path)
    except BaseException:
        if tmp_path and os.path.exists(tmp_path):
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
        raise


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--repo", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--limit", type=int, default=10, help="newest releases to list")
    ap.add_argument(
        "--releases-json",
        help="path to pre-fetched GitHub releases JSON (flat or `gh api --paginate --slurp`)",
    )
    args = ap.parse_args()
    if args.limit <= 0:
        ap.error("--limit must be a positive integer")
    releases = None
    if args.releases_json:
        with open(args.releases_json, encoding="utf-8") as f:
            releases = flatten_releases(json.load(f))
    items = collect(args.repo, args.limit, releases=releases)
    if not items:
        sys.exit("no release carries a sparkle.json; refusing to publish an empty appcast")
    xml_out = render(items)
    write_atomic(args.output, xml_out)
    for m in sorted(items, key=lambda m: _parse_positive_int(m["version"], "version"), reverse=True):
        print(f"{(m.get('channel') or 'release'):8} {m['version']:>6} {m['short_version']}  ({m['tag']})")


if __name__ == "__main__":
    main()
