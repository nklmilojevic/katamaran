#!/usr/bin/env python3
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock
import xml.etree.ElementTree as ET

sys.path.insert(0, str(Path(__file__).resolve().parent))
import appcast


def sample_meta(**overrides):
    meta = {
        "channel": "release",
        "version": "100",
        "short_version": "0.11.1",
        "commit": "abcdef1234567890",
        "url": "https://github.com/example/katamaran/releases/download/v0.11.1/Katamaran-0.11.1.zip",
        "length": 12345678,
        "ed_signature": "dGVzdHNpZ25hdHVyZQ==",
        "minimum_system_version": "15.0",
        "published": "Sat, 28 Nov 2026 00:00:00 +0000",
        "notes": "Release notes",
        "tag": "v0.11.1",
    }
    meta.update(overrides)
    return meta


class AppcastTest(unittest.TestCase):
    def test_flatten_releases_handles_flat_and_slurped(self):
        flat = [{"tag_name": "v0.1.0"}, {"tag_name": "v0.0.9"}]
        self.assertEqual(appcast.flatten_releases(flat), flat)
        slurped = [[{"tag_name": "v0.1.0"}], [{"tag_name": "v0.0.9"}]]
        self.assertEqual(appcast.flatten_releases(slurped), flat)
        self.assertEqual(appcast.flatten_releases([]), [])

    def test_sparkle_release_tags_filters_draft_prerelease_and_missing_asset(self):
        releases = [
            {"tag_name": "v0.11.2", "draft": True, "prerelease": False, "assets": [{"name": "sparkle.json"}]},
            {"tag_name": "v0.11.1-rc1", "draft": False, "prerelease": True, "assets": [{"name": "sparkle.json"}]},
            {"tag_name": "v0.11.1", "draft": False, "prerelease": False, "assets": [{"name": "sparkle.json"}]},
            {"tag_name": "v0.11.0", "draft": False, "prerelease": False, "assets": [{"name": "Katamaran.dmg"}]},
            {"tag_name": "v0.10.9", "draft": False, "prerelease": False, "assets": [{"name": "sparkle.json"}]},
        ]
        self.assertEqual(appcast.sparkle_release_tags(releases), ["v0.11.1", "v0.10.9"])
        self.assertEqual(appcast.sparkle_release_tags(releases, limit=1), ["v0.11.1"])
        with self.assertRaises(ValueError):
            appcast.sparkle_release_tags(releases, limit=0)

    def test_download_meta_retries_then_succeeds(self):
        slept = []
        payload = json.dumps(sample_meta())
        err = subprocess.CalledProcessError(1, ["gh"], stderr="temporary 502")
        with mock.patch.object(appcast, "gh", side_effect=[err, "not-json", payload]):
            meta = appcast.download_meta(
                "owner/repo",
                "v0.11.1",
                retries=3,
                backoff=0.5,
                sleep_fn=slept.append,
            )
        self.assertEqual(meta["tag"], "v0.11.1")
        self.assertEqual(slept, [0.5, 1.0])

    def test_download_meta_fails_hard_on_exhaustion(self):
        slept = []
        err = subprocess.CalledProcessError(1, ["gh"], stderr="404 not found")
        with mock.patch.object(appcast, "gh", side_effect=[err, err, err]):
            with self.assertRaises(RuntimeError) as ctx:
                appcast.download_meta(
                    "owner/repo",
                    "v0.11.1",
                    retries=3,
                    backoff=0.25,
                    sleep_fn=slept.append,
                )
        self.assertIn("v0.11.1", str(ctx.exception))
        self.assertIn("404 not found", str(ctx.exception))
        self.assertEqual(slept, [0.25, 0.5])

    def test_collect_propagates_download_failure_without_dropping_release(self):
        releases = [
            {"tag_name": "v0.11.1", "draft": False, "prerelease": False, "assets": [{"name": "sparkle.json"}]},
            {"tag_name": "v0.11.0", "draft": False, "prerelease": False, "assets": [{"name": "sparkle.json"}]},
        ]
        with mock.patch.object(
            appcast,
            "download_meta",
            side_effect=[RuntimeError("boom"), sample_meta(tag="v0.11.0")],
        ):
            with self.assertRaises(RuntimeError):
                appcast.collect("owner/repo", 10, releases=releases)

    def test_validate_meta_rejects_invalid_fields(self):
        # Valid baseline passes
        appcast.validate_meta(sample_meta())

        bad_cases = [
            ("http url", {"url": "http://example.com/a.zip"}),
            ("missing path", {"url": "https://example.com"}),
            ("slash path", {"url": "https://example.com/"}),
            ("whitespace url", {"url": "https://example.com/a b.zip"}),
            ("zero version", {"version": 0}),
            ("negative version", {"version": "-5"}),
            ("bool version", {"version": True}),
            ("float version", {"version": "1.2"}),
            ("non-ascii digit version", {"version": "²"}),
            ("zero length", {"length": 0}),
            ("negative length", {"length": -1}),
            ("bool length", {"length": False}),
            ("empty sig", {"ed_signature": ""}),
            ("whitespace sig", {"ed_signature": "abc def"}),
            ("empty short_version", {"short_version": "   "}),
            ("empty published", {"published": ""}),
            ("control char in notes", {"notes": "bad\x00note"}),
            ("control char in short_version", {"short_version": "0.1\x07"}),
        ]
        for label, patch in bad_cases:
            with self.subTest(label=label):
                with self.assertRaises(ValueError):
                    appcast.validate_meta(sample_meta(**patch))

    def test_render_sorts_descending_escapes_xml_and_splits_cdata(self):
        older = sample_meta(
            version="50",
            short_version="0.10.0",
            notes="See ]]><script>alert(1)</script>",
        )
        newer = sample_meta(
            version="120",
            short_version="0.12.0 & <rc>",
            notes="",
            commit="1234567890abcdef",
            channel="beta",
            minimum_system_version="15.2",
        )
        xml_str = appcast.render([older, newer])
        root = ET.fromstring(xml_str)
        items = root.findall("./channel/item")
        self.assertEqual(len(items), 2)
        self.assertEqual(items[0].find("title").text, "Katamaran 0.12.0 & <rc>")
        self.assertEqual(items[1].find("title").text, "Katamaran 0.10.0")
        self.assertIn("Built from `1234567`.", items[0].find("description").text)
        self.assertIn("]]><script>alert(1)</script>", items[1].find("description").text)
        self.assertIn("]]]]><![CDATA[>", xml_str)
        ns = {"sparkle": appcast.SPARKLE_NS}
        self.assertEqual(items[0].find("sparkle:channel", ns).text, "beta")
        self.assertEqual(items[0].find("sparkle:minimumSystemVersion", ns).text, "15.2.0")
        self.assertIsNone(items[1].find("sparkle:channel", ns))

    def test_main_rejects_non_positive_limit_and_writes_atomically(self):
        with tempfile.TemporaryDirectory() as tmp:
            rel_path = os.path.join(tmp, "releases.json")
            out_path = os.path.join(tmp, "out", "appcast.xml")
            with open(rel_path, "w", encoding="utf-8") as f:
                json.dump(
                    [{"tag_name": "v0.11.1", "draft": False, "prerelease": False, "assets": [{"name": "sparkle.json"}]}],
                    f,
                )

            with mock.patch.object(sys, "argv", ["appcast.py", "--repo", "o/r", "--output", out_path, "--limit", "0"]):
                with self.assertRaises(SystemExit) as ctx:
                    appcast.main()
                self.assertNotEqual(ctx.exception.code, 0)

            with mock.patch.object(appcast, "download_meta", return_value=sample_meta()):
                with mock.patch.object(
                    sys,
                    "argv",
                    ["appcast.py", "--repo", "o/r", "--output", out_path, "--releases-json", rel_path],
                ):
                    appcast.main()
            self.assertTrue(os.path.isfile(out_path))
            ET.parse(out_path)
            leftovers = [n for n in os.listdir(os.path.dirname(out_path)) if n.startswith(".appcast.")]
            self.assertEqual(leftovers, [])

    def test_null_channel_succeeds_across_validate_render_and_main(self):
        meta = sample_meta(channel=None)
        appcast.validate_meta(meta)
        xml_str = appcast.render([meta])
        root = ET.fromstring(xml_str)
        ns = {"sparkle": appcast.SPARKLE_NS}
        self.assertIsNone(root.find("./channel/item/sparkle:channel", ns))

        with tempfile.TemporaryDirectory() as tmp:
            rel_path = os.path.join(tmp, "releases.json")
            out_path = os.path.join(tmp, "appcast.xml")
            with open(rel_path, "w", encoding="utf-8") as f:
                json.dump(
                    [{"tag_name": "v0.11.1", "draft": False, "prerelease": False, "assets": [{"name": "sparkle.json"}]}],
                    f,
                )
            with mock.patch.object(appcast, "download_meta", return_value=meta):
                with mock.patch.object(
                    sys,
                    "argv",
                    ["appcast.py", "--repo", "o/r", "--output", out_path, "--releases-json", rel_path],
                ):
                    appcast.main()
            self.assertTrue(os.path.isfile(out_path))
            parsed = ET.parse(out_path)
            self.assertIsNone(parsed.find("./channel/item/sparkle:channel", ns))


if __name__ == "__main__":
    unittest.main()
