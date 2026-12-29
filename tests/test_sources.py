import json
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from app import config, downloader, media_api, sources

FIXTURES = Path(__file__).parent / "fixtures"


def _load_fixture(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


class SourcesParserTests(unittest.TestCase):
    def setUp(self):
        sources.clear_source_caches()

    def test_parse_twiclip_fixture_all_prefixes(self):
        payload = _load_fixture("twiclip_clips_sample.json")
        items = sources.parse_twiclip_items(payload["items"])
        by_clip = {it["source_clip_id"]: it for it in items}

        # Bad clip id must be rejected
        self.assertNotIn("../bad-id", by_clip)
        self.assertEqual(len(items), 6)

        # UUID (twihub origin): safe id without ':', no twihub link leaked as tweet_url
        uuid_item = by_clip["2a6ef351-b1ed-4c71-a20f-7ccc5d961fb9"]
        self.assertEqual(uuid_item["id"], "twiclip_2a6ef351-b1ed-4c71-a20f-7ccc5d961fb9")
        self.assertNotIn(":", uuid_item["id"])
        self.assertEqual(uuid_item["tweet_url"], "")
        self.assertEqual(uuid_item["duration"], 4551)
        self.assertEqual(uuid_item["favorite"], 5799)
        self.assertFalse(uuid_item["likes_estimated"])
        self.assertEqual(
            uuid_item["url"],
            "https://twiclip.app/media/video/2a6ef351-b1ed-4c71-a20f-7ccc5d961fb9",
        )
        self.assertEqual(
            uuid_item["thumbnail"],
            "https://twiclip.app/media/cover/2a6ef351-b1ed-4c71-a20f-7ccc5d961fb9",
        )

        # pektino- prefix preserves url_cd
        pek_item = by_clip["pektino-T3L2dYtECj-lZfSa"]
        self.assertEqual(pek_item["id"], "twiclip_pektino-T3L2dYtECj-lZfSa")
        self.assertEqual(pek_item["url_cd"], "T3L2dYtECj-lZfSa")
        self.assertEqual(pek_item["tweet_url"], "")
        self.assertEqual(pek_item["tweet_account"], "sample_user_b")
        self.assertEqual(pek_item["author_url"], "https://x.com/sample_user_b")

        # twixive- prefix extracts numeric media id, marks estimated likes, strips zero duration
        twx_item = by_clip["twixive-2136866343983120384"]
        self.assertEqual(twx_item["id"], "2136866343983120384")
        self.assertTrue(twx_item["likes_estimated"])
        self.assertIsNone(twx_item["duration"])
        self.assertEqual(twx_item["tweet_url"], "")

        # x- prefix extracts tweetId, keeps x.com link, handles multi-video suffix
        x1 = by_clip["x-2131005247825051887-1"]
        x2 = by_clip["x-2131005247825051887-2"]
        self.assertEqual(x1["id"], "2131005247825051887")
        self.assertEqual(x2["id"], "2131005247825051887_2")
        self.assertEqual(x1["tweet_url"], "https://x.com/i/status/2131005247825051887/video/1")
        self.assertEqual(x1["title"], "sample caption text")
        self.assertEqual(x1["duration"], 6)

        # cosxive- prefix extracts numeric media id
        cx = by_clip["cosxive-2137199621130575872"]
        self.assertEqual(cx["id"], "2137199621130575872")
        self.assertEqual(cx["tweet_url"], "")

        # normalize_waterfall_item preserves source fields
        wf = media_api.normalize_waterfall_item(twx_item)
        self.assertEqual(wf["source"], "twiclip")
        self.assertEqual(wf["source_clip_id"], "twixive-2136866343983120384")
        self.assertTrue(wf["likes_estimated"])

    def test_parse_twiidol_ranking_and_history_fixtures(self):
        ranking = _load_fixture("twiidol_ranking_sample.json")
        items = sources.parse_twiidol_items(ranking["items"])
        # Deduped + disallowed evil.example.com rejected
        self.assertEqual(len(items), 2)

        first = items[0]
        self.assertEqual(first["id"], "2000527435679576427")
        self.assertIsNone(first["pv"])
        self.assertIsNone(first["favorite"])
        self.assertIsNone(first["duration"])
        self.assertEqual(first["posted_at"], "")  # updatedAt must NOT spoof posted_at
        self.assertEqual(first["tweet_url"], "https://x.com/i/web/status/2000527435679576427")
        self.assertEqual(first["tweet_account"], "sample_idol_a")
        self.assertEqual(first["author_url"], "https://x.com/sample_idol_a")
        self.assertEqual(first["source"], "twiidol")

        second = items[1]
        self.assertEqual(second["posted_at"], "2026-12-21T05:50:03.905Z")

        hist = _load_fixture("twiidol_history_sample.json")
        h_items = sources.parse_twiidol_items(hist["items"])
        self.assertEqual(len(h_items), 1)
        self.assertTrue(h_items[0]["posted_at"].startswith("2026-"))

    def test_cache_and_random_bypass(self):
        ranking_payload = _load_fixture("twiidol_ranking_sample.json")
        with patch("app.sources._request_json", return_value=ranking_payload) as mock_req:
            items1, has_next1 = sources.fetch_twiidol_media(None, ranking_range="weekly", page=1, per_page=30)
            items2, has_next2 = sources.fetch_twiidol_media(None, ranking_range="weekly", page=1, per_page=30)
            self.assertEqual(len(items1), 2)
            self.assertEqual(len(items2), 2)
            self.assertTrue(has_next1)
            self.assertTrue(has_next2)
            self.assertEqual(mock_req.call_count, 1)

            sources.fetch_twiidol_media(None, ranking_range="random", page=1, per_page=20, seed="1")
            sources.fetch_twiidol_media(None, ranking_range="random", page=1, per_page=20, seed="2")
            self.assertEqual(mock_req.call_count, 3)

    def test_twiclip_source_redirect_validation(self):
        resp_x = MagicMock()
        resp_x.status_code = 302
        resp_x.headers = {"Location": "https://x.com/sample_user_b/status/2135529569566470264"}
        resp_x.text = ""

        with patch("app.sources._throttle"), patch("app.sources.requests.get", return_value=resp_x) as mock_get:
            info = sources.fetch_twiclip_source_info(None, "pektino-T3L2dYtECj-lZfSa")
            self.assertEqual(info["tweet_url"], "https://x.com/sample_user_b/status/2135529569566470264")
            self.assertEqual(info["tweet_account"], "sample_user_b")
            self.assertEqual(info["author_url"], "https://x.com/sample_user_b")
            # Second call hits source cache
            sources.fetch_twiclip_source_info(None, "pektino-T3L2dYtECj-lZfSa")
            self.assertEqual(mock_get.call_count, 1)

        resp_ad = MagicMock()
        resp_ad.status_code = 302
        resp_ad.headers = {"Location": "https://ad.example.com/click"}
        resp_ad.text = ""
        with patch("app.sources._throttle"), patch("app.sources.requests.get", return_value=resp_ad):
            info_ad = sources.fetch_twiclip_source_info(None, "twixive-2136866343983120384")
            self.assertEqual(info_ad["tweet_url"], "")

    def test_blocked_response_stops_immediately(self):
        for status, snippet, ctype in [
            (403, "", "text/plain"),
            (429, "", "text/plain"),
            (200, "<html><title>Just a moment...</title></html>", "text/html"),
        ]:
            resp = MagicMock()
            resp.status_code = status
            resp.headers = {"Content-Type": ctype}
            resp.text = snippet
            with self.assertRaises(ValueError):
                sources._check_blocked_response(resp, "TestSite")

    def test_config_backwards_compatibility(self):
        legacy = {
            "download_root": "/data/downloads",
            "extra_rules": [{"range": "trending", "max_downloads": 5, "enabled": True}],
        }
        validated = config.validate_config(legacy)
        self.assertEqual(validated["default_source"], "pektino")
        self.assertEqual(
            validated["enabled_sources"],
            ["pektino", "twiidol", "twiclip", "redgifs", "xxxtik", "eporner", "xvideos", "xnxx"],
        )
        self.assertEqual(validated["extra_rules"][0]["source"], "pektino")

        disabled = config.validate_config({
            "download_root": "/data/downloads",
            "default_source": "twiidol",
            "enabled_sources": ["twiclip"],
        })
        self.assertEqual(disabled["enabled_sources"], ["twiclip"])
        self.assertEqual(disabled["default_source"], "twiclip")

    def test_downloader_file_ext_safety(self):
        self.assertEqual(
            downloader.get_file_ext_from_url("https://twiclip.app/media/video/foo.bar", ".mp4"),
            ".mp4",
        )
        self.assertEqual(
            downloader.get_file_ext_from_url("https://video.twimg.com/a/b/clip.mp4?tag=29", ".mp4"),
            ".mp4",
        )
        self.assertEqual(
            downloader.get_file_ext_from_url("https://twiclip.app/media/cover/abc-123", ".jpg"),
            ".jpg",
        )


if __name__ == "__main__":
    unittest.main()
