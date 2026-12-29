import json
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from app import config, downloader, extra_sources, media_api, sources
from app.routes import waterfall as wf_routes

FIXTURES = Path(__file__).parent / "fixtures"


class ExtraSourcesTests(unittest.TestCase):
    def setUp(self):
        sources.clear_source_caches()

    def test_redgifs_parsing_and_disallowed_host(self):
        payload = json.loads((FIXTURES / "redgifs_sample.json").read_text(encoding="utf-8"))
        items, has_next = extra_sources.parse_redgifs_payload(payload)
        self.assertTrue(has_next)
        self.assertEqual(len(items), 2)

        first = items[0]
        self.assertEqual(first["id"], "stingyrevolvingbutterfly")
        self.assertEqual(first["title"], "Sample description line 1 line 2")
        self.assertEqual(first["duration"], 25)
        self.assertEqual(first["pv"], 6548)
        self.assertEqual(first["favorite"], 20)
        self.assertEqual(first["author_url"], "https://x.com/sample_x_account")
        self.assertEqual(first["tweet_url"], "https://www.redgifs.com/watch/stingyrevolvingbutterfly")
        self.assertEqual(first["source"], "redgifs")

        second = items[1]
        self.assertEqual(second["id"], "nodescfallback")
        self.assertEqual(second["title"], "Petite · Solo")
        self.assertEqual(second["url"], "https://thumbs2.redgifs.com/NoDescFallback-mobile.mp4")
        self.assertEqual(second["author_url"], "https://www.redgifs.com/users/sample_rg_b")

    def test_redgifs_401_token_refresh_and_451_abort(self):
        auth_resp = MagicMock(status_code=200, headers={"Content-Type": "application/json"})
        auth_resp.json.return_value = {"token": "tok_new"}
        r_401 = MagicMock(status_code=401, headers={"Content-Type": "application/json"}, text="WrongSender")
        r_ok = MagicMock(status_code=200, headers={"Content-Type": "application/json"})
        r_ok.json.return_value = {"gifs": [], "page": 1, "pages": 1}

        sess = MagicMock()
        sess.get.side_effect = [auth_resp, r_401, auth_resp, r_ok]
        with patch("app.extra_sources._throttle"), patch("app.extra_sources.requests.Session", return_value=sess):
            res = extra_sources._redgifs_get_json("/v2/feeds/trending/popular", None)
            self.assertEqual(res, {"gifs": [], "page": 1, "pages": 1})

        r_451 = MagicMock(status_code=451, headers={"Content-Type": "text/html"}, text="Legal block")
        with self.assertRaises(ValueError) as ctx:
            extra_sources._check_blocked_response(r_451, "RedGIFs")
        self.assertIn("451", str(ctx.exception))

    def test_xxxtik_two_stage_and_cross_site_dedup(self):
        xxxtik_payload = [
            {
                "id": 1001,
                "uuid": "dd7c0c56-6b48-4af4-a9aa-2f70a899fae0",
                "description": "Live post",
                "source": "https://www.redgifs.com/watch/LiveClipOne",
                "likes": 12,
                "createdAt": "2026-12-01T09:49:17.710Z",
                "author": {"name": "curated_creator"},
            },
            {
                "id": 1000,
                "uuid": "669351cb-117f-4d29-9f74-42f6da105862",
                "description": "Deleted post",
                "source": "https://www.redgifs.com/watch/DeletedClipTwo",
                "likes": 5,
                "createdAt": "2026-12-01T08:00:00.000Z",
                "author": {"name": "curated_creator"},
            },
        ]

        live_item = {
            "id": "liveclipone",
            "url": "https://media.redgifs.com/LiveClipOne.mp4",
            "preview_url": "https://media.redgifs.com/LiveClipOne.mp4",
            "thumbnail": "https://media.redgifs.com/LiveClipOne-poster.jpg",
            "title": "RG title",
            "pv": 999,
            "favorite": 88,
            "duration": 15,
            "posted_at": "2026-12-01T09:50:00Z",
            "comment_count": None,
            "tweet_url": "https://www.redgifs.com/watch/liveclipone",
            "tweet_account": "rg_user",
            "author_url": "https://www.redgifs.com/users/rg_user",
            "url_cd": "",
            "source": "redgifs",
            "source_clip_id": "liveclipone",
            "likes_estimated": False,
        }

        def fake_gif(_proxies, gid):
            return live_item if gid == "liveclipone" else None

        with (
            patch("app.extra_sources._request_text", return_value=(200, json.dumps(xxxtik_payload))),
            patch("app.extra_sources._get_redgifs_auth", return_value=("tok", MagicMock())),
            patch("app.extra_sources.fetch_redgifs_gif", side_effect=fake_gif),
        ):
            items, has_next = extra_sources.fetch_xxxtik_media(None, ranking_range="monthly", page=1, per_page=2)
            self.assertTrue(has_next)
            self.assertEqual(len(items), 1)
            self.assertEqual(items[0]["id"], "liveclipone")  # matches redgifs ID for cross-site dedup
            self.assertEqual(items[0]["source"], "xxxtik")
            self.assertEqual(items[0]["title"], "Live post")
            self.assertEqual(items[0]["tweet_url"], "https://xxxtik.com/feed/dd7c0c56-6b48-4af4-a9aa-2f70a899fae0")

        # Empty /post/top/week returns cleanly
        with patch("app.extra_sources._request_text", return_value=(200, "[]")):
            items_w, has_next_w = extra_sources.fetch_xxxtik_media(None, ranking_range="weekly", page=1, per_page=20)
            self.assertEqual(items_w, [])
            self.assertFalse(has_next_w)

    def test_eporner_cards_and_base36_xhr(self):
        html = """
        <div class="mb" data-id="19031526" id="vf19031526">
          <div class="mbimg"><a href="/video-yNm6QTp5kVN/sample-ep/"><img src="https://static-sg-cdn.eporner.com/thumbs/1/13_240.jpg" /></a></div>
          <div class="mbunder">
            <p class="mbtit"><a href="/video-yNm6QTp5kVN/sample-ep/">Sample &amp; Title</a></p>
            <p class="mbstats"><span class="mbtim">1:19</span><span class="mbvie">215,853</span><span class="mb-uploader"><a href="/profile/Datux91/">Datux91</a></span></p>
          </div>
        </div>
        """
        items = extra_sources.parse_eporner_cards(html)
        self.assertEqual(len(items), 1)
        it = items[0]
        self.assertEqual(it["id"], "eporner_yNm6QTp5kVN")
        self.assertEqual(it["preview_url"], "/api/waterfall/play/eporner/yNm6QTp5kVN.mp4")
        self.assertEqual(it["title"], "Sample & Title")
        self.assertEqual(it["duration"], 79)
        self.assertEqual(it["pv"], 215853)
        self.assertEqual(it["tweet_account"], "Datux91")
        self.assertEqual(it["author_url"], "https://www.eporner.com/profile/Datux91/")

        # base36 hash conversion & quality preference (1080p > 1440p)
        b36 = extra_sources._hex_to_base36("ff90164766c90f23a357dc7d1c1267fb")
        self.assertRegex(b36, r"^[0-9a-z]{20,28}$")
        self.assertEqual(extra_sources._hex_to_base36("00000000000000000000000000000000"), "0000")
        with self.assertRaises(ValueError):
            extra_sources._hex_to_base36("abcd")
        detail_html = "<script>var vid = 'yNm6QTp5kVN'; var hash = 'ff90164766c90f23a357dc7d1c1267fb';</script>"
        xhr_json = json.dumps({
            "sources": {
                "mp4": {
                    "1440p(2K) HD": {"labelShort": "1440p", "src": "https://vid-s2.eporner.com/v/1440p.mp4"},
                    "1080p HD": {"labelShort": "1080p", "src": "https://vid-s2.eporner.com/v/1080p.mp4"},
                    "BadHost": {"labelShort": "1080p", "src": "https://evil.example.com/1080p.mp4"},
                }
            }
        })
        with patch("app.extra_sources._request_text", side_effect=[(200, detail_html), (200, xhr_json)]):
            mp4 = extra_sources.resolve_eporner_mp4(None, "yNm6QTp5kVN")
            self.assertEqual(mp4, "https://vid-s2.eporner.com/v/1080p.mp4")

    def test_xvideos_and_xnxx_cards_and_mp4(self):
        xv_html = """
        <div id="video_olvccce3d2c" data-id="92916942" data-eid="olvccce3d2c" class="frame-block thumb-block">
          <div class="thumb"><a href="/video.olvccce3d2c/0/sample_xv"><img src="https://assets-cdn77.xvideos-cdn.com/blank.gif" data-src="https://thumb-cdn77.xvideos-cdn.com/abc/xv_23_t.jpg" /></a></div>
          <div class="thumb-under">
            <p class="title"><a href="/video.olvccce3d2c/0/sample_xv" title="Sample XV Video">Sample XV Video <span class="duration">25 min</span></a></p>
            <p class="metadata"><span class="bg"><span class="duration">25 min</span><span><a href="/asian-hub"><span class="name">Asian Hub</span></a><span> - 76.9k <span>Views</span></span></span></span></p>
          </div>
        </div>
        """
        xv_items = extra_sources.parse_xvideos_cards(xv_html)
        self.assertEqual(len(xv_items), 1)
        self.assertEqual(xv_items[0]["id"], "xvideos_olvccce3d2c")
        self.assertEqual(xv_items[0]["duration"], 1500)
        self.assertEqual(xv_items[0]["pv"], 76900)
        self.assertEqual(xv_items[0]["tweet_account"], "Asian Hub")
        self.assertEqual(xv_items[0]["preview_url"], "/api/waterfall/play/xvideos/olvccce3d2c.mp4")

        xn_html = """
        <div id="video-thumb-6m31z18" class="thumb-block video" data-video='{"id":"6m31z18","sfwThumbUrl":"https:\\/\\/thumb-cdn77.xnxx-cdn.com\\/x\\/1.jpg"}'>
          <div class="thumb"><a href="/video-6m31z18/sample_xn"><img data-src="https://thumb-cdn77.xnxx-cdn.com/x/15.jpg" /></a></div>
          <div class="thumb-under">
            <div class="uploader"><a class="name" href="/porn-maker/club-tug">Club Tug</a></div>
            <a class="title" href="/video-6m31z18/sample_xn" title="Sample XN Video">Sample XN Video</a>
            <div class="metadata"><span class="left">7min <span class="video-hd">360p</span></span><span class="right">47.7M <span class="icon-f icf-eye"></span></span></div>
          </div>
        </div>
        """
        xn_items = extra_sources.parse_xnxx_cards(xn_html)
        self.assertEqual(len(xn_items), 1)
        self.assertEqual(xn_items[0]["id"], "xnxx_6m31z18")
        self.assertEqual(xn_items[0]["duration"], 420)
        self.assertEqual(xn_items[0]["pv"], 47_700_000)
        self.assertEqual(xn_items[0]["tweet_account"], "Club Tug")
        self.assertEqual(xn_items[0]["preview_url"], "/api/waterfall/play/xnxx/6m31z18.mp4")

        detail = "html5player.setVideoUrlHigh('https://cdn77-vid.xvideos-cdn.com/videos/mp4/abc.mp4?e=1');"
        with patch("app.extra_sources._request_text", return_value=(200, detail)):
            self.assertEqual(
                extra_sources.resolve_xvideos_mp4(None, "olvccce3d2c"),
                "https://cdn77-vid.xvideos-cdn.com/videos/mp4/abc.mp4?e=1",
            )

        bad_detail = "html5player.setVideoUrlHigh('https://evil.example.com/abc.mp4');"
        with patch("app.extra_sources._request_text", return_value=(200, bad_detail)):
            with self.assertRaises(ValueError):
                extra_sources.resolve_xvideos_mp4(None, "olvccce3d2c")

    def test_helpers_compact_count_and_duration(self):
        self.assertEqual(extra_sources.parse_compact_count("76.9k"), 76900)
        self.assertEqual(extra_sources.parse_compact_count("47.7M"), 47_700_000)
        self.assertEqual(extra_sources.parse_compact_count("215,853"), 215853)
        self.assertEqual(extra_sources.parse_duration_text("1:19"), 79)
        self.assertEqual(extra_sources.parse_duration_text("1:02:03"), 3723)
        self.assertEqual(extra_sources.parse_duration_text("1 h 12 min"), 4320)
        self.assertEqual(extra_sources.parse_duration_text("7min"), 420)
        self.assertEqual(extra_sources.parse_duration_text("45 sec"), 45)

    def test_normalize_preview_url_safety(self):
        ok = media_api.normalize_waterfall_item({
            "id": "eporner_abc123",
            "url": "https://www.eporner.com/video-abc123/",
            "preview_url": "/api/waterfall/play/eporner/abc123.mp4",
            "source": "eporner",
            "source_clip_id": "abc123",
        })
        self.assertEqual(ok["preview_url"], "/api/waterfall/play/eporner/abc123.mp4")

        bad = media_api.normalize_waterfall_item({
            "id": "eporner_abc123",
            "url": "https://www.eporner.com/video-abc123/",
            "preview_url": "/api/waterfall/play/../../etc/passwd",
        })
        self.assertEqual(bad["preview_url"], "https://www.eporner.com/video-abc123/")

        # Non-X display names (with spaces/hyphens) & profile URLs must be preserved
        non_x = media_api.normalize_waterfall_item({
            "id": "xnxx_6m31z18",
            "url": "https://www.xnxx.com/video-6m31z18/test",
            "source": "xnxx",
            "tweet_account": "Club Tug",
            "author_url": "https://www.xnxx.com/porn-maker/club-tug",
        })
        self.assertEqual(non_x["tweet_account"], "Club Tug")
        self.assertEqual(non_x["author_url"], "https://www.xnxx.com/porn-maker/club-tug")

    def test_play_route_validation_and_redirect(self):
        resp_bad_src = wf_routes.api_waterfall_play("redgifs", "abcd1234")
        self.assertEqual(resp_bad_src.status_code, 400)

        resp_bad_id = wf_routes.api_waterfall_play("eporner", "../bad")
        self.assertEqual(resp_bad_id.status_code, 400)

        with patch("app.routes.waterfall.resolve_direct_media_url", return_value="https://vid-s2.eporner.com/a.mp4"):
            resp_ok = wf_routes.api_waterfall_play("eporner", "yNm6QTp5kVN")
            self.assertEqual(resp_ok.status_code, 302)
            self.assertEqual(resp_ok.headers["location"], "https://vid-s2.eporner.com/a.mp4")

    def test_downloader_resolves_lazy_source_before_fetch(self):
        tmp_dir = Path(__file__).parent / "_tmp_dl_test"
        try:
            with (
                patch("app.downloader.resolve_direct_media_url", return_value="https://vid-s2.eporner.com/fresh.mp4") as mock_res,
                patch("app.downloader.download_binary", return_value=(True, "")) as mock_dl,
                patch("app.downloader.record_video_status"),
            ):
                ok = downloader._download_one(
                    MagicMock(),
                    "eporner_yNm6QTp5kVN",
                    "https://www.eporner.com/video-yNm6QTp5kVN/",
                    "",
                    tmp_dir,
                    None,
                    meta={"source": "eporner", "source_clip_id": "yNm6QTp5kVN", "title": "t"},
                )
                self.assertTrue(ok)
                mock_res.assert_called_once_with(None, "eporner", "yNm6QTp5kVN", force_refresh=True)
                self.assertEqual(mock_dl.call_args[0][1], "https://vid-s2.eporner.com/fresh.mp4")
        finally:
            if tmp_dir.exists():
                for f in tmp_dir.iterdir():
                    f.unlink(missing_ok=True)
                tmp_dir.rmdir()


if __name__ == "__main__":
    unittest.main()
