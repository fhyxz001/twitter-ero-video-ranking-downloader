"""四个数据源与 Android 端的对照测试。

fixtures/xtok 下的样本来自 Xtok 的 app/src/test/resources/sources，期望值取自
DiscoverySourcesTest.kt；video-ids.json 是三端共用的 ID 对照表。
"""
import json
import unittest

from support import AppTestCase, load_fixture, read_fixture

from app import media_api, media_rules, sources
from app.source_specs import ALLOWED_SOURCES, SOURCE_SPECS, find_range, resolve_range


class VideoIdParityTests(unittest.TestCase):
    samples = load_fixture("xtok/video-ids.json")

    def test_pektino(self):
        for case in self.samples["pektino"]:
            with self.subTest(case=case["input"]):
                self.assertEqual(media_api.normalize_media_item(case["input"])["id"], case["id"])

    def test_twiidol(self):
        for case in self.samples["twiidol"]:
            row = {"bestVideoUrl": "https://video.twimg.com/a/clip.mp4", **case["input"]}
            items, _ = sources.parse_twiidol_page(json.dumps({"items": [row]}))
            with self.subTest(case=case["input"]):
                self.assertEqual([i["id"] for i in items], [case["id"]] if case["id"] else [])

    def test_twiclip(self):
        for case in self.samples["twiclip"]:
            raw = json.dumps({"items": [case["input"], {"id": "anchor-row"}]})
            items, _ = sources.parse_twiclip_page(raw, "daily", 0)
            with self.subTest(case=case["input"]):
                found = [i for i in items if i["source_clip_id"] == case["input"]["id"]]
                self.assertEqual([i["id"] for i in found], [case["id"]] if case["id"] else [])
                if "url_cd" in case:
                    self.assertEqual(found[0]["url_cd"], case["url_cd"])

    def test_sfmcompile(self):
        for case in self.samples["sfmcompile"]:
            with self.subTest(case=case["input"]):
                self.assertEqual(media_rules.sfmcompile_video_id(case["input"]["slug"]), case["id"])

    def test_ids_saved_by_older_servers_are_still_recognized(self):
        # 旧规则：TwiClip 去掉末尾「_」；缺 id 的 Pektino 直接用地址生成
        self.assertEqual(media_rules.legacy_ids("twiclip_abc_"), ("twiclip_abc",))
        self.assertEqual(media_rules.legacy_ids("twiclip_abc"), ())
        self.assertEqual(
            media_rules.legacy_ids("T3L2dYtECj", source="pektino", url_cd="T3L2dYtECj",
                                   url="https://video.twimg.com/a/1900000000000000001/clip.mp4"),
            ("1900000000000000001",))
        # 缺 id 和 url_cd：旧版 App 得到「summer clip」，旧版服务端得到「summer%20clip」
        url = "https://pektino.com/files/summer%20clip.mp4"
        current = media_rules.pektino_video_id(None, "", url)
        self.assertEqual(media_rules.legacy_ids(current, source="pektino", url=url), ("summer clip", "summer%20clip"))
        # 接口给了 id 的视频与地址里的文件名无关，不能误认
        self.assertEqual(media_rules.legacy_ids("m_abc123", source="pektino", url_cd="T3L2dYtECj", url=url), ())

    def test_pektino_ids_are_always_usable(self):
        """无论来自哪个字段，得到的 ID 一定能提交下载，且不同视频不会撞车。"""
        url = "https://pektino.com/files/a.mp4"
        for raw_id, url_cd, address, expected in (
            ("a.b c", "", url, "a_b_c"), ("", "cd.01", url, "cd_01"), ("x" * 130, "", url, "x" * 100),
            ("", "", "https://pektino.com/files/clip-v2.mp4", "clip-v2"),
        ):
            with self.subTest(raw_id=raw_id, url_cd=url_cd, url=address):
                found = media_rules.pektino_video_id(raw_id, url_cd, address)
                self.assertEqual(found, expected)
        # 文件名不合法时用整个地址的 MD5；若改成替换，两个中文名都会变成「__」
        names = ("海边", "街舞", "%E6%B5%B7%E8%BE%B9", "summer%20clip", "clip.v2", "x" * 101)
        ids = [media_rules.pektino_video_id(None, "", f"https://pektino.com/files/{name}.mp4") for name in names]
        self.assertEqual(len(set(ids)), len(names))
        for found in ids:
            self.assertRegex(found, r"^[0-9a-f]{16}$")


class DiscoveryParityTests(unittest.TestCase):
    """逐条对应 DiscoverySourcesTest.kt。"""

    def test_boards_and_request_parameters(self):
        self.assertEqual(list(SOURCE_SPECS), ["pektino", "twiidol", "twiclip", "sfmcompile"])
        self.assertEqual(sources.twiclip_api_url("weekly", 40, "favorite"),
                         "https://twiclip.app/api/clips?board=7d&sort=likes&offset=40&likes=0")
        # 热门与最新固定使用 rank
        self.assertEqual(sources.twiclip_api_url("trending", 0, "favorite"),
                         "https://twiclip.app/api/clips?board=heat&sort=rank&offset=0&likes=0")
        self.assertEqual(sources.twiclip_api_url("newest", 20, "duration_desc"),
                         "https://twiclip.app/api/clips?board=newest&sort=rank&offset=20&likes=0")
        self.assertEqual([sources.TWICLIP_BOARDS[r["id"]] for r in SOURCE_SPECS["twiclip"]["ranges"]],
                         ["heat", "1d", "7d", "30d", "newest", "all"])
        self.assertEqual(
            {s["id"]: sources.TWICLIP_SORTS.get(s["id"], "rank") for s in SOURCE_SPECS["twiclip"]["sorts"]},
            {"default": "rank", "favorite": "likes", "pv": "views", "duration_desc": "duration", "newest": "recent"})

        origin = "https://www.twiidol.com"
        expected = {
            "daily": "/api/ranking?range=24h&limit=30&metric=downloads",
            "weekly": "/api/ranking?range=1w&limit=30&metric=downloads",
            "monthly": "/api/ranking?range=1m&limit=30&metric=downloads",
            "yearly": "/api/ranking?range=1y&limit=30&metric=downloads",
            "weekly_likes": "/api/ranking?range=1w&limit=30&metric=likes",
            "monthly_likes": "/api/ranking?range=1m&limit=30&metric=likes",
            "yearly_likes": "/api/ranking?range=1y&limit=30&metric=likes",
            "newest": "/api/history?range=1y&limit=30",
        }
        self.assertEqual([r["id"] for r in SOURCE_SPECS["twiidol"]["ranges"]], [*expected, "random"])
        for range_id, path in expected.items():
            self.assertEqual(sources.twiidol_api_url(range_id), origin + path)
        self.assertEqual(sources.twiidol_api_url("weekly_likes", cursor="30"),
                         origin + expected["weekly_likes"] + "&cursor=30")
        # 随机流带 seed，不带游标
        self.assertEqual(sources.twiidol_api_url("random", cursor="30", seed="42"),
                         origin + "/api/history?range=1y&limit=30&random=1&seed=42")
        self.assertEqual(sources.sfmcompile_page_url(1), "https://sfmcompile.club/")
        self.assertEqual(sources.sfmcompile_page_url(3), "https://sfmcompile.club/page/3/")

    def test_clip_ranks_urls_and_safe_ids(self):
        items, following = sources.parse_twiclip_page(read_fixture("xtok/twiclip.json"), "weekly", 40)
        self.assertIsNone(following)
        self.assertEqual(len(items), 4)  # twixive 与 cosxive 是同一条视频
        first, second, third, fourth = items
        self.assertEqual(first["id"], "1900000000000000001")
        self.assertEqual(first["source_clip_id"], "twixive-1900000000000000001")
        self.assertEqual(first["url"], "https://twiclip.app/media/video/twixive-1900000000000000001")
        self.assertEqual(first["thumbnail"], "https://twiclip.app/media/cover/twixive-1900000000000000001")
        self.assertEqual(first["author_url"], "https://x.com/example_one")
        self.assertEqual(first["tweet_url"], "")
        self.assertEqual((first["duration"], first["pv"]), (4551, 221))
        self.assertFalse(first["likes_estimated"])
        self.assertTrue(second["likes_estimated"])
        self.assertEqual((second["favorite"], second["duration"], second["pv"]), (3400, None, None))
        self.assertEqual(second["title"], "TwiClip #43")
        self.assertEqual((third["id"], third["url_cd"], third["tweet_url"]), ("twiclip_pektino-aB3_9Z", "aB3_9Z", ""))
        self.assertEqual(fourth["tweet_url"], "https://x.com/example/status/1900000000000000003")
        self.assertEqual((fourth["tweet_account"], fourth["author_url"]), ("example", "https://x.com/example"))

    def test_offset_counts_raw_rows(self):
        def page(rows, total, range_id, offset):
            raw = json.dumps({"items": [{"id": f"x-1000000000000000001-{n}"} for n in range(1, rows + 1)],
                              "total": total})
            return sources.parse_twiclip_page(raw, range_id, offset)

        items, following = page(40, 81, "daily", 40)
        self.assertEqual((len(items), following), (40, 80))
        self.assertIsNone(page(40, 80, "daily", 40)[1])
        self.assertEqual(page(20, 50, "newest", 0)[1], 20)
        self.assertIsNone(page(20, 50, "daily", 0)[1])

    def test_malformed_rows_are_skipped(self):
        raw = """{"items":[{},null,{"id":"../media"},{"id":"valid_clip","author":"a/b","likes":"≈1,234",
            "duration_seconds":"—","caption":"@someone","page":"https://twihub.link/posts/valid_clip"}]}"""
        items, _ = sources.parse_twiclip_page(raw, "all", 0)
        self.assertEqual(len(items), 1)
        row = items[0]
        self.assertEqual((row["id"], row["favorite"], row["likes_estimated"]), ("twiclip_valid_clip", 1234, True))
        self.assertEqual((row["tweet_account"], row["tweet_url"], row["duration"]), ("", "", None))
        for raw in ("{}", '{"items":[{"id":"!"}]}', "not json"):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                sources.parse_twiclip_page(raw, "daily", 0)

    def test_idol_ranking(self):
        items, cursor = sources.parse_twiidol_page(read_fixture("xtok/twiidol-ranking.json"))
        self.assertEqual((cursor, len(items)), ("30", 2))
        first, second = items
        self.assertEqual(first["id"], "1900000000000000001")
        self.assertEqual(first["title"], "Example Idol One")
        self.assertEqual(first["tweet_url"], "https://x.com/i/web/status/1900000000000000001")
        self.assertEqual(first["posted_at"], "")  # updatedAt 不能冒充发帖时间
        self.assertEqual((first["duration"], first["pv"], first["favorite"]), (None, None, None))
        self.assertEqual((second["title"], second["posted_at"]), ("@example_two", "2026-12-21T05:50:03.905Z"))
        self.assertEqual(sources.parse_twiidol_page('{"ok":true,"items":[],"nextCursor":7}'), ([], None))

    def test_idol_parser_rejects_untrusted_urls_and_accepts_epoch(self):
        rows = [
            {"tweetId": "1900000000000000010", "bestVideoUrl": "https://video.twimg.com.invalid/1.mp4"},
            {"tweetId": "1900000000000000011", "bestVideoUrl": "http://video.twimg.com/1.mp4"},
            {"tweetId": "1900000000000000013", "bestVideoUrl": "https://user@video.twimg.com/1.mp4"},
            {"tweetId": "1900000000000000014", "bestVideoUrl": "https://video.twimg.com:8443/1.mp4"},
            {"tweetId": "1900000000000000015", "bestVideoUrl": "https://video.twimg.com/1.m3u8"},
            {"tweetId": "1900000000000000012", "bestVideoUrl": "https://video.twimg.com/media/ok.mp4",
             "ts": 1798497601483, "userName": "ok_user"},
        ]
        items, _ = sources.parse_twiidol_page(json.dumps({"items": rows}))
        self.assertEqual([i["id"] for i in items], ["1900000000000000012"])
        self.assertEqual(items[0]["posted_at"], "2026-12-28T22:40:01Z")

    def test_earlier_server_samples_still_parse(self):
        items, _ = sources.parse_twiclip_page(read_fixture("twiclip_clips_sample.json"), "daily", 0)
        self.assertEqual([i["id"] for i in items], [
            "twiclip_2a6ef351-b1ed-4c71-a20f-7ccc5d961fb9", "twiclip_pektino-T3L2dYtECj-lZfSa", "2136866343983120384",
            "2131005247825051887", "2131005247825051887_2", "2137199621130575872"])
        self.assertEqual(items[3]["title"], "sample caption text")
        self.assertEqual(items[0]["tweet_url"], "")
        items, _ = sources.parse_twiidol_page(read_fixture("twiidol_ranking_sample.json"))
        self.assertEqual([i["id"] for i in items], ["2000527435679576427", "2134657198915756187"])
        items, cursor = sources.parse_twiidol_page(read_fixture("twiidol_history_sample.json"))
        self.assertEqual((items[0]["id"], cursor), ("2137532560112828859", "1"))

    def test_sfmcompile_html(self):
        items = sources.parse_sfmcompile_page(read_fixture("xtok/sfmcompile-page.html"))
        self.assertEqual([i["id"] for i in items], ["sfmcompile_sample-post-1", "sfmcompile_My_Clip_02"])
        first, second = items
        self.assertEqual(first["url"], "https://sfmcompile.club/wp-content/uploads/2026/12/sample-1.mp4")
        self.assertEqual(first["thumbnail"], "https://sfmcompile.club/wp-content/uploads/2026/12/cover-1.jpg")
        self.assertEqual(first["title"], "Sample & Title 'One'")
        self.assertEqual(first["tweet_url"], "https://sfmcompile.club/sample-post-1/")
        self.assertEqual((second["title"], second["tweet_url"]), ("My.Clip_02", second["url"]))

    def test_range_names_from_saved_configs(self):
        self.assertEqual(resolve_range("twiidol", "all"), "yearly")
        self.assertEqual(resolve_range("twiclip", "heat"), "trending")
        self.assertEqual(resolve_range("sfmcompile", "daily"), "newest")
        self.assertEqual(resolve_range("pektino", "random", schedulable=True), "daily")
        self.assertIsNone(find_range("twiidol", "treasure"))
        for source in ALLOWED_SOURCES:
            self.assertTrue(SOURCE_SPECS[source]["ranges"])


class PektinoParsingTests(unittest.TestCase):
    def test_flight_payload_and_largest_candidate(self):
        rows = [{"id": "a1", "url": "https://video.twimg.com/a1.mp4", "title": "带 ] 和 \\\" 的标题"},
                {"id": "a2", "mp4": "https://video.twimg.com/a2.mp4", "time": 31500},
                {"id": "a1", "url": "https://video.twimg.com/dup.mp4"}]
        first = json.dumps('{"items":[{"id":"x","url":"https://video.twimg.com/x.mp4"}]}')
        second = json.dumps(json.dumps({"initialItems": rows}))
        html = f"<script>self.__next_f.push([1,{first}])</script><script>self.__next_f.push( [1,{second}])</script>"
        items = media_api.parse_ssr_media_items(html)
        self.assertEqual([i["id"] for i in items], ["a1", "a2"])
        self.assertEqual(items[1]["duration"], 32)  # 毫秒换算并四舍五入

    def test_movie_page_links(self):
        flight = json.dumps({"tweet_url": "https://x.com/someone/status/1", "tweet_account": "@someone"})
        info = media_api.parse_movie_source_links(f"<script>self.__next_f.push([1,{json.dumps(flight)}])</script>")
        self.assertEqual(info, {"tweet_url": "https://x.com/someone/status/1", "tweet_account": "someone",
                                "author_url": "https://x.com/someone"})


class SourceFetchTests(AppTestCase):
    """通过真实套接字访问本地假站点。"""

    def _blocked(self, status, headers=None):
        def reply(handler, path, query):
            handler.reply(status, "<html>challenge</html>", "text/html", headers)
        return reply

    def test_restrictions_pause_without_retry(self):
        cases = [(403, None), (429, None), (451, None), (302, {"Location": "https://ads.invalid/"}), (200, None),
                 (503, {"cf-mitigated": "challenge"})]
        calls = {
            "twiidol": lambda board: sources.fetch_twiidol_media(None, board),
            "twiclip": lambda board: sources.fetch_twiclip_media(None, board),
            "sfmcompile": lambda board: sources.fetch_sfmcompile_media(None, page=2 if board == "monthly" else 1),
        }
        prefixes = {"twiidol": "https://www.twiidol.com/", "twiclip": "https://twiclip.app/",
                    "sfmcompile": "https://sfmcompile.club/"}
        for source, call in calls.items():
            for status, headers in cases:
                if source == "sfmcompile" and status == 200:
                    continue  # SFMCompile 本来就返回 HTML
                with self.subTest(source=source, status=status, headers=headers):
                    sources.clear_source_caches()
                    self.fake.requests.clear()
                    self.fake.overrides = {prefixes[source]: self._blocked(status, headers)}
                    with self.assertRaises(ValueError):
                        call("weekly")
                    with self.assertRaisesRegex(ValueError, "已暂停请求"):
                        call("monthly")
                    self.assertEqual(len(self.fake.requests), 1)
        self.assertEqual(self.fake.unexpected, [])  # 重定向目标从未被访问

    def test_backoff_doubles_and_recovers(self):
        now = [1000.0]
        gate = sources.SiteGate("测试站", 1.0, clock=lambda: now[0], sleep=lambda s: now.__setitem__(0, now[0] + s))

        def fail():
            raise ValueError("boom")

        for wait in (2.0, 4.0, 8.0):
            with self.assertRaisesRegex(ValueError, "boom"):
                gate.call(fail)
            now[0] += wait - 0.1
            with self.assertRaises(sources.SourcePaused):
                gate.call(fail)
            now[0] += 0.2
        self.assertEqual(gate.call(lambda: "ok"), "ok")
        started = now[0]
        self.assertEqual(gate.call(lambda: "ok"), "ok")
        self.assertEqual(now[0] - started, 1.0)  # 最小间隔
        with self.assertRaises(sources.SourceBlocked):
            gate.call(lambda: (_ for _ in ()).throw(sources.SourceBlocked("403")))
        now[0] += 14 * 60
        with self.assertRaises(sources.SourcePaused):
            gate.pace()
        self.assertEqual(gate.call(lambda: "ok", probe=True), "ok")  # 手动测速成功后解除暂停
        gate.pace()

    def test_cursor_pagination_cache_and_refresh(self):
        first, more = sources.fetch_twiidol_media(None, "weekly_likes", 1, 30)
        second, _ = sources.fetch_twiidol_media(None, "weekly_likes", 2, 30)
        self.assertTrue(more)
        self.assertEqual(len({i["id"] for i in first + second}), 60)
        self.assertIn("cursor=30", self.fake.requests[-1]["url"])
        last, more = sources.fetch_twiidol_media(None, "weekly_likes", 3, 30)
        self.assertEqual((len(last), more), (30, False))
        sources.fetch_twiidol_media(None, "weekly_likes", 1, 30)
        self.assertEqual(len(self.fake.requests), 3)
        sources.fetch_twiidol_media(None, "weekly_likes", 1, 30, refresh=True)
        self.assertEqual(len(self.fake.requests), 4)

    def test_random_pages_differ_and_bypass_cache(self):
        first, more = sources.fetch_twiidol_media(None, "random", 1, 20, seed="1700")
        second, _ = sources.fetch_twiidol_media(None, "random", 2, 20, seed="1700")
        self.assertTrue(more)
        self.assertNotEqual([i["id"] for i in first], [i["id"] for i in second])
        self.assertIn("seed=1700", self.fake.requests[0]["url"])
        self.assertIn("seed=1701", self.fake.requests[1]["url"])

    def test_cached_items_are_isolated(self):
        items, _ = sources.fetch_twiclip_media(None, "daily")
        items[0]["title"] = "被调用方改动"
        self.assertNotEqual(sources.fetch_twiclip_media(None, "daily")[0][0]["title"], "被调用方改动")

    def test_sfmcompile_last_page_is_empty(self):
        items, more = sources.fetch_sfmcompile_media(None, page=3)
        self.assertEqual((len(items), more), (10, True))
        self.assertEqual(sources.fetch_sfmcompile_media(None, page=4), ([], False))

    def test_twiclip_lazy_tweet_lookup(self):
        info = sources.resolve_source_links(None, source="twiclip", clip_id="twixive-1900000000000000001")
        self.assertEqual(info["tweet_url"], "https://x.com/sample_user_a/status/1900000000000000001")
        self.assertEqual(info["tweet_account"], "sample_user_a")
        sources.fetch_twiclip_source_info(None, "twixive-1900000000000000001")
        self.assertEqual(len(self.fake.requests), 1)
        self.fake.overrides = {"https://twiclip.app/tweet/": lambda h, p, q: h.reply(
            302, headers={"Location": "https://ad.example.com/click"})}
        self.assertEqual(sources.fetch_twiclip_source_info(None, "twixive-1900000000000000002")["tweet_url"], "")
        with self.assertRaises(ValueError):
            sources.fetch_twiclip_source_info(None, "../etc")

    def test_pektino_api_ssr_and_sorts(self):
        items, more = media_api.fetch_pektino_media(None, "daily", 1, 30)
        self.assertEqual((len(items), more), (30, True))
        self.assertIn("range=timely", self.fake.requests[-1]["url"])
        self.assertIn("sort=pv", self.fake.requests[-1]["url"])
        # 宝藏发掘默认按收藏排序，不能被接口的 pv 缺省值覆盖
        sources.fetch_media_items(None, "pektino", "treasure")
        self.assertTrue(self.fake.requests[-1]["url"].endswith("/zh-CN/treasure?sort=favorite"))
        # 分类只能走接口，发现页 + 分类按总榜查询
        sources.fetch_media_items(None, "pektino", "trending", category="kyonyu")
        self.assertIn("range=all", self.fake.requests[-1]["url"])
        self.assertIn("category=kyonyu", self.fake.requests[-1]["url"])
        longest, _ = sources.fetch_media_items(None, "pektino", "daily", sort="duration_desc")
        durations = [i["duration"] for i in longest]
        self.assertEqual(durations, sorted(durations, reverse=True))

    def test_pektino_falls_back_to_page_on_first_page_only(self):
        self.fake.overrides = {"https://pektino.com/api/media": lambda h, p, q: h.reply(500, "down")}
        items, _ = media_api.fetch_pektino_media(None, "weekly", 1)
        self.assertEqual(len(items), 20)
        self.assertTrue(self.fake.requests[-1]["url"].endswith("/zh-CN/weekly"))
        with self.assertRaisesRegex(ValueError, "HTTP 500"):
            media_api.fetch_pektino_media(None, "weekly", 2)

    def test_pektino_refuses_foreign_redirect(self):
        self.fake.overrides = {"https://pektino.com/": lambda h, p, q: h.reply(
            302, headers={"Location": "http://192.168.1.1/admin"})}
        with self.assertRaises(ValueError):
            media_api.fetch_pektino_media(None, "treasure")
        self.assertEqual(self.fake.unexpected, [])

    def test_utf8_without_charset_and_oversized_response(self):
        items, _ = media_api.fetch_pektino_media(None, "treasure")
        self.assertIn("海边日落", items[0]["title"])
        self.fake.overrides = {"https://twiclip.app/": lambda h, p, q: h.reply(
            200, "x" * (1024 * 1024 + 1), "application/json")}
        with self.assertRaisesRegex(ValueError, "大小限制"):
            sources.fetch_twiclip_media(None, "daily")

    def test_probe(self):
        for source in SOURCE_SPECS:
            with self.subTest(source=source):
                result = sources.probe_media_source(None, source)
                self.assertTrue(result["ok"], result)
        self.fake.overrides = {"https://sfmcompile.club/": self._blocked(403)}
        self.assertFalse(sources.probe_media_source(None, "sfmcompile")["ok"])


if __name__ == "__main__":
    unittest.main()
