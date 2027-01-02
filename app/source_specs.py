"""四个数据源的能力声明：榜单、排序、分类。

只放数据，不依赖其他模块。网页、Xtok 接口、定时任务和配置校验都读这一份，
榜单与 Android 端 DiscoverySources.kt / FeedRange 一一对应。
"""
from typing import Dict, List, Optional

DEFAULT_SOURCE = "pektino"


def _range(range_id: str, label: str, group: str = "rank", *, sortable: bool = False,
           schedulable: bool = True) -> dict:
    return {"id": range_id, "label": label, "group": group,
            "sortable": sortable, "schedulable": schedulable}


def _options(*pairs) -> List[dict]:
    return [{"id": key, "label": label} for key, label in pairs]


# 来自站点实际导航栏 /zh-CN/category/* 的分类 slug
PEKTINO_CATEGORIES = _options(
    ("", "全部分类"),
    ("beautiful-girl", "美少女"),
    ("kyonyu", "巨乳"),
    ("shaved", "白虎"),
    ("anime", "动漫"),
    ("lolita", "萝莉"),
    ("gay", "Gay"),
)

SOURCE_SPECS: Dict[str, dict] = {
    "pektino": {
        "id": "pektino",
        "label": "Pektino",
        "note": "",
        "ranges": [
            _range("daily", "日榜", sortable=True),
            _range("weekly", "周榜", sortable=True),
            _range("monthly", "月榜", sortable=True),
            _range("all", "总榜", sortable=True),
            _range("treasure", "宝藏发掘", "discover", sortable=True),
            _range("trending", "飙升", "discover", sortable=True),
            _range("random", "随机", "discover", sortable=True, schedulable=False),
        ],
        "sorts": _options(
            ("default", "默认排序"), ("pv", "播放最多"), ("favorite", "收藏最多"),
            ("newest", "最新发布"), ("duration_desc", "时长最长"), ("duration_asc", "时长最短"),
        ),
        "categories": PEKTINO_CATEGORIES,
    },
    "twiidol": {
        "id": "twiidol",
        "label": "TwiIdol",
        "note": "日本偶像与写真，站点不提供播放数、点赞数和时长",
        "ranges": [
            _range("daily", "日榜"),
            _range("weekly", "周榜"),
            _range("monthly", "月榜"),
            _range("yearly", "年榜"),
            _range("weekly_likes", "周赞"),
            _range("monthly_likes", "月赞"),
            _range("yearly_likes", "年赞"),
            _range("newest", "最新", "discover"),
            _range("random", "随机", "discover", schedulable=False),
        ],
        "sorts": [],
        "categories": [],
    },
    "twiclip": {
        "id": "twiclip",
        "label": "TwiClip",
        "note": "多站聚合，部分点赞数为估算值",
        "ranges": [
            _range("trending", "热门", "discover"),
            _range("daily", "日榜", sortable=True),
            _range("weekly", "周榜", sortable=True),
            _range("monthly", "月榜", sortable=True),
            _range("newest", "最新", "discover"),
            _range("all", "全部", sortable=True),
        ],
        "sorts": _options(
            ("default", "默认"), ("favorite", "点赞最多"), ("pv", "播放最多"),
            ("duration_desc", "时长最长"), ("newest", "最近添加"),
        ),
        "categories": [],
    },
    "sfmcompile": {
        "id": "sfmcompile",
        "label": "SFMCompile",
        "note": "按发布时间排列，站点不提供播放数、点赞数和时长",
        "ranges": [_range("newest", "最新", "discover")],
        "sorts": [],
        "categories": [],
    },
}

SOURCE_IDS = tuple(SOURCE_SPECS)
ALLOWED_SOURCES = frozenset(SOURCE_IDS)
ALLOWED_CATEGORY_SLUGS = frozenset(c["id"] for c in PEKTINO_CATEGORIES)

# 旧配置和旧链接里仍会出现的榜单名
RANGE_ALIASES: Dict[str, Dict[str, str]] = {
    "twiidol": {"all": "yearly", "trending": "newest"},
    "twiclip": {"heat": "trending"},
    "sfmcompile": {"latest": "newest"},
}


def find_range(source: str, range_id: object) -> Optional[dict]:
    """按 ID（含旧名）查榜单，查不到返回 None。"""
    spec = SOURCE_SPECS.get(source)
    if spec is None:
        return None
    wanted = str(range_id or "").strip()
    wanted = RANGE_ALIASES.get(source, {}).get(wanted, wanted)
    return next((r for r in spec["ranges"] if r["id"] == wanted), None)


def resolve_range(source: str, range_id: object, *, schedulable: bool = False) -> str:
    """把任意输入收敛为该数据源的有效榜单，无效时取日榜，没有日榜取第一个。"""
    found = find_range(source, range_id)
    if found is not None and (found["schedulable"] or not schedulable):
        return found["id"]
    fallback = find_range(source, "daily") or SOURCE_SPECS[source]["ranges"][0]
    return fallback["id"]


def public_source(spec: dict) -> dict:
    """接口输出用的副本（网页 /api/sources 与 /api/xtok/sources 同构）。"""
    return {
        "id": spec["id"],
        "label": spec["label"],
        "note": spec["note"],
        "ranges": [dict(r) for r in spec["ranges"]],
        "sorts": [dict(s) for s in spec["sorts"]],
        "categories": [dict(c) for c in spec["categories"]],
    }
