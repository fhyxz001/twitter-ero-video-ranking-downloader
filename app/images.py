"""图片解码的统一入口：限制格式、像素数和同时解码的数量。

几百 KB 的图片可以有上亿像素，解码后占几百 MB 内存，只限制文件大小挡不住。
"""
import threading
from contextlib import contextmanager
from io import BytesIO
from typing import Iterator

from PIL import Image

# 只解析封面会用到的格式，不触碰 Pillow 里少见格式的解码器
FORMAT_EXTS = {"JPEG": ".jpg", "PNG": ".png", "WEBP": ".webp", "GIF": ".gif"}
MAX_PIXELS = 40_000_000

_slots = threading.BoundedSemaphore(2)


class ImageTooLarge(ValueError):
    pass


def _open(source) -> Image.Image:
    """只读文件头，此时还没有解码像素。"""
    image = Image.open(source, formats=tuple(FORMAT_EXTS))
    if image.width * image.height > MAX_PIXELS:
        image.close()
        raise ImageTooLarge(f"图片尺寸过大，最多 {MAX_PIXELS // 10_000} 万像素")
    return image


@contextmanager
def open_image(source) -> Iterator[Image.Image]:
    """打开图片用于解码，最多两张同时进行。"""
    with _slots, _open(source) as image:
        yield image


def image_suffix(data: bytes) -> str:
    """按内容判断应使用的扩展名，不解码；不支持或过大时抛 ValueError。"""
    try:
        with _open(BytesIO(data)) as image:
            return FORMAT_EXTS[image.format]
    except ImageTooLarge:
        raise
    except Exception as exc:
        raise ValueError("返回的内容不是图片") from exc
