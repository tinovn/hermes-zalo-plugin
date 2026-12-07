"""Server-to-server Zalo→landing image bridge.

Replaces the ``zalo_recent_image_base64 -> model -> landing_upload_image`` flow
(which injected up to ~8MB of base64 into the LLM context and repeatedly blew the
token budget) with a direct, chat-scoped upload that the model never sees the
bytes of. The model only receives durable ``image_url`` metadata (plus
``image_ref`` = ``asset://<id>`` when the landing engine is TinoPage/webbuild).

Security contract (see plan Phase 3):
  * The model supplies only ``slug`` (+ optional ``filename``/``count``/``vi_tri``).
    It can NOT pass ``chat_id``, a local path, or a session id — those come from
    the trusted Hermes ``task_id`` and the recent-image index. ``vi_tri``
    ``{page, index, path?}`` names a SLOT ON THE PAGE (from ``landing_map``), never
    a file: it is shape-checked here and the MCP only attaches into a verified
    ``format:image`` slot (an owner-less bridge call can never edit text/blocks).
  * The cached file is opened with ``O_NOFOLLOW`` relative to the media-cache
    directory fd; ``fstat`` / size-check / read / magic / SHA-256 all happen on
    that same descriptor (no check-then-open TOCTOU, no symlink escape).
  * Remote filenames are content-addressed (``<stem>-<sha256[:12]>.<ext>``) so a
    retry with identical bytes targets the same object and never overwrites a
    different newer image.
  * Images are downscaled to ``BridgeConfig.max_dim`` (default 1024px longest
    side, env override ``TINO_LANDING_IMAGE_MAX_DIM``) before upload — a phone
    photo shrinks ~10-30x and no longer bounces off the 6MB server cap. The
    resize is fail-open (see ``image_resize.py``): without Pillow the original
    bytes are uploaded under the old 6MB rule.
  * The upload key is read from the environment only, never logged, and the HTTP
    caller must not follow redirects.

The module is pure aside from the injected ``http_post`` and ``session_resolver``
callables, so it is unit-testable without a network or a live Hermes.
"""

from __future__ import annotations

import hashlib
import os
import re
import stat
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Tuple

try:  # reuse the authoritative magic sniff (DRY with the inbound contract)
    from .inbound_media import sniff_image_bytes, is_within_root  # type: ignore
except Exception:  # pragma: no cover - path-loaded in production
    from inbound_media import sniff_image_bytes, is_within_root

try:  # bounded downscale before upload (fail-open: original bytes on failure)
    from .image_resize import MAX_DIMENSION_DEFAULT, resize_image_to_max_dim  # type: ignore
except Exception:  # pragma: no cover - path-loaded in production
    from image_resize import MAX_DIMENSION_DEFAULT, resize_image_to_max_dim

MAX_IMAGE_BYTES = 6 * 1024 * 1024  # cap on the UPLOADED bytes (landing_upload_image server cap)
# Cached originals may be read up to this size — the downscale step brings a
# big phone photo under MAX_IMAGE_BYTES; without Pillow the old 6MB behavior
# is re-imposed by the post-resize cap check in upload_recent().
MAX_SOURCE_IMAGE_BYTES = 24 * 1024 * 1024
_STEM_RE = re.compile(r"[^a-z0-9]+")


class BridgeError(Exception):
    """Raised for any validation/authorization failure (fail closed).

    ``details`` carries the MCP's machine hints for slot errors (``code``,
    ``o_anh`` choices, ``next_step``) so the agent can ask the customer which
    image to replace instead of guessing — never bytes, keys or local paths.
    """

    def __init__(self, message: str, details: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.details = details or {}


# Gợi ý cho agent theo ĐÚNG lỗi. 02/12/2026: model gọi tool với tham số rỗng, cầu ảnh báo
# "slug required" mà gợi ý chung lại bảo "nhờ khách gửi lại ảnh" → bot bắt khách gửi lại 4 ảnh
# vẫn còn nguyên trong chat. Ảnh khách gửi dạng tệp cũng vào sổ ảnh gần nhất (adapter
# _capture_recent_image ở nhánh file), nên không còn dặn "gửi dạng ẢNH, không phải File".
_HINT_ANH_HONG = ("Ảnh này không dùng được (hỏng, không phải ảnh hoặc quá lớn). Nhờ khách gửi "
                  "ảnh khác rồi gọi lại tool này.")
_HINT_HE_THONG = ("Lỗi phía hệ thống, KHÔNG phải do ảnh. Báo khách ảnh chưa gắn được lên web, "
                  "đội kỹ thuật sẽ kiểm tra; KHÔNG bảo khách gửi lại ảnh.")
_HINT_SLUG_SAI = ("Slug có thể SAI hoặc landing không thuộc hội thoại này. Gọi "
                  "mcp_tino_landing_list để lấy đúng slug landing của hội thoại, rồi gọi lại tool "
                  "này với slug đó. KHÔNG tự bịa slug từ nội dung ảnh.")
# Mã ô ảnh của MCP (landing_upload_image): chỉ những mã này mới là "chọn lại ô ảnh"; mã khác
# (lỗi web-build, giới hạn lượt…) đi theo bảng gợi ý chung.
MA_O_ANH = frozenset({"CHON_O_ANH", "KHONG_PHAI_O_ANH", "KHONG_CO_O_ANH"})
# (chuỗi cần khớp, gợi ý); chuỗi bắt đầu bằng "^" = lỗi cục bộ, chỉ khớp ĐẦU thông báo (lỗi MCP
# "upload rejected: …" có thể nhắc vi_tri mà không phải lỗi dạng vi_tri).
_HINT_THEO_LOI = (
    ("slug required",
     "Thiếu slug. Gọi lại ĐÚNG tool này kèm slug trang của khách (slug đã dùng ở "
     "landing_build/landing_update trong hội thoại này; chưa rõ thì gọi mcp_tino_landing_list), "
     "giữ vi_tri nếu đang thay một ô ảnh. Ảnh khách gửi vẫn còn trong chat — KHÔNG nhờ khách "
     "gửi lại ảnh."),
    ("^vi_tri places ONE image", "vi_tri chỉ gắn MỘT ảnh: gọi lại với count=1."),
    ("^vi_tri",
     "vi_tri sai dạng: gọi mcp_tino_landing_map(slug, index=<mục>) lấy page, index và path của ô "
     "format:image rồi gọi lại với vi_tri={page, index, path}."),
    ("ô ảnh",
     "vi_tri phải trỏ vào một Ô ẢNH của mục: mcp_tino_landing_map(slug, index=<mục>) xem các ô "
     "format:image rồi gọi lại với đúng path."),
    # Lỗi MCP tới dưới dạng "upload rejected: <message>": ảnh hỏng phải ra gợi ý ảnh hỏng,
    # chỉ "không tìm thấy" / "hội thoại khác" mới là slug sai (review 08/12/2026).
    ("không phải ảnh hợp lệ", _HINT_ANH_HONG),
    ("bị cắt dữ liệu", _HINT_ANH_HONG),
    ("Ảnh quá lớn", _HINT_ANH_HONG),
    ("base64 không hợp lệ", _HINT_ANH_HONG),
    ("tài khoản khác",
     "Trang thuộc tài khoản khác với tài khoản đang đăng nhập: làm đúng hướng dẫn xác thực chủ "
     "trang trong error rồi gọi lại; KHÔNG đổi sang slug khác, KHÔNG bảo khách gửi lại ảnh."),
    ("hội thoại khác", _HINT_SLUG_SAI),
    ("not_found", _HINT_SLUG_SAI),
    ("không tìm thấy", _HINT_SLUG_SAI),
    ("Không tìm thấy", _HINT_SLUG_SAI),
    ("no recent image",
     "Chưa thấy ảnh nào khách gửi trong chat này (nhận cả ảnh gửi dạng Ảnh lẫn tệp ảnh; link ảnh "
     "dán trong tin nhắn thì không). Nhờ khách gửi ảnh vào chat rồi gọi lại."),
    ("image too large", _HINT_ANH_HONG),
    ("not a valid image", _HINT_ANH_HONG),
    ("open failed",
     "Không đọc được ảnh đã lưu (có thể đã bị dọn khỏi bộ nhớ tạm). Nhờ khách gửi lại ảnh vào "
     "chat rồi gọi lại tool này."),
    ("not a regular file", _HINT_HE_THONG),
    ("invalid basename", _HINT_HE_THONG),
    ("outside media-cache", _HINT_HE_THONG),
    ("cannot resolve current chat", _HINT_HE_THONG),
    ("bridge URL", _HINT_HE_THONG),
)


def hint_for_error(err: str) -> str:
    """Gợi ý cho agent theo thông báo BridgeError (khớp chuỗi con, thứ tự trong bảng)."""
    text = str(err or "")
    for needle, hint in _HINT_THEO_LOI:
        if (text.startswith(needle[1:]) if needle.startswith("^") else needle in text):
            return hint
    return ("Thử lại MỘT lần. Vẫn lỗi thì báo khách ảnh chưa gắn được lên web; KHÔNG nói ảnh của "
            "khách có vấn đề.")


# A page slot path from landing_map: ``image``, ``items.1.image``, ``items[1].image``.
_SLOT_PATH_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z0-9_]+|\[\d+\])*$")
# What the MCP returns after attaching into the page — forwarded to the agent as-is.
_ATTACH_KEYS = ("gan_vao_trang", "vi_tri", "url", "message", "loi_gan",
                "ban_nhap_cua_khach", "dang_duoc", "missing")


def normalize_vi_tri(raw: Any) -> Optional[Dict[str, Any]]:
    """Validate the model-supplied page slot; returns ``{page, index, path?}`` or None.

    Only these three keys are forwarded (the MCP input forbids extras). Accepts a
    JSON string because some models serialize nested objects.
    """
    if raw in (None, "", {}):
        return None
    if isinstance(raw, str):
        import json as _json
        try:
            raw = _json.loads(raw)
        except ValueError:
            raise BridgeError("vi_tri must be an object {page, index, path?} from landing_map")
    if not isinstance(raw, dict):
        raise BridgeError("vi_tri must be an object {page, index, path?} from landing_map")
    try:
        page = int(raw.get("page") or 0)
        index = int(raw["index"])
    except (KeyError, TypeError, ValueError):
        raise BridgeError("vi_tri.index (integer from landing_map) is required")
    if not (0 <= page <= 50 and 0 <= index <= 500):
        raise BridgeError("vi_tri page/index out of range")
    out: Dict[str, Any] = {"page": page, "index": index}
    path = str(raw.get("path") or "").strip()
    if path:
        if len(path) > 120 or not _SLOT_PATH_RE.match(path):
            raise BridgeError("vi_tri.path must be a slot path like 'image' or 'items.1.image'")
        out["path"] = path
    return out


def sanitize_stem(stem: Optional[str], fallback: str = "img") -> str:
    """Reduce an optional filename stem to a safe slug fragment."""
    base = os.path.basename(str(stem or "")).rsplit(".", 1)[0]
    base = _STEM_RE.sub("-", base.lower()).strip("-")
    return base[:40] or fallback


def content_addressed_name(stem: Optional[str], digest_hex: str, ext: str) -> str:
    """``<sanitized-stem>-<sha256[:12]>.<ext>`` — stable per byte content."""
    return f"{sanitize_stem(stem)}-{digest_hex[:12]}.{ext}"


def read_cached_image(cache_dir: str, local_path: str, *, max_bytes: int = MAX_IMAGE_BYTES) -> Tuple[bytes, str, str]:
    """Safely read a cached image. Returns ``(data, mime, ext)``.

    Opens the basename relative to the cache-dir fd with ``O_NOFOLLOW`` and does
    fstat/size/read/magic all on the same descriptor. Raises ``BridgeError`` for
    a path outside the root, a symlink, a non-regular file, an oversize file, or
    bytes that are not a valid image.
    """
    if not local_path or not is_within_root(cache_dir, local_path):
        raise BridgeError("path outside media-cache root")
    basename = os.path.basename(local_path)
    if not basename or basename in (".", "..") or os.sep in basename or (os.altsep and os.altsep in basename):
        raise BridgeError("invalid basename")

    dir_fd = os.open(cache_dir, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
        fd = os.open(basename, flags, dir_fd=dir_fd)
    except OSError as e:
        os.close(dir_fd)
        raise BridgeError(f"open failed: {e.__class__.__name__}")
    else:
        os.close(dir_fd)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise BridgeError("not a regular file")
        if st.st_size > max_bytes:
            raise BridgeError("image too large")
        data = os.read(fd, max_bytes + 1)
    finally:
        os.close(fd)
    if len(data) > max_bytes:
        raise BridgeError("image too large")
    sniff = sniff_image_bytes(data[:32])
    if not sniff:
        raise BridgeError("not a valid image")
    mime, ext = sniff
    return data, mime, ext


@dataclass
class BridgeConfig:
    url: str          # fixed HTTPS origin, e.g. https://mcp.tino.vn/tools/landing_upload_image
    key: str          # upload-only agent key (read from env, never logged)
    cache_dir: str
    max_dim: int = MAX_DIMENSION_DEFAULT  # longest image side after downscale


def load_bridge_config(env: Dict[str, str], cache_dir: str) -> BridgeConfig:
    """Read the bridge config from the environment and validate the URL shape."""
    url = str(env.get("TINO_LANDING_BRIDGE_URL") or "").strip()
    key = str(env.get("TINO_LANDING_BRIDGE_KEY") or "").strip()
    if not url or not key:
        raise BridgeError("bridge URL/key not configured")
    if not url.lower().startswith("https://"):
        raise BridgeError("bridge URL must be https")
    if "@" in url.split("//", 1)[-1].split("/", 1)[0]:
        raise BridgeError("bridge URL must not contain userinfo")
    # Per-VPS override lives in env (plugin updates reset the git tree, so code
    # edits don't survive) — out-of-range or non-numeric values fall back.
    max_dim = MAX_DIMENSION_DEFAULT
    raw_dim = str(env.get("TINO_LANDING_IMAGE_MAX_DIM") or "").strip()
    if raw_dim:
        try:
            v = int(raw_dim)
            if 16 <= v <= 8192:
                max_dim = v
        except ValueError:
            pass
    return BridgeConfig(url=url, key=key, cache_dir=cache_dir, max_dim=max_dim)


# session_resolver(task_id) -> {"chat_id": str, "conv_id": str} | None
#   chat_id: authorized recent-image namespace selector
#   conv_id: Tino-MCP conversation id (sent as X-Session); == chat_id here
SessionResolver = Callable[[str], Optional[Dict[str, str]]]
# recent_fn(chat_id, count) -> list of objects with .local_path / .from_name
RecentFn = Callable[[str, int], List[Any]]
# http_post(url, headers, json_body) -> dict  (must NOT follow redirects)
HttpPost = Callable[[str, Dict[str, str], Dict[str, Any]], Dict[str, Any]]


class LandingMediaBridge:
    def __init__(self, config: BridgeConfig, *, recent_fn: RecentFn,
                 session_resolver: SessionResolver, http_post: HttpPost):
        self._cfg = config
        self._recent = recent_fn
        self._resolve = session_resolver
        self._post = http_post

    def upload_recent(self, *, task_id: str, slug: str,
                      filename: Optional[str] = None, count: int = 1,
                      vi_tri: Any = None) -> Dict[str, Any]:
        slug = str(slug or "").strip()
        if not slug:
            raise BridgeError("slug required")
        slot = normalize_vi_tri(vi_tri)
        # Trusted identity resolved from task_id ONLY (model cannot override):
        #   chat_id  — selects the authorized recent-image namespace
        #   conv_id  — the Tino-MCP conversation id sent as X-Session. In this
        #              deployment Hermes scopes tino landings by the Zalo chat,
        #              so conv_id == chat_id and ownership matches the agent's
        #              own landing_build/update calls. (Verified: landing_list
        #              returns a chat's demos only under X-Session = chat_id.)
        sess = self._resolve(str(task_id or ""))
        if not sess or not sess.get("chat_id") or not sess.get("conv_id"):
            raise BridgeError("cannot resolve current chat/conversation")
        chat_id = str(sess["chat_id"])
        conv_id = str(sess["conv_id"])

        try:
            n = max(1, min(int(count), 5))
        except (TypeError, ValueError):
            n = 1
        if slot and n > 1:
            # One slot takes one image; several would overwrite each other.
            raise BridgeError("vi_tri places ONE image: call with count=1")

        recents = self._recent(chat_id, n)  # oldest→newest
        if not recents:
            raise BridgeError("no recent image in this chat")

        images: List[Dict[str, Any]] = []
        for rec in recents:
            local_path = getattr(rec, "local_path", None) or (rec.get("local_path") if isinstance(rec, dict) else None)
            # Read up to the SOURCE cap, then downscale to max_dim (longest
            # side). Digest/remote name are computed on the FINAL bytes so a
            # retry of the same original still hits the same object.
            data, mime, ext = read_cached_image(
                self._cfg.cache_dir, str(local_path or ""),
                max_bytes=MAX_SOURCE_IMAGE_BYTES,
            )
            rr = resize_image_to_max_dim(data, mime=mime, ext=ext, max_dim=self._cfg.max_dim)
            data, mime, ext = rr.data, rr.mime, rr.ext
            if len(data) > MAX_IMAGE_BYTES:
                # Resize unavailable/failed (rr.reason) AND the original busts
                # the server cap — same failure the pre-resize bridge gave.
                raise BridgeError("image too large")
            digest = hashlib.sha256(data).hexdigest()
            remote_name = content_addressed_name(filename, digest, ext)
            uploaded = self._upload_one(conv_id, slug, data, mime, remote_name, vi_tri=slot)
            entry: Dict[str, Any] = {
                "image_url": uploaded["image_url"],
                "filename": remote_name,
                "mime": mime,
                "size": len(data),
            }
            if uploaded.get("image_ref"):
                # TinoPage (engine webbuild): the block prop wants ``asset://<id>``,
                # not the public URL — surface it so the agent can build the op.
                entry["image_ref"] = uploaded["image_ref"]
            if rr.width and rr.height:
                entry["width"] = rr.width
                entry["height"] = rr.height
            images.append(entry)
        # Compact result; never returns sender, local path, chat id or base64.
        out: Dict[str, Any] = {"slug": slug, "count": len(images), "images": images}
        if slot:
            out.update(uploaded.get("attach") or {})
        return out

    def _upload_one(self, conv_id: str, slug: str, data: bytes, mime: str,
                    remote_name: str, *, vi_tri: Optional[Dict[str, Any]] = None
                    ) -> Dict[str, Any]:
        """POST one image; returns ``{"image_url", "image_ref"?, "attach"?}`` (never bytes)."""
        import base64 as _b64
        headers = {
            "X-Agent-Key": self._cfg.key,
            "X-Session": conv_id,
            "Content-Type": "application/json",
        }
        body = {
            "slug": slug,
            # base64 exists ONLY inside this process-to-process request, never
            # in the model transcript.
            "image_base64": "data:%s;base64,%s" % (mime, _b64.b64encode(data).decode()),
            "filename": remote_name,
        }
        if vi_tri:
            body["vi_tri"] = vi_tri  # MCP attaches into this verified image slot
        resp = self._post(self._cfg.url, headers, body) or {}
        image_url = _extract_image_url(resp)
        image_ref = _extract_image_ref(resp)
        if not image_url and not image_ref:
            # Surface the MCP's own error so the agent can self-correct (e.g. a
            # wrong slug returns not_found — hiding it behind a generic message
            # left the agent guessing). Never include the key or the payload.
            err = _extract_error_message(resp)
            raise BridgeError(f"upload rejected: {err}" if err
                              else "upload failed: no image_url in response",
                              details=_slot_details(resp))
        if not _is_durable_upload(image_url, image_ref):
            raise BridgeError("upload returned a non-durable URL")
        out: Dict[str, Any] = {"image_url": image_url}
        if image_ref:
            out["image_ref"] = image_ref
        if vi_tri:
            holder = resp.get("result") if isinstance(resp.get("result"), dict) else resp
            out["attach"] = {k: holder[k] for k in _ATTACH_KEYS if k in holder}
        return out


def _slot_details(resp: Dict[str, Any]) -> Dict[str, Any]:
    """Slot-choice hints of a rejected vi_tri upload (code, o_anh, next_step)."""
    holder = resp.get("result") if isinstance(resp, dict) else None
    if not isinstance(holder, dict):
        holder = resp if isinstance(resp, dict) else {}
    return {k: holder[k] for k in ("code", "o_anh", "next_step") if k in holder}


def _extract_error_message(resp: Dict[str, Any]) -> str:
    """Pull a short human error out of an MCP error response ({error, message})."""
    if not isinstance(resp, dict):
        return ""
    msg = resp.get("message") or resp.get("error") or ""
    result = resp.get("result")
    if not msg and isinstance(result, dict):
        msg = result.get("message") or result.get("error") or ""
    return str(msg)[:300]


def _extract_image_url(resp: Dict[str, Any]) -> str:
    for key in ("image_url", "url"):
        v = resp.get(key)
        if isinstance(v, str) and v:
            return v
    result = resp.get("result")
    if isinstance(result, dict):
        for key in ("image_url", "url"):
            v = result.get(key)
            if isinstance(v, str) and v:
                return v
    return ""


def _extract_image_ref(resp: Dict[str, Any]) -> str:
    """TinoPage (engine webbuild) answers ``image_ref: asset://<id>`` — the value
    the agent must put into a block prop via ``landing_update`` ops."""
    for holder in (resp, resp.get("result") if isinstance(resp, dict) else None):
        if isinstance(holder, dict):
            v = holder.get("image_ref")
            if isinstance(v, str) and v.startswith("asset://") and len(v) > len("asset://"):
                return v
    return ""


def _is_durable_asset_url(url: str) -> bool:
    """Accept only durable ``/<slug>/assets/`` URLs (legacy engine); reject
    temporary transports (``/media/...``), local paths and empty values."""
    u = str(url or "")
    if not u.lower().startswith("https://"):
        return False
    if "/media/" in u:
        return False
    return "/assets/" in u


def _is_durable_upload(image_url: str, image_ref: str) -> bool:
    """Durable = stored on the landing engine, safe to reference from a page.

    * engine webbuild (TinoPage): the MCP returns ``image_ref: asset://<id>``
      (content-addressed store) plus a public ``url`` under ``/a/<id>`` — the
      ``asset://`` ref is the proof, the URL shape is not inspected.
    * legacy engine: only ``/<slug>/assets/`` URLs count.
    """
    if image_ref:
        return True
    return _is_durable_asset_url(image_url)
