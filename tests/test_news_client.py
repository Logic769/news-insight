"""NewsClient 的请求参数与 auto 回退语义（不联网）。"""

from __future__ import annotations

import json
from dataclasses import replace

import pytest

from app import news_client as nc
from app.news_client import NewsArticle, NewsClient, UpstreamError
from app.settings import load_settings


@pytest.fixture()
def settings(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_BASE_URL", "http://upstream.test")
    monkeypatch.setenv("NEWS_SOURCE_MODE", "live")
    monkeypatch.setenv("LLM_API_KEY", "")
    return load_settings()


class _FakeResponse:
    status_code = 200
    text = ""

    def json(self):
        return {"data": [], "meta": {}}


class _FakeHttpxClient:
    last_params = None

    def __init__(self, timeout=None):
        self.timeout = timeout

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        return False

    def close(self):
        pass

    def get(self, url, params=None, headers=None):
        _FakeHttpxClient.last_params = params
        return _FakeResponse()


def test_live_list_uses_published_desc(settings, monkeypatch):
    """上游 /v1/articles 只接受 published_desc/published_asc/updated_desc。"""
    monkeypatch.setattr(nc.httpx, "Client", _FakeHttpxClient)
    rows, mode = NewsClient(settings).list_articles(limit=5)
    assert rows == [] and mode == "live"
    assert _FakeHttpxClient.last_params["order"] == "published_desc"


def test_live_list_page_size_never_exceeds_upstream_limit(settings, monkeypatch):
    """limit>100 时不能把 page_size 放大到上游 le=100 之外。"""
    captured = []

    class CaptureClient(_FakeHttpxClient):
        def get(self, url, params=None, headers=None):
            captured.append(params["page_size"])
            return _FakeResponse()

    monkeypatch.setattr(nc.httpx, "Client", CaptureClient)
    NewsClient(settings).list_articles(limit=1000)
    assert captured == [100]


def test_live_mode_raises_upstream_error(settings, monkeypatch):
    client = NewsClient(settings)

    def boom(**kwargs):
        raise UpstreamError("连接失败")

    monkeypatch.setattr(client, "_live_list", boom)
    with pytest.raises(UpstreamError):
        client.list_articles(limit=5)


def test_auto_mode_falls_back_and_records_reason(settings, monkeypatch):
    client = NewsClient(replace(settings, news_source_mode="auto"))

    def boom(**kwargs):
        raise UpstreamError("连接超时")

    monkeypatch.setattr(client, "_live_list", boom)
    rows, mode = client.list_articles(limit=5)
    # 不写死条数：演示夹具会随用例需要增删，这里验证的是「回退成功且不超过 limit」。
    assert mode == "demo"
    assert 0 < len(rows) <= 5
    assert client.fallback_reason == "连接超时"


def test_list_articles_pages_until_limit(settings, monkeypatch):
    client = NewsClient(settings)
    pages = {
        1: {
            "data": [{"id": "a", "source": "s", "url": "u1", "title": "a"}],
            "meta": {"has_next": True, "total_pages": 2},
        },
        2: {
            "data": [{"id": "b", "source": "s", "url": "u2", "title": "b"}],
            "meta": {"has_next": False, "total_pages": 2},
        },
    }

    monkeypatch.setattr(client, "_live_list", lambda **kwargs: pages[kwargs["page"]])
    rows, mode = client.list_articles(limit=2)
    assert mode == "live"
    assert [r.id for r in rows] == ["a", "b"]


def test_bad_total_pages_does_not_crash(settings, monkeypatch):
    client = NewsClient(settings)
    monkeypatch.setattr(
        client,
        "_live_list",
        lambda **kwargs: {
            "data": [{"id": "a", "source": "s", "url": "u1", "title": "a"}],
            "meta": {"has_next": False, "total_pages": "two"},
        },
    )
    rows, mode = client.list_articles(limit=5)
    assert mode == "live" and [r.id for r in rows] == ["a"]


def test_from_payload_bad_content_length_is_tolerated():
    art = NewsArticle.from_payload({"content_length": "not-a-number"})
    assert art.content_length == 0


def test_hydrate_bodies_bad_detail_does_not_raise(settings, monkeypatch):
    client = NewsClient(settings)
    article = NewsArticle(
        id="a", source="s", url="u1", title="a", published_at=None,
        published_at_utc=None, timezone="Asia/Shanghai", content="", raw_content=None,
        content_length=0, updated_at=None,
    )

    def bad_detail(_article_id):
        raise ValueError("not json")

    monkeypatch.setattr(client, "_live_detail", bad_detail)
    out = client.hydrate_bodies([article], "live")
    assert out[0].body_ok is False


def test_auto_mode_does_not_fall_back_on_4xx(settings, monkeypatch):
    client = NewsClient(replace(settings, news_source_mode="auto"))

    def bad_request(**kwargs):
        raise UpstreamError("新闻 API 返回 422", status_code=422, fallbackable=False)

    monkeypatch.setattr(client, "_live_list", bad_request)
    with pytest.raises(UpstreamError):
        client.list_articles(limit=5)


def test_site_admin_paths_quote_chinese_names(settings, monkeypatch):
    """站点名允许中文；必须整体编码，不能把 ?/# 当路径分隔符。"""
    client = NewsClient(settings)
    calls = []

    def fake_admin(method, path, payload=None):
        calls.append((method, path, payload))
        return {"name": "示例站"} if method == "PUT" else None

    monkeypatch.setattr(client, "_admin_call", fake_admin)
    client.update_site("示例/站#1", {"enabled": False})
    client.delete_site("示例/站#1")
    assert calls[0][0] == "PUT"
    assert calls[0][1] == "/v1/admin/sites/%E7%A4%BA%E4%BE%8B%2F%E7%AB%99%231"
    assert calls[0][2] == {"enabled": False}
    assert calls[1] == ("DELETE", "/v1/admin/sites/%E7%A4%BA%E4%BE%8B%2F%E7%AB%99%231", None)


def test_hydrate_bodies_deduplicates_same_article(settings, monkeypatch):
    client = NewsClient(settings)
    article = NewsArticle(
        id="a", source="s", url="u1", title="a", published_at=None,
        published_at_utc=None, timezone="Asia/Shanghai", content="", raw_content=None,
        content_length=0, updated_at=None,
    )
    calls = []
    monkeypatch.setattr(
        client,
        "_live_detail",
        lambda article_id: calls.append(article_id) or {"data": {"content": "body"}},
    )
    out = client.hydrate_bodies([article, article], "live")
    assert [a.id for a in out] == ["a"]
    assert calls == ["a"]


def test_hydrate_bodies_uses_detail_and_keeps_order(settings, monkeypatch):
    client = NewsClient(replace(settings, news_detail_concurrency=2))
    articles = [
        NewsArticle(
            id="a", source="s", url="u1", title="a", published_at=None,
            published_at_utc=None, timezone="Asia/Shanghai", content="", raw_content=None,
            content_length=0, updated_at=None,
        ),
        NewsArticle(
            id="b", source="s", url="u2", title="b", published_at=None,
            published_at_utc=None, timezone="Asia/Shanghai", content="", raw_content=None,
            content_length=0, updated_at=None,
        ),
    ]
    monkeypatch.setattr(
        client,
        "_live_detail",
        lambda article_id: {"data": {"content": f"body-{article_id}", "content_length": 6}},
    )
    out = client.hydrate_bodies(articles, "live")
    assert [a.body for a in out] == ["body-a", "body-b"]


class _ErrorResponse:
    def __init__(
        self, status_code, *, text="", payload=None, json_error=False, headers=None
    ):
        self.status_code = status_code
        self.text = text
        self._payload = payload
        self._json_error = json_error
        if headers is not None:
            self.headers = headers

    def json(self):
        if self._json_error:
            raise ValueError("not json")
        return self._payload


def _admin_error(
    settings,
    monkeypatch,
    status_code,
    *,
    payload=None,
    text="",
    json_error=False,
    headers=None,
    action="create",
):
    response = _ErrorResponse(
        status_code,
        text=text,
        payload=payload,
        json_error=json_error,
        headers=headers,
    )

    class FakeClient:
        def __init__(self, timeout=None):
            pass

        def request(self, method, url, headers=None, json=None):
            return response

        def close(self):
            pass

    monkeypatch.setattr(nc.httpx, "Client", FakeClient)
    client = NewsClient(settings)
    with pytest.raises(UpstreamError) as excinfo:
        if action == "delete":
            client.delete_site("示例")
        else:
            client.create_site({"name": "示例"})
    return excinfo.value


def test_admin_call_extracts_crawler_error_envelope(settings, monkeypatch):
    reason = "目标地址属于内网、回环或保留地址，已拒绝"
    error = _admin_error(
        settings,
        monkeypatch,
        400,
        payload={"error": {"code": "http_error", "status": 400, "message": reason}},
        text=reason,
    )
    assert error.status_code == 400
    assert error.fallbackable is False
    assert error.upstream_message == reason
    assert reason in str(error)
    assert "400" in str(error)


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        (
            {"error": {"message": "EM", "detail": "ED"}, "detail": "D", "message": "M"},
            "EM",
        ),
        ({"error": {"detail": "ED"}, "detail": "D", "message": "M"}, "ED"),
        ({"detail": "D", "message": "M"}, "D"),
        ({"detail": {"loc": ["body"]}, "message": "M"}, "M"),
        ({"message": "  M only  "}, "M only"),
        ({"msg": "ENVELOPE MSG"}, "ENVELOPE MSG"),
    ],
)
def test_admin_call_reason_priority_order(settings, monkeypatch, payload, expected):
    error = _admin_error(settings, monkeypatch, 400, payload=payload, text="RAW TEXT")
    assert error.upstream_message == expected
    assert expected in str(error)
    assert "RAW TEXT" not in str(error)


def test_admin_call_non_json_error_fallback_is_bounded_and_sanitized(
    settings, monkeypatch
):
    raw = "  upstream\tfailure\x00\n" + "x" * 1000
    error = _admin_error(settings, monkeypatch, 400, text=raw, json_error=True)
    reason = error.upstream_message
    assert reason.startswith("upstream failure")
    assert "\x00" not in reason and "\n" not in reason and "\t" not in reason
    assert "  " not in reason
    assert len(reason) <= 300
    assert reason in str(error)


def test_admin_call_suppresses_html_non_json_by_content_type(settings, monkeypatch):
    html = "<html><head><title>404 Not Found</title></head><body>nginx</body></html>"
    error = _admin_error(
        settings,
        monkeypatch,
        400,
        text=html,
        json_error=True,
        headers={"Content-Type": "text/html; charset=utf-8"},
    )
    assert error.upstream_message == ""
    assert "<html" not in str(error).lower()
    assert "nginx" not in str(error)


@pytest.mark.parametrize(
    "text",
    [
        "<!DOCTYPE html><html><body>gateway error</body></html>",
        "  \n<html><body>bad gateway</body></html>",
    ],
)
def test_admin_call_suppresses_html_looking_non_json_without_headers(
    settings, monkeypatch, text
):
    error = _admin_error(settings, monkeypatch, 400, text=text, json_error=True)
    assert error.upstream_message == ""
    assert "<!doctype" not in str(error).lower()
    assert "<html" not in str(error).lower()


def test_admin_call_404_html_page_not_attached(settings, monkeypatch):
    html = "<html><body><h1>404 Not Found</h1></body></html>"
    error = _admin_error(
        settings,
        monkeypatch,
        404,
        text=html,
        json_error=True,
        headers={"content-type": "text/html"},
        action="delete",
    )
    assert str(error) == "站点不存在"
    assert error.status_code == 404
    assert error.upstream_message == ""


def test_admin_call_404_keeps_site_not_found_message_and_attaches_reason(
    settings, monkeypatch
):
    error = _admin_error(
        settings,
        monkeypatch,
        404,
        payload={"error": {"code": "not_found", "message": "no such site"}},
        text="no such site",
        action="delete",
    )
    assert str(error) == "站点不存在"
    assert error.status_code == 404
    assert error.upstream_message == "no such site"


def test_upstream_error_defaults_upstream_message_empty():
    assert UpstreamError("x").upstream_message == ""


def test_admin_call_sanitizes_json_error_message_specials(settings, monkeypatch):
    raw = (
        "head" + chr(0xD800) + chr(0) + chr(0x202E)
        + "a" * 400 + chr(0x200B) + "tail"
    )
    error = _admin_error(
        settings,
        monkeypatch,
        400,
        payload={"error": {"message": raw}},
        text="",
    )
    reason = error.upstream_message
    assert len(reason) <= 300
    assert chr(0xD800) not in reason
    assert chr(0) not in reason
    assert chr(0x202E) not in reason
    assert chr(0x200B) not in reason
    assert "a" * 100 in reason
    json.dumps({"msg": str(error)}, ensure_ascii=False).encode("utf-8")
