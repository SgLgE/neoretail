"""Publication des SLI vers le Pushgateway : format Prometheus et caractère jamais bloquant."""
import pytest

from neoretail.metrics import push, render


def test_render_prometheus_text_format():
    text = render({"neoretail_quality_success": 1,
                   "neoretail_completeness_ratio": [({"source": "returns", "severity": "warn"}, 0.97)]},
                  help_text={"neoretail_quality_success": "règles bloquantes OK"})
    assert "# HELP neoretail_quality_success règles bloquantes OK" in text
    assert "# TYPE neoretail_quality_success gauge\nneoretail_quality_success 1.0" in text
    assert 'neoretail_completeness_ratio{severity="warn",source="returns"} 0.97' in text


def test_render_escapes_label_values_and_rejects_bad_names():
    assert 'm{dataset="a\\"b"} 1.0' in render({"m": [({"dataset": 'a"b'}, 1)]})
    with pytest.raises(ValueError):
        render({"bad-name": 1})


def test_push_is_noop_without_url(monkeypatch):
    monkeypatch.delenv("PUSHGATEWAY_URL", raising=False)
    assert push("job", {"m": 1}) is False


def test_push_never_raises_when_gateway_unreachable():
    assert push("job", {"m": 1}, url="http://127.0.0.1:9", timeout=0.5) is False
