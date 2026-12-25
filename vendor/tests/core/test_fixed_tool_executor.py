"""Opt-in fixed catalogs must not change the existing frontend tool workflow."""
import pytest

from holmes.core.tools import ToolsetStatusEnum
from holmes.core.tools_utils.tool_executor import FixedToolExecutor, ToolExecutor
from tests.mocks.toolset_mocks import DummyTool, SampleToolset


def enabled():
    toolset = SampleToolset()
    toolset.status = ToolsetStatusEnum.ENABLED
    return toolset


def test_fixed_executor_ignores_dynamic_tools(monkeypatch):
    toolset = enabled()
    fixed = FixedToolExecutor([toolset], frozenset({"dummy_tool"}))

    def forbidden(*args, **kwargs):
        pytest.fail("static workflows must not consult per-user tool registries")

    for name in ("apply_user_tools", "find_tool", "get_toolset"):
        monkeypatch.setattr(fixed.oauth_connector, name, forbidden)
    assert fixed.get_tool_by_name("unknown", "user") is None
    assert fixed.get_toolset_name("unknown", "user") is None
    assert fixed.get_tool_by_name("dummy_tool", "user") is toolset.tools[0]
    assert fixed.get_toolset_name("dummy_tool", "user") == toolset.name
    assert [t["function"]["name"] for t in fixed.get_all_tools_openai_format("user")] == ["dummy_tool"]
    with pytest.raises(ValueError):
        fixed.clone_with_extra_tools([DummyTool()])


def test_fixed_executor_rejects_duplicate_or_incomplete_catalog():
    with pytest.raises(ValueError):
        FixedToolExecutor([enabled(), enabled()], frozenset({"dummy_tool"}))
    with pytest.raises(ValueError):
        FixedToolExecutor([enabled()], frozenset({"other"}))


def test_general_executor_still_accepts_request_local_extensions():
    base = ToolExecutor([enabled()])
    extra = DummyTool(name="frontend_action")
    clone = base.clone_with_extra_tools([extra])
    assert clone.get_tool_by_name("frontend_action") is extra
    assert "frontend_action" not in base.tools_by_name
