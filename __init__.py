try:
    from .adapter import register as _register_adapter
    from .imsg_tools import IMSG_SCHEMA, check_imsg_requirements, handle_imsg
except ImportError:  # pragma: no cover - direct pytest import from plugin root
    from adapter import register as _register_adapter
    from imsg_tools import IMSG_SCHEMA, check_imsg_requirements, handle_imsg

__all__ = ["register"]


def register(ctx) -> None:
    _register_adapter(ctx)
    register_tool = getattr(ctx, "register_tool", None)
    if callable(register_tool):
        register_tool(
            name="imsg",
            toolset="imsg",
            schema=IMSG_SCHEMA,
            handler=handle_imsg,
            check_fn=check_imsg_requirements,
            emoji="iM",
        )
