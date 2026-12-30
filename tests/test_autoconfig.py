"""auto_config through the standalone action."""

from __future__ import annotations

import asyncio

from zelos_extension_lorawan import actions


class _ProactorLikeLoop(asyncio.SelectorEventLoop):
    """Windows' default loop, as aiomqtt sees it: no add_reader or add_writer."""

    def add_reader(self, *_args):
        raise NotImplementedError

    def add_writer(self, *_args):
        raise NotImplementedError


class _ProactorLikePolicy(asyncio.DefaultEventLoopPolicy):
    def new_event_loop(self):
        return _ProactorLikeLoop()


def test_auto_config_works_where_the_default_loop_has_no_add_reader(demo_broker):
    """Where the default loop cannot run aiomqtt (Windows), Auto-configure still does."""
    form = {"servers": [{"host": "127.0.0.1", "port": demo_broker.port}]}
    prior = asyncio.get_event_loop_policy()
    asyncio.set_event_loop_policy(_ProactorLikePolicy())
    try:
        assert actions.auto_config(form)["status"] == "success"
    finally:
        asyncio.set_event_loop_policy(prior)
