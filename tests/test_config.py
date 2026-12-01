"""Config and manifest: no broker needed."""

from __future__ import annotations

import json
import logging
import tomllib

import pytest
from zelos_sdk.extensions.actions import get_standalone_actions

from zelos_extension_lorawan import ACTION_PREFIX
from zelos_extension_lorawan.cli import app
from zelos_extension_lorawan.constants import DEFAULT_PREFIX

from .conftest import ROOT

SCHEMA = json.loads((ROOT / "config.schema.json").read_text())


def test_defaults_match_schema_and_names_match_the_manifest():
    props = SCHEMA["properties"]
    server = props["servers"]["items"]
    tls_on = server["dependencies"]["tls"]["oneOf"][1]["properties"]
    for defaults, properties in (
        (app.ADVANCED_DEFAULTS, props["advanced"]["properties"]),
        (app.SERVER_DEFAULTS, {**tls_on, **server["properties"]}),
    ):
        assert {k: v["default"] for k, v in properties.items() if "default" in v} == defaults
    manifest = tomllib.loads((ROOT / "extension.toml").read_text())
    assert manifest["name"] == ACTION_PREFIX == DEFAULT_PREFIX
    assert SCHEMA["ui:options"]["autoconfig"] == f"{ACTION_PREFIX}/auto_config"
    assert "auto_config" in get_standalone_actions()


@pytest.mark.parametrize(
    ("config", "reason"),
    [
        ({}, "No servers configured: add one under Servers"),
        ({"servers": [{"host": "a", "port": 0}]}, "Invalid configuration: "),
        (
            {"servers": [{"host": "a", "name": "ns/1"}]},
            "Server 'ns/1': Invalid server Name 'ns/1': '/' is not allowed.",
        ),
        (
            {"servers": [{"host": "a", "name": "x"}, {"host": "b", "name": "x"}]},
            "Duplicate server name 'x'; set Name on one of them.",
        ),
        (
            {"servers": [{"host": "a", "application_id": "app/#"}]},
            "Server 'a': Invalid Application ID 'app/#': '/' is not allowed",
        ),
        (
            {"servers": [{"host": "a", "tls": True, "cert_file": "c.pem"}]},
            "Server 'a': set Client Certificate and Client Key together, or neither",
        ),
        (
            {"servers": [{"host": "a", "tls": True, "ca_file": "/nonexistent/ca.pem"}]},
            "Server 'a': cannot load TLS files: [Errno 2] No such file or directory",
        ),
    ],
)
def test_config_problems_stop_with_one_line(tmp_path, monkeypatch, caplog, config, reason):
    """Every startup problem is one ERROR naming the setting, and exit status 1."""
    (tmp_path / "config.json").write_text(json.dumps(config))
    monkeypatch.setenv("ZELOS_CONFIG_PATH", str(tmp_path / "config.json"))
    monkeypatch.chdir(ROOT)  # load_config reads config.schema.json from the working directory
    with pytest.raises(SystemExit) as exc:
        app.run_app_mode()
    assert exc.value.code == 1
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
    assert len(errors) == 1 and reason in errors[0], errors
