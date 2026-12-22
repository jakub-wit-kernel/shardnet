# SPDX-License-Identifier: Apache-2.0
"""``shardnet echo`` settings: defaults, file, environment and flags."""

from __future__ import annotations

from pathlib import Path

import pytest

from shardnet.common.errors import ConfigError
from shardnet.runtime.config import default_workers
from shardnet.runtime.echo import EchoConfig, load_config
from shardnet.runtime.supervisor import RestartPolicy


def test_defaults_mirror_snserver() -> None:
    cfg = load_config(environ={})
    assert cfg == EchoConfig()
    assert cfg.tcp_port == 7000
    assert cfg.udp_port == 7000
    assert cfg.drain == 5.0
    assert cfg.nworkers == default_workers()
    rt = cfg.runtime_config()
    assert rt.max_conns_per_worker == 10000
    assert rt.idle_timeout == 0


def test_runtime_config_carries_every_limit() -> None:
    cfg = EchoConfig(
        workers=3,
        max_conns=7,
        idle=2.5,
        max_pending_in=100,
        max_pending_out=200,
        read_chunk=300,
        udp_max_datagram=400,
    )
    rt = cfg.runtime_config()
    assert rt.workers == 3
    assert rt.max_conns_per_worker == 7
    assert rt.idle_timeout == 2.5
    assert rt.max_pending_in == 100
    assert rt.max_pending_out == 200
    assert rt.read_chunk == 300
    assert rt.udp_max_datagram == 400


def test_restart_policy_from_settings() -> None:
    cfg = load_config(
        flags={
            "max_restarts": "2",
            "restart_window": "30s",
            "restart_backoff": "250ms",
            "restart_backoff_max": "2s",
            "start_timeout": "3s",
        },
        environ={},
    )
    policy = cfg.restart_policy()
    assert policy.max_restarts == 2
    assert policy.window == 30.0
    assert policy.backoff_initial == 0.25
    assert policy.backoff_max == 2.0
    assert cfg.start_timeout == 3.0
    assert EchoConfig().restart_policy() == RestartPolicy()


def test_toml_file_with_top_level_keys(tmp_path: Path) -> None:
    path = tmp_path / "echo.toml"
    path.write_text('tcp_port = 9000\nidle = "30s"\nmax_pending_in = "64KiB"\n')
    cfg = load_config(path, environ={})
    assert cfg.tcp_port == 9000
    assert cfg.idle == 30.0
    assert cfg.max_pending_in == 64 * 1024


def test_toml_echo_table_overrides_top_level(tmp_path: Path) -> None:
    path = tmp_path / "echo.toml"
    path.write_text("workers = 2\n[echo]\nworkers = 4\nudp_port = -1\n")
    cfg = load_config(path, environ={})
    assert cfg.workers == 4
    assert cfg.udp_port == -1


def test_precedence_file_then_env_then_flags(tmp_path: Path) -> None:
    path = tmp_path / "echo.toml"
    path.write_text("tcp_port = 1\nudp_port = 1\nworkers = 1\n")
    env = {"SHARDNET_ECHO_UDP_PORT": "2", "SHARDNET_ECHO_WORKERS": "2"}
    cfg = load_config(path, {"workers": "3", "drain": None}, environ=env)
    assert cfg.tcp_port == 1
    assert cfg.udp_port == 2
    assert cfg.workers == 3
    assert cfg.drain == 5.0


def test_env_accepts_units_and_booleans() -> None:
    env = {
        "SHARDNET_ECHO_DRAIN": "250ms",
        "SHARDNET_ECHO_IN_PROCESS": "yes",
        "SHARDNET_ECHO_PIN_CPUS": "1",
        "SHARDNET_ECHO_LOG_FORMAT": "json",
    }
    cfg = load_config(environ=env)
    assert cfg.drain == 0.25
    assert cfg.in_process
    assert cfg.pin_cpus
    assert cfg.log_format == "json"


@pytest.mark.parametrize(
    ("flags", "key"),
    [
        ({"workers": "-1"}, "workers"),
        ({"drain": "-1"}, "drain"),
        ({"stats_interval": "soon"}, "stats_interval"),
        ({"metrics_port": "70000"}, "metrics_port"),
        ({"log_level": "loud"}, "log_level"),
        ({"log_format": "xml"}, "log_format"),
        ({"max_conns": "0"}, "max_conns_per_worker"),
        ({"tcp_port": "-1", "udp_port": "-1"}, "tcp_port"),
        ({"max_pending_in": "lots"}, "max_pending_in"),
        ({"start_timeout": "0"}, "start_timeout"),
        ({"max_restarts": "-1"}, "max_restarts"),
        ({"restart_window": "0"}, "restart_window"),
        ({"restart_backoff": "10s", "restart_backoff_max": "1s"}, "restart_backoff"),
    ],
)
def test_bad_settings_name_the_key(flags: dict[str, str], key: str) -> None:
    with pytest.raises(ConfigError) as info:
        load_config(flags=flags, environ={})
    assert key in str(info.value)


def test_unknown_keys_in_the_file_are_errors(tmp_path: Path) -> None:
    path = tmp_path / "echo.toml"
    path.write_text("tcp_prot = 1\n")
    with pytest.raises(ConfigError, match="unknown setting"):
        load_config(path, environ={})


def test_echo_must_be_a_table(tmp_path: Path) -> None:
    path = tmp_path / "echo.toml"
    path.write_text('echo = "yes"\n')
    with pytest.raises(ConfigError, match="expected a table"):
        load_config(path, environ={})


def test_missing_file() -> None:
    with pytest.raises(ConfigError, match="not found"):
        load_config("/nonexistent/echo.toml", environ={})
