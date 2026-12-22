import os
import shutil
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest
from deployment import DEMO, hubspot_only

from seamjoin import cli
from seamjoin.config import NO_FOLDER, Config, ConfigError, add_env_file, load, named, read_settings
from seamjoin.connectors import hubspot
from seamjoin.connectors.hubspot import HubSpot
from seamjoin.connectors.hubspot.api import HUBSPOT_API

BASE = {"SEAMJOIN_DB_URL": " postgresql://x/y ", "SEAMJOIN_DEPLOYMENT": str(DEMO)}


def test_reads_required_and_defaults() -> None:
    config = load(BASE)
    assert config.db_url == "postgresql://x/y" and config.deployment == DEMO
    assert config.pipelines_dir is None and "hubspot" in config.settings


def test_reads_optional() -> None:
    assert load({**BASE, "SEAMJOIN_PIPELINES_DIR": "/p"}).pipelines_dir == "/p"


@pytest.mark.parametrize("value", [None, "", "   "])
def test_missing_database_is_named(value: str | None) -> None:
    env = {k: v for k, v in BASE.items() if k != "SEAMJOIN_DB_URL"}
    if value is not None:
        env["SEAMJOIN_DB_URL"] = value
    with pytest.raises(ConfigError, match=r"^missing setting: SEAMJOIN_DB_URL$"):
        load(env)


@pytest.mark.parametrize("value", [None, "", "   "])
def test_no_folder_names_the_flag_and_the_variable(value: str | None) -> None:
    env = {"SEAMJOIN_DB_URL": "postgresql://x/y"}
    if value is not None:
        env["SEAMJOIN_DEPLOYMENT"] = value
    with pytest.raises(ConfigError) as e:
        load(env)
    assert "--deployment" in str(e.value) and "SEAMJOIN_DEPLOYMENT" in str(e.value)


def test_a_folder_without_seamjoin_toml_is_named(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="seamjoin.toml"):
        load({**BASE, "SEAMJOIN_DEPLOYMENT": str(tmp_path)})


def test_repr_hides_the_secrets() -> None:
    c = Config("postgresql://u:db-secret@h/d", DEMO, {}, {"SEAMJOIN_HUBSPOT_TOKEN": "pat-secret"})
    assert "secret" not in repr(c)


def test_env_file_fills_only_what_the_environment_lacks(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text(
        "# a comment\n\nSEAMJOIN_DB_URL=postgresql://from-file\n"
        "SEAMJOIN_HUBSPOT_TOKEN = 'pat-from-file'\n"
    )
    env = {"SEAMJOIN_DEPLOYMENT": str(tmp_path), "SEAMJOIN_DB_URL": "postgresql://from-env"}
    add_env_file(env)
    assert env["SEAMJOIN_DB_URL"] == "postgresql://from-env"  # the environment wins
    assert env["SEAMJOIN_HUBSPOT_TOKEN"] == "pat-from-file"


def test_the_demo_folder_ignores_its_env_file() -> None:
    assert ".env" in (DEMO / ".gitignore").read_text().split()


@pytest.mark.parametrize("command", ["sync", "status"])  # serve: in a subprocess, below
def test_the_command_without_a_folder_names_the_flag_and_the_variable(
    command: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.delenv("SEAMJOIN_DEPLOYMENT", raising=False)
    assert cli.main([command]) == 2
    assert capsys.readouterr().err == f"seamjoin: {NO_FOLDER}\n"
    assert "--deployment" in NO_FOLDER and "SEAMJOIN_DEPLOYMENT" in NO_FOLDER


def test_the_command_help_says_where_env_lives() -> None:
    out = subprocess.run(
        [sys.executable, "-m", "seamjoin.cli", "--help"],
        check=False,
        capture_output=True,
        text=True,
    ).stdout
    assert ".env" in out and "--deployment" in out and "wins" in out


@pytest.mark.parametrize(
    "command", [["seamjoin.mcp.server"], ["seamjoin.cli", "serve"]], ids=["module", "command"]
)
def test_the_server_without_a_folder_does_not_start(command: list[str]) -> None:
    # In a subprocess: run in-process under capsys, it broke test_mcp_stdio after it (measured).
    env = {k: v for k, v in os.environ.items() if k != "SEAMJOIN_DEPLOYMENT"}
    out = subprocess.run(
        [sys.executable, "-m", *command],
        check=False,
        env=env,
        capture_output=True,
        text=True,
        stdin=subprocess.DEVNULL,
        timeout=30,
    )
    assert out.returncode == 2 and out.stderr == f"seamjoin: {NO_FOLDER}\n"


def env_file(tmp_path: Path, text: str, **env: str) -> dict[str, str]:
    (tmp_path / ".env").write_text(text)
    out = {"SEAMJOIN_DEPLOYMENT": str(tmp_path), **env}
    add_env_file(out)
    return out


def test_env_file_takes_export_lines(tmp_path: Path) -> None:
    assert env_file(tmp_path, "export SEAMJOIN_DB_URL=postgresql://x\n")["SEAMJOIN_DB_URL"] == (
        "postgresql://x"
    )


def test_env_file_drops_a_comment_after_an_unquoted_value(tmp_path: Path) -> None:
    got = env_file(tmp_path, "A=one # a note\nB='two # kept' # a note\nC=th#ree\n")
    assert (got["A"], got["B"], got["C"]) == ("one", "two # kept", "th#ree")


def test_env_file_names_the_number_of_a_bad_line(tmp_path: Path) -> None:
    with pytest.raises(ConfigError) as e:
        env_file(tmp_path, "A=one\n\nnot a setting pat-secret\n")
    assert str(e.value) == f"{tmp_path / '.env'} line 3: not NAME=value"


@pytest.mark.parametrize("empty", ["", "  "])
def test_env_file_fills_a_variable_set_empty(tmp_path: Path, empty: str) -> None:
    assert env_file(tmp_path, "A=from-file\n", A=empty)["A"] == "from-file"


def test_config_keeps_only_variables_the_deployment_names() -> None:
    config = load({**BASE, "SEAMJOIN_HUBSPOT_TOKEN": "t", "OTHER_SECRET": "x", "HOME": "/h"})
    assert set(config.env) == {"SEAMJOIN_DB_URL", "SEAMJOIN_DEPLOYMENT", "SEAMJOIN_HUBSPOT_TOKEN"}


def crm_token_folder(tmp_path: Path) -> Path:
    text = (DEMO / "seamjoin.toml").read_text()
    (tmp_path / "seamjoin.toml").write_text(text.replace('"SEAMJOIN_HUBSPOT_TOKEN"', '"CRM_TOKEN"'))
    return tmp_path


def test_config_keeps_the_variable_the_toml_names(tmp_path: Path) -> None:
    env = {**BASE, "SEAMJOIN_DEPLOYMENT": str(crm_token_folder(tmp_path)), "CRM_TOKEN": "t"}
    assert "CRM_TOKEN" in load({**env, "OTHER_SECRET": "x"}).env
    assert "OTHER_SECRET" not in load({**env, "OTHER_SECRET": "x"}).env
    assert named({"a": {"token_env": "X", "b": {"key_env": "Y", "c": "text"}}}) == {"X", "Y"}


def hub_config(token_env: object = "SEAMJOIN_HUBSPOT_TOKEN", **env: str) -> Config:
    config = load({**BASE, **env})
    section = dict(config.settings["hubspot"])
    if token_env is None:
        del section["token_env"]
    else:
        section["token_env"] = token_env
    return replace(config, settings={"hubspot": section})


@pytest.mark.parametrize("value", [None, "", "   "])
def test_a_missing_token_names_its_variable(value: str | None) -> None:
    env = {} if value is None else {"SEAMJOIN_HUBSPOT_TOKEN": value}
    with pytest.raises(ConfigError, match=r"^missing setting: SEAMJOIN_HUBSPOT_TOKEN$"):
        HubSpot(hub_config(**env))
    with pytest.raises(ConfigError, match=r"^missing setting: SEAMJOIN_HUBSPOT_TOKEN$"):
        hubspot.check(hub_config(**env))


@pytest.mark.parametrize("token_env", [None, "", "  ", 7])
def test_token_env_must_name_a_variable(token_env: object) -> None:
    with pytest.raises(ConfigError, match=r"\[hubspot\] needs token_env"):
        HubSpot(hub_config(token_env, SEAMJOIN_HUBSPOT_TOKEN="t"))


def test_the_token_is_read_from_the_variable_named_in_the_toml(tmp_path: Path) -> None:
    env = {**BASE, "SEAMJOIN_DEPLOYMENT": str(crm_token_folder(tmp_path)), "CRM_TOKEN": " pat-x "}
    assert HubSpot(load(env)).http.headers["Authorization"] == "Bearer pat-x"


def test_the_base_url_is_stripped_and_defaults_to_hubspot() -> None:
    assert HubSpot(hub_config(SEAMJOIN_HUBSPOT_TOKEN="t")).base == HUBSPOT_API
    base = HubSpot(
        hub_config(SEAMJOIN_HUBSPOT_TOKEN="t", SEAMJOIN_HUBSPOT_BASE_URL=" http://h:9/ ")
    )
    assert base.base == "http://h:9"


def test_the_command_refuses_a_second_sync_with_exit_3(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from seamjoin import sync

    def refused() -> int:
        raise sync.SyncAlreadyRunning("another sync is running; this one did not start")

    monkeypatch.setenv("SEAMJOIN_DEPLOYMENT", str(hubspot_only()))
    monkeypatch.setattr(sync, "main", refused)
    assert cli.main(["sync"]) == 3
    assert capsys.readouterr().err == "seamjoin: another sync is running; this one did not start\n"


@pytest.mark.parametrize("command", ["sync", "status"])
def test_the_command_says_when_the_database_cannot_be_reached(
    command: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("SEAMJOIN_DEPLOYMENT", str(hubspot_only()))
    monkeypatch.setenv("SEAMJOIN_DB_URL", "postgresql://nobody@127.0.0.1:1/x")
    monkeypatch.setenv("SEAMJOIN_HUBSPOT_TOKEN", "t")
    assert cli.main([command]) == 1
    assert capsys.readouterr().err == (
        "seamjoin: the database cannot be reached (OperationalError)\n"
    )


@pytest.mark.parametrize("value", ["0", "8761", '"24"', "1.5", "true"])
def test_stale_after_hours_is_a_whole_number_of_hours(tmp_path: Path, value: str) -> None:
    (tmp_path / "seamjoin.toml").write_text(f'timezone = "UTC"\nstale_after_hours = {value}\n')
    with pytest.raises(ConfigError, match="must be a whole number of hours"):
        read_settings(tmp_path)


def test_stale_after_hours_in_a_table_is_refused_not_ignored(tmp_path: Path) -> None:
    toml = 'timezone = "UTC"\n[hubspot]\ntoken_env = "T"\nstale_after_hours = 24\n'
    (tmp_path / "seamjoin.toml").write_text(toml)
    with pytest.raises(ConfigError, match=r"before the first \[table\]"):
        read_settings(tmp_path)


@pytest.mark.parametrize(
    "name",
    [".env", "seamjoin.toml", "translate/visits.sql"]
    + [f"questions/stale_deals{suffix}" for suffix in (".sql", ".toml")],
)
def test_a_file_not_in_utf_8_is_named_in_one_line(
    name: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    folder = tmp_path / "folder"
    shutil.copytree(DEMO, folder, ignore=shutil.ignore_patterns(".env"))
    (folder / name).write_bytes("# звіт".encode("cp1251"))
    monkeypatch.setenv("SEAMJOIN_DEPLOYMENT", str(folder))
    monkeypatch.setenv("SEAMJOIN_MCP_DB_URL", "postgresql://nobody@127.0.0.1:1/x")
    with pytest.raises(SystemExit) as stopped:
        cli.main(["serve"])
    assert stopped.value.code == 2
    assert (
        capsys.readouterr().err
        == f"seamjoin: {folder / name} is not UTF-8 text: save it as UTF-8\n"
    )
