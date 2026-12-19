import pytest

from seamjoin.config import HUBSPOT_API, Config, ConfigError, load

BASE = {"SEAMJOIN_DB_URL": " postgresql://x/y ", "SEAMJOIN_HUBSPOT_TOKEN": " t "}


def test_reads_required_and_defaults() -> None:
    config = load(BASE)
    assert config.db_url == "postgresql://x/y" and config.hubspot_token == "t"
    assert config.hubspot_base_url == HUBSPOT_API and config.pipelines_dir is None


def test_reads_optional() -> None:
    config = load(
        {
            **BASE,
            "SEAMJOIN_HUBSPOT_BASE_URL": "http://127.0.0.1:9/ ",
            "SEAMJOIN_PIPELINES_DIR": "/p",
        }
    )
    assert config.hubspot_base_url == "http://127.0.0.1:9" and config.pipelines_dir == "/p"


@pytest.mark.parametrize("name", ["SEAMJOIN_DB_URL", "SEAMJOIN_HUBSPOT_TOKEN"])
@pytest.mark.parametrize("value", [None, "", "   "])
def test_missing_setting_is_named(name: str, value: str | None) -> None:
    env = {k: v for k, v in BASE.items() if k != name}
    if value is not None:
        env[name] = value
    with pytest.raises(ConfigError, match=rf"^missing setting: {name}$"):
        load(env)


def test_repr_hides_the_secrets() -> None:
    c = Config("postgresql://u:db-secret@h/d", "pat-secret")
    assert "secret" not in repr(c)
