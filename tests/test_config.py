import pytest

from seamjoin.config import ConfigError, load


def test_reads_db_url() -> None:
    assert load({"SEAMJOIN_DB_URL": " postgresql://x/y "}).db_url == "postgresql://x/y"


@pytest.mark.parametrize("env", [{}, {"SEAMJOIN_DB_URL": ""}, {"SEAMJOIN_DB_URL": "   "}])
def test_missing_db_url_is_named(env: dict[str, str]) -> None:
    with pytest.raises(ConfigError, match=r"^missing setting: SEAMJOIN_DB_URL$"):
        load(env)
