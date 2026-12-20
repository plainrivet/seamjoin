"""The demo deployment folder (examples/demo) and a Config for it, as tests build one."""

from pathlib import Path

from seamjoin.config import Config, load

DEMO = Path(__file__).parent.parent / "examples" / "demo"


def demo_config(
    db_url: str, token: str, base: str, pipelines_dir: str, deployment: Path = DEMO
) -> Config:
    return load(
        {
            "SEAMJOIN_DEPLOYMENT": str(deployment),
            "SEAMJOIN_DB_URL": db_url,
            "SEAMJOIN_HUBSPOT_TOKEN": token,
            "SEAMJOIN_HUBSPOT_BASE_URL": base,
            "SEAMJOIN_PIPELINES_DIR": pipelines_dir,
        }
    )
