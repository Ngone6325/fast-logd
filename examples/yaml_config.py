"""Optional YAML configuration example (`pip install fast-logd[yaml]`)."""

from __future__ import annotations

import logging
from pathlib import Path

import fast_logd


def main() -> None:
    cfg_path = Path(__file__).with_name("logging.yaml")
    fast_logd.configure_from_yaml(cfg_path)

    logger = logging.getLogger("demo.yaml")
    logger.info("configured from %s", cfg_path.name)
    fast_logd.close()


if __name__ == "__main__":
    main()
