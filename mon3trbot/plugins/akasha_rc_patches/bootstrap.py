"""Mon3trBot's normal AstrBot entry point."""

import sys
from pathlib import Path

import truststore

from favour_v430 import install_favour_v430
from private_companion_v430 import install_private_companion_v430
from private_config_migration import install_private_config_migration
from runtime_overlays import install_runtime_overlays


def main():
    app_root = Path(__file__).resolve().parents[3]
    sys.path.insert(0, str(app_root))
    truststore.inject_into_ssl()
    install_runtime_overlays()
    install_private_companion_v430()
    install_favour_v430()
    install_private_config_migration(app_root)

    from astrbot.cli.__main__ import cli

    cli()


if __name__ == "__main__":
    main()
