"""Let Private Companion migrate old keys before AstrBot prunes its schema."""

import logging
from functools import wraps
from pathlib import Path


PLUGIN_NAME = "astrbot_plugin_private_companion"
logger = logging.getLogger(__name__)


def install_private_config_migration(app_root):
    from astrbot.core.config.astrbot_config import AstrBotConfig

    original = AstrBotConfig.check_config_integrity
    if getattr(original, "_mon3tr_private_config_migration", False):
        return
    data = Path(app_root) / "data"
    config = (data / "config" / f"{PLUGIN_NAME}_config.json").resolve()
    plugin = data / "plugins" / PLUGIN_NAME
    migration_module = plugin / "config_migration.py"
    schema_path = plugin / "_conf_schema.json"

    @wraps(original)
    def check(self, refer_conf, conf, path="", schema=None):
        migrated = False
        if (not path and schema and any(key not in refer_conf for key in conf)
                and Path(self.config_path).name == config.name
                and Path(self.config_path).resolve() == config and migration_module.is_file()):
            from data.plugins.astrbot_plugin_private_companion.config_migration import (
                migrate_flat_config_into_schema_groups,
            )

            migrated = bool(migrate_flat_config_into_schema_groups(
                conf, schema_path=schema_path, logger=logger, save=False,
            ))
        normalized = original(self, refer_conf, conf, path, schema)
        return migrated or normalized

    check._mon3tr_private_config_migration = True
    AstrBotConfig.check_config_integrity = check
