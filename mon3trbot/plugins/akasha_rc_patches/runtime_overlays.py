"""Load version-checked compatibility changes without rewriting installed sources."""

import hashlib
import json
import re
import sys
import warnings
from importlib.machinery import PathFinder, SourceFileLoader
from importlib.util import decode_source
from pathlib import Path


_PATCH_DIR = Path(__file__).resolve().parent
_FINDER_ID = "akasha_rc_patches.runtime_overlays"
_SCHEMA_MODULE = "astrbot.core.star.star_manager"
_HUNK_HEADER = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+\d+(?:,\d+)? @@")


def _sha256(source):
    return hashlib.sha256(source.encode("utf-8")).hexdigest()


def read_bundle():
    manifest = json.loads((_PATCH_DIR / "runtime_overlays.json").read_text(encoding="utf-8"))
    entries = {}
    file_name = None
    for line in (_PATCH_DIR / "runtime_overlays.patch").read_text(encoding="utf-8").splitlines(keepends=True):
        if line.startswith("--- a/"):
            file_name = line[6:].strip()
            entries[file_name] = []
        elif line.startswith("+++ b/"):
            if line[6:].strip() != file_name:
                raise ValueError("Unexpected file in Mon3trBot overlay header")
        elif match := _HUNK_HEADER.match(line):
            start, count = match.groups()
            index = int(start) if count == "0" else int(start) - 1
            entries[file_name].append((index, [], []))
        else:
            _, before, after = entries[file_name][-1]
            if line[0] in " -":
                before.append(line[1:])
            if line[0] in " +":
                after.append(line[1:])
    if set(manifest) != set(entries):
        raise ValueError("Mon3trBot overlay manifest does not match the patch")
    return {name: (manifest[name], hunks) for name, hunks in entries.items()}


def apply_overlay(name, source, entry):
    checksums, hunks = entry
    source_hash = _sha256(source)
    if source_hash == checksums["result"]:
        return source
    if source_hash != checksums["base"]:
        raise ValueError(f"{name} differs from the supported upstream source")
    lines = source.splitlines(keepends=True)
    for position, before, after in reversed(hunks):
        if lines[position : position + len(before)] != before:
            raise ValueError(f"Overlay context changed in {name}:{position + 1}")
        lines[position : position + len(before)] = after
    result = "".join(lines)
    if _sha256(result) != checksums["result"]:
        raise ValueError(f"Overlay output failed verification for {name}")
    return result


class _OverlayLoader(SourceFileLoader):
    def __init__(self, spec, finder, file_name):
        super().__init__(spec.name, spec.origin)
        self.finder = finder
        self.file_name = file_name

    def get_source(self, fullname):
        source = decode_source(self.get_data(self.path))
        return self.finder.transform(self.file_name, source) if self.file_name else source

    def get_code(self, fullname):
        # The installed module's .pyc should continue to describe its on-disk source.
        return self.source_to_code(self.get_source(fullname), self.path)

    def exec_module(self, module):
        super().exec_module(module)
        if module.__name__ == _SCHEMA_MODULE:
            self.finder.wrap_schema_loader(module.PluginManager)


class _OverlayFinder:
    mon3tr_overlay_finder = _FINDER_ID

    def configure(self, entries):
        self.entries = entries
        self.modules = {
            name.removesuffix(".py").replace("/", "."): name
            for name in entries if name.endswith(".py")
        }
        self.aliases = {}
        for module, name in self.modules.items():
            if module.startswith("data.plugins."):
                _, _, plugin, relative = module.split(".", 3)
                # Some plugins add their directory (or plugins/) to sys.path.
                for alias in (relative, f"{plugin}.{relative}"):
                    self.aliases.setdefault(alias, []).append(name)

    def transform(self, name, source):
        try:
            return apply_overlay(name, source, self.entries[name])
        except ValueError as exc:
            warnings.warn(f"Mon3trBot runtime overlay skipped: {exc}", stacklevel=2)
            return source

    def find_spec(self, fullname, path=None, target=None):
        candidates = self.aliases.get(fullname, ())
        if fullname in self.modules:
            candidates = (self.modules[fullname],)
        if not candidates and fullname != _SCHEMA_MODULE:
            return None
        spec = PathFinder.find_spec(fullname, path, target)
        if spec is None or not isinstance(spec.loader, SourceFileLoader):
            return None
        origin = Path(spec.origin).resolve().as_posix().casefold()
        name = next((name for name in candidates if origin.endswith("/" + name.casefold())), None)
        if name is None and fullname != _SCHEMA_MODULE:
            return None
        spec.loader = _OverlayLoader(spec, self, name)
        return spec

    def wrap_schema_loader(self, manager):
        original = manager._load_plugin_config_schema
        if getattr(original, "_mon3tr_overlay_schema", False):
            return

        def load_schema(path):
            path = Path(path)
            name = f"data/plugins/{path.parent.name}/{path.name}"
            if name in self.entries and path.name == "_conf_schema.json":
                source = path.read_text(encoding="utf-8-sig")
                try:
                    return json.loads(self.transform(name, source))
                except json.JSONDecodeError:
                    return original(str(path))
            return original(str(path))

        load_schema._mon3tr_overlay_schema = True
        manager._load_plugin_config_schema = staticmethod(load_schema)


def install_runtime_overlays():
    """Install early from the launcher and refresh the bundle on plugin reload."""
    entries = read_bundle()
    finder = next(
        (item for item in sys.meta_path if getattr(item, "mon3tr_overlay_finder", None) == _FINDER_ID),
        None,
    )
    if finder is None:
        finder = _OverlayFinder()
        finder.configure(entries)
        sys.meta_path.insert(0, finder)
    else:
        finder.configure(entries)
    if module := sys.modules.get(_SCHEMA_MODULE):
        finder.wrap_schema_loader(module.PluginManager)
    return finder
