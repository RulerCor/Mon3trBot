"""Keep Humanizer's console reads independent of remote model discovery."""

from functools import wraps

PLUGIN_NAME = 'astrbot_plugin_wanna_be_human'
ROUTES = {
    f'/{PLUGIN_NAME}/config': 'get_config',
    f'/{PLUGIN_NAME}/models': 'list_models',
}


class ConsolePluginView:
    def __init__(self, plugin):
        self.plugin = plugin

    def __getattr__(self, name):
        return getattr(self.plugin, name)

    def web_model_cache(self):
        # Seed the read-only console's model collector with the locally loaded models.
        # The live plugin's cache remains the source for its own model resolution.
        cache = {}
        for provider in self.plugin.context.get_all_providers():
            try:
                meta = provider.meta()
            except Exception:
                continue  # The upstream collector also skips invalid provider metadata.
            cache[meta.id] = [meta.model] if meta.model else []
        return cache


def install_console_model_view(context):
    routes = context.registered_web_apis
    replacements = {}
    for index, entry in enumerate(routes):
        path, handler, methods, description = entry
        attr = ROUTES.get(path)
        if not attr or 'GET' not in methods or getattr(handler, '_mon3tr_console_model_view', False):
            continue
        api = getattr(handler, '__self__', None)
        if api is None or handler.__name__ != attr or not hasattr(api, 'plugin'):
            continue
        view = type(api)(ConsolePluginView(api.plugin))
        replacement = console_handler(handler, getattr(view, attr))
        routes[index] = (path, replacement, methods, description)
        replacements[replacement] = entry
    if not replacements:
        return None

    def restore():
        for index, (_, handler, _, _) in enumerate(routes):
            if handler in replacements:
                routes[index] = replacements[handler]

    return restore


def console_handler(original, read):
    @wraps(original)
    async def handler():
        return await read()

    handler._mon3tr_console_model_view = True
    return handler
