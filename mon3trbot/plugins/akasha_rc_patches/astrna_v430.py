"""Bind the installed AstrNa modules to AstrBot 4.30.3's native runtime."""

from contextvars import ContextVar
from functools import wraps
from importlib import import_module


_installation = None
_MISSING = object()


async def _quote_text(media, event, settings):
    quote = next(
        (part for part in event.message_obj.message if isinstance(part, media.Reply)),
        None,
    )
    if quote is None:
        return ""
    try:
        text = await media.extract_quoted_message_text(event, quote, settings=settings)
    except Exception:
        text = ""
    return text or quote.message_str or ""


class _QuoteCaptionProvider:
    """Override the prompt on this lookup without modifying the shared provider."""

    def __init__(self, provider, prompt, base_prompt):
        self._provider = provider
        self._prompt = prompt
        self._base_prompt = base_prompt

    @property
    def __class__(self):
        # append_quoted_content validates the result with isinstance(Provider).
        return type(self._provider)

    async def text_chat(self, prompt, **kwargs):
        if prompt.startswith(self._base_prompt):
            prompt = self._prompt + prompt[len(self._base_prompt):]
        return await self._provider.text_chat(prompt=prompt, **kwargs)

    def __getattr__(self, name):
        return getattr(self._provider, name)


class _QuoteCaptionContext:
    def __init__(self, context, prompt, base_prompt):
        self._context = context
        self._prompt = prompt
        self._base_prompt = base_prompt

    def _wrap(self, provider):
        return (
            _QuoteCaptionProvider(provider, self._prompt, self._base_prompt)
            if provider is not None
            else None
        )

    def get_provider_by_id(self, provider_id):
        return self._wrap(self._context.get_provider_by_id(provider_id))

    async def get_using_provider_async(self, umo):
        return self._wrap(await self._context.get_using_provider_async(umo))

    def __getattr__(self, name):
        return getattr(self._context, name)


def install_astrna_v430(instance):
    """Return a synchronous restore callback for an initialized AstrNa instance."""
    global _installation

    from astrbot import __version__

    runtime = getattr(instance, "runtime", None)
    caption = getattr(runtime, "image_caption", None)
    history = getattr(runtime, "reply_target_history", None)
    if __version__ != "4.30.3" or caption is None or history is None or runtime._closed:
        return None

    from astrbot.core import agent_media as media
    from astrbot.core.astr_agent_runtime import session

    if _installation is not None:
        previous, restore_previous = _installation
        if previous is instance:
            return restore_previous
        restore_previous()

    caption_helpers = import_module(type(caption).__module__)
    history_helpers = import_module(type(history).__module__)
    native_hooks = callable(getattr(history, "optimize_append_quoted", None))
    base_quote_prompt = caption_helpers.QUOTE_IMAGE_CAPTION_PROMPT
    original_caption = media.caption_request_images
    original_quote = media.append_quoted_content
    original_finish = session.NativeAgentSession._finish_turn
    original_save = session.save_agent_history
    original_optimize = history.optimize_messages_for_history if native_hooks else None
    previous_optimize = vars(history).get("optimize_messages_for_history", _MISSING)
    history_event = ContextVar("akasha_astrna_history_event", default=None)
    active = True

    def enabled(key):
        return active and not runtime._closed and runtime.config.get(key, False)

    @wraps(original_caption, updated=())
    async def caption_request_images(
        event, req, cfg, plugin_context, image_caption_provider, montage_refs=None
    ):
        if enabled("optimize_image_caption") and req.image_urls:
            prompt = cfg.get("image_caption_prompt", "Please describe the image.")
            contextual_prompt = caption_helpers.build_image_caption_prompt(
                prompt,
                user_prompt=req.prompt,
                quoted_text=await _quote_text(
                    media, event, media.get_quoted_message_settings(cfg)
                ),
            )
            if contextual_prompt != prompt:
                cfg = {**cfg, "image_caption_prompt": contextual_prompt}
        # The Core function still calls agent_media._request_img_caption.
        return await original_caption(
            event, req, cfg, plugin_context, image_caption_provider,
            montage_refs=montage_refs,
        )

    @wraps(original_quote, updated=())
    async def append_quoted_content(
        event,
        req,
        img_cap_prov_id,
        plugin_context,
        quoted_message_settings=media.DEFAULT_QUOTED_MESSAGE_SETTINGS,
        main_provider_supports_image=False,
        skip_quote_image_caption=False,
        image_ref=None,
        image_is_montage=False,
    ):
        if (
            enabled("optimize_image_caption")
            and image_ref
            and img_cap_prov_id
            and not main_provider_supports_image
            and not skip_quote_image_caption
        ):
            prompt = caption_helpers.build_image_caption_prompt(
                base_quote_prompt,
                user_prompt=req.prompt,
                quoted_text=await _quote_text(media, event, quoted_message_settings),
            )
            if prompt != base_quote_prompt:
                plugin_context = _QuoteCaptionContext(
                    plugin_context, prompt, base_quote_prompt
                )
        args = (event, req, img_cap_prov_id, plugin_context)
        kwargs = {
            "quoted_message_settings": quoted_message_settings,
            "main_provider_supports_image": main_provider_supports_image,
            "skip_quote_image_caption": skip_quote_image_caption,
            "image_ref": image_ref,
            "image_is_montage": image_is_montage,
        }
        if active and not runtime._closed:
            # This runs before AstrNa's LLM request hook refreshes the flag.
            semantic_enabled = enabled("optimize_reply_target_history")
            history.set_semantic_enabled(semantic_enabled)
            if semantic_enabled:
                return await history.optimize_quote_message(original_quote, args, kwargs)
        return await original_quote(*args, **kwargs)

    @wraps(original_finish, updated=())
    async def finish_turn(self, turn, result, status):
        if not active or runtime._closed or not self.is_main:
            return await original_finish(self, turn, result, status)
        token = history_event.set(turn.input.event)
        try:
            return await original_finish(self, turn, result, status)
        finally:
            history_event.reset(token)

    @wraps(original_save, updated=())
    async def save_agent_history(**kwargs):
        event = history_event.get()
        if not active or runtime._closed or event is None:
            return await original_save(**kwargs)
        messages = [
            history_helpers.strip_markers_from_message(message)
            for message in kwargs["all_messages"]
        ]
        saved = await original_save(**{**kwargs, "all_messages": messages})
        if saved and enabled("optimize_reply_target_history"):
            # A tool-only or empty turn must not index the previous turn's reply.
            current_turn = []
            for message in reversed(messages):
                if message.role == "user":
                    break
                current_turn.append(message)
            current_turn.reverse()
            index = history_helpers.find_last_persistable_assistant_message_index(
                current_turn
            )
            metadata = history_helpers.build_reply_target_metadata(event)
            if index is not None and metadata:
                await history.remember_reply_target(
                    event, kwargs["req"], current_turn[index], metadata
                )
        return saved

    async def optimize_messages_for_history(event, req, all_messages):
        if active and history_event.get() is not None:
            # AstrNa 1.8 applies marker cleanup and indexes the reply before
            # save_agent_history commits. Keep its cleanup and index after commit.
            return await original_optimize(None, None, all_messages)
        return await original_optimize(event, req, all_messages)

    patches = [
        (session.NativeAgentSession, "_finish_turn", original_finish, finish_turn),
        (session, "save_agent_history", original_save, save_agent_history),
    ]
    if native_hooks:
        astrna_package = history_helpers.__package__.rsplit(".", 1)[0]
        chain = import_module(f"{astrna_package}.utils.patching")
        chain.mark_wrapper_active(save_agent_history, original_save)
        history.optimize_messages_for_history = optimize_messages_for_history
    else:
        patches.extend((
            (media, "caption_request_images", original_caption, caption_request_images),
            (media, "append_quoted_content", original_quote, append_quoted_content),
        ))

    def restore():
        nonlocal active
        global _installation
        active = False
        if native_hooks:
            chain.mark_wrapper_inactive(save_agent_history)
            if vars(history).get("optimize_messages_for_history") is optimize_messages_for_history:
                if previous_optimize is _MISSING:
                    del history.optimize_messages_for_history
                else:
                    history.optimize_messages_for_history = previous_optimize
        for owner, name, original, wrapper in reversed(patches):
            if getattr(owner, name) is wrapper:
                if native_hooks and name == "save_agent_history":
                    original = chain.unwrap_inactive_wrapper(original)
                setattr(owner, name, original)
        if _installation is not None and _installation[1] is restore:
            _installation = None

    for owner, name, _, wrapper in patches:
        setattr(owner, name, wrapper)
    _installation = (instance, restore)
    return restore
