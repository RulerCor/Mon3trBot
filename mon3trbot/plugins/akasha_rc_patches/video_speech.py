"""Optional local speech recognition for short public video audio."""

from functools import lru_cache
from importlib.util import find_spec
from io import BytesIO
from pathlib import Path
from threading import Lock

from astrbot.core.utils.astrbot_path import get_astrbot_plugin_data_path

MAX_SECONDS = 60
MAX_AUDIO_BYTES = 1_500_000
_MODEL_FILES = ('config.json', 'tokenizer.json', 'vocabulary.txt', 'model.bin')
_BUSY = Lock()


def model_dir():
    return Path(get_astrbot_plugin_data_path()) / 'akasha_rc_patches' / 'video-asr-base'


def available():
    path = model_dir()
    return all((path / name).is_file() for name in _MODEL_FILES) and find_spec('faster_whisper') is not None


@lru_cache(maxsize=1)
def _model():
    from faster_whisper import WhisperModel

    return WhisperModel(str(model_dir()), device='cpu', compute_type='int8', cpu_threads=4, local_files_only=True)


def transcribe(fetch_audio):
    """Run at most one local inference at once, without a disk audio file or a work queue."""
    if not _BUSY.acquire(blocking=False):
        return []
    try:
        audio = fetch_audio()
        if not audio:
            return []
        segments, info = _model().transcribe(BytesIO(audio), beam_size=2, temperature=0.0,
                                             vad_filter=True, condition_on_previous_text=False)
        if info.duration_after_vad < 1:
            return []  # A transient sound can otherwise turn into a long invented line.
        return [(part.start, part.text) for part in segments if part.start < MAX_SECONDS
                and part.no_speech_prob <= .6 and part.avg_logprob >= -1 and part.compression_ratio <= 2.4]
    finally:
        _BUSY.release()
