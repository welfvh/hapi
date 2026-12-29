import asyncio, hashlib, os, subprocess, tempfile
import numpy as np
from faster_whisper import WhisperModel
from starlette.applications import Starlette
from starlette.responses import JSONResponse
from starlette.routing import Route

MODEL_NAME = os.environ.get("WHISPER_MODEL", "small")
model = WhisperModel(MODEL_NAME, device="cpu", compute_type="int8", cpu_threads=6)

def _decode_pcm16k(data: bytes, suffix: str) -> np.ndarray:
    with tempfile.NamedTemporaryFile(suffix=suffix, delete=False) as tmp:
        tmp.write(data)
        tmp_path = tmp.name
    try:
        proc = subprocess.run(
            ["/usr/bin/ffmpeg", "-nostdin", "-threads", "1", "-hide_banner", "-loglevel", "error", "-i", tmp_path, "-f", "s16le", "-acodec", "pcm_s16le", "-ac", "1", "-ar", "16000", "pipe:1"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=True, timeout=30,
        )
        return np.frombuffer(proc.stdout, dtype=np.int16).astype(np.float32) / 32768.0
    finally:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass

def _run_transcribe(data: bytes, suffix: str, lang: str | None) -> tuple[str, str]:
    audio = _decode_pcm16k(data, suffix)
    if audio.size < 800:
        return "", lang or "en"
    segments, info = model.transcribe(
        audio,
        language=lang if lang else None,
        vad_filter=True,
        beam_size=1,
    )
    text = " ".join(seg.text.strip() for seg in segments if seg.text.strip()).strip()
    return text, info.language

async def health(request):
    return JSONResponse({"ok": True, "model": MODEL_NAME})

# One inference at a time bounds decoder memory. Repeated uploads after a
# transport timeout share the original work, never its audio on disk.
inference = asyncio.Lock()
pending = {}
recent = {}


async def transcribe_once(key, data, suffix, lang):
    try:
        async with inference:
            result = await asyncio.to_thread(_run_transcribe, data, suffix, lang)
        if result[0]:
            recent[key] = result
            asyncio.get_running_loop().call_later(120, recent.pop, key, None)
        return result
    finally:
        pending.pop(key, None)


async def transcriptions(request):
    form = await request.form()
    upload = form.get("file")
    if upload is None:
        return JSONResponse({"error": "missing file"}, status_code=400)
    raw_lang = (form.get("language") or "").strip()
    lang = raw_lang.split("-")[0].lower() if raw_lang else None
    suffix = os.path.splitext(getattr(upload, "filename", "") or "audio.m4a")[1] or ".m4a"
    try:
        data = await upload.read()
    finally:
        await upload.close()
    key = hashlib.sha256(data).digest(), lang
    if key in recent:
        text, detected = recent[key]
        return JSONResponse({"text": text, "language": detected})
    # Never queue stale previews behind final recordings.
    if key not in pending:
        if len(pending) >= 4 or (pending and (upload.filename or "").startswith("live-chunk-")):
            return JSONResponse({"error": "transcriber busy"}, status_code=503)
        pending[key] = asyncio.create_task(transcribe_once(key, data, suffix, lang))
    try:
        text, detected = await asyncio.shield(pending[key])
        return JSONResponse({"text": text, "language": detected})
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=500)

app = Starlette(routes=[
    Route("/health", health, methods=["GET"]),
    Route("/v1/audio/transcriptions", transcriptions, methods=["POST"]),
])
