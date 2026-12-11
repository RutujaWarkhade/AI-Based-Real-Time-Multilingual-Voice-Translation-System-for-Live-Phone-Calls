"""Pluggable translation layer with several fallbacks."""
import asyncio, os, json, urllib.parse, urllib.request
from functools import lru_cache
from dotenv import load_dotenv

load_dotenv()

LANGUAGES = {
    "en": {"name": "English", "locale": "en-IN"},
    "hi": {"name": "हिन्दी (Hindi)", "locale": "hi-IN"},
    "mr": {"name": "मराठी (Marathi)", "locale": "mr-IN"},
}

MYMEMORY_CODES = {"en": "en-GB", "hi": "hi-IN", "mr": "mr-IN"}
MYMEMORY_EMAIL = os.getenv("MYMEMORY_EMAIL")  # optional, raises daily limit to 50k chars
AZURE_KEY = os.getenv("AZURE_TRANSLATOR_KEY", "").strip()
AZURE_REGION = os.getenv("AZURE_TRANSLATOR_REGION", "").strip()  # e.g. centralindia
_sem = asyncio.Semaphore(2)

print("Azure translator:", "configured" if AZURE_KEY else "NOT configured (no key)")


def _azure(text, src, tgt):
    if not AZURE_KEY:
        raise RuntimeError("Azure key not set")
    url = ("https://api.cognitive.microsofttranslator.com/translate?"
           + urllib.parse.urlencode({"api-version": "3.0", "from": src, "to": tgt}))
    headers = {"Ocp-Apim-Subscription-Key": AZURE_KEY, "Content-Type": "application/json"}
    if AZURE_REGION:
        headers["Ocp-Apim-Subscription-Region"] = AZURE_REGION
    req = urllib.request.Request(url, data=json.dumps([{"Text": text}]).encode("utf-8"), headers=headers)
    with urllib.request.urlopen(req, timeout=8) as r:
        data = json.loads(r.read().decode("utf-8"))
    return data[0]["translations"][0]["text"]


def _google_gtx(text, src, tgt):
    url = "https://translate.googleapis.com/translate_a/single?" + urllib.parse.urlencode(
        {"client": "gtx", "sl": src, "tl": tgt, "dt": "t", "q": text})
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=8) as r:
        data = json.loads(r.read().decode("utf-8"))
    return "".join(p[0] for p in data[0] if p[0])


def _google_deep(text, src, tgt):
    from deep_translator import GoogleTranslator
    return GoogleTranslator(source=src, target=tgt).translate(text)


def _mymemory(text, src, tgt):
    from deep_translator import MyMemoryTranslator
    kw = {"email": MYMEMORY_EMAIL} if MYMEMORY_EMAIL else {}
    return MyMemoryTranslator(source=MYMEMORY_CODES[src], target=MYMEMORY_CODES[tgt], **kw).translate(text)


@lru_cache(maxsize=2048)
def _translate_sync(text: str, src: str, tgt: str) -> str:
    errors = []
    for fn in (_azure, _google_gtx, _google_deep, _mymemory):
        try:
            out = fn(text, src, tgt)
            if out and out.strip():
                return out
        except Exception as e:
            errors.append(f"{fn.__name__}: {str(e)[:80]}")
            print("translator failed ->", errors[-1])
    raise RuntimeError("; ".join(errors))


async def translate(text: str, src: str, tgt: str) -> str:
    if not text.strip() or src == tgt:
        return text
    async with _sem:
        try:
            return await asyncio.to_thread(_translate_sync, text, src, tgt)
        except Exception as e:
            print("ALL translators failed:", str(e)[:200])
            return ""
