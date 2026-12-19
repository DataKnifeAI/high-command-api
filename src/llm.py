"""OpenRouter (OpenAI-compatible) command path for High Command chat."""

import json
import logging
import threading
import time
from typing import Any, Optional
from urllib.parse import urlparse

import httpx
from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

from src.config import Config

logger = logging.getLogger(__name__)

router = APIRouter(tags=["LLM"])

SYSTEM_PROMPT = """You are a Super Earth High Command tactical officer for Helldivers 2.
Use community lingo: Bots = Automaton, Bugs = Terminid, Squid = Illuminate.
Prefer analytics tools (get_war_summary, get_planet_analytics, get_war_analytics,
get_mission_analytics) when they answer the question; otherwise use raw status tools.
Format Markdown. Use pipe tables for tabular data.
If the user asks not to use tools, answer without calling tools."""

MAX_TOOL_ROUNDS = 4
HISTORY_CAP = 10
ALLOWED_HISTORY_ROLES = frozenset({"user", "assistant"})
RATE_WINDOW_SECONDS = 60
DAY_SECONDS = 86400
MAX_TRACKED_IPS = 4096
MAX_COMPLETION_TOKENS = 1024

_rate_hits: dict[str, list[float]] = {}
_global_hits: list[float] = []
_daily_hits: list[float] = []
_rate_lock = threading.Lock()


class CommandRequest(BaseModel):
    prompt: str = Field(..., min_length=1, max_length=4000)
    history: Optional[list[dict[str, Any]]] = None


class CommandResponse(BaseModel):
    response: str
    model: str


def reset_rate_limiter() -> None:
    with _rate_lock:
        _rate_hits.clear()
        _global_hits.clear()
        _daily_hits.clear()


def _allowed_origins() -> set[str]:
    raw = getattr(Config, "COMMAND_ALLOWED_ORIGINS", "") or ""
    return {part.strip() for part in raw.split(",") if part.strip()}


def _request_origin(request: Request) -> str:
    origin = (request.headers.get("origin") or "").strip()
    if origin:
        return origin
    referer = (request.headers.get("referer") or "").strip()
    if not referer:
        return ""
    parsed = urlparse(referer)
    if parsed.scheme and parsed.netloc:
        return f"{parsed.scheme}://{parsed.netloc}"
    return ""


def _enforce_origin(request: Request) -> None:
    allowed = _allowed_origins()
    origin = _request_origin(request)
    if origin not in allowed:
        raise HTTPException(status_code=403, detail="Origin not allowed for /api/command")


def _llm_api_key() -> str:
    return (Config.OPENROUTER_API_KEY or "").strip()


def _client_ip(request: Request) -> str:
    if request.client and request.client.host:
        return request.client.host
    return "unknown"


def _rate_exceeded(retry_after: str) -> HTTPException:
    return HTTPException(
        status_code=429,
        detail="Rate limit exceeded for /api/command",
        headers={"Retry-After": retry_after},
    )


def _prune_rate_hits(now: float, keep_ip: str) -> None:
    stale = [
        key
        for key, hits in _rate_hits.items()
        if key != keep_ip and (not hits or now - hits[-1] >= RATE_WINDOW_SECONDS)
    ]
    for key in stale:
        _rate_hits.pop(key, None)
    overflow = len(_rate_hits) - MAX_TRACKED_IPS
    if overflow <= 0:
        return
    oldest = sorted(
        _rate_hits.items(),
        key=lambda item: item[1][-1] if item[1] else 0,
    )
    for key, _ in oldest[:overflow]:
        if key != keep_ip:
            _rate_hits.pop(key, None)


def _enforce_rate_limit(ip: str) -> None:
    per_ip = int(getattr(Config, "COMMAND_RATE_LIMIT", 8) or 8)
    global_limit = int(getattr(Config, "COMMAND_GLOBAL_RATE_LIMIT", 40) or 40)
    daily = int(getattr(Config, "COMMAND_DAILY_BUDGET", 400) or 400)
    now = time.monotonic()
    wall = time.time()
    with _rate_lock:
        recent_daily = [t for t in _daily_hits if wall - t < DAY_SECONDS]
        if len(recent_daily) >= daily:
            raise _rate_exceeded("3600")
        recent_global = [t for t in _global_hits if now - t < RATE_WINDOW_SECONDS]
        if len(recent_global) >= global_limit:
            raise _rate_exceeded("60")
        recent = [t for t in _rate_hits.get(ip, []) if now - t < RATE_WINDOW_SECONDS]
        if len(recent) >= per_ip:
            raise _rate_exceeded("60")
        recent.append(now)
        _rate_hits[ip] = recent
        recent_global.append(now)
        _global_hits[:] = recent_global
        recent_daily.append(wall)
        _daily_hits[:] = recent_daily
        _prune_rate_hits(now, ip)


def _sanitize_history(history: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    if not history:
        return []
    cleaned: list[dict[str, Any]] = []
    for item in history[-HISTORY_CAP:]:
        if not isinstance(item, dict):
            continue
        role = item.get("role")
        content = item.get("content")
        if role not in ALLOWED_HISTORY_ROLES or not isinstance(content, str):
            continue
        cleaned.append({"role": role, "content": content[:4000]})
    return cleaned


@router.post("/api/command", response_model=CommandResponse)
async def execute_command(body: CommandRequest, request: Request) -> CommandResponse:
    api_key = _llm_api_key()
    if not api_key:
        raise HTTPException(status_code=503, detail="Command path is not configured")
    _enforce_origin(request)
    _enforce_rate_limit(_client_ip(request))

    messages: list[dict[str, Any]] = [{"role": "system", "content": SYSTEM_PROMPT}]
    messages.extend(_sanitize_history(body.history))
    messages.append({"role": "user", "content": body.prompt})

    try:
        text, model = await _run_tool_loop(api_key, messages)
    except httpx.HTTPError as exc:
        logger.error("LLM upstream error: %s", exc)
        raise HTTPException(status_code=502, detail="Upstream LLM error") from exc

    return CommandResponse(response=text, model=model)


RETRYABLE_UPSTREAM = frozenset({404, 408, 429, 500, 502, 503, 504})


def _primary_model() -> str:
    return (Config.HIGH_COMMAND_MODEL or "").strip()


def _fallback_model() -> str:
    primary = _primary_model()
    fallback = (getattr(Config, "HIGH_COMMAND_FALLBACK_MODEL", "") or "").strip()
    if fallback and fallback != primary:
        return fallback
    return ""


async def _run_tool_loop(api_key: str, messages: list[dict[str, Any]]) -> tuple[str, str]:
    tools = await _list_mcp_tools()
    openai_tools = [_mcp_tool_to_openai(t) for t in tools]
    last_text = ""
    pending_tools = False
    used = _primary_model()
    fallback = _fallback_model()

    async with httpx.AsyncClient(timeout=60.0) as client:
        for _ in range(MAX_TOOL_ROUNDS):
            data, used = await _chat_completions(
                client,
                api_key,
                messages,
                openai_tools,
                used,
                allow_fallback=bool(fallback) and used != fallback,
            )
            choice = (data.get("choices") or [{}])[0]
            message = choice.get("message") or {}
            content = message.get("content")
            if isinstance(content, str) and content:
                last_text = content
            tool_calls = message.get("tool_calls") or []
            if not tool_calls:
                pending_tools = False
                break
            pending_tools = True
            messages.append(
                {
                    "role": "assistant",
                    "content": content if isinstance(content, str) else "",
                    "tool_calls": tool_calls,
                }
            )
            for call in tool_calls:
                call_id = call.get("id")
                fn = call.get("function") or {}
                name = fn.get("name") or ""
                if not call_id or not name:
                    continue
                raw_args = fn.get("arguments") or "{}"
                try:
                    args = json.loads(raw_args) if isinstance(raw_args, str) else raw_args
                except json.JSONDecodeError:
                    args = {}
                if not isinstance(args, dict):
                    args = {}
                result = await _call_mcp_tool(client, name, args)
                messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": call_id,
                        "content": result,
                    }
                )
        else:
            logger.warning("LLM tool loop hit %s rounds", MAX_TOOL_ROUNDS)

        if pending_tools:
            data, used = await _chat_completions(
                client,
                api_key,
                messages,
                None,
                used,
                allow_fallback=bool(fallback) and used != fallback,
            )
            choice = (data.get("choices") or [{}])[0]
            content = (choice.get("message") or {}).get("content")
            if isinstance(content, str) and content:
                last_text = content

    return last_text or "No response from High Command.", used


async def _chat_completions(
    client: httpx.AsyncClient,
    api_key: str,
    messages: list[dict[str, Any]],
    tools: list[dict[str, Any]] | None,
    model: str,
    allow_fallback: bool,
) -> tuple[dict[str, Any], str]:
    async def post(chosen: str) -> httpx.Response:
        payload: dict[str, Any] = {
            "model": chosen,
            "messages": messages,
            "max_tokens": MAX_COMPLETION_TOKENS,
        }
        if tools:
            payload["tools"] = tools
        base = Config.OPENAI_BASE_URL.rstrip("/")
        headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
            "HTTP-Referer": "https://hc.dataknife.net",
            "X-Title": "High Command",
        }
        return await client.post(f"{base}/chat/completions", json=payload, headers=headers)

    response = await post(model)
    if response.status_code >= 400:
        fallback = _fallback_model()
        if allow_fallback and fallback and response.status_code in RETRYABLE_UPSTREAM:
            logger.warning("OpenRouter error %s; retrying fallback model", response.status_code)
            model = fallback
            response = await post(model)
        if response.status_code >= 400:
            logger.error("OpenRouter error %s", response.status_code)
            raise HTTPException(
                status_code=502,
                detail=f"Upstream error: {response.status_code}",
            )
    return response.json(), model


async def _list_mcp_tools() -> list[dict[str, Any]]:
    url = f"{Config.MCP_BASE_URL.rstrip('/')}/messages"
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            response = await client.post(
                url,
                json={"jsonrpc": "2.0", "id": "tools-list", "method": "tools/list"},
            )
            response.raise_for_status()
            data = response.json()
    except httpx.HTTPError as exc:
        logger.error("MCP tools/list failed: %s", exc)
        return []
    result = data.get("result")
    if not isinstance(result, dict):
        return []
    tools = result.get("tools")
    return tools if isinstance(tools, list) else []


async def _call_mcp_tool(
    client: httpx.AsyncClient, name: str, arguments: dict[str, Any]
) -> str:
    url = f"{Config.MCP_BASE_URL.rstrip('/')}/messages"
    try:
        response = await client.post(
            url,
            json={
                "jsonrpc": "2.0",
                "id": f"call-{name}",
                "method": "tools/call",
                "params": {"name": name, "arguments": arguments or {}},
            },
        )
        response.raise_for_status()
        data = response.json()
    except httpx.HTTPError as exc:
        logger.error("MCP tools/call failed: %s", exc)
        return f"MCP Error: {exc}"
    if data.get("error"):
        err = data["error"]
        if isinstance(err, dict):
            return f"MCP Error: {err.get('message', err)}"
        return f"MCP Error: {err}"
    result = data.get("result") or {}
    if not isinstance(result, dict):
        return json.dumps(result, default=str)
    content = result.get("content") or []
    if content and isinstance(content, list) and isinstance(content[0], dict) and content[0].get("text"):
        return str(content[0]["text"])
    return json.dumps(result, default=str)


def _mcp_tool_to_openai(tool: dict[str, Any]) -> dict[str, Any]:
    schema = tool.get("inputSchema") or tool.get("input_schema") or {"type": "object", "properties": {}}
    return {
        "type": "function",
        "function": {
            "name": tool.get("name") or "unknown",
            "description": tool.get("description") or "",
            "parameters": schema,
        },
    }
