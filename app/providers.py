import json
import math
import os
import urllib.error
import urllib.request

import httpx


class ProviderError(Exception):
    def __init__(self, message, status_code=502):
        super().__init__(message)
        self.status_code = status_code


_OPENAI_COMPAT = {
    "openai": {
        "key_env": "OPENAI_API_KEY",
        "base_url_env": "OPENAI_BASE_URL",
        "default_base_url": "https://api.openai.com/v1",
        "model_env": "OPENAI_MODEL",
        "default_model": "gpt-4o-mini",
        "prefixes": ("gpt-", "o1", "o3", "o4", "chatgpt-"),
    },
    "groq": {
        "key_env": "GROQ_API_KEY",
        "base_url_env": "GROQ_BASE_URL",
        "default_base_url": "https://api.groq.com/openai/v1",
        "model_env": "GROQ_MODEL",
        "default_model": "openai/gpt-oss-20b",
        "prefixes": ("openai/gpt-oss-", "llama-", "qwen/", "mixtral-", "gemma"),
    },
    "gemini": {
        "key_env": "GEMINI_API_KEY",
        "base_url_env": "GEMINI_BASE_URL",
        "default_base_url": "https://generativelanguage.googleapis.com/v1beta/openai",
        "model_env": "GEMINI_MODEL",
        "default_model": "gemini-3.1-flash-lite",
        "prefixes": ("gemini-",),
    },
}


async def embed(text, provider=None):
    chosen = (provider or ("gemini" if os.getenv("GEMINI_API_KEY") and not (os.getenv("OPENAI_EMBEDDING_API_KEY") or os.getenv("OPENAI_API_KEY")) else "openai")).lower()
    if chosen == "gemini":
        api_key = os.getenv("GEMINI_EMBEDDING_API_KEY") or os.getenv("GEMINI_API_KEY")
        if not api_key:
            raise ProviderError("Gemini embedding provider credentials are not configured", 503)
        model = os.getenv("GEMINI_EMBEDDING_MODEL", "gemini-embedding-001")
        url = os.getenv("GEMINI_BASE_URL", "https://generativelanguage.googleapis.com/v1beta/openai").rstrip("/") + "/embeddings"
        payload = {"model": model, "input": text}
        dim = os.getenv("TOMATO_PGVECTOR_DIM")
        if dim and dim.isdigit():
            payload["dimensions"] = int(dim)
    else:
        api_key = os.getenv("OPENAI_EMBEDDING_API_KEY") or os.getenv("OPENAI_API_KEY")
        if not api_key:
            raise ProviderError("Embedding provider credentials are not configured", 503)
        model = os.getenv("OPENAI_EMBEDDING_MODEL", "text-embedding-3-small")
        url = os.getenv("OPENAI_BASE_URL", "https://api.openai.com/v1").rstrip("/") + "/embeddings"
        payload = {"model": model, "input": text, "encoding_format": "float"}
    timeout = float(os.getenv("TOMATO_PROVIDER_TIMEOUT_SECONDS", "20"))
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            response = await client.post(
                url,
                headers={"Authorization": "Bearer " + api_key, "Content-Type": "application/json"},
                json=payload,
            )
        if response.is_error:
            raise ProviderError("Embedding provider rejected the request", response.status_code)
        body = response.json()
    except ProviderError:
        raise
    except httpx.TimeoutException as error:
        raise ProviderError("Embedding provider timed out", 504) from error
    except (httpx.HTTPError, ValueError) as error:
        raise ProviderError("Embedding provider is unavailable or returned invalid data", 502) from error

    if not isinstance(body, dict):
        raise ProviderError("Embedding provider returned invalid data", 502)
    data = body.get("data") or []
    vector = data[0].get("embedding") if data and isinstance(data[0], dict) else None
    if not isinstance(vector, list) or not vector:
        raise ProviderError("Embedding provider returned no vector", 502)
    try:
        values = [float(value) for value in vector]
    except (TypeError, ValueError) as error:
        raise ProviderError("Embedding provider returned an invalid vector", 502) from error
    if not all(math.isfinite(value) for value in values):
        raise ProviderError("Embedding provider returned non-finite vector values", 502)
    norm = math.sqrt(sum(value * value for value in values))
    if not norm:
        raise ProviderError("Embedding provider returned a zero vector", 502)
    normalized = {str(index): value / norm for index, value in enumerate(values)}
    try:
        tokens = int((body.get("usage") or {}).get("prompt_tokens", 0) or 0)
    except (TypeError, ValueError) as error:
        raise ProviderError("Embedding provider returned invalid usage", 502) from error
    return normalized, tokens


def available_providers():
    names = []
    if os.getenv("OPENAI_API_KEY"):
        names.append("openai")
    if os.getenv("ANTHROPIC_API_KEY"):
        names.append("anthropic")
    if os.getenv("GROQ_API_KEY"):
        names.append("groq")
    if os.getenv("GEMINI_API_KEY"):
        names.append("gemini")
    names.extend(["mock", "mock-backup"])
    return names


_ANTHROPIC_MODEL_PREFIXES = ("claude-",)


def resolve_model(provider, requested_model):
    """Map 'auto' and unknown model names to the provider's configured default model."""
    model = str(requested_model or "auto").strip()
    if provider in _OPENAI_COMPAT:
        spec = _OPENAI_COMPAT[provider]
        default = os.getenv(spec["model_env"], spec["default_model"])
        if not model or model == "auto" or not model.lower().startswith(spec["prefixes"]):
            return default
        return model
    if provider == "anthropic":
        default = os.getenv("ANTHROPIC_MODEL", "claude-3-5-haiku-latest")
        if not model or model == "auto" or not model.lower().startswith(_ANTHROPIC_MODEL_PREFIXES):
            return default
        return model
    return model or "tomato-mock"


def available_models():
    models = [{"id": "auto", "object": "model", "owned_by": "tomato"}]
    for name, spec in _OPENAI_COMPAT.items():
        if os.getenv(spec["key_env"]):
            models.append({"id": os.getenv(spec["model_env"], spec["default_model"]), "object": "model", "owned_by": name})
    if os.getenv("ANTHROPIC_API_KEY"):
        models.append({"id": os.getenv("ANTHROPIC_MODEL", "claude-3-5-haiku-latest"), "object": "model", "owned_by": "anthropic"})
    models.append({"id": "tomato-mock", "object": "model", "owned_by": "tomato"})
    return models


def _http_json(url, headers, payload, timeout=None):
    timeout = float(os.getenv("TOMATO_PROVIDER_TIMEOUT_SECONDS", "45")) if timeout is None else timeout
    request_headers = {"User-Agent": "tomato-ai-gateway/1.1", **headers}
    try:
        response = httpx.post(url, headers=request_headers, json=payload, timeout=timeout)
        if response.is_error:
            detail = (response.text or "")[:500]
            raise ProviderError(detail or "Provider request failed", response.status_code)
        return response.json()
    except ProviderError:
        raise
    except httpx.TimeoutException as error:
        raise ProviderError("Provider timed out", 504) from error
    except (httpx.HTTPError, ValueError) as error:
        raise ProviderError("Provider is unavailable or returned invalid JSON", 502) from error


def _mock_response(request, provider_name):
    messages = request.get("messages", [])
    if messages and messages[-1].get("role") == "tool":
        tool_result = messages[-1].get("content", "")
        try:
            data = json.loads(tool_result)
        except (ValueError, TypeError):
            data = {}
        if data.get("status") == "refund_issued":
            content = "Your refund for order " + data["order_id"] + " has been issued for INR " + str(data["amount_inr"]) + "."
        elif data.get("order"):
            order = data["order"]
            original_request = " ".join(
                str(message.get("content", "")) for message in messages if message.get("role") == "user"
            ).lower()
            if order["refund_eligible"] and ("refund" in original_request or "money back" in original_request):
                message = {
                    "role": "assistant", "content": None,
                    "tool_calls": [{
                        "id": "call_issue_refund", "type": "function",
                        "function": {"name": "issue_refund", "arguments": json.dumps({"order_id": order["order_id"]})},
                    }],
                }
                return {
                    "id": "chatcmpl-" + provider_name, "object": "chat.completion", "created": 0,
                    "model": request.get("model", "tomato-mock"),
                    "choices": [{"index": 0, "message": message, "finish_reason": "tool_calls"}],
                    "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
                }
            content = (
                "I found order " + order["order_id"] + " for " + order["item"] + ". "
                + ("It is eligible for a refund of INR " + str(order["amount_inr"]) + ". "
                   if order["refund_eligible"] else "It is not currently eligible for a refund. ")
                + "Would you like me to proceed?"
            )
        else:
            content = "I couldn't verify that order. Please check the order ID and try again."
        message = {"role": "assistant", "content": content}
        return {
            "id": "chatcmpl-" + provider_name, "object": "chat.completion", "created": 0,
            "model": request.get("model", "tomato-mock"),
            "choices": [{"index": 0, "message": message, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": max(1, len(json.dumps(messages)) // 4),
                      "completion_tokens": max(1, len(content) // 4),
                      "total_tokens": max(2, (len(json.dumps(messages)) + len(content)) // 4)},
        }
    last_user = next(
        (message.get("content", "") for message in reversed(messages) if message.get("role") == "user"),
        "",
    )
    if isinstance(last_user, list):
        last_user = " ".join(str(part.get("text", "")) for part in last_user if isinstance(part, dict))
    tools = request.get("tools") or []
    tool_names = [tool.get("function", {}).get("name") for tool in tools]
    normalized = str(last_user).lower()
    if tool_names and "order" in normalized and any("lookup" in name for name in tool_names if name):
        name = next(name for name in tool_names if name and "lookup" in name)
        import re
        match = re.search(r"\bORD[- ]?\d{4,8}\b", str(last_user), re.I)
        order_id = match.group(0).replace(" ", "-").upper() if match else "ORD-1001"
        message = {
            "role": "assistant", "content": None,
            "tool_calls": [{
                "id": "call_lookup_order", "type": "function",
                "function": {"name": name, "arguments": json.dumps({"order_id": order_id})},
            }],
        }
    elif "json" in str(request.get("response_format", {})).lower():
        message = {"role": "assistant", "content": json.dumps({"result": "ok", "summary": str(last_user)[:200]})}
    else:
        text = str(last_user)
        if "charge" in normalized or "billing" in normalized or "payment" in normalized:
            answer = "For billing, I can help review the charge and next steps. " + text[:900]
        elif "late" in normalized or "delivery" in normalized or "order" in normalized:
            answer = "For your order, I can help check delivery status and next steps. " + text[:900]
        else:
            answer = "I can help with that. " + text[:1000]
        message = {"role": "assistant", "content": answer}
    return {
        "id": "chatcmpl-" + provider_name, "object": "chat.completion",
        "created": 0, "model": request.get("model", "tomato-mock"),
        "choices": [{"index": 0, "message": message, "finish_reason": "tool_calls" if message.get("tool_calls") else "stop"}],
        "usage": {"prompt_tokens": max(1, len(json.dumps(messages)) // 4),
                  "completion_tokens": max(1, len(json.dumps(message)) // 4),
                  "total_tokens": max(2, (len(json.dumps(messages)) + len(json.dumps(message))) // 4)},
    }


def complete(provider, request):
    if provider.startswith("mock"):
        return _mock_response(request, provider)
    if provider in _OPENAI_COMPAT:
        spec = _OPENAI_COMPAT[provider]
        payload = dict(request)
        payload["model"] = resolve_model(provider, request.get("model"))
        if provider == "gemini" and "reasoning_effort" not in payload:
            effort = os.getenv("GEMINI_REASONING_EFFORT", "minimal").strip()
            if effort:
                payload["reasoning_effort"] = effort
        payload["stream"] = False
        return _http_json(
            os.getenv(spec["base_url_env"], spec["default_base_url"]).rstrip("/") + "/chat/completions",
            {"Authorization": "Bearer " + os.environ[spec["key_env"]], "Content-Type": "application/json"},
            payload,
        )
    if provider == "anthropic":
        messages = []
        system = []
        for item in request.get("messages", []):
            if item.get("role") == "system":
                system.append(str(item.get("content", "")))
            elif item.get("role") == "tool":
                messages.append({"role": "user", "content": [{
                    "type": "tool_result", "tool_use_id": item.get("tool_call_id", ""),
                    "content": item.get("content", ""),
                }]})
            elif item.get("role") in ("user", "assistant"):
                content = item.get("content", "")
                if item.get("role") == "assistant" and item.get("tool_calls"):
                    blocks = []
                    if content:
                        blocks.append({"type": "text", "text": content})
                    for call in item["tool_calls"]:
                        function = call.get("function", {})
                        try:
                            arguments = json.loads(function.get("arguments", "{}"))
                        except (TypeError, ValueError):
                            arguments = {}
                        blocks.append({
                            "type": "tool_use", "id": call.get("id", "tool-call"),
                            "name": function.get("name", ""), "input": arguments,
                        })
                    content = blocks
                messages.append({"role": item["role"], "content": content})
        payload = {
            "model": resolve_model("anthropic", request.get("model")),
            "max_tokens": request.get("max_tokens", 1024), "messages": messages,
        }
        if system:
            payload["system"] = "\n".join(system)
        tool_map = {}
        if request.get("tools"):
            payload["tools"] = []
            for item in request["tools"]:
                function = item.get("function", {})
                name = function.get("name")
                if name:
                    tool_map[name] = function
                    payload["tools"].append({
                        "name": name, "description": function.get("description", ""),
                        "input_schema": function.get("parameters", {"type": "object"}),
                    })
        if request.get("tool_choice") == "none":
            payload["tool_choice"] = {"type": "none"}
        elif isinstance(request.get("tool_choice"), dict):
            function = request["tool_choice"].get("function", {})
            if function.get("name"):
                payload["tool_choice"] = {"type": "tool", "name": function["name"]}
        result = _http_json(
            os.getenv("ANTHROPIC_BASE_URL", "https://api.anthropic.com/v1").rstrip("/") + "/messages",
            {"x-api-key": os.environ["ANTHROPIC_API_KEY"], "anthropic-version": "2023-06-01",
             "content-type": "application/json"},
            payload,
        )
        blocks = result.get("content", [])
        text = "".join(block.get("text", "") for block in blocks if block.get("type") == "text")
        calls = [
            {"id": block.get("id"), "type": "function",
             "function": {"name": block.get("name"), "arguments": json.dumps(block.get("input", {}))}}
            for block in blocks if block.get("type") == "tool_use"
        ]
        usage = result.get("usage", {})
        stop_reason = result.get("stop_reason", "stop")
        finish_reason = {
            "end_turn": "stop",
            "stop_sequence": "stop",
            "max_tokens": "length",
            "tool_use": "tool_calls",
        }.get(stop_reason, "stop")
        return {
            "id": result.get("id", "anthropic-completion"), "object": "chat.completion",
            "created": 0, "model": result.get("model", payload["model"]),
            "choices": [{"index": 0, "message": {
                "role": "assistant", "content": text or None, **({"tool_calls": calls} if calls else {})
            }, "finish_reason": "tool_calls" if calls else finish_reason}],
            "usage": {"prompt_tokens": usage.get("input_tokens", 0),
                      "completion_tokens": usage.get("output_tokens", 0),
                      "total_tokens": usage.get("input_tokens", 0) + usage.get("output_tokens", 0)},
        }
    raise ProviderError("Unknown provider", 400)


async def stream(provider, request):
    if provider.startswith("mock"):
        result = _mock_response(request, provider)
        choice = result["choices"][0]
        message = choice["message"]
        common = {
            "id": result["id"],
            "object": "chat.completion.chunk",
            "created": 0,
            "model": result["model"],
        }
        yield {**common, "choices": [{"index": 0, "delta": {"role": "assistant"}, "finish_reason": None}]}
        if message.get("tool_calls"):
            for index, tool in enumerate(message["tool_calls"]):
                yield {**common, "choices": [{"index": 0, "delta": {
                    "tool_calls": [{"index": index, **tool}],
                }, "finish_reason": None}]}
        else:
            content = message.get("content") or ""
            for offset in range(0, len(content), 32):
                yield {**common, "choices": [{"index": 0, "delta": {
                    "content": content[offset:offset + 32],
                }, "finish_reason": None}]}
        yield {**common, "choices": [{"index": 0, "delta": {}, "finish_reason": choice["finish_reason"]}]}
        yield {**common, "choices": [], "usage": result.get("usage", {})}
        return

    timeout = float(os.getenv("TOMATO_PROVIDER_TIMEOUT_SECONDS", "45"))
    if provider in _OPENAI_COMPAT:
        spec = _OPENAI_COMPAT[provider]
        payload = dict(request)
        payload["model"] = resolve_model(provider, request.get("model"))
        if provider == "gemini" and "reasoning_effort" not in payload:
            effort = os.getenv("GEMINI_REASONING_EFFORT", "minimal").strip()
            if effort:
                payload["reasoning_effort"] = effort
        payload["stream"] = True
        payload["stream_options"] = {"include_usage": True}
        url = os.getenv(spec["base_url_env"], spec["default_base_url"]).rstrip("/") + "/chat/completions"
        headers = {"Authorization": "Bearer " + os.environ[spec["key_env"]], "Content-Type": "application/json"}
        try:
            async with httpx.AsyncClient(timeout=timeout) as client:
                async with client.stream("POST", url, headers=headers, json=payload) as response:
                    if response.is_error:
                        detail = (await response.aread()).decode("utf-8", errors="replace")[:500]
                        raise ProviderError(detail or "Provider request failed", response.status_code)
                    async for line in response.aiter_lines():
                        if not line.startswith("data:"):
                            continue
                        data = line[5:].strip()
                        if data == "[DONE]":
                            return
                        if data:
                            try:
                                yield json.loads(data)
                            except ValueError as error:
                                raise ProviderError("Provider returned malformed stream data", 502) from error
        except ProviderError:
            raise
        except httpx.TimeoutException as error:
            raise ProviderError("Provider timed out", 504) from error
        except httpx.HTTPError as error:
            raise ProviderError("Provider is unavailable", 502) from error
        return

    if provider == "anthropic":
        messages = []
        system = []
        for item in request.get("messages", []):
            if item.get("role") == "system":
                system.append(str(item.get("content", "")))
            elif item.get("role") == "tool":
                messages.append({"role": "user", "content": [{
                    "type": "tool_result", "tool_use_id": item.get("tool_call_id", ""),
                    "content": item.get("content", ""),
                }]})
            elif item.get("role") in ("user", "assistant"):
                content = item.get("content", "")
                if item.get("role") == "assistant" and item.get("tool_calls"):
                    blocks = []
                    if content:
                        blocks.append({"type": "text", "text": content})
                    for call in item["tool_calls"]:
                        function = call.get("function", {})
                        try:
                            arguments = json.loads(function.get("arguments", "{}"))
                        except (TypeError, ValueError):
                            arguments = {}
                        blocks.append({
                            "type": "tool_use", "id": call.get("id", "tool-call"),
                            "name": function.get("name", ""), "input": arguments,
                        })
                    content = blocks
                messages.append({"role": item["role"], "content": content})
        payload = {
            "model": resolve_model("anthropic", request.get("model")),
            "max_tokens": request.get("max_tokens", 1024),
            "messages": messages,
            "stream": True,
        }
        if system:
            payload["system"] = "\n".join(system)
        if request.get("tools"):
            payload["tools"] = [{
                "name": item["function"]["name"],
                "description": item["function"].get("description", ""),
                "input_schema": item["function"].get("parameters", {"type": "object"}),
            } for item in request["tools"] if item.get("function", {}).get("name")]
        if request.get("tool_choice") == "none":
            payload["tool_choice"] = {"type": "none"}
        elif isinstance(request.get("tool_choice"), dict):
            function = request["tool_choice"].get("function", {})
            if function.get("name"):
                payload["tool_choice"] = {"type": "tool", "name": function["name"]}
        url = os.getenv("ANTHROPIC_BASE_URL", "https://api.anthropic.com/v1").rstrip("/") + "/messages"
        headers = {
            "x-api-key": os.environ["ANTHROPIC_API_KEY"],
            "anthropic-version": "2023-06-01",
            "content-type": "application/json",
        }
        completion_id = "anthropic-completion"
        model = payload["model"]
        input_tokens = output_tokens = 0
        tool_indexes = {}
        tool_index = 0
        finish_reason = "stop"
        common = {"object": "chat.completion.chunk", "created": 0}
        try:
            async with httpx.AsyncClient(timeout=timeout) as client:
                async with client.stream("POST", url, headers=headers, json=payload) as response:
                    if response.is_error:
                        detail = (await response.aread()).decode("utf-8", errors="replace")[:500]
                        raise ProviderError(detail or "Provider request failed", response.status_code)
                    async for line in response.aiter_lines():
                        if not line.startswith("data:"):
                            continue
                        data = line[5:].strip()
                        if not data:
                            continue
                        try:
                            event = json.loads(data)
                        except ValueError as error:
                            raise ProviderError("Provider returned malformed stream data", 502) from error
                        kind = event.get("type")
                        if kind == "message_start":
                            message = event.get("message", {})
                            completion_id = message.get("id", completion_id)
                            model = message.get("model", model)
                            input_tokens = message.get("usage", {}).get("input_tokens", 0)
                        elif kind == "content_block_start":
                            block = event.get("content_block", {})
                            if block.get("type") == "tool_use":
                                index = tool_index
                                tool_index += 1
                                tool_indexes[event.get("index", index)] = index
                                chunk = {**common, "id": completion_id, "model": model, "choices": [{
                                    "index": 0,
                                    "delta": {"tool_calls": [{
                                        "index": index, "id": block.get("id"), "type": "function",
                                        "function": {"name": block.get("name", ""), "arguments": ""},
                                    }]},
                                    "finish_reason": None,
                                }]}
                                yield chunk
                        elif kind == "content_block_delta":
                            delta = event.get("delta", {})
                            if delta.get("type") == "text_delta":
                                chunk = {**common, "id": completion_id, "model": model, "choices": [{
                                    "index": 0, "delta": {"content": delta.get("text", "")}, "finish_reason": None,
                                }]}
                                yield chunk
                            elif delta.get("type") == "input_json_delta":
                                index = tool_indexes.get(event.get("index"), event.get("index", 0))
                                chunk = {**common, "id": completion_id, "model": model, "choices": [{
                                    "index": 0, "delta": {"tool_calls": [{
                                        "index": index,
                                        "function": {"arguments": delta.get("partial_json", "")},
                                    }]},
                                    "finish_reason": None,
                                }]}
                                yield chunk
                        elif kind == "message_delta":
                            update = event.get("delta", {})
                            finish_reason = {
                                "end_turn": "stop", "stop_sequence": "stop",
                                "max_tokens": "length", "tool_use": "tool_calls",
                            }.get(update.get("stop_reason"), finish_reason)
                            output_tokens = event.get("usage", {}).get("output_tokens", output_tokens)
        except ProviderError:
            raise
        except httpx.TimeoutException as error:
            raise ProviderError("Provider timed out", 504) from error
        except httpx.HTTPError as error:
            raise ProviderError("Provider is unavailable", 502) from error
        yield {**common, "id": completion_id, "model": model, "choices": [{
            "index": 0, "delta": {}, "finish_reason": finish_reason,
        }]}
        yield {**common, "id": completion_id, "model": model, "choices": [], "usage": {
            "prompt_tokens": input_tokens, "completion_tokens": output_tokens,
            "total_tokens": input_tokens + output_tokens,
        }}
        return

    raise ProviderError("Unknown provider", 400)
