#!/usr/bin/env python3
"""ACP proxy that adds a local /delay slash command in front of codex-acp.

This process speaks ACP to Zed on stdin/stdout and proxies most traffic to a
child `codex-acp` process. It intercepts `/delay ...` prompts locally, schedules
the delayed prompt, and later submits the stripped message to the child ACP
session without consuming model tokens at scheduling time.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import copy
import json
import os
import re
import signal
import sys
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any


RELATIVE_RE = re.compile(r"^(?P<amount>\d+)(?P<unit>[mhd])$")
TWELVE_HOUR_RE = re.compile(r"^(?P<hour>\d{1,2}):(?P<minute>\d{2})(?P<suffix>[aApP][mM])$")
TWENTY_FOUR_HOUR_RE = re.compile(r"^(?P<hour>\d{2}):(?P<minute>\d{2})$")
AMBIGUOUS_SHORT_TIME_RE = re.compile(r"^\d:\d{2}$")


@dataclass
class DelaySpec:
    normalized: str
    target_at: datetime
    status_label: str


@dataclass
class ScheduledPrompt:
    task: asyncio.Task[None]
    message_id: str
    prompt_text: str


class DelayParseError(Exception):
    pass


class DelayProxy:
    def __init__(self, backend_cmd: list[str]) -> None:
        self.backend_cmd = backend_cmd
        self.child: asyncio.subprocess.Process | None = None
        self.internal_request_ids: set[str | int] = set()
        self.shutdown_event = asyncio.Event()
        self.scheduled_prompts: dict[str, ScheduledPrompt] = {}
        self.in_flight_prompt_ids: dict[str, str] = {}

    async def run(self) -> int:
        self.child = await asyncio.create_subprocess_exec(
            *self.backend_cmd,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )

        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, self.shutdown_event.set)

        tasks = [
            asyncio.create_task(self._client_to_child_loop(), name="client->child"),
            asyncio.create_task(self._child_to_client_loop(), name="child->client"),
            asyncio.create_task(self._stderr_loop(), name="child-stderr"),
            asyncio.create_task(self._wait_for_child_exit(), name="child-exit"),
            asyncio.create_task(self._wait_for_shutdown(), name="shutdown"),
        ]

        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in pending:
            task.cancel()
        for task in pending:
            with contextlib.suppress(asyncio.CancelledError):
                await task

        for task in done:
            exc = task.exception()
            if exc:
                print(f"delay proxy error: {exc}", file=sys.stderr)

        if self.child.returncode is None:
            self.child.terminate()
            await self.child.wait()
        return self.child.returncode or 0

    async def _wait_for_child_exit(self) -> None:
        assert self.child is not None
        await self.child.wait()
        self.shutdown_event.set()

    async def _wait_for_shutdown(self) -> None:
        await self.shutdown_event.wait()
        if self.child and self.child.returncode is None:
            self.child.terminate()

    async def _client_to_child_loop(self) -> None:
        while True:
            line = await asyncio.to_thread(sys.stdin.buffer.readline)
            if not line:
                self.shutdown_event.set()
                if self.child and self.child.stdin:
                    self.child.stdin.close()
                return

            message = self._parse_json_line(line, source="client")
            if message is None:
                continue

            if message.get("method") == "session/prompt":
                handled = await self._maybe_handle_delay_prompt(message)
                if handled:
                    continue
            elif message.get("method") == "session/cancel":
                await self._handle_cancel(message)

            await self._write_child_raw(line)

    async def _child_to_client_loop(self) -> None:
        assert self.child is not None and self.child.stdout is not None
        while True:
            line = await self.child.stdout.readline()
            if not line:
                self.shutdown_event.set()
                return

            message = self._parse_json_line(line, source="child")
            if message is None:
                continue

            message_id = message.get("id")
            if message_id in self.internal_request_ids and ("result" in message or "error" in message):
                self.internal_request_ids.discard(message_id)
                for session_id, internal_id in list(self.in_flight_prompt_ids.items()):
                    if internal_id == message_id:
                        self.in_flight_prompt_ids.pop(session_id, None)
                        break
                continue

            if message.get("method") == "session/update":
                self._augment_available_commands(message)

            self._write_client_json(message)

    async def _stderr_loop(self) -> None:
        assert self.child is not None and self.child.stderr is not None
        while True:
            line = await self.child.stderr.readline()
            if not line:
                return
            sys.stderr.buffer.write(line)
            sys.stderr.buffer.flush()

    async def _maybe_handle_delay_prompt(self, message: dict[str, Any]) -> bool:
        params = message.get("params")
        if not isinstance(params, dict):
            return False

        prompt_blocks = params.get("prompt")
        if not isinstance(prompt_blocks, list):
            return False

        text_block = self._find_first_text_block(prompt_blocks)
        if text_block is None:
            return False

        prompt_text = text_block.get("text", "")
        if not isinstance(prompt_text, str):
            return False

        stripped = prompt_text.lstrip()
        if not stripped.startswith("/delay"):
            return False

        request_id = message.get("id")
        session_id = params.get("sessionId")
        if not isinstance(session_id, str):
            await self._send_jsonrpc_error(
                request_id,
                code=-32602,
                message="invalid session/prompt payload: missing sessionId",
            )
            return True

        try:
            delay_spec, delayed_text = parse_delay_command(stripped)
        except DelayParseError as exc:
            await self._emit_agent_message(session_id, f"Error: {exc}")
            await self._send_jsonrpc_result(request_id, {"stopReason": "end_turn"})
            return True

        await self._emit_agent_message(session_id, build_confirmation_message(delay_spec, delayed_text))
        await self._send_jsonrpc_result(request_id, {"stopReason": "end_turn"})

        scheduled_params = clone_prompt_params(params, delayed_text)
        task = asyncio.create_task(self._schedule_prompt(delay_spec, scheduled_params))
        self.scheduled_prompts[session_id] = ScheduledPrompt(
            task=task,
            message_id=scheduled_params["messageId"],
            prompt_text=delayed_text,
        )
        return True

    async def _schedule_prompt(self, delay_spec: DelaySpec, params: dict[str, Any]) -> None:
        session_id = params["sessionId"]
        try:
            remaining = (delay_spec.target_at - datetime.now().astimezone()).total_seconds()
            if remaining > 0:
                await asyncio.sleep(remaining)

            await self._emit_user_message(session_id, params["messageId"], first_text_block(params["prompt"])["text"])

            internal_id = f"delay-internal-{uuid.uuid4()}"
            self.internal_request_ids.add(internal_id)
            self.in_flight_prompt_ids[session_id] = internal_id
            await self._write_child_json(
                {
                    "jsonrpc": "2.0",
                    "id": internal_id,
                    "method": "session/prompt",
                    "params": params,
                }
            )
        except asyncio.CancelledError:
            raise
        finally:
            scheduled = self.scheduled_prompts.get(session_id)
            if scheduled and scheduled.message_id == params.get("messageId"):
                self.scheduled_prompts.pop(session_id, None)

    def _augment_available_commands(self, message: dict[str, Any]) -> None:
        params = message.get("params")
        if not isinstance(params, dict):
            return
        update = params.get("update")
        if not isinstance(update, dict):
            return
        if update.get("sessionUpdate") != "available_commands_update":
            return
        commands = update.get("availableCommands")
        if not isinstance(commands, list):
            return
        if any(isinstance(cmd, dict) and cmd.get("name") == "delay" for cmd in commands):
            return
        commands.append(
            {
                "name": "delay",
                "description": "Schedule a later prompt without sending it to Codex immediately",
                "input": {
                    "hint": "<30m|2:03pm|02:03> <message...>",
                },
            }
        )

    async def _send_jsonrpc_result(self, request_id: Any, result: dict[str, Any]) -> None:
        self._write_client_json({"jsonrpc": "2.0", "id": request_id, "result": result})

    async def _send_jsonrpc_error(self, request_id: Any, code: int, message: str) -> None:
        self._write_client_json(
            {
                "jsonrpc": "2.0",
                "id": request_id,
                "error": {
                    "code": code,
                    "message": message,
                },
            }
        )

    async def _emit_agent_message(self, session_id: str, text: str) -> None:
        self._write_client_json(
            {
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "messageId": str(uuid.uuid4()),
                        "content": {
                            "type": "text",
                            "text": text,
                        },
                    },
                },
            }
        )

    async def _emit_user_message(self, session_id: str, message_id: str, text: str) -> None:
        self._write_client_json(
            {
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": session_id,
                    "update": {
                        "sessionUpdate": "user_message_chunk",
                        "messageId": message_id,
                        "content": {
                            "type": "text",
                            "text": text,
                        },
                    },
                },
            }
        )

    async def _handle_cancel(self, message: dict[str, Any]) -> None:
        params = message.get("params")
        if not isinstance(params, dict):
            return
        session_id = params.get("sessionId")
        if not isinstance(session_id, str):
            return

        scheduled = self.scheduled_prompts.pop(session_id, None)
        if scheduled is not None:
            scheduled.task.cancel()
            await self._emit_agent_message(session_id, "Cancelled delayed prompt before it was sent.")

        self.in_flight_prompt_ids.pop(session_id, None)

    async def _write_child_raw(self, line: bytes) -> None:
        assert self.child is not None and self.child.stdin is not None
        self.child.stdin.write(line)
        await self.child.stdin.drain()

    async def _write_child_json(self, payload: dict[str, Any]) -> None:
        raw = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        await self._write_child_raw(raw)

    def _write_client_json(self, payload: dict[str, Any]) -> None:
        sys.stdout.write(json.dumps(payload, separators=(",", ":")) + "\n")
        sys.stdout.flush()

    @staticmethod
    def _parse_json_line(line: bytes, source: str) -> dict[str, Any] | None:
        try:
            decoded = json.loads(line)
        except json.JSONDecodeError:
            print(f"dropping non-JSON {source} stdout: {line!r}", file=sys.stderr)
            return None
        if not isinstance(decoded, dict):
            print(f"dropping non-object JSON from {source}: {decoded!r}", file=sys.stderr)
            return None
        return decoded

    @staticmethod
    def _find_first_text_block(blocks: list[Any]) -> dict[str, Any] | None:
        for block in blocks:
            if isinstance(block, dict) and block.get("type") == "text" and isinstance(block.get("text"), str):
                return block
        return None


def clone_prompt_params(params: dict[str, Any], prompt_text: str) -> dict[str, Any]:
    cloned = copy.deepcopy(params)
    blocks = cloned.get("prompt")
    if not isinstance(blocks, list):
        raise DelayParseError("invalid prompt payload: missing prompt blocks")

    text_block = None
    for block in blocks:
        if isinstance(block, dict) and block.get("type") == "text":
            text_block = block
            break

    if text_block is None:
        blocks.insert(0, {"type": "text", "text": prompt_text})
    else:
        text_block["text"] = prompt_text

    cloned["messageId"] = str(uuid.uuid4())
    return cloned


def first_text_block(blocks: list[Any]) -> dict[str, Any]:
    for block in blocks:
        if isinstance(block, dict) and block.get("type") == "text" and isinstance(block.get("text"), str):
            return block
    raise DelayParseError("invalid prompt payload: missing text block")


def parse_delay_command(text: str) -> tuple[DelaySpec, str]:
    parts = text.split(maxsplit=2)
    if len(parts) < 2:
        raise DelayParseError("missing delay and message. Usage: /delay 30m message goes here")
    if parts[0] != "/delay":
        raise DelayParseError("unsupported slash command")
    if len(parts) < 3 or not parts[2].strip():
        raise DelayParseError("missing message text. Usage: /delay 30m message goes here")

    delay_token = parts[1]
    message = parts[2].strip()
    delay_spec = parse_delay_token(delay_token)
    return delay_spec, message


def parse_delay_token(token: str) -> DelaySpec:
    now = datetime.now().astimezone()

    relative = RELATIVE_RE.match(token)
    if relative:
        amount = int(relative.group("amount"))
        unit = relative.group("unit")
        delta = {
            "m": timedelta(minutes=amount),
            "h": timedelta(hours=amount),
            "d": timedelta(days=amount),
        }[unit]
        target = now + delta
        unit_name = {"m": "minute", "h": "hour", "d": "day"}[unit]
        plural = "" if amount == 1 else "s"
        return DelaySpec(
            normalized=token,
            target_at=target,
            status_label=f"after {amount} {unit_name}{plural}",
        )

    if AMBIGUOUS_SHORT_TIME_RE.match(token):
        raise DelayParseError(f'ambiguous time "{token}". Use 02:03 or {token}am|pm.')

    twelve_hour = TWELVE_HOUR_RE.match(token)
    if twelve_hour:
        hour = int(twelve_hour.group("hour"))
        minute = int(twelve_hour.group("minute"))
        suffix = twelve_hour.group("suffix").lower()
        if not 1 <= hour <= 12 or minute > 59:
            raise DelayParseError(f'invalid delay "{token}". Use 30m, 2:03pm, or 02:03.')
        if hour == 12:
            hour = 0
        if suffix == "pm":
            hour += 12
        target = next_occurrence(now, hour, minute)
        normalized = f"{int(twelve_hour.group('hour'))}:{minute:02d}{suffix}"
        return DelaySpec(
            normalized=normalized,
            target_at=target,
            status_label=f"at {normalized} local time",
        )

    twenty_four = TWENTY_FOUR_HOUR_RE.match(token)
    if twenty_four:
        hour = int(twenty_four.group("hour"))
        minute = int(twenty_four.group("minute"))
        if hour > 23 or minute > 59:
            raise DelayParseError(f'invalid delay "{token}". Use 30m, 2:03pm, or 02:03.')
        target = next_occurrence(now, hour, minute)
        return DelaySpec(
            normalized=token,
            target_at=target,
            status_label=f"at {token} local time",
        )

    raise DelayParseError(f'invalid delay "{token}". Use 30m, 2:03pm, or 02:03.')


def next_occurrence(now: datetime, hour: int, minute: int) -> datetime:
    candidate = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if candidate <= now:
        candidate += timedelta(days=1)
    return candidate


def build_confirmation_message(delay_spec: DelaySpec, prompt_text: str) -> str:
    when = delay_spec.target_at.strftime("%Y-%m-%d %I:%M %p %Z").replace(" 0", " ")
    return (
        f'Scheduled delayed prompt for {when}.\n'
        f'It will be sent {delay_spec.status_label}.\n\n'
        f'Message:\n{prompt_text}'
    )


def parse_args(argv: list[str]) -> list[str]:
    parser = argparse.ArgumentParser(description="ACP proxy that adds a local /delay command")
    parser.add_argument(
        "--backend",
        default=os.environ.get("DELAY_PROXY_BACKEND", "codex-acp"),
        help="Backend ACP command to run",
    )
    parser.add_argument(
        "backend_args",
        nargs=argparse.REMAINDER,
        help="Arguments passed to the backend after --",
    )
    parsed = parser.parse_args(argv)
    backend_args = parsed.backend_args
    if backend_args and backend_args[0] == "--":
        backend_args = backend_args[1:]
    return [parsed.backend, *backend_args]


async def main_async(argv: list[str]) -> int:
    backend_cmd = parse_args(argv)
    proxy = DelayProxy(backend_cmd)
    return await proxy.run()


def main() -> int:
    try:
        return asyncio.run(main_async(sys.argv[1:]))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
