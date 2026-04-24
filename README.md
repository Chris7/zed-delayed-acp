# Why

After consuming your limits of a plan, such as the 5 hour interval for Codex, it would be nice to send a message when your session is available again. This cannot be done with a skill or anything which needs the agent itself as any message sent to the agent will be rejected due to the limits hit. This is an out-of-band interceptor of all messages, which looks for a /delay slash command that will queue commands to send. Other messages will be proxied to your configured agents.

# Delayed Codex ACP Proxy

This is an ACP proxy script that sits in front of an ACP agent such as `codex-acp` or Claude Code and adds a local `/delay` command without sending the scheduling turn to the backend immediately.

The proxy is [scripts/delay_acp_proxy.py](./scripts/delay_acp_proxy.py:1). It speaks ACP to Zed on stdin/stdout, launches a backend ACP agent as a child process, augments the advertised slash commands with `delay`, and intercepts:

```text
/delay 30m message goes here
```

When you send that command:

- The wrapper validates the delay token locally
- The wrapper confirms scheduling in the thread via ACP `session/update`
- The wrapper does not forward that `/delay` turn to the backend agent
- Later, when the timer fires, the wrapper sends only `message goes here` to the underlying ACP session as a normal `session/prompt`

Accepted delay formats:

- Relative durations: `30m`, `1h`, `2d`
- Local 12-hour time: `2:03pm`
- Local 24-hour time: `02:03`

Ambiguous single-digit times such as `2:03` are rejected with:

```text
Error: ambiguous time "2:03". Use 02:03 or 2:03am|pm.
```

## Zed Setup

First, clone this repository.

Then, configure a custom ACP agent in your Zed settings:

```json
{
  "agent_servers": {
    "Delayed Codex (or whatever name you wish)": {
        "type": "custom",
        "command": "python3",
        "args": [
        "where_you_installed_to/zed-delayed-acp/scripts/delay_acp_proxy.py"
      ],
      "env": {
        "RUST_LOG": "info"
      }
    }
  }
}
```

Open a new thread with `Delayed Codex`, then use `/delay ...`.

To use a different ACP backend, set `DELAY_PROXY_BACKEND` or pass `--backend` plus any backend-specific args after `--`. For example, if you want to proxy Claude Code instead of Codex:

```json
{
  "agent_servers": {
    "Delayed Claude": {
      "type": "custom",
      "command": "python3",
      "args": [
        "/home/chris/Devel/genhub/zed-delayed-acp/scripts/delay_acp_proxy.py",
        "--backend",
        "claude",
        "--"
      ]
    }
  }
}
```

Replace `claude` with whatever ACP agent command you want to wrap.

## Notes

- This depends on a running ACP agent process. Scheduled prompts are kept in memory, so if Zed or the custom agent process restarts before the timer fires, the delayed prompt is lost.
