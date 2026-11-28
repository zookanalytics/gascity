---
title: What an Agent Reads
description: How a role's instructions, a session's own details and a caller's messages each reach an agent, and the command for each.
---

Every agent session reads three things, each through its own channel:

| What | Channel | Same for every session of the role? |
|---|---|---|
| The role's instructions, rendered from `prompt_template` | The provider's system prompt | Yes |
| The session's own details: its name, id, agent and rig | The conversation's first message, from the agent's `nudge` | No |
| Everything after that | Whatever a caller sends | No |

Keeping them apart pays twice. Instructions that are byte for byte the same for
every session of a role are written to the provider's prompt cache once and
read from it by every later session. A session you wake to look at, with
nothing to say, costs no model turn.

This holds for Claude Code on the `tmux` and `herdr` runtimes, where Gas City
passes the rendered prompt as Claude's system prompt. On other providers and
runtimes the rendered prompt is the session's first turn, and the `nudge`
renders the same way.

## The role's instructions

`prompt_template` renders once per launch, and the system prompt receives the
result as it is. Write it so that every session of the role renders the same
bytes. A value of one session, such as `{{ .AgentName }}`, `{{ .WorkDir }}`,
or, in a pool, `{{ .TemplateName }}`, still renders, but it makes each session
write the whole prompt to the cache again.

`gc doctor` reports a role that runs more than one session and whose prompt
renders such a value. The `prompt-session-values` check warns and names the
value, and `gc prime --strict` prints the same warning for the agent it primes.
Neither refuses the prompt.

## The session's details

The `nudge` is the agent's opening text. A fresh session's first message is
the session's header line, a blank line, then the nudge, or an instruction to
start work when the agent has none. The nudge is a template rendered for each
session, so this is where the session's own details go:

```toml
# agents/worker/agent.toml, beside the role's agents/worker/prompt.template.md
nudge = "You are {{.Agent}} in rig {{.Rig}}, session {{.Session}} ({{.SessionID}}). Run `gc hook --claim --json` and execute what it returns."
```

| Placeholder | Value |
|---|---|
| `{{.Session}}` | The session's name, also `GC_SESSION_NAME` |
| `{{.SessionID}}` | The session's id, also `GC_SESSION_ID` |
| `{{.Agent}}` | The agent's qualified name, such as `my-rig/worker-2` |
| `{{.AgentBase}}` | The agent's name without its rig |
| `{{.Rig}}`, `{{.RigRoot}}` | The rig's name and directory, empty for a city-scoped agent |
| `{{.CityName}}`, `{{.CityRoot}}` | The city's name and directory |
| `{{.WorkDir}}` | The session's working directory |
| `{{.ConfigDir}}` | The directory the agent's config was defined in |
| `{{.DefaultBranch}}` | The rig's configured `default_branch` |

These are the placeholders `session_setup` takes. A nudge with no `{{` is
typed exactly as written. A nudge that fails to render stops the agent from
starting, and the error names the agent and the `nudge` field.

A value Gas City does not know at launch, such as the bead a session claims
later, is not a placeholder. The agent reads it by command: `gc hook current`
prints the work bead it most recently claimed. Its environment also carries
`GC_SESSION_ID`, `GC_SESSION_NAME`, `GC_AGENT`, `GC_ALIAS`, `GC_TEMPLATE`,
`GC_RIG` and `GC_DIR`.

## After that, what a caller sends

Once a session has started, its input is what a caller sends it:

| You want to | Run |
|---|---|
| Start a session with a first message | The API's session create takes a `message`. `gc session new` has no flag for one; follow it with `gc session submit`. |
| Stop a session and keep its conversation | `gc session suspend <session>` |
| Bring it back with nothing typed | `gc session wake <session>`, or `gc session attach <session>` |
| Read its conversation without waking it | `gc session logs <session>` |
| Bring it back with your message as its next input | `gc session submit <session> "<message>"` |
| Carry on at high context | `gc handoff`, or `gc session reset <session>` for a fresh conversation |

A wake you ask for, an attach and a pin type nothing into a conversation whose
instructions ride the system prompt: the provider shows the conversation and
takes no turn until input arrives. A message you submit to a session that is
not running becomes its next user input, with nothing typed ahead of it
unless Gas City has a reason of its own to type the opener.

Gas City still types the opener, the header line and the nudge, when it has a
reason of its own to bring the session back: work is assigned to it, it is a
session Gas City keeps running, or the launch heals a crash. A script that
assigns work to an agent and then wakes it gets the opener, so the agent takes
the work.

The instructions hold across all of this. Every launch, a resume included,
passes them as the system prompt, so they hold after a compaction, after a
wake that types nothing, and in the fresh conversation `gc handoff` or
`gc session reset` starts.
