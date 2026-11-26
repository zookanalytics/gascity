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
nothing to say and no work waiting for it, costs no model turn.

This holds for Claude Code on the `tmux` runtime, where Gas City passes the
rendered prompt as Claude's system prompt. On other providers and
runtimes the rendered prompt is the session's first turn, and the `nudge`
renders the same way.

## The role's instructions

`prompt_template` renders once per launch, and the system prompt receives the
result as it is, with the agent's assigned-skills appendix after it (see
`inject_assigned_skills` in the [configuration reference](/reference/config)).
Every launch renders it the same way, whatever starts the session: the
orchestrator, a `gc session` command or the API. Write it so that every
session of the role renders the same bytes. A value of one session, such as
`{{ .AgentName }}`, `{{ .WorkDir }}`, or, in a pool, `{{ .TemplateName }}`,
still renders, but it makes each session write the whole prompt to the cache
again.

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
| `{{.GCBin}}` | The way to run the `gc` binary that started the session |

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
| Bring it back without a message | `gc session wake <session>`, or `gc session attach <session>` |
| Read its conversation without waking it | `gc session logs <session>` |
| Bring it back with your message as its next input | `gc session submit <session> "<message>"` |
| Carry on at high context | `gc handoff`, or `gc session reset <session>` for a fresh conversation |

## What a start sends, and in what order

Every start of a session sends the same things in the same order, whatever
starts it and whichever channel carries the role's instructions:

1. The static text, the role's rendered prompt. It rides the system prompt
   where the provider takes one. Otherwise it is the first message, and a
   resume sends it again, unless the provider's hook supplies it to every
   turn (opencode and mimocode), in which case a resume leaves it to the hook.
2. The opening text, when the rule calls for it: the session's header line
   and its nudge. Where the prompt is sent as a message, the header line
   opens the prompt and the nudge follows it.
3. Whatever the caller sent.

The rule sends the opening text when the conversation is new, when work waits
for the session, and when Gas City starts the session for a reason of its
own, such as a session it keeps running or a crash it heals. A new
conversation starts the same way as the orchestrator's fresh start of the
session, whatever begins it: `gc session new`, another `gc session` command,
a request to the API, the first request that names an on-demand named session
(`mode = "on_demand"`), or a resume that fails because the provider no longer
has the conversation. Its first message is the opening text, after the prompt
where the prompt is sent as a message. A start for your reasons alone sends
none. Besides the static text, a session you bring back receives:

| You run | No work waits | Work waits |
|---|---|---|
| `gc session wake`, `gc session attach` | nothing | the opening text |
| `gc session submit`, an API message | your message | the opening text, then your message |

A session that receives nothing shows its conversation and takes no turn
until input arrives. Whether work waits is read when the session starts, so
a script that assigns work to an agent and then wakes it gets the opening
text, and the agent takes the work.

On a city that runs the legacy session reconciler (the `session_reconciler`
setting), every start that reconciler makes sends the opening text, so a
session it wakes for your reasons alone receives the opening text too.

The instructions hold across all of this. Every launch, a resume included,
passes them as the system prompt, so they hold after a compaction, after a
wake that types nothing, and in the fresh conversation `gc handoff` or
`gc session reset` starts.
