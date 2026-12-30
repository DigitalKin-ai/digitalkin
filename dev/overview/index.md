# How DigitalKin works

DigitalKin is a platform of AI agents that work with people and with each other. The DigitalKin SDK is the Python library used to build those agents and the tools they use, and to run each of them as a network service.

A developer writes what the agent or tool does. The SDK does the rest: it receives requests, sends results back as they are produced, keeps them for a while so nothing is lost when a connection drops, stops work on request, and calls the platform's services (storage, files, costs, the knowledge graph).

The SDK is not a client: the program that asks an agent something, such as the platform's backend, is separate and talks to the agent through the small protocol described below.

## The words

| Word        | Meaning                                                                                                                                                                                                                                                  |
| ----------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Module      | A program built with the SDK and run as a server; a deployment can run several servers of one module. It serves one agent engine or one tool over gRPC, a standard way for programs to call each other over a network with typed messages and streaming. |
| Archetype   | A module that is a generic agent engine: the agent loop, the calls to the AI model, the use of tools. It holds no business knowledge; that comes from its setup.                                                                                         |
| Tool module | A module that offers functions an agent can call.                                                                                                                                                                                                        |
| Setup       | The configuration of a module, for example its instructions, its model and the tools it may use. A setup has versions. Its id starts with `setups:`.                                                                                                     |
| Kin         | An agent people talk to: an archetype with its setup.                                                                                                                                                                                                    |
| Tool        | A tool module with its setup. A kin's setup lists the tools the kin may use.                                                                                                                                                                             |
| Mission     | One piece of work for a user, such as one conversation with a kin. Its id, which starts with `missions:`, groups the mission's tasks, stored data and files.                                                                                             |
| Task        | One run of a module for one request: one question, one task. The client chooses its id. A follow-up message in the same mission is a new task.                                                                                                           |
| Gateway     | The entry point built into every module server. It accepts tasks, calls the client back, relays the results and receives cancel requests.                                                                                                                |
| Redis       | An in-memory database the operator runs next to the modules. It keeps each task's results, the task reservations and the cancel markers, and carries cancel requests between servers. It does not hold the state of a running task.                      |
| Stream      | A Redis Stream: a log where messages are only ever added at the end, each with a number, and that a reader can read from any number. Each task has one.                                                                                                  |

## What happens when someone asks a kin something

```
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant R as Redis
    participant M as Module
    Note over G,M: same server
    C->>G: start task (task id, setup, mission, call-back address)
    G->>R: reserve the task id, open the results stream
    G-->>C: accepted
    G->>C: call back
    C-->>G: the question (first reply)
    G->>M: hand the question over
    M->>R: each output, numbered
    R-->>G: new outputs
    G-->>C: each output, as it arrives
    M->>R: end
    G-->>C: end message
```

1. **The client starts a task.** It picks a task id and sends a short start request to the module's gateway: the task id, the kin's setup, the mission, and the address where the client can be called back.
1. **The gateway reserves the task and answers at once.** It reserves the task id in Redis, so a repeated or duplicated start can never run the task twice. It opens the task's stream with a first "start" message and answers "accepted". A start with malformed ids, no valid call-back address, a task id already in use, or too many open tasks on that server is refused here, and nothing runs.
1. **The module calls the client back.** This works like a call-back service: you leave your number, the service calls you, and you state your request. The client's first reply on that call is the question. If no reply comes within 30 seconds, the task ends with an error. The question never goes through Redis; only the results do.
1. **The module gets ready.** It checks that the user may use the setup, loads it, checks the question against the input the module expects, prepares the agent, and waits for a free slot.
1. **The module works and writes as it goes.** Each output (a piece of text, a tool call, a status change) is written to the task's stream with the next number. When the task has written nothing for 30 seconds, it writes a heartbeat so the client knows it is alive. Heartbeats start as soon as the question arrives, so a long preparation (step 4) is not taken for a dead task.
1. **The gateway relays.** It reads the stream and sends each message to the client on the call-back connection as soon as it arrives. Agents made for a chat interface send their outputs as AG-UI events, an open standard format for agent interfaces.
1. **The run ends.** The last message of every stream the gateway delivers is an end message.

A kin can call a tool, or another kin, while it works. It starts a task on that module the same way, and the answers come back to the kin's own gateway.

## Results are kept for a while

Redis keeps about the last 1,000 messages of each task. A running task's stream is kept 10 minutes after its last message; once the task has ended, it is kept 6 minutes more, then deleted. A very long run loses its oldest messages first; the reader sees a jump in the numbers, the only sign of the loss.

If the call-back connection drops, the agent keeps working and its outputs keep going to Redis. The gateway calls the client back every 3 to 5 seconds. The client says which numbered message it received last, and delivery resumes with the next one. The task is never run again.

If nobody answers for 5 minutes, the task is stopped, unless someone is still reading its results through the gateway. A client can also read a task's stream again from any number, on any server, as long as Redis still keeps it. The run itself stays on the server that accepted it.

## Stopping a task

The client sends a cancel request for a task to a gateway, naming its mission:

1. The gateway checks that the task belongs to that mission, and refuses the cancel if another mission owns it.
1. It writes a cancel marker in Redis, kept 10 minutes, and broadcasts the cancel to every server.
1. The server running the task stops it. The module closes what was open, then writes a "cancelled" message and the end message.

A cancel that arrives before the task has started, or while it is starting, still stops it: the module checks the marker before it starts work. Repeated cancels change nothing. There is no "finish what you are doing" stop: a cancel stops the work where it is.

## When something fails

Errors are messages in the stream like any other: delivered in order, stored, and replayed to a client that reads the stream again.

- **Before the run starts** (setup not found, access refused, invalid setup, invalid question, the client never replied): the stream gets an error message with a code, such as `SETUP_ACCESS_DENIED` or `INPUT_VALIDATION_ERROR`, then the end message.
- **During the run**: if the module fails, the stream gets a failure message with a code, such as `MODULE_FAILED`, then the end message. The message carries a short, redacted description; the full trace stays in the server log.
- **A silent task**: a task that writes nothing at all, not even a heartbeat, for 5 minutes is ended with an error and stopped.
- **A platform service is down**: after 5 failed calls in a row to a service, the SDK stops calling it for 30 seconds and fails those calls at once, instead of letting each one wait for its timeout. Then one trial call decides whether to resume.
- **The server stops or crashes**: a server that stops cancels its tasks first; a crash drops the call-back connection without an end message. The task is not restarted elsewhere. What it already wrote can still be read while Redis keeps it.

## When too many tasks arrive

Each server runs up to 500 tasks at once. Further tasks wait in a queue of up to 5,000. A task that cannot enter the queue within 5 seconds ends with an error message in its stream (`MODULE_RUNTIME_ERROR`), and so does a task that waits too long in the queue. Because the start was already accepted, this error arrives in the stream, not as a refused start.

Separately, a server keeps at most 20,000 tasks open; past that, a new start is refused at once. These numbers are defaults that the operator can change.

## What an operator must provide

- **Redis.** A module refuses to start when it cannot reach Redis, even on a developer's machine. Redis is a single point of failure: run it highly available. Redis Cluster is not supported.
- **The platform's backend services**: storage, costs, files, setups, user profiles and access checks, the module registry, and the knowledge graph. For development, local mode replaces them with stand-ins that run inside the module; Redis is still required. These stand-ins are deprecated, except the graph engine: they are no longer kept equal to the real services.
- **A call-back endpoint on the client side.** The client runs a small service that the module can reach, and gives its address with each start.
- **A private network.** The gateway does not check who is calling. Anyone who can reach a module's port and knows a task id can read that task's results, and anyone can ask a module to clear its caches. A cancel is checked against the mission only when the caller names one. Put module ports on a network that only the platform's backend can reach. Connections are not encrypted unless TLS is configured.

## Go further

- [Architecture](https://digitalkin.com/dev/architecture/index.md): the components, each flow step by step, the Redis keys, resilience, and the technical choices with their evidence in code.
- [Gateway protocol](https://digitalkin.com/dev/gateway_protocol/index.md): the calls, the lifecycle messages and every error code, for client developers.
- [AG-UI events](https://digitalkin.com/dev/agui_events/index.md): the events an agent sends to a chat interface.
- [Writing modules](https://digitalkin.com/dev/module_authoring/index.md): how to build an archetype or a tool module.
- [Limits and refusals](https://digitalkin.com/dev/limits/index.md): every limit and default, and where it is decided.
- [Deploy and tune](https://digitalkin.com/dev/operations/index.md) and [Environment variables](https://digitalkin.com/dev/environment_variables/index.md): what to run and how to configure it.
- [Why it is built this way](https://digitalkin.com/dev/overview/choices/index.md) and [The knowledge graph, simply](https://digitalkin.com/dev/overview/knowledge_graph/index.md).
