# Why it is built this way

Each choice below states what was chosen, the option it beat or replaced, and what it means for someone who uses or runs the platform. The words (module, task, gateway, stream...) are defined in [How DigitalKin works](https://digitalkin.com/dev/overview/index.md). The evidence in code, and what each choice costs, are in [Architecture](https://digitalkin.com/dev/architecture/index.md). What was used before and removed is the project's own account of its history: the current code shows only what replaced it.

## Redis Streams instead of a message broker

- **Chosen:** each task's results are written to a Redis Stream, a numbered log kept in Redis.
- **Not chosen:** a message broker, a separate server that queues messages between programs (RabbitMQ, with Taskiq workers, was used before); or a direct link from the client to the module with nothing kept in between.
- **Why it matters:** one infrastructure system to run instead of several. Results are stored as soon as they are produced and can be read again from any number while they are kept. They survive a crash of the module, not a Redis restart without persistence.

## No database of its own

- **Chosen:** the stream is the only durable record of a task; a running task's state lives in the memory of the server that runs it.
- **Not chosen:** SurrealDB to hold shared state, and a session record in Redis so another server could take a task over. Both were removed.
- **Why it matters:** one system less to deploy and keep consistent. In exchange, a task belongs to the server that started it: if that server dies, the task is not restarted elsewhere, though any server can still replay its stream while Redis keeps it.

## The gateway inside each module

- **Chosen:** every module server includes its own gateway, which hands the question to the module directly, inside the same program.
- **Not chosen:** a separate gateway server in front of the modules, forwarding each question over an internal network call. It existed and was removed; a standalone gateway behind a load balancer was planned and never built.
- **Why it matters:** one port per module and no network hop between gateway and module. When a module calls another module, the answers come back to the caller's own gateway.

## The module calls the client back

- **Chosen:** the client starts a task with a short request answered at once; the module then calls the client back, the client's first reply is the question, and the results flow back on that same call.
- **Not chosen:** two separate calls, one to send input and one to read output; one two-way call opened by the client; the call-back as one option among others (it is now the only way to start a task).
- **Why it matters:** the protocol stays small, with no extra message type. After a cut, the module calls back and resumes after the last delivered message, without running the task again; calls between modules use the same path. The client must run a small endpoint the module can reach.

## Redis required everywhere

- **Chosen:** a module refuses to start without Redis, even on a developer's machine.
- **Not chosen:** falling back to in-memory queues when Redis is missing.
- **Why it matters:** one code path, so what runs in development and tests is what runs in production. In exchange, Redis is a single point of failure and must run highly available.

## Lifecycle messages inside the stream

- **Chosen:** start, end, errors, cancellation and heartbeats are ordinary messages of the task's stream.
- **Not chosen:** protocol status codes and separate message types for status, heartbeats and checkpoints.
- **Why it matters:** a client in any language watches one thing, the messages. Errors are stored with the results and replay like them, so a client that reconnects still sees what went wrong.

## A circuit breaker, and few other safety nets

A circuit breaker works like an electrical one: after repeated failures it cuts calls to a service for a while.

- **Chosen:** one breaker per platform service in the SDK's client (5 failures in a row cut calls for 30 seconds, then one trial call decides), one per target module for calls between modules, and a limit on running and queued tasks.
- **Not chosen:** a larger set of background mechanisms (a watchdog thread, a session reaper, a startup restorer, checkpoints, a breaker inside the gRPC layer, a bulkhead capping concurrent calls per service), all removed.
- **Why it matters:** when a service is down, a task gets its error at once instead of waiting through timeouts and retries, where each attempt can wait 30 seconds. Only mechanisms worth their cost on every request were kept.

## A start is reserved once

- **Chosen:** starting a task reserves its id in Redis; another start with the same id is refused.
- **Not chosen:** no check, or a check inside one server only.
- **Why it matters:** a retried or duplicated start, even one that reaches another server, never runs the task twice.

## A cancel is written down

- **Chosen:** a cancel is broadcast to every server and also written in Redis as a marker kept 10 minutes.
- **Not chosen:** a broadcast only.
- **Why it matters:** a cancel that arrives before the task exists, or while it is starting, still stops it, whichever server runs it.

## Each output written at once

- **Chosen:** every output is written to Redis as soon as it is produced.
- **Not chosen:** grouping outputs into batches before writing. Batching was tried and made typical response times worse (no measurement was kept).
- **Why it matters:** no buffer of unwritten results to lose in a crash, and no wait for a batch timer.

## A local graph engine

- **Chosen:** a graph engine inside the module itself that applies the graph service's rights, versions, rules, limits and refusals. A module in local mode uses it with no code change.
- **Not chosen:** needing a running graph service to develop or test a module.
- **Why it matters:** graph features run and are tested on a laptop. A shared set of test cases checks its decisions, and the same tests can run against a live graph service.

## Graph rules compiled into queries

- **Chosen:** rules written as standard data, an ontology and SHACL shapes, are turned by the SDK into gates: SPARQL queries that run before each write.
- **Not chosen:** checks coded by hand for each client; evaluating the shapes themselves inside the engine.
- **Why it matters:** a rule is data, not code. Each gate gets a stable id and a time budget, and uses only query functions that every engine supports, so the same gates run on the graph service and on the local engine.

## Go further

- [Architecture](https://digitalkin.com/dev/architecture/index.md): each choice with its alternatives, cost and evidence in code, and the measurements.
- [Gateway protocol](https://digitalkin.com/dev/gateway_protocol/index.md): the call-back, the lifecycle messages and the error codes.
- [Deploy and tune](https://digitalkin.com/dev/operations/index.md): running Redis, the resilience settings and the timers.
- [Knowledge graph](https://digitalkin.com/dev/knowledge_graph/index.md): the local engine and the rules.
- [Limits and refusals](https://digitalkin.com/dev/limits/index.md): every limit and default behind the numbers above.
