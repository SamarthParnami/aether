# Aether

> *The rare, fluid element once thought to fill all space and connect everything.*

Aether is the greenfield real-time backbone for Inclass — a high-availability, high-SLA online
meeting platform with live **state sharing** across participants, redundant meeting backends
(LiveKit / Dyte), and seamless recovery **without reloading the tab**.

This folder holds the design and planning docs for the build.

## Documents

| Doc | Audience | What it is |
|-----|----------|------------|
| [01-design-backbone.md](01-design-backbone.md) | Engineering (deep) | The actionable design: why, the 3-phase plan, **Phase 1 in depth**, locked decisions, the quantitative "what happens if" FAQ, and the test strategy. |
| [02-brief-engineering.md](02-brief-engineering.md) | Engineering (skim) | One-page eng brief: the shape of the system, the headline decisions, what Phase 1 ships. |
| [03-brief-leadership.md](03-brief-leadership.md) | PM / Leadership | Plain-language: the problem, why we're rebuilding, the phased plan, risk & SLA posture. |
| [04-phase1-implementation-plan.md](04-phase1-implementation-plan.md) | Engineering | **The build plan:** stack decisions (Go backend · React frontend · Protobuf/Buf contract), tooling/testing/workflow grounded in current best practices, and the **incremental PR-by-PR sequence** for Phase 1. |
| [docs/09-cost.md](docs/09-cost.md) | Engineering / Leadership | **Running cost:** the workload model, the monthly cost of each component at 200 / 1,000 / 5,000 concurrent classes, and the cheaper-by-default decisions with what any extra spend buys. |
| [docs/10-capacity.md](docs/10-capacity.md) | Engineering | **One-node capacity:** how many classes one node carries, measured on a quiet machine, what it costs in CPU and memory, where the CPU goes, and what that means for the number of nodes. |
| [docs/TESTING.md](docs/TESTING.md) | Engineering | **Testing:** every test layer (unit, DST, integration, chaos, soak, flaky, mutation, security), what each proves, how to run it locally and where CI runs it. |
| [docs/DEBUGGING.md](docs/DEBUGGING.md) | Engineering | **Debugging:** reproducing a CI failure (seeds, shuffle, services), the race detector, hangs, pprof/metrics, chaos violations, gotchas. |

## Stack (decided)

- **Backend:** Go (`gateway` + `room-runtime`). **Frontend:** React + TypeScript. **SDK:** TypeScript.
- **Contract:** Protobuf + Buf (`buf breaking` enforces the frozen contract); Go↔TS reducer parity via golden vectors.
- **Truth:** DynamoDB (per-room conditional-write log). **Hot tail / fan-out / leases:** Redis + Dynamo leases.
- See [04](04-phase1-implementation-plan.md) §1 for full rationale; [01](01-design-backbone.md) §5 for the
  conceptual map. Both docs reflect the Go/React/Protobuf decision.

## Status

Design / pre-build. Architecture has converged; Phase 1 not yet started.

## The one-line architecture

> One disposable WebSocket per client. Correctness via **recovery** (sequence cursor + idempotent
> replay + ack-after-persist), not via redundant connections. A **per-room quorum log** is the only
> source of truth; everything else (socket nodes, Redis) is disposable and rebuildable.
> Redundancy lives in **many interchangeable nodes across AZs + fast re-homing**, not in the client.
