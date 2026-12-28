# Workflow cleanup

A workflow operation can emit a TaskChild with Cleanup set. Register cleanup durably before starting work that acquires resources. Cleanup dependencies are satisfied when their tasks reach any terminal state. Ordinary tasks still require successful dependencies.

Cancellation fences ordinary work and leaves cleanup available to workers. The workflow reaches its terminal state after cleanup finishes. A failed cleanup makes the workflow failed and can be retried through operator controls. Cleanup operations must be idempotent and tolerate resources that were never acquired.

Status exposes State, Outcome, Cleanup and Progress without loading task payloads or results. Outcome describes the main work. Cleanup reports not-required, pending, running, succeeded or failed. Progress counts terminal tasks and total tasks. A different coordinator configuration cannot replace a live epoch while unfinished workflows remain.
