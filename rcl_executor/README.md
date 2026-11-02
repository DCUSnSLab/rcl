# rcl_executor

`rcl_executor` is an executor core with a C interface.
rclcpp and rclpy use it to select ready entities and hand them to their own dispatch code.

The core does not poll an rcl wait set.
It installs readiness callbacks on rcl subscriptions, services, clients, events and guard conditions, keeps per-clock timer deadlines, and wakes waiting threads through a futex on Linux (a condition variable elsewhere).
Ready entities are taken in rounds; the comment above `rcl_executor_create()` in `executor.h` describes the order.

Thread safety and allocation of each function are listed in its attribute table in `executor.h`.
After registration, `rcl_executor_notify()`, `rcl_executor_wait()`, `rcl_executor_next()` and `rcl_executor_complete()` do not allocate; `test_rules` checks this with memory_tools.
Errors are returned as `rcl_ret_t` or `RCL_EXECUTOR_ERROR` with the rcl error string set; the scheduler is compiled without exceptions.
A timer's rcl callback runs in `rcl_executor_next()` outside the executor lock, so it may call the executor.

## Functions in `rcl_executor/executor.h`

Lifetime:

- `rcl_executor_create()`: allocates an executor with the reentrant group 0.
- `rcl_executor_destroy()`: stops waiters, removes all registrations and frees the executor. If a readiness callback cannot be cleared, the executor is left allocated, because the middleware may still call it.
- `rcl_executor_reset()`: clears the stop and interrupt flags and ends the current round.

Handles, which outlive the executor and can be used from other threads:

- `rcl_executor_get_handle()`: returns a handle to the executor's wake state.
- `rcl_executor_handle_destroy()`: frees a handle.
- `rcl_executor_wake()`: wakes waiting threads.
- `rcl_executor_interrupt()`: wakes waiting threads and sets the interrupt flag.
- `rcl_executor_stop()`: sets the stop flag, so that wait and next return `RCL_EXECUTOR_STOPPED`.

Groups:

- `rcl_executor_add_group()`: adds a mutually exclusive or reentrant group, or re-enables a removed one.
- `rcl_executor_remove_group()`: disables a group so that its entities are no longer selected.

Registrations and work:

- `rcl_executor_add()`: registers an rcl entity, a timer, a timer observer, a waitable or a work entry in a group.
- `rcl_executor_remove()`: unregisters an entity and clears its readiness callback.
- `rcl_executor_set_order()`: sets the position of a registration within its kind in a round.
- `rcl_executor_notify()`: adds readiness credits to a registration.

Waiting and claiming:

- `rcl_executor_wait()`: blocks until work is ready, the timeout expires, a wake arrives or the executor stops.
- `rcl_executor_next()`: claims one ready item and calls the rcl timer if the item is a timer.
- `rcl_executor_next_excluding()`: like `rcl_executor_next()`, but skips the given registrations.
- `rcl_executor_complete()`: releases a claimed item by its token.

## Functions in `rcl_executor/trace.h`

- `rcl_executor_trace_contract_1()`: marks the version of the trace anchor arguments.
- `rcl_executor_set_trace_client()`: records which client library (rclcpp, rclpy, rclrs or other) drives the executor.
- `rcl_executor_trace_claim()`: anchor called when an item is claimed, with the item, its group and the client.
- `rcl_executor_trace_wait_enter()`: anchor called when `rcl_executor_wait()` starts.
- `rcl_executor_trace_wait_exit()`: anchor called when `rcl_executor_wait()` returns, with its result.
- `rcl_executor_trace_item_claimed()`: anchor called when an item is claimed, with its registration, type and group.
- `rcl_executor_trace_item_completed()`: anchor called when an item is completed.

The anchors have empty bodies and are not inlined, so uprobes can attach to them.

## Options

The package reads no environment variables and has no build options.
