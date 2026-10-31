// Copyright 2026 nev
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0 Unless required by applicable law or agreed to in
// writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

/// @file

#ifndef RCL_EXECUTOR__EXECUTOR_H_
#define RCL_EXECUTOR__EXECUTOR_H_

#include <stddef.h>
#include <stdint.h>
#include <rcl/timer.h>

#if defined(_WIN32)
#ifdef RCL_EXECUTOR_BUILDING_LIBRARY
#define RCL_EXECUTOR_PUBLIC __declspec(dllexport)
#else
#define RCL_EXECUTOR_PUBLIC __declspec(dllimport)
#endif
#else
#define RCL_EXECUTOR_PUBLIC __attribute__((visibility("default")))
#endif

#ifdef __cplusplus
extern "C" {
#endif

typedef struct rcl_executor_s rcl_executor_t;
typedef struct rcl_executor_handle_s rcl_executor_handle_t;
typedef uint64_t rcl_executor_id_t;

typedef enum rcl_executor_group_type_e
{
  RCL_EXECUTOR_MUTUALLY_EXCLUSIVE,
  RCL_EXECUTOR_REENTRANT
} rcl_executor_group_type_t;

typedef enum rcl_executor_entity_type_e
{
  RCL_EXECUTOR_SUBSCRIPTION,
  RCL_EXECUTOR_TIMER,
  RCL_EXECUTOR_SERVICE,
  RCL_EXECUTOR_CLIENT,
  RCL_EXECUTOR_EVENT,
  RCL_EXECUTOR_GUARD_CONDITION,
  RCL_EXECUTOR_WORK,
  // Waitables that advance their own timers in take_data() register observers.
  RCL_EXECUTOR_TIMER_OBSERVER,
  RCL_EXECUTOR_WAITABLE
} rcl_executor_entity_type_t;

typedef enum rcl_executor_result_e
{
  RCL_EXECUTOR_READY,
  RCL_EXECUTOR_TIMEOUT,
  RCL_EXECUTOR_INTERRUPTED,
  RCL_EXECUTOR_STOPPED,
  RCL_EXECUTOR_ERROR
} rcl_executor_result_t;

typedef void (*rcl_executor_work_fn)(void * context);

typedef struct rcl_executor_item_s
{
  rcl_executor_id_t registration;
  uint64_t token;
  rcl_executor_entity_type_t type;
  const void * entity;
  void * context;
  size_t count;
  rcl_timer_call_info_t timer_info;
  rcl_executor_work_fn function;
} rcl_executor_item_t;

typedef void (*rcl_executor_dispatch_fn)(const rcl_executor_item_t * item, void * context);

// Selection follows the rclcpp wait set: one readiness snapshot per round, one take per entity,
// in wait-set slot order: timers, subscriptions, services, clients, then waitables
// (event/guard/work/observer). New readiness, including timers becoming due mid-round, waits
// for the next round. Busy exclusive groups are omitted from new rounds; within a round their
// timers remain, while other entities are consumed and skipped. When a round is exhausted,
// rcl_executor_next() returns RCL_EXECUTOR_TIMEOUT and the next call starts a new round.
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | Yes
 * Thread-Safe        | Yes
 * Uses Atomics       | No
 * Lock-Free          | Yes
 */
RCL_EXECUTOR_PUBLIC
rcl_ret_t rcl_executor_create(rcl_executor_t ** executor);
// Clients supply their entity collection slot ordinal; defaults to registration order.
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | No
 * Thread-Safe        | Yes
 * Uses Atomics       | No
 * Lock-Free          | No
 */
RCL_EXECUTOR_PUBLIC
rcl_ret_t rcl_executor_set_order(
  rcl_executor_t * executor, rcl_executor_id_t registration, uint64_t order);
// Stop and join drivers and finish outstanding claims before destroying the executor.
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | Yes
 * Thread-Safe        | No
 * Uses Atomics       | Yes
 * Lock-Free          | No
 */
RCL_EXECUTOR_PUBLIC
void rcl_executor_destroy(rcl_executor_t * executor);

// Handles outlive the executor. Acquire and release outside signal handlers.
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | Yes
 * Thread-Safe        | Yes
 * Uses Atomics       | Yes
 * Lock-Free          | Yes
 */
RCL_EXECUTOR_PUBLIC
rcl_executor_handle_t * rcl_executor_get_handle(rcl_executor_t * executor);
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | Yes
 * Thread-Safe        | Yes [1]
 * Uses Atomics       | Yes
 * Lock-Free          | Yes
 * <i>[1] not concurrently with another call that uses the same handle</i>
 */
RCL_EXECUTOR_PUBLIC
void rcl_executor_handle_destroy(rcl_executor_handle_t * handle);
// These three operations preserve errno and are async-signal-safe on Linux.
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | No
 * Thread-Safe        | Yes
 * Uses Atomics       | Yes
 * Lock-Free          | Yes [1]
 * <i>[1] on Linux; other platforms notify a std::condition_variable</i>
 */
RCL_EXECUTOR_PUBLIC
void rcl_executor_wake(rcl_executor_handle_t * handle);
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | No
 * Thread-Safe        | Yes
 * Uses Atomics       | Yes
 * Lock-Free          | Yes [1]
 * <i>[1] on Linux; other platforms notify a std::condition_variable</i>
 */
RCL_EXECUTOR_PUBLIC
void rcl_executor_interrupt(rcl_executor_handle_t * handle);
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | No
 * Thread-Safe        | Yes
 * Uses Atomics       | Yes
 * Lock-Free          | Yes [1]
 * <i>[1] on Linux; other platforms notify a std::condition_variable</i>
 */
RCL_EXECUTOR_PUBLIC
void rcl_executor_stop(rcl_executor_handle_t * handle);
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | Maybe [1]
 * Thread-Safe        | Yes
 * Uses Atomics       | Yes
 * Lock-Free          | No
 * <i>[1] only to free an entity that was removed during the current round</i>
 */
RCL_EXECUTOR_PUBLIC
void rcl_executor_reset(rcl_executor_t * executor);

/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | Yes
 * Thread-Safe        | Yes
 * Uses Atomics       | Yes
 * Lock-Free          | No
 */
RCL_EXECUTOR_PUBLIC
rcl_ret_t rcl_executor_add_group(
  rcl_executor_t * executor, uint64_t group, rcl_executor_group_type_t type);
// The group's entities are no longer selected; an already claimed item still completes.
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | No
 * Thread-Safe        | Yes
 * Uses Atomics       | Yes
 * Lock-Free          | No
 */
RCL_EXECUTOR_PUBLIC
rcl_ret_t rcl_executor_remove_group(rcl_executor_t * executor, uint64_t group);

// Entities and their clocks must remain valid until removal finishes; contexts until completion.
// Registration owns the entity's readiness/reset callback slot. Group zero is reentrant.
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | Yes
 * Thread-Safe        | Yes
 * Uses Atomics       | Yes
 * Lock-Free          | No
 */
RCL_EXECUTOR_PUBLIC
rcl_ret_t rcl_executor_add(
  rcl_executor_t * executor, rcl_executor_entity_type_t type, const void * entity,
  void * context, uint64_t group, rcl_executor_id_t * registration);
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | Yes
 * Thread-Safe        | Yes
 * Uses Atomics       | Yes
 * Lock-Free          | No
 */
RCL_EXECUTOR_PUBLIC
rcl_ret_t rcl_executor_remove(rcl_executor_t * executor, rcl_executor_id_t registration);
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | Yes
 * Thread-Safe        | Yes
 * Uses Atomics       | Yes
 * Lock-Free          | No
 */
RCL_EXECUTOR_PUBLIC
rcl_ret_t rcl_executor_notify(
  rcl_executor_t * executor, rcl_executor_id_t registration, size_t count);
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | Yes
 * Thread-Safe        | Yes
 * Uses Atomics       | Yes
 * Lock-Free          | No
 */
RCL_EXECUTOR_PUBLIC
rcl_ret_t rcl_executor_post(
  rcl_executor_t * executor, rcl_executor_work_fn function, void * context, uint64_t group);

// Timeout is in nanoseconds, negative for unlimited. A wake returns INTERRUPTED for recollection.
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | Yes
 * Thread-Safe        | Yes
 * Uses Atomics       | Yes
 * Lock-Free          | No
 */
RCL_EXECUTOR_PUBLIC
rcl_executor_result_t rcl_executor_wait(rcl_executor_t * executor, int64_t timeout_ns);
// Claims one readiness credit, rotating entries with remaining credits to the back of the queue.
// Guard triggers merge into one credit. Timers advance here, before language dispatch.
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | Yes
 * Thread-Safe        | Yes
 * Uses Atomics       | Yes
 * Lock-Free          | No
 */
RCL_EXECUTOR_PUBLIC
rcl_executor_result_t rcl_executor_next(rcl_executor_t * executor, rcl_executor_item_t * item);
// A spin_some pass excludes registrations it has already dispatched before claiming a timer.
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | Yes
 * Thread-Safe        | Yes
 * Uses Atomics       | Yes
 * Lock-Free          | No
 */
RCL_EXECUTOR_PUBLIC
rcl_executor_result_t rcl_executor_next_excluding(
  rcl_executor_t * executor, rcl_executor_item_t * item,
  const rcl_executor_id_t * excluded, size_t excluded_count);
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | Yes
 * Thread-Safe        | Yes
 * Uses Atomics       | Yes
 * Lock-Free          | No
 */
RCL_EXECUTOR_PUBLIC
rcl_ret_t rcl_executor_complete(rcl_executor_t * executor, uint64_t token);

// Dispatch must not throw through the C boundary. Each item is completed after dispatch returns.
/**
 * Attribute          | Adherence
 * ------------------ | -------------
 * Allocates Memory   | Yes
 * Thread-Safe        | Yes [1]
 * Uses Atomics       | Yes
 * Lock-Free          | No
 * <i>[1] one spin runs at a time; a concurrent call returns #RCL_RET_ERROR</i>
 */
RCL_EXECUTOR_PUBLIC
rcl_ret_t rcl_executor_spin(
  rcl_executor_t * executor, size_t threads, rcl_executor_dispatch_fn dispatch, void * context);

#ifdef __cplusplus
}
#endif
#endif  // RCL_EXECUTOR__EXECUTOR_H_
