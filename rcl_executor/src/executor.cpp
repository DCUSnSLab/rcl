// Copyright 2026 nev
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0 Unless required by applicable law or agreed to in
// writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

#include "rcl_executor/executor.h"

#include <rcl/client.h>
#include <rcl/error_handling.h>
#include <rcl/event.h>
#include <rcl/guard_condition.h>
#include <rcl/service.h>
#include <rcl/subscription.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <climits>
#include <condition_variable>
#include <deque>
#include <memory>
#include <mutex>
#include <new>
#include <unordered_map>
#include <utility>
#include <vector>
#ifdef __linux__
#include <linux/futex.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

#include "rcl_executor/trace.h"

namespace
{
using Steady = std::chrono::steady_clock;
using Ns = std::chrono::nanoseconds;

// The middleware reports a sample once, to the callback installed at that time. Credits a removed
// registration did not consume stay here for the next registration of the same handle.
std::mutex residual_mutex;
std::unordered_map<const void *, size_t> residual;

// A futex word and its sleeper count. A ringer that sees no sleeper is seen by the next
// sleeper's futex compare.
struct Word
{
  alignas(64) std::atomic<uint32_t> value{0};
  std::atomic<uint32_t> sleepers{0};
};

struct Control
{
  // Flags in the low bits: 1 stop, 2 interrupt.
  Word bell;
  std::atomic<uint32_t> heard{0};
#ifndef __linux__
  std::mutex mutex;
  std::condition_variable condition;
#endif

  void wake(Word & word, uint32_t add, int threads) noexcept
  {
    word.value.fetch_add(add, std::memory_order_seq_cst);
#ifdef __linux__
    if (word.sleepers.load(std::memory_order_seq_cst)) {
      syscall(SYS_futex, &word.value, FUTEX_WAKE_PRIVATE, threads, nullptr, nullptr, 0);
    }
#else
    (void)threads;
    condition.notify_all();
#endif
  }

  void ring(uint32_t flag = 0, int threads = INT_MAX) noexcept
  {
    int saved = errno;
    if (flag) {bell.value.fetch_or(flag, std::memory_order_seq_cst);}
    wake(bell, 4, threads);
    errno = saved;
  }

  void sleep(Word & word, uint32_t expected, int64_t ns)
  {
    word.sleepers.fetch_add(1, std::memory_order_seq_cst);
#ifdef __linux__
    timespec timeout{};
    if (ns >= 0) {
      timeout.tv_sec = ns / 1000000000;
      timeout.tv_nsec = ns % 1000000000;
    }
    syscall(SYS_futex, &word.value, FUTEX_WAIT_PRIVATE, expected,
      ns < 0 ? nullptr : &timeout, nullptr, 0);
#else
    {
      std::unique_lock<std::mutex> lock(mutex);
      auto changed = [&] {return word.value.load(std::memory_order_acquire) != expected;};
      if (ns < 0) {condition.wait(lock, changed);} else {condition.wait_for(lock, Ns(ns), changed);}
    }
#endif
    word.sleepers.fetch_sub(1, std::memory_order_relaxed);
  }
};
static_assert(std::atomic<uint32_t>::is_always_lock_free,
    "signal handles require lock-free atomics");

struct Entry;
struct Group
{
  explicit Group(rcl_executor_group_type_t value)
  : type(value) {}
  rcl_executor_group_type_t type;
  size_t active = 0;
  bool enabled = true;
};
struct Clock
{
  uint64_t id;
  rcl_clock_t * clock;
  Control * control;
  std::atomic<bool> dirty{true};
  std::vector<Entry *> heap;
  void exchange(size_t a, size_t b);
  void up(size_t index);
  void down(size_t index);
  void insert(Entry & entry);
  void erase(Entry & entry);

  // Deadlines a jump moves are reported per timer, after rcl stores them (timer_changed).
  // A jump still wakes the waiters to compare the deadlines against the new time.
  static void jump(const rcl_time_jump_t *, bool before, void * data)
  {
    if (!before) {
      static_cast<Clock *>(data)->changed();
    }
  }

  void changed() noexcept
  {
    control->ring();
  }
};
struct Entry
{
  rcl_executor_t * owner;
  rcl_executor_id_t id;
  rcl_executor_entity_type_t type;
  const void * entity;
  void * context;
  uint64_t group;
  uint64_t order = 0;
  // Set when ready work was passed over for its busy exclusive group; the lowest goes first.
  uint64_t passed_over = 0;
  size_t pending = 0;
  size_t active = 0;
  bool registered = true;
  bool in_heap = false;
  // A timer whose rcl call runs outside the executor lock.
  bool calling = false;
  size_t position = 0;
  int64_t deadline = 0;
  Clock * clock = nullptr;
  rcl_clock_t * timer_clock = nullptr;
};

void Clock::exchange(size_t a, size_t b)
{
  std::swap(heap[a], heap[b]);
  heap[a]->position = a;
  heap[b]->position = b;
}

bool earlier(const Entry * a, const Entry * b)
{
  return a->deadline < b->deadline || (a->deadline == b->deadline && a->id < b->id);
}

void Clock::up(size_t index)
{
  while (index > 0) {
    size_t parent = (index - 1) / 2;
    if (!earlier(heap[index], heap[parent])) {break;}
    exchange(index, parent);
    index = parent;
  }
}

void Clock::down(size_t index)
{
  for (;; ) {
    size_t child = index * 2 + 1;
    if (child >= heap.size()) {break;}
    if (child + 1 < heap.size() && earlier(heap[child + 1], heap[child])) {++child;}
    if (!earlier(heap[child], heap[index])) {break;}
    exchange(index, child);
    index = child;
  }
}

void Clock::insert(Entry & entry)
{
  entry.position = heap.size();
  entry.in_heap = true;
  heap.push_back(&entry);
  up(entry.position);
}

void Clock::erase(Entry & entry)
{
  size_t index = entry.position;
  exchange(index, heap.size() - 1);
  heap.pop_back();
  entry.in_heap = false;
  if (index < heap.size()) {
    if (index > 0 && earlier(heap[index], heap[(index - 1) / 2])) {up(index);} else {down(index);}
  }
}

// Claims are slots reused across cycles; a token is the slot index and its use serial.
struct Claim
{
  std::shared_ptr<Entry> entry;
  uint32_t serial = 0;
  bool used = false;
};
}  // namespace

struct rcl_executor_handle_s
{
  std::shared_ptr<Control> control;
};

struct rcl_executor_s
{
  std::shared_ptr<Control> control = std::make_shared<Control>();
  std::mutex mutex;
  std::unordered_map<uint64_t, Group> groups{{0, Group{RCL_EXECUTOR_REENTRANT}}};
  std::unordered_map<rcl_executor_id_t, std::shared_ptr<Entry>> entries;
  std::unordered_map<uint64_t, std::unique_ptr<Clock>> clocks;
  // Capacity for every registration is reserved in add, so the cycle calls never grow these.
  std::vector<std::shared_ptr<Entry>> ready;
  std::vector<std::shared_ptr<Entry>> round;
  std::vector<Claim> claims;
  std::vector<uint32_t> free_claims;
  bool in_round = false;
  uint64_t sequence = 0;
  uint64_t clock_sequence = 0;
  uint64_t passed_over_sequence = 0;
  rcl_executor_trace_client_t trace_client = RCL_EXECUTOR_TRACE_OTHER;

  static void notification(const void * data, size_t count)
  {
    auto entry = const_cast<Entry *>(static_cast<const Entry *>(data));
    auto self = entry->owner;
    {
      std::lock_guard<std::mutex> lock(self->mutex);
      auto found = self->entries.find(entry->id);
      if (!entry->registered || found == self->entries.end()) {
        keep_residual(*entry, count);
        return;
      }
      self->enqueue(found->second, count);
    }
    self->control->ring(0, 1);
  }

  // shortcut: a sample that arrives while its registration is being removed allocates a map
  // node here; replace the map with a slot in the entity when a test shows this race matters.
  static void keep_residual(const Entry & entry, size_t count)
  {
    if (count == 0) {return;}
    std::lock_guard<std::mutex> lock(residual_mutex);
    residual[entry.entity] += count;
  }

  static size_t take_residual(const Entry & entry)
  {
    std::lock_guard<std::mutex> lock(residual_mutex);
    auto found = residual.find(entry.entity);
    if (found == residual.end()) {return 0;}
    auto count = found->second;
    residual.erase(found);
    return count;
  }

  static void timer_changed(const void * data, size_t)
  {
    auto entry = static_cast<const Entry *>(data);
    entry->clock->dirty.store(true, std::memory_order_release);
    entry->clock->changed();
  }

  static rcl_ret_t callback(Entry & e, bool install)
  {
    auto cb = install ? notification : nullptr;
    const void * data = install ? &e : nullptr;
    switch (e.type) {
      case RCL_EXECUTOR_SUBSCRIPTION:
        return rcl_subscription_set_executor_callback(
          static_cast<const rcl_subscription_t *>(e.entity), cb, data);
      case RCL_EXECUTOR_SERVICE:
        return rcl_service_set_executor_callback(
          static_cast<const rcl_service_t *>(e.entity), cb, data);
      case RCL_EXECUTOR_CLIENT:
        return rcl_client_set_executor_callback(
          static_cast<const rcl_client_t *>(e.entity), cb, data);
      case RCL_EXECUTOR_EVENT:
        return rcl_event_set_executor_callback(
          static_cast<const rcl_event_t *>(e.entity), cb, data);
      case RCL_EXECUTOR_GUARD_CONDITION:
        return rcl_guard_condition_set_on_trigger_callback(
          const_cast<rcl_guard_condition_t *>(static_cast<const rcl_guard_condition_t *>(e.entity)),
          cb, data);
      case RCL_EXECUTOR_TIMER:
      case RCL_EXECUTOR_TIMER_OBSERVER:
        {
          auto timer = static_cast<const rcl_timer_t *>(e.entity);
          auto changed = install ? timer_changed : nullptr;
          auto result = rcl_timer_set_on_schedule_change_callback(timer, changed, data);
          if (result != RCL_RET_OK) {return result;}
          return rcl_timer_set_on_reset_callback(const_cast<rcl_timer_t *>(timer), changed, data);
        }
      case RCL_EXECUTOR_WORK:
      case RCL_EXECUTOR_WAITABLE:
        return RCL_RET_OK;
    }
    return RCL_RET_INVALID_ARGUMENT;
  }

  void enqueue(const std::shared_ptr<Entry> & entry, size_t count)
  {
    if (!entry->registered || count == 0) {return;}
    if (entry->pending == 0) {ready.push_back(entry);}
    if (entry->type == RCL_EXECUTOR_GUARD_CONDITION || entry->type == RCL_EXECUTOR_TIMER ||
      entry->type == RCL_EXECUTOR_TIMER_OBSERVER || entry->type == RCL_EXECUTOR_WAITABLE)
    {
      entry->pending = 1;
    } else {
      entry->pending += count;
    }
  }

  void unready(const std::shared_ptr<Entry> & entry)
  {
    auto found = std::find(ready.begin(), ready.end(), entry);
    if (found != ready.end()) {ready.erase(found);}
  }

  rcl_ret_t schedule(Entry & entry)
  {
    auto & clock = *entry.clock;
    if (entry.in_heap) {
      clock.erase(entry);
    }
    if (entry.pending != 0 || !entry.registered || entry.calling ||
      (entry.type == RCL_EXECUTOR_TIMER_OBSERVER && entry.active != 0))
    {
      return RCL_RET_OK;
    }
    auto timer = static_cast<const rcl_timer_t *>(entry.entity);
    bool canceled = false;
    auto result = rcl_timer_is_canceled(timer, &canceled);
    if (result != RCL_RET_OK || canceled) {return result;}
    int64_t deadline;
    result = rcl_timer_get_next_call_time(timer, &deadline);
    if (result != RCL_RET_OK) {return result;}
    entry.deadline = deadline;
    clock.insert(entry);
    return RCL_RET_OK;
  }

  // Moves due timers to the ready queue and stores the time to the next deadline (-1: none).
  rcl_ret_t timers(int64_t * delay)
  {
    *delay = -1;
    for (auto & pair : clocks) {
      auto & clock = *pair.second;
      if (clock.dirty.exchange(false, std::memory_order_acq_rel)) {
        for (auto & entry : entries) {
          if (entry.second->clock != &clock) {continue;}
          auto result = schedule(*entry.second);
          if (result != RCL_RET_OK) {return result;}
        }
      }
      int64_t now;
      auto result = rcl_clock_get_now(clock.clock, &now);
      if (result != RCL_RET_OK) {return result;}
      while (!clock.heap.empty() && clock.heap.front()->deadline <= now) {
        auto entry = clock.heap.front();
        clock.erase(*entry);
        bool is_ready;
        result = rcl_timer_is_ready(static_cast<const rcl_timer_t *>(entry->entity), &is_ready);
        if (result != RCL_RET_OK) {return result;}
        if (!is_ready) {
          result = schedule(*entry);
          if (result != RCL_RET_OK) {return result;}
          continue;
        }
        auto found = entries.find(entry->id);
        if (found != entries.end()) {enqueue(found->second, 1);}
      }
      bool ros = false;
      if (clock.clock->type == RCL_ROS_TIME) {
        result = rcl_is_enabled_ros_time_override(clock.clock, &ros);
        if (result != RCL_RET_OK) {return result;}
      }
      if (ros || clock.heap.empty()) {continue;}
      int64_t remaining = std::max<int64_t>(0, clock.heap.front()->deadline - now);
      if (*delay < 0 || remaining < *delay) {*delay = remaining;}
    }
    return RCL_RET_OK;
  }

  bool eligible(const Entry & entry)
  {
    if (!entry.registered || !entry.pending) {return false;}
    auto found = groups.find(entry.group);
    if (found == groups.end()) {return false;}
    const auto & group = found->second;
    return group.enabled && (group.type == RCL_EXECUTOR_REENTRANT || group.active == 0);
  }

  // Without this, the first slot of an exclusive group would run every time the group is free.
  void pass_over(Entry & entry)
  {
    if (entry.passed_over || !entry.registered || !entry.pending) {return;}
    auto found = groups.find(entry.group);
    if (found != groups.end() && found->second.type != RCL_EXECUTOR_REENTRANT &&
      found->second.active != 0)
    {
      entry.passed_over = ++passed_over_sequence;
    }
  }

  static int kind(const Entry & entry)
  {
    switch (entry.type) {
      case RCL_EXECUTOR_TIMER: return 0;
      case RCL_EXECUTOR_SUBSCRIPTION: return 1;
      case RCL_EXECUTOR_SERVICE: return 2;
      case RCL_EXECUTOR_CLIENT: return 3;
      default: return 4;
    }
  }

  void start_round()
  {
    round.clear();
    for (auto & entry : ready) {
      if (eligible(*entry)) {round.push_back(entry);} else {pass_over(*entry);}
    }
    std::sort(round.begin(), round.end(), [](const auto & a, const auto & b) {
        // UINT64_MAX when never passed over.
        if (a->passed_over != b->passed_over) {return a->passed_over - 1 < b->passed_over - 1;}
        if (kind(*a) != kind(*b)) {return kind(*a) < kind(*b);}
        if (a->order != b->order) {return a->order < b->order;}
        return a->id < b->id;
      });
  }

  std::shared_ptr<Entry> select(const rcl_executor_id_t * excluded, size_t count)
  {
    auto allowed = [&](const auto & entry) {
        return count == 0 || std::find(excluded, excluded + count, entry->id) == excluded + count;
      };
    if (!in_round) {start_round(); in_round = true;}
    for (auto it = round.begin(); it != round.end(); ) {
      auto entry = *it;
      if (!eligible(*entry)) {
        pass_over(*entry);
        if (entry->registered && entry->pending && entry->type == RCL_EXECUTOR_TIMER) {
          ++it;
        } else {
          it = round.erase(it);
        }
        continue;
      }
      if (!allowed(entry)) {++it; continue;}
      round.erase(it);
      entry->passed_over = 0;
      return entry;
    }
    in_round = false;
    return nullptr;
  }

  // Grows the claim pool only when more items are in flight than registrations.
  void reserve(size_t registrations)
  {
    ready.reserve(registrations);
    round.reserve(registrations);
    while (claims.size() < registrations) {
      free_claims.push_back(static_cast<uint32_t>(claims.size()));
      claims.emplace_back();
    }
    free_claims.reserve(claims.size());
  }

  uint64_t claim(const std::shared_ptr<Entry> & entry)
  {
    if (free_claims.empty()) {reserve(claims.size() + 1);}
    auto index = free_claims.back();
    free_claims.pop_back();
    auto & slot = claims[index];
    slot.entry = entry;
    slot.used = true;
    ++slot.serial;
    ++groups.find(entry->group)->second.active;
    ++entry->active;
    return (static_cast<uint64_t>(slot.serial) << 32) | index;
  }

  Claim * find_claim(uint64_t token)
  {
    auto index = static_cast<uint32_t>(token & 0xffffffffu);
    auto serial = static_cast<uint32_t>(token >> 32);
    if (index >= claims.size() || !claims[index].used || claims[index].serial != serial) {
      return nullptr;
    }
    return &claims[index];
  }

  // Returns the entry of a released claim; the caller holds the lock.
  std::shared_ptr<Entry> release(Claim & slot)
  {
    auto entry = std::move(slot.entry);
    slot.entry.reset();
    slot.used = false;
    free_claims.push_back(static_cast<uint32_t>(&slot - claims.data()));
    --groups.find(entry->group)->second.active;
    --entry->active;
    return entry;
  }

  bool any_eligible()
  {
    return std::any_of(ready.begin(), ready.end(),
             [this](const auto & entry) {return eligible(*entry);});
  }

  rcl_ret_t complete(uint64_t token)
  {
    std::lock_guard<std::mutex> lock(mutex);
    auto slot = find_claim(token);
    if (!slot) {
      RCL_SET_ERROR_MSG("unknown completion token");
      return RCL_RET_INVALID_ARGUMENT;
    }
    auto entry = release(*slot);
    const auto & group = groups.find(entry->group)->second;
    bool observer = entry->registered && entry->type == RCL_EXECUTOR_TIMER_OBSERVER;
    rcl_ret_t result = RCL_RET_OK;
    if (observer) {
      result = schedule(*entry);
    }
    rcl_executor_trace_item_completed(this, entry->id);
    // Only a released group or a rescheduled observer can change what waiters see.
    if (observer || (group.type == RCL_EXECUTOR_MUTUALLY_EXCLUSIVE && any_eligible())) {
      control->ring(0, 1);
    }
    return result;
  }

  rcl_ret_t add_clock(Entry & entry)
  {
    rcl_clock_t * clock;
    auto result = rcl_timer_clock(static_cast<const rcl_timer_t *>(entry.entity), &clock);
    if (result != RCL_RET_OK) {return result;}
    entry.timer_clock = clock;
    auto found = std::find_if(clocks.begin(), clocks.end(), [clock](const auto & pair) {
          auto existing = pair.second->clock;
          if (clock->type == RCL_ROS_TIME) {return existing == clock;}
          return existing->type == clock->type && existing->get_now == clock->get_now &&
                 existing->data == clock->data;
        });
    if (found == clocks.end()) {
      auto manager = std::make_unique<Clock>();
      manager->id = ++clock_sequence;
      manager->clock = clock;
      manager->control = control.get();
      if (clock->type == RCL_ROS_TIME) {
        rcl_jump_threshold_t threshold{true, {1}, {-1}};
        result = rcl_clock_add_jump_callback(clock, threshold, Clock::jump, manager.get());
        if (result != RCL_RET_OK) {return result;}
      }
      auto id = manager->id;
      found = clocks.emplace(id, std::move(manager)).first;
    }
    entry.clock = found->second.get();
    entry.clock->heap.reserve(entries.size() + 1);
    return RCL_RET_OK;
  }
};

extern "C"
{
rcl_ret_t rcl_executor_create(rcl_executor_t ** executor)
{
  *executor = new (std::nothrow) rcl_executor_t();
  if (!*executor) {
    RCL_SET_ERROR_MSG("executor allocation failed");
    return RCL_RET_BAD_ALLOC;
  }
  return RCL_RET_OK;
}

rcl_ret_t rcl_executor_remove_group(rcl_executor_t * executor, uint64_t group)
{
  std::lock_guard<std::mutex> lock(executor->mutex);
  auto found = executor->groups.find(group);
  if (found == executor->groups.end()) {
    RCL_SET_ERROR_MSG("unknown group");
    return RCL_RET_INVALID_ARGUMENT;
  }
  found->second.enabled = false;
  executor->control->ring();
  return RCL_RET_OK;
}

rcl_ret_t rcl_executor_set_order(
  rcl_executor_t * executor, rcl_executor_id_t registration, uint64_t order)
{
  std::lock_guard<std::mutex> lock(executor->mutex);
  auto found = executor->entries.find(registration);
  if (found == executor->entries.end()) {
    RCL_SET_ERROR_MSG("unknown registration");
    return RCL_RET_INVALID_ARGUMENT;
  }
  found->second->order = order;
  return RCL_RET_OK;
}

void rcl_executor_destroy(rcl_executor_t * executor)
{
  if (!executor) {return;}
  executor->control->ring(1);
  std::vector<rcl_executor_id_t> ids;
  {
    std::lock_guard<std::mutex> lock(executor->mutex);
    ids.reserve(executor->entries.size());
    for (const auto & pair : executor->entries) {
      ids.push_back(pair.first);
    }
  }
  // Each registration is removed once. One whose readiness callback could not be cleared may
  // still be called by the middleware, so the executor is then left allocated.
  bool cleared = true;
  for (auto id : ids) {
    if (rcl_executor_remove(executor, id) != RCL_RET_OK) {
      rcl_reset_error();
      cleared = false;
    }
  }
  for (auto & pair : executor->clocks) {
    auto result = rcl_clock_remove_jump_callback(pair.second->clock, Clock::jump,
        pair.second.get());
    if (result != RCL_RET_OK) {
      rcl_reset_error();
      cleared = false;
    }
  }
  if (cleared) {delete executor;}
}

rcl_executor_handle_t * rcl_executor_get_handle(rcl_executor_t * executor)
{
  return new (std::nothrow) rcl_executor_handle_t{executor->control};
}
void rcl_executor_handle_destroy(rcl_executor_handle_t * handle) {delete handle;}
void rcl_executor_wake(rcl_executor_handle_t * handle) {handle->control->ring();}
void rcl_executor_interrupt(rcl_executor_handle_t * handle) {handle->control->ring(2);}
void rcl_executor_stop(rcl_executor_handle_t * handle) {handle->control->ring(1);}
void rcl_executor_reset(rcl_executor_t * executor)
{
  executor->control->bell.value.fetch_and(~uint32_t(3), std::memory_order_acq_rel);
  std::lock_guard<std::mutex> lock(executor->mutex);
  executor->round.clear();
  executor->in_round = false;
}

rcl_ret_t rcl_executor_add_group(
  rcl_executor_t * executor, uint64_t group, rcl_executor_group_type_t type)
{
  std::lock_guard<std::mutex> lock(executor->mutex);
  auto inserted = executor->groups.emplace(group, Group{type});
  auto & value = inserted.first->second;
  if (!inserted.second && value.type != type) {
    if (value.enabled) {
      RCL_SET_ERROR_MSG("group type cannot change");
      return RCL_RET_INVALID_ARGUMENT;
    }
    value.type = type;
  }
  if (!value.enabled) {
    value.enabled = true;
    executor->control->ring();
  }
  return RCL_RET_OK;
}

rcl_ret_t rcl_executor_add(
  rcl_executor_t * executor, rcl_executor_entity_type_t type, const void * entity,
  void * context, uint64_t group, rcl_executor_id_t * registration)
{
  auto entry = std::make_shared<Entry>();
  entry->owner = executor;
  entry->type = type;
  entry->entity = entity;
  entry->context = context;
  entry->group = group;
  {
    std::lock_guard<std::mutex> lock(executor->mutex);
    auto found = executor->groups.find(group);
    if (found == executor->groups.end() || !found->second.enabled) {
      RCL_SET_ERROR_MSG("unknown group");
      return RCL_RET_INVALID_ARGUMENT;
    }
    if (type == RCL_EXECUTOR_TIMER || type == RCL_EXECUTOR_TIMER_OBSERVER) {
      auto result = executor->add_clock(*entry);
      if (result != RCL_RET_OK) {return result;}
    }
    entry->id = ++executor->sequence;
    entry->order = entry->id;
    executor->entries.emplace(entry->id, entry);
    executor->reserve(executor->entries.size());
    if (entry->clock) {
      auto result = executor->schedule(*entry);
      if (result != RCL_RET_OK) {
        entry->registered = false;
        if (entry->in_heap) {entry->clock->erase(*entry);}
        executor->entries.erase(entry->id);
        return result;
      }
    }
  }
  // Middleware may synchronously replay existing readiness while installing the callback.
  auto result = rcl_executor_t::callback(*entry, true);
  if (result != RCL_RET_OK) {
    rcl_error_string_t error = rcl_get_error_string();
    rcl_reset_error();
    if (rcl_executor_remove(executor, entry->id) != RCL_RET_OK) {rcl_reset_error();}
    RCL_SET_ERROR_MSG(error.str);
    return result;
  }
  if (entry->entity && !entry->clock) {
    std::lock_guard<std::mutex> lock(executor->mutex);
    executor->enqueue(entry, rcl_executor_t::take_residual(*entry));
  }
  *registration = entry->id;
  executor->control->ring();
  return RCL_RET_OK;
}

rcl_ret_t rcl_executor_remove(rcl_executor_t * executor, rcl_executor_id_t registration)
{
  std::shared_ptr<Entry> entry;
  {
    std::lock_guard<std::mutex> lock(executor->mutex);
    auto found = executor->entries.find(registration);
    if (found == executor->entries.end()) {return RCL_RET_OK;}
    entry = found->second;
    entry->registered = false;
    if (entry->in_heap) {
      entry->clock->erase(*entry);
    }
  }
  // Clearing a readiness callback joins in-flight middleware callbacks.
  auto result = rcl_executor_t::callback(*entry, false);
  if (result != RCL_RET_OK) {return result;}
  std::lock_guard<std::mutex> lock(executor->mutex);
  if (entry->entity && !entry->clock) {
    rcl_executor_t::keep_residual(*entry, entry->pending);
  }
  executor->entries.erase(registration);
  executor->unready(entry);
  auto clock = entry->clock;
  if (clock) {
    auto remaining = std::find_if(executor->entries.begin(), executor->entries.end(),
        [clock](const auto & pair) {return pair.second->clock == clock;});
    if (remaining == executor->entries.end()) {
      if (clock->clock->type == RCL_ROS_TIME) {
        result = rcl_clock_remove_jump_callback(clock->clock, Clock::jump, clock);
      }
      executor->clocks.erase(clock->id);
    } else {
      clock->clock = remaining->second->timer_clock;
    }
  }
  executor->control->ring();
  return result;
}

rcl_ret_t rcl_executor_notify(
  rcl_executor_t * executor, rcl_executor_id_t registration, size_t count)
{
  {
    std::lock_guard<std::mutex> lock(executor->mutex);
    auto found = executor->entries.find(registration);
    if (found == executor->entries.end()) {return RCL_RET_OK;}
    executor->enqueue(found->second, count);
  }
  executor->control->ring();
  return RCL_RET_OK;
}

static rcl_executor_result_t wait_impl(rcl_executor_t * executor, int64_t timeout_ns)
{
  auto start = Steady::now();
  auto & control = *executor->control;
  for (;; ) {
    auto seen = control.bell.value.load(std::memory_order_acquire);
    if (seen & 1) {return RCL_EXECUTOR_STOPPED;}
    int64_t delay;
    {
      std::lock_guard<std::mutex> lock(executor->mutex);
      if (executor->timers(&delay) != RCL_RET_OK) {return RCL_EXECUTOR_ERROR;}
      if (executor->any_eligible()) {
        return RCL_EXECUTOR_READY;
      }
    }
    auto heard = control.heard.exchange(seen, std::memory_order_acq_rel);
    if (seen != heard) {
      return RCL_EXECUTOR_INTERRUPTED;
    }
    if (timeout_ns >= 0) {
      auto remaining = timeout_ns - std::chrono::duration_cast<Ns>(Steady::now() - start).count();
      if (remaining <= 0) {return RCL_EXECUTOR_TIMEOUT;}
      if (delay < 0 || remaining < delay) {delay = remaining;}
    }
    control.sleep(control.bell, seen, delay);
  }
}

rcl_executor_result_t rcl_executor_wait(rcl_executor_t * executor, int64_t timeout_ns)
{
  rcl_executor_trace_wait_enter(executor, timeout_ns);
  auto result = wait_impl(executor, timeout_ns);
  rcl_executor_trace_wait_exit(executor, result);
  return result;
}

rcl_executor_result_t rcl_executor_next(rcl_executor_t * executor, rcl_executor_item_t * item)
{
  return rcl_executor_next_excluding(executor, item, nullptr, 0);
}

rcl_executor_result_t rcl_executor_next_excluding(
  rcl_executor_t * executor, rcl_executor_item_t * item,
  const rcl_executor_id_t * excluded, size_t excluded_count)
{
  std::unique_lock<std::mutex> lock(executor->mutex);
  if (executor->control->bell.value.load(std::memory_order_acquire) & 1) {
    return RCL_EXECUTOR_STOPPED;
  }
  int64_t delay;
  if (executor->timers(&delay) != RCL_RET_OK) {return RCL_EXECUTOR_ERROR;}
  std::shared_ptr<Entry> entry;
  for (;; ) {
    entry = executor->select(excluded, excluded_count);
    if (!entry) {return RCL_EXECUTOR_TIMEOUT;}
    executor->unready(entry);
    --entry->pending;
    if (entry->pending) {executor->ready.push_back(entry);}
    if (entry->clock) {
      bool ready;
      if (rcl_timer_is_ready(static_cast<const rcl_timer_t *>(entry->entity), &ready) !=
        RCL_RET_OK)
      {
        return RCL_EXECUTOR_ERROR;
      }
      if (!ready) {
        if (executor->schedule(*entry) != RCL_RET_OK) {return RCL_EXECUTOR_ERROR;}
        continue;
      }
    }
    break;
  }
  *item = {};
  item->registration = entry->id;
  item->type = entry->type;
  item->entity = entry->entity;
  item->context = entry->context;
  item->count = 1;
  item->token = executor->claim(entry);
  if (entry->type == RCL_EXECUTOR_TIMER) {
    // The timer's C callback runs in this call and may call back into the executor. The claim
    // keeps its group busy and `calling` keeps the timer out of the heap meanwhile.
    entry->calling = true;
    lock.unlock();
    auto result = rcl_timer_call_with_info(
      const_cast<rcl_timer_t *>(static_cast<const rcl_timer_t *>(entry->entity)),
      &item->timer_info);
    lock.lock();
    entry->calling = false;
    auto scheduled = entry->registered ? executor->schedule(*entry) : RCL_RET_OK;
    if (result != RCL_RET_OK || scheduled != RCL_RET_OK) {
      executor->release(*executor->find_claim(item->token));
      return result == RCL_RET_TIMER_CANCELED ? RCL_EXECUTOR_TIMEOUT : RCL_EXECUTOR_ERROR;
    }
  }
  rcl_executor_trace_item_claimed(executor, entry->id, entry->type, entry->group);
  rcl_executor_trace_claim(executor, item, entry->group, executor->trace_client);
  // Readiness wakes one thread; it passes the wake on while claimable work remains. A thread
  // not yet asleep saw this work under the lock, or sleeps only until its next timer deadline.
  if (executor->control->bell.sleepers.load(std::memory_order_seq_cst) &&
    executor->any_eligible())
  {
    executor->control->ring(0, 1);
  }
  return RCL_EXECUTOR_READY;
}

rcl_ret_t rcl_executor_complete(rcl_executor_t * executor, uint64_t token)
{
  return executor->complete(token);
}
}  // extern "C"

rcl_ret_t rcl_executor_set_trace_client(
  rcl_executor_t * executor, rcl_executor_trace_client_t client)
{
  std::lock_guard<std::mutex> lock(executor->mutex);
  executor->trace_client = client;
  return RCL_RET_OK;
}

int rcl_executor_trace_contract_1(void) {return 1;}
