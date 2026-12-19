// Copyright 2026 nev
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0 Unless required by applicable law or agreed to in
// writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

#include <atomic>
#include <chrono>
#include <memory>
#include <thread>

#include "gtest/gtest.h"
#include "osrf_testing_tools_cpp/memory_tools/memory_tools.hpp"
#include "rcl/error_handling.h"
#include "rcl/rcl.h"
#include "rcl_executor/executor.h"

namespace memory_tools = osrf_testing_tools_cpp::memory_tools;

namespace
{
// Runs function on a detached thread and reports whether it returned within the limit, so a
// deadlock or an endless loop fails the test instead of hanging it.
template<typename F>
bool finishes(F function, std::chrono::seconds limit = std::chrono::seconds(5))
{
  auto done = std::make_shared<std::atomic<bool>>(false);
  std::thread([function, done]() mutable {function(); done->store(true);}).detach();
  auto end = std::chrono::steady_clock::now() + limit;
  while (!done->load() && std::chrono::steady_clock::now() < end) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  return done->load();
}

struct Rcl
{
  rcl_allocator_t allocator = rcl_get_default_allocator();
  rcl_init_options_t options = rcl_get_zero_initialized_init_options();
  rcl_context_t context = rcl_get_zero_initialized_context();
  Rcl()
  {
    EXPECT_EQ(RCL_RET_OK, rcl_init_options_init(&options, allocator));
    EXPECT_EQ(RCL_RET_OK, rcl_init(0, nullptr, &options, &context));
  }
  ~Rcl()
  {
    EXPECT_EQ(RCL_RET_OK, rcl_shutdown(&context));
    EXPECT_EQ(RCL_RET_OK, rcl_context_fini(&context));
    EXPECT_EQ(RCL_RET_OK, rcl_init_options_fini(&options));
  }
};

rcl_executor_t * timer_target = nullptr;
rcl_executor_id_t timer_work = 0;
std::atomic<rcl_ret_t> timer_notify_result{RCL_RET_ERROR};

void notify_from_timer(rcl_timer_t *, int64_t, uintptr_t)
{
  timer_notify_result = rcl_executor_notify(timer_target, timer_work, 1);
}
}  // namespace

// A registration whose readiness callback cannot be cleared must not keep destroy looping.
TEST(Rules, destroy_returns_when_a_callback_cannot_be_cleared)
{
  Rcl rcl;
  auto gc = rcl_get_zero_initialized_guard_condition();
  ASSERT_EQ(RCL_RET_OK,
    rcl_guard_condition_init(&gc, &rcl.context, rcl_guard_condition_get_default_options()));
  rcl_executor_t * executor = nullptr;
  ASSERT_EQ(RCL_RET_OK, rcl_executor_create(&executor));
  rcl_executor_id_t id;
  ASSERT_EQ(RCL_RET_OK,
    rcl_executor_add(executor, RCL_EXECUTOR_GUARD_CONDITION, &gc, nullptr, 0, &id));
  ASSERT_EQ(RCL_RET_OK, rcl_guard_condition_fini(&gc));
  EXPECT_TRUE(finishes([executor] {rcl_executor_destroy(executor);}));
  rcl_reset_error();
}

// A timer's C callback runs inside rcl_executor_next; it may call back into the executor.
TEST(Rules, timer_callback_runs_outside_the_executor_lock)
{
  Rcl rcl;
  rcl_clock_t clock;
  ASSERT_EQ(RCL_RET_OK, rcl_clock_init(RCL_ROS_TIME, &clock, &rcl.allocator));
  ASSERT_EQ(RCL_RET_OK, rcl_enable_ros_time_override(&clock));
  ASSERT_EQ(RCL_RET_OK, rcl_set_ros_time_override(&clock, 1000));
  auto timer = rcl_get_zero_initialized_timer();
  ASSERT_EQ(RCL_RET_OK,
    rcl_timer_init2(&timer, &clock, &rcl.context, 1000, notify_from_timer, rcl.allocator, true));
  rcl_executor_t * executor = nullptr;
  ASSERT_EQ(RCL_RET_OK, rcl_executor_create(&executor));
  timer_target = executor;
  ASSERT_EQ(RCL_RET_OK,
    rcl_executor_add(executor, RCL_EXECUTOR_WORK, nullptr, nullptr, 0, &timer_work));
  rcl_executor_id_t timer_id;
  ASSERT_EQ(RCL_RET_OK,
    rcl_executor_add(executor, RCL_EXECUTOR_TIMER, &timer, nullptr, 0, &timer_id));
  ASSERT_EQ(RCL_RET_OK, rcl_set_ros_time_override(&clock, 2000));
  auto item = std::make_shared<rcl_executor_item_t>();
  auto status = std::make_shared<rcl_executor_result_t>(RCL_EXECUTOR_ERROR);
  ASSERT_TRUE(finishes([executor, item, status] {
      *status = rcl_executor_next(executor, item.get());
    }))
    << "rcl_executor_next deadlocked in the timer callback";
  ASSERT_EQ(RCL_EXECUTOR_READY, *status);
  EXPECT_EQ(RCL_EXECUTOR_TIMER, item->type);
  EXPECT_EQ(RCL_RET_OK, timer_notify_result.load());
  EXPECT_EQ(RCL_RET_OK, rcl_executor_complete(executor, item->token));
  rcl_executor_destroy(executor);
  EXPECT_EQ(RCL_RET_OK, rcl_timer_fini(&timer));
  EXPECT_EQ(RCL_RET_OK, rcl_clock_fini(&clock));
}

// Invalid arguments are reported as return codes, not as caught exceptions.
TEST(Rules, invalid_arguments_return_invalid_argument)
{
  rcl_executor_t * executor = nullptr;
  ASSERT_EQ(RCL_RET_OK, rcl_executor_create(&executor));
  EXPECT_EQ(RCL_RET_INVALID_ARGUMENT, rcl_executor_complete(executor, 12345));
  rcl_reset_error();
  EXPECT_EQ(RCL_RET_INVALID_ARGUMENT, rcl_executor_set_order(executor, 99, 1));
  rcl_reset_error();
  EXPECT_EQ(RCL_RET_INVALID_ARGUMENT, rcl_executor_remove_group(executor, 7));
  rcl_reset_error();
  rcl_executor_id_t id;
  EXPECT_EQ(RCL_RET_INVALID_ARGUMENT,
    rcl_executor_add(executor, RCL_EXECUTOR_WORK, nullptr, nullptr, 7, &id));
  rcl_reset_error();
  ASSERT_EQ(RCL_RET_OK, rcl_executor_add_group(executor, 7, RCL_EXECUTOR_REENTRANT));
  EXPECT_EQ(RCL_RET_INVALID_ARGUMENT,
    rcl_executor_add_group(executor, 7, RCL_EXECUTOR_MUTUALLY_EXCLUSIVE));
  rcl_reset_error();
  rcl_executor_destroy(executor);
}

// After registration, the per-cycle calls (notify, wait, next, complete) do not allocate.
TEST(Rules, per_cycle_calls_do_not_allocate)
{
  Rcl rcl;
  auto gc = rcl_get_zero_initialized_guard_condition();
  ASSERT_EQ(RCL_RET_OK,
    rcl_guard_condition_init(&gc, &rcl.context, rcl_guard_condition_get_default_options()));
  rcl_clock_t clock;
  ASSERT_EQ(RCL_RET_OK, rcl_clock_init(RCL_ROS_TIME, &clock, &rcl.allocator));
  ASSERT_EQ(RCL_RET_OK, rcl_enable_ros_time_override(&clock));
  int64_t now = 1000;
  ASSERT_EQ(RCL_RET_OK, rcl_set_ros_time_override(&clock, now));
  auto timer = rcl_get_zero_initialized_timer();
  ASSERT_EQ(RCL_RET_OK,
    rcl_timer_init2(&timer, &clock, &rcl.context, 1000, nullptr, rcl.allocator, true));
  rcl_executor_t * executor = nullptr;
  ASSERT_EQ(RCL_RET_OK, rcl_executor_create(&executor));
  ASSERT_EQ(RCL_RET_OK, rcl_executor_add_group(executor, 1, RCL_EXECUTOR_MUTUALLY_EXCLUSIVE));
  rcl_executor_id_t work, exclusive, guard, timer_id;
  ASSERT_EQ(RCL_RET_OK, rcl_executor_add(executor, RCL_EXECUTOR_WORK, nullptr, nullptr, 0, &work));
  ASSERT_EQ(RCL_RET_OK,
    rcl_executor_add(executor, RCL_EXECUTOR_WORK, nullptr, nullptr, 1, &exclusive));
  ASSERT_EQ(RCL_RET_OK,
    rcl_executor_add(executor, RCL_EXECUTOR_GUARD_CONDITION, &gc, nullptr, 0, &guard));
  ASSERT_EQ(RCL_RET_OK,
    rcl_executor_add(executor, RCL_EXECUTOR_TIMER, &timer, nullptr, 0, &timer_id));

  size_t claimed = 0;
  bool watch = false;
  // Only the executor calls are checked; rcl may allocate in its own calls.
  auto checked = [&](auto call) {
      if (watch) {EXPECT_NO_MEMORY_OPERATIONS({call();});} else {call();}
    };
  auto cycle = [&] {
      checked([&] {EXPECT_EQ(RCL_RET_OK, rcl_executor_notify(executor, work, 2));});
      checked([&] {EXPECT_EQ(RCL_RET_OK, rcl_executor_notify(executor, exclusive, 1));});
      // The guard's readiness callback runs the executor's enqueue inside the trigger.
      checked([&] {EXPECT_EQ(RCL_RET_OK, rcl_trigger_guard_condition(&gc));});
      now += 1000;
      EXPECT_EQ(RCL_RET_OK, rcl_set_ros_time_override(&clock, now));
      rcl_executor_item_t first, second;
      for (;; ) {
        rcl_executor_result_t status;
        checked([&] {status = rcl_executor_wait(executor, 0);});
        if (status != RCL_EXECUTOR_READY) {break;}
        checked([&] {status = rcl_executor_next(executor, &first);});
        if (status != RCL_EXECUTOR_READY) {continue;}
        ++claimed;
        // Two claims in flight at once, as with two executor threads.
        checked([&] {status = rcl_executor_next(executor, &second);});
        checked([&] {EXPECT_EQ(RCL_RET_OK, rcl_executor_complete(executor, first.token));});
        if (status == RCL_EXECUTOR_READY) {
          ++claimed;
          checked([&] {EXPECT_EQ(RCL_RET_OK, rcl_executor_complete(executor, second.token));});
        }
      }
    };
  for (int i = 0; i < 3; ++i) {
    cycle();
                                       }

  memory_tools::initialize();
  memory_tools::on_unexpected_malloc([]() {ADD_FAILURE() << "unexpected malloc";});
  memory_tools::on_unexpected_realloc([]() {ADD_FAILURE() << "unexpected realloc";});
  memory_tools::on_unexpected_calloc([]() {ADD_FAILURE() << "unexpected calloc";});
  memory_tools::on_unexpected_free([]() {ADD_FAILURE() << "unexpected free";});
  memory_tools::enable_monitoring();
  claimed = 0;
  watch = true;
  for (int i = 0; i < 10; ++i) {
    cycle();
                                        }
  watch = false;
  memory_tools::disable_monitoring();
  memory_tools::uninitialize();
  EXPECT_EQ(50u, claimed);

  rcl_executor_destroy(executor);
  EXPECT_EQ(RCL_RET_OK, rcl_timer_fini(&timer));
  EXPECT_EQ(RCL_RET_OK, rcl_clock_fini(&clock));
  EXPECT_EQ(RCL_RET_OK, rcl_guard_condition_fini(&gc));
}
