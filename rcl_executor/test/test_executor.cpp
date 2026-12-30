// Copyright 2026 nev
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0 Unless required by applicable law or agreed to in
// writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

#include <gtest/gtest.h>
#include <rcl_executor/executor.h>
#include <rcl/rcl.h>
#include <rcl/error_handling.h>
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <thread>
#include <mutex>
#include <unordered_map>
#include <vector>

class Core : public ::testing::Test
{
protected:
  rcl_executor_t * executor = nullptr;
  rcl_executor_handle_t * handle = nullptr;
  void SetUp() override
  {
    ASSERT_EQ(RCL_RET_OK, rcl_executor_create(&executor));
    handle = rcl_executor_get_handle(executor);
  }
  void TearDown() override
  {
    rcl_executor_destroy(executor);
    rcl_executor_handle_destroy(handle);
  }
  uint64_t add(uint64_t group = 0)
  {
    uint64_t id = 0;
    EXPECT_EQ(RCL_RET_OK,
      rcl_executor_add(executor, RCL_EXECUTOR_WORK, nullptr, nullptr, group, &id));
    return id;
  }
};

// Claims, dispatches and completes items on the calling thread until the executor stops.
template<typename Dispatch>
void drive(rcl_executor_t * executor, Dispatch dispatch)
{
  for (;; ) {
    auto status = rcl_executor_wait(executor, -1);
    if (status == RCL_EXECUTOR_STOPPED) {return;}
    ASSERT_NE(RCL_EXECUTOR_ERROR, status);
    rcl_executor_item_t item{};
    status = rcl_executor_next(executor, &item);
    ASSERT_NE(RCL_EXECUTOR_ERROR, status);
    if (status != RCL_EXECUTOR_READY) {continue;}
    dispatch(item);
    ASSERT_EQ(RCL_RET_OK, rcl_executor_complete(executor, item.token));
  }
}

// Clients key groups by address, so a removed group's key returns as a new group of another type.
TEST_F(Core, removed_group_key_is_reused_with_another_type)
{
  ASSERT_EQ(RCL_RET_OK, rcl_executor_add_group(executor, 1, RCL_EXECUTOR_MUTUALLY_EXCLUSIVE));
  auto old = add(1);
  ASSERT_EQ(RCL_RET_OK, rcl_executor_remove(executor, old));
  ASSERT_EQ(RCL_RET_OK, rcl_executor_remove_group(executor, 1));
  ASSERT_EQ(RCL_RET_OK, rcl_executor_add_group(executor, 1, RCL_EXECUTOR_REENTRANT));
  EXPECT_NE(RCL_RET_OK, rcl_executor_add_group(executor, 1, RCL_EXECUTOR_MUTUALLY_EXCLUSIVE));
  rcl_reset_error();
  auto a = add(1);
  ASSERT_EQ(RCL_RET_OK, rcl_executor_notify(executor, a, 2));
  rcl_executor_item_t first{}, second{};
  ASSERT_EQ(RCL_EXECUTOR_READY, rcl_executor_next(executor, &first));
  // One take per entity and round; the next round claims it again while the first runs.
  ASSERT_EQ(RCL_EXECUTOR_TIMEOUT, rcl_executor_next(executor, &second));
  ASSERT_EQ(RCL_EXECUTOR_READY, rcl_executor_next(executor, &second));
  EXPECT_EQ(RCL_RET_OK, rcl_executor_complete(executor, first.token));
  EXPECT_EQ(RCL_RET_OK, rcl_executor_complete(executor, second.token));
}

TEST_F(Core, no_spin_when_only_busy_groups_have_work)
{
  ASSERT_EQ(RCL_RET_OK, rcl_executor_add_group(executor, 1, RCL_EXECUTOR_MUTUALLY_EXCLUSIVE));
  auto id = add(1);
  ASSERT_EQ(RCL_RET_OK, rcl_executor_notify(executor, id, 2));
  rcl_executor_item_t item{};
  ASSERT_EQ(RCL_EXECUTOR_READY, rcl_executor_next(executor, &item));
  while (rcl_executor_wait(executor, 0) == RCL_EXECUTOR_INTERRUPTED) {}
  auto start = std::chrono::steady_clock::now();
  EXPECT_EQ(RCL_EXECUTOR_TIMEOUT, rcl_executor_wait(executor, 20000000));
  EXPECT_GE(std::chrono::steady_clock::now() - start, std::chrono::milliseconds(19));
  EXPECT_EQ(RCL_RET_OK, rcl_executor_complete(executor, item.token));
}

TEST_F(Core, work_passed_over_for_a_busy_group_goes_first)
{
  ASSERT_EQ(RCL_RET_OK, rcl_executor_add_group(executor, 1, RCL_EXECUTOR_MUTUALLY_EXCLUSIVE));
  std::vector<uint64_t> ids{add(1), add(1), add(1)};
  for (auto id : ids) {
    ASSERT_EQ(RCL_RET_OK, rcl_executor_notify(executor, id, 9));
  }
  std::vector<uint64_t> claimed;
  while (claimed.size() < 9) {
    rcl_executor_item_t item{}, other{};
    if (rcl_executor_next(executor, &item) != RCL_EXECUTOR_READY) {continue;}
    claimed.push_back(item.registration);
    // Another thread looks for work while the group is busy.
    EXPECT_EQ(RCL_EXECUTOR_TIMEOUT, rcl_executor_next(executor, &other));
    EXPECT_EQ(RCL_EXECUTOR_TIMEOUT, rcl_executor_next(executor, &other));
    ASSERT_EQ(RCL_RET_OK, rcl_executor_complete(executor, item.token));
  }
  for (auto id : ids) {
    EXPECT_EQ(3, std::count(claimed.begin(), claimed.end(), id));
  }
}

TEST_F(Core, retained_handle_and_signal_stop)
{
  static rcl_executor_handle_t * signal_handle;
  signal_handle = handle;
  auto previous = std::signal(SIGUSR1, [](int) {rcl_executor_stop(signal_handle);});
  std::thread sender([] {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
      std::raise(SIGUSR1);
    });
  while (rcl_executor_wait(executor, -1) != RCL_EXECUTOR_STOPPED) {}
  sender.join();
  std::signal(SIGUSR1, previous);
  rcl_executor_destroy(executor);
  executor = nullptr;
  errno = EDOM;
  rcl_executor_wake(handle);
  rcl_executor_interrupt(handle);
  rcl_executor_stop(handle);
  EXPECT_EQ(EDOM, errno);
}

TEST_F(Core, guard_coalesces_and_timer_advances_at_claim)
{
  auto allocator = rcl_get_default_allocator();
  auto options = rcl_get_zero_initialized_init_options();
  ASSERT_EQ(RCL_RET_OK, rcl_init_options_init(&options, allocator));
  auto context = rcl_get_zero_initialized_context();
  ASSERT_EQ(RCL_RET_OK, rcl_init(0, nullptr, &options, &context));
  auto gc = rcl_get_zero_initialized_guard_condition();
  ASSERT_EQ(RCL_RET_OK,
    rcl_guard_condition_init(&gc, &context, rcl_guard_condition_get_default_options()));
  for (int i = 0; i < 5; ++i) {
    ASSERT_EQ(RCL_RET_OK, rcl_trigger_guard_condition(&gc));
                                                                                       }
  uint64_t guard_id;
  ASSERT_EQ(RCL_RET_OK,
    rcl_executor_add(executor, RCL_EXECUTOR_GUARD_CONDITION, &gc, nullptr, 0, &guard_id));
  rcl_executor_item_t item{};
  ASSERT_EQ(RCL_EXECUTOR_READY, rcl_executor_next(executor, &item));
  EXPECT_EQ(1u, item.count);
  ASSERT_EQ(RCL_RET_OK, rcl_executor_complete(executor, item.token));
  EXPECT_EQ(RCL_EXECUTOR_TIMEOUT, rcl_executor_next(executor, &item));
  EXPECT_EQ(RCL_RET_OK, rcl_executor_remove(executor, guard_id));
  rcl_clock_t clock;
  ASSERT_EQ(RCL_RET_OK, rcl_clock_init(RCL_ROS_TIME, &clock, &allocator));
  ASSERT_EQ(RCL_RET_OK, rcl_enable_ros_time_override(&clock));
  ASSERT_EQ(RCL_RET_OK, rcl_set_ros_time_override(&clock, 1000000000));
  auto timer = rcl_get_zero_initialized_timer();
  ASSERT_EQ(RCL_RET_OK,
    rcl_timer_init2(&timer, &clock, &context, 1000000000, nullptr, allocator, true));
  uint64_t timer_id;
  ASSERT_EQ(RCL_RET_OK,
    rcl_executor_add(executor, RCL_EXECUTOR_TIMER, &timer, nullptr, 0, &timer_id));
  ASSERT_EQ(RCL_RET_OK, rcl_set_ros_time_override(&clock, 2000000000));
  ASSERT_EQ(RCL_EXECUTOR_READY, rcl_executor_next(executor, &item));
  EXPECT_EQ(2000000000, item.timer_info.expected_call_time);
  EXPECT_EQ(RCL_RET_OK, rcl_executor_complete(executor, item.token));
  ASSERT_EQ(RCL_RET_OK, rcl_set_ros_time_override(&clock, 500000000));
  EXPECT_EQ(RCL_EXECUTOR_TIMEOUT, rcl_executor_next(executor, &item));
  EXPECT_EQ(RCL_RET_OK, rcl_executor_remove(executor, timer_id));
  EXPECT_EQ(RCL_RET_OK, rcl_timer_fini(&timer));
  EXPECT_EQ(RCL_RET_OK, rcl_clock_fini(&clock));
  EXPECT_EQ(RCL_RET_OK, rcl_guard_condition_fini(&gc));
  EXPECT_EQ(RCL_RET_OK, rcl_shutdown(&context));
  EXPECT_EQ(RCL_RET_OK, rcl_context_fini(&context));
  EXPECT_EQ(RCL_RET_OK, rcl_init_options_fini(&options));
}

TEST_F(Core, equivalent_clock_handles_do_not_multiply_deadline_queries)
{
  struct Source
  {
    int reads = 0;
    static rcl_ret_t now(void * data, rcl_time_point_value_t * value)
    {
      ++static_cast<Source *>(data)->reads;
      *value = 0;
      return RCL_RET_OK;
    }
  } source;
  auto allocator = rcl_get_default_allocator();
  auto options = rcl_get_zero_initialized_init_options();
  ASSERT_EQ(RCL_RET_OK, rcl_init_options_init(&options, allocator));
  auto context = rcl_get_zero_initialized_context();
  ASSERT_EQ(RCL_RET_OK, rcl_init(0, nullptr, &options, &context));
  std::vector<rcl_clock_t> clocks(50);
  std::vector<rcl_timer_t> timers(50);
  std::vector<uint64_t> ids(50);
  for (size_t i = 0; i < timers.size(); ++i) {
    ASSERT_EQ(RCL_RET_OK, rcl_clock_init(RCL_STEADY_TIME, &clocks[i], &allocator));
    clocks[i].data = &source;
    clocks[i].get_now = Source::now;
    ASSERT_EQ(RCL_RET_OK, rcl_timer_init2(
        &timers[i], &clocks[i], &context, 1000000000, nullptr, allocator, true));
    ASSERT_EQ(RCL_RET_OK, rcl_executor_add(
        executor, RCL_EXECUTOR_TIMER, &timers[i], nullptr, 0, &ids[i]));
  }
  source.reads = 0;
  rcl_executor_wait(executor, 0);
  EXPECT_LE(source.reads, 2);
  for (size_t i = 0; i < timers.size(); ++i) {
    EXPECT_EQ(RCL_RET_OK, rcl_executor_remove(executor, ids[i]));
    EXPECT_EQ(RCL_RET_OK, rcl_timer_fini(&timers[i]));
    EXPECT_EQ(RCL_RET_OK, rcl_clock_fini(&clocks[i]));
  }
  EXPECT_EQ(RCL_RET_OK, rcl_shutdown(&context));
  EXPECT_EQ(RCL_RET_OK, rcl_context_fini(&context));
  EXPECT_EQ(RCL_RET_OK, rcl_init_options_fini(&options));
}

TEST(CoreRound, wait_set_round_defers_arrivals_and_takes_one_per_entity)
{
  rcl_executor_t * executor;
  ASSERT_EQ(RCL_RET_OK, rcl_executor_create(&executor));
  uint64_t first, second, late;
  ASSERT_EQ(RCL_RET_OK,
    rcl_executor_add(executor, RCL_EXECUTOR_WORK, nullptr, nullptr, 0, &first));
  ASSERT_EQ(RCL_RET_OK,
    rcl_executor_add(executor, RCL_EXECUTOR_WORK, nullptr, nullptr, 0, &second));
  ASSERT_EQ(RCL_RET_OK,
    rcl_executor_add(executor, RCL_EXECUTOR_WORK, nullptr, nullptr, 0, &late));
  ASSERT_EQ(RCL_RET_OK, rcl_executor_set_order(executor, late, 0));
  ASSERT_EQ(RCL_RET_OK, rcl_executor_notify(executor, second, 2));
  ASSERT_EQ(RCL_RET_OK, rcl_executor_notify(executor, first, 2));
  rcl_executor_item_t item;
  ASSERT_EQ(RCL_EXECUTOR_READY, rcl_executor_next(executor, &item));
  EXPECT_EQ(first, item.registration);
  ASSERT_EQ(RCL_RET_OK, rcl_executor_complete(executor, item.token));
  ASSERT_EQ(RCL_RET_OK, rcl_executor_notify(executor, late, 1));
  ASSERT_EQ(RCL_EXECUTOR_READY, rcl_executor_next(executor, &item));
  EXPECT_EQ(second, item.registration);
  ASSERT_EQ(RCL_RET_OK, rcl_executor_complete(executor, item.token));
  EXPECT_EQ(RCL_EXECUTOR_TIMEOUT, rcl_executor_next(executor, &item));
  for (auto expected : {late, first, second}) {
    ASSERT_EQ(RCL_EXECUTOR_READY, rcl_executor_next(executor, &item));
    EXPECT_EQ(expected, item.registration);
    ASSERT_EQ(RCL_RET_OK, rcl_executor_complete(executor, item.token));
  }
  rcl_executor_destroy(executor);
}

TEST(CoreRound, wait_set_skips_busy_groups_without_losing_their_backlog)
{
  rcl_executor_t * executor;
  ASSERT_EQ(RCL_RET_OK, rcl_executor_create(&executor));
  ASSERT_EQ(RCL_RET_OK, rcl_executor_add_group(executor, 1, RCL_EXECUTOR_MUTUALLY_EXCLUSIVE));
  uint64_t first, skipped, other;
  ASSERT_EQ(RCL_RET_OK,
    rcl_executor_add(executor, RCL_EXECUTOR_WORK, nullptr, nullptr, 1, &first));
  ASSERT_EQ(RCL_RET_OK,
    rcl_executor_add(executor, RCL_EXECUTOR_WORK, nullptr, nullptr, 1, &skipped));
  ASSERT_EQ(RCL_RET_OK,
    rcl_executor_add(executor, RCL_EXECUTOR_WORK, nullptr, nullptr, 0, &other));
  for (auto id : {first, skipped, other}) {
    ASSERT_EQ(RCL_RET_OK, rcl_executor_notify(executor, id, 1));
  }
  rcl_executor_item_t held, item;
  ASSERT_EQ(RCL_EXECUTOR_READY, rcl_executor_next(executor, &held));
  EXPECT_EQ(first, held.registration);
  ASSERT_EQ(RCL_EXECUTOR_READY, rcl_executor_next(executor, &item));
  EXPECT_EQ(other, item.registration);
  ASSERT_EQ(RCL_RET_OK, rcl_executor_complete(executor, item.token));
  ASSERT_EQ(RCL_EXECUTOR_TIMEOUT, rcl_executor_next(executor, &item));
  ASSERT_EQ(RCL_RET_OK, rcl_executor_complete(executor, held.token));
  ASSERT_EQ(RCL_EXECUTOR_READY, rcl_executor_wait(executor, 0));
  ASSERT_EQ(RCL_EXECUTOR_READY, rcl_executor_next(executor, &item));
  EXPECT_EQ(skipped, item.registration);
  ASSERT_EQ(RCL_RET_OK, rcl_executor_complete(executor, item.token));
  rcl_executor_destroy(executor);
}

// Readiness a removed registration did not consume belongs to the entity, not to its address.
TEST_F(Core, unconsumed_readiness_stays_with_its_entity)
{
  auto options = rcl_get_zero_initialized_init_options();
  ASSERT_EQ(RCL_RET_OK, rcl_init_options_init(&options, rcl_get_default_allocator()));
  auto context = rcl_get_zero_initialized_context();
  ASSERT_EQ(RCL_RET_OK, rcl_init(0, nullptr, &options, &context));
  auto gc = rcl_get_zero_initialized_guard_condition();
  ASSERT_EQ(RCL_RET_OK,
    rcl_guard_condition_init(&gc, &context, rcl_guard_condition_get_default_options()));
  auto add_guard = [&] {
      uint64_t id = 0;
      EXPECT_EQ(RCL_RET_OK,
        rcl_executor_add(executor, RCL_EXECUTOR_GUARD_CONDITION, &gc, nullptr, 0, &id));
      return id;
    };
  rcl_executor_item_t item{};
  auto id = add_guard();
  ASSERT_EQ(RCL_RET_OK, rcl_trigger_guard_condition(&gc));
  ASSERT_EQ(RCL_RET_OK, rcl_executor_remove(executor, id));

  // The same entity gets it back.
  id = add_guard();
  ASSERT_EQ(RCL_EXECUTOR_READY, rcl_executor_next(executor, &item));
  ASSERT_EQ(RCL_RET_OK, rcl_executor_complete(executor, item.token));
  EXPECT_EQ(RCL_EXECUTOR_TIMEOUT, rcl_executor_next(executor, &item));
  ASSERT_EQ(RCL_RET_OK, rcl_trigger_guard_condition(&gc));
  ASSERT_EQ(RCL_RET_OK, rcl_executor_remove(executor, id));

  // A new entity at the same address does not.
  ASSERT_EQ(RCL_RET_OK, rcl_guard_condition_fini(&gc));
  gc = rcl_get_zero_initialized_guard_condition();
  ASSERT_EQ(RCL_RET_OK,
    rcl_guard_condition_init(&gc, &context, rcl_guard_condition_get_default_options()));
  id = add_guard();
  EXPECT_EQ(RCL_EXECUTOR_TIMEOUT, rcl_executor_next(executor, &item));
  EXPECT_EQ(RCL_RET_OK, rcl_executor_remove(executor, id));
  EXPECT_EQ(RCL_RET_OK, rcl_guard_condition_fini(&gc));
  EXPECT_EQ(RCL_RET_OK, rcl_shutdown(&context));
  EXPECT_EQ(RCL_RET_OK, rcl_context_fini(&context));
  EXPECT_EQ(RCL_RET_OK, rcl_init_options_fini(&options));
}

TEST_F(Core, pending_removal_and_late_notification_are_safe)
{
  auto source = add();
  ASSERT_EQ(RCL_RET_OK, rcl_executor_notify(executor, source, 2));
  rcl_executor_item_t item;
  ASSERT_EQ(RCL_EXECUTOR_READY, rcl_executor_next(executor, &item));
  ASSERT_EQ(RCL_RET_OK, rcl_executor_remove(executor, source));
  ASSERT_EQ(RCL_RET_OK, rcl_executor_notify(executor, source, 1));
  EXPECT_EQ(RCL_RET_OK, rcl_executor_complete(executor, item.token));
  EXPECT_EQ(RCL_EXECUTOR_TIMEOUT, rcl_executor_next(executor, &item));
  EXPECT_EQ(RCL_EXECUTOR_TIMEOUT, rcl_executor_next(executor, &item));
}

TEST_F(Core, timer_created_while_spinning_follows_a_backward_jump)
{
  using namespace std::chrono_literals;
  constexpr int64_t second = 1000000000;
  auto allocator = rcl_get_default_allocator();
  auto options = rcl_get_zero_initialized_init_options();
  ASSERT_EQ(RCL_RET_OK, rcl_init_options_init(&options, allocator));
  auto context = rcl_get_zero_initialized_context();
  ASSERT_EQ(RCL_RET_OK, rcl_init(0, nullptr, &options, &context));
  rcl_clock_t clock;
  ASSERT_EQ(RCL_RET_OK, rcl_clock_init(RCL_ROS_TIME, &clock, &allocator));
  ASSERT_EQ(RCL_RET_OK, rcl_enable_ros_time_override(&clock));
  ASSERT_EQ(RCL_RET_OK, rcl_set_ros_time_override(&clock, 1000 * second));
  struct State
  {
    rcl_clock_t * clock;
    std::mutex mutex;
    std::unordered_map<const void *, std::vector<int64_t>> calls;
  } state{&clock, {}, {}};
  auto first = rcl_get_zero_initialized_timer();
  ASSERT_EQ(RCL_RET_OK,
    rcl_timer_init2(&first, &clock, &context, second / 10, nullptr, allocator, true));
  uint64_t first_id, second_id;
  ASSERT_EQ(RCL_RET_OK,
    rcl_executor_add(executor, RCL_EXECUTOR_TIMER, &first, nullptr, 0, &first_id));
  std::thread spin([&] {
      drive(executor, [&state](const rcl_executor_item_t & item) {
        int64_t now;
        EXPECT_EQ(RCL_RET_OK, rcl_clock_get_now(state.clock, &now));
        std::lock_guard<std::mutex> lock(state.mutex);
        state.calls[item.entity].push_back(now);
      });
    });
  std::this_thread::sleep_for(20ms);
  // Its jump callback runs after the executor's, which was registered with the first timer.
  auto late = rcl_get_zero_initialized_timer();
  ASSERT_EQ(RCL_RET_OK,
    rcl_timer_init2(&late, &clock, &context, second / 10, nullptr, allocator, true));
  ASSERT_EQ(RCL_RET_OK,
    rcl_executor_add(executor, RCL_EXECUTOR_TIMER, &late, nullptr, 0, &second_id));
  for (int64_t t = 1000 * second; t <= 1000 * second + second / 2; t += second / 100) {
    ASSERT_EQ(RCL_RET_OK, rcl_set_ros_time_override(&clock, t));
    std::this_thread::sleep_for(1ms);
  }
  ASSERT_EQ(RCL_RET_OK, rcl_set_ros_time_override(&clock, 900 * second));
  std::this_thread::sleep_for(20ms);
  ASSERT_EQ(RCL_RET_OK, rcl_set_ros_time_override(&clock, 900 * second + second / 10));
  for (auto deadline = std::chrono::steady_clock::now() + 1s;
    std::chrono::steady_clock::now() < deadline; std::this_thread::sleep_for(1ms))
  {
    std::lock_guard<std::mutex> lock(state.mutex);
    auto & calls = state.calls[&late];
    if (!calls.empty() && calls.back() < 1000 * second) {break;}
  }
  rcl_executor_stop(handle);
  spin.join();
  for (const rcl_timer_t * timer : {&first, &late}) {
    auto & calls = state.calls[timer];
    ASSERT_FALSE(calls.empty());
    EXPECT_EQ(900 * second + second / 10, calls.back());
  }
  EXPECT_EQ(RCL_RET_OK, rcl_executor_remove(executor, first_id));
  EXPECT_EQ(RCL_RET_OK, rcl_executor_remove(executor, second_id));
  EXPECT_EQ(RCL_RET_OK, rcl_timer_fini(&first));
  EXPECT_EQ(RCL_RET_OK, rcl_timer_fini(&late));
  EXPECT_EQ(RCL_RET_OK, rcl_clock_fini(&clock));
  EXPECT_EQ(RCL_RET_OK, rcl_shutdown(&context));
  EXPECT_EQ(RCL_RET_OK, rcl_context_fini(&context));
  EXPECT_EQ(RCL_RET_OK, rcl_init_options_fini(&options));
}
