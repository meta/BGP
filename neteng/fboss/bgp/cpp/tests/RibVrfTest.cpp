/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <chrono>
#include <memory>
#include <optional>
#include <thread>
#include <vector>

#include <folly/CancellationToken.h>
#include <folly/IPAddress.h>
#include <folly/OperationCancelled.h>
#include <folly/coro/Collect.h>
#include <folly/coro/CurrentExecutor.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Timeout.h>
#include <folly/futures/Future.h>
#include <gtest/gtest.h>

/*
 * Lets the tests reach protected and private RibBase members, such as
 * cancelAndJoinTasks(), pendingFibBatchVrfs_ and nexthopInfoMap_.
 */
#define RibBase_TEST_FRIENDS                                                \
  friend class RibVrfNexthopTest;                                           \
  FRIEND_TEST(                                                              \
      VrfProgrammingRequestsTest,                                           \
      CancelAndJoinTasksStopsEveryVrfOnEventBaseThread);                    \
  FRIEND_TEST(                                                              \
      VrfProgrammingRequestsTest, StoppedVrfIgnoresInitialPathComputation); \
  FRIEND_TEST(                                                              \
      VrfProgrammingRequestsTest, NhVrfPendingFibBatchTracksLifecycle);     \
  FRIEND_TEST(VrfProgrammingRequestsTest, NhVrfBulkCleanupWaitsForAllBatches);

#include "neteng/fboss/bgp/cpp/common/Consts.h"
#include "neteng/fboss/bgp/cpp/lib/BgpStructs.h"
#include "neteng/fboss/bgp/cpp/rib/RibBB.h"
#include "neteng/fboss/bgp/cpp/rib/RibVrf.h"
#undef RibBase_TEST_FRIENDS
#include "neteng/fboss/bgp/cpp/tests/Utils.h"

namespace facebook::bgp {

namespace {
constexpr std::chrono::milliseconds kPopTimeout{50};

folly::coro::movable_task<VrfId> popVrfId(
    RibVrf::VrfProgrammingRequests* requests) {
  co_return (co_await requests->pop()).vrfId();
}
} // namespace

// Supplies the owner RIB that each RibVrf requires; the tests do not use it.
class VrfProgrammingRequestsTest : public ::testing::Test {
 protected:
  BgpGlobalConfig config_{
      65000, // localAsn
      folly::IPAddress("10.0.0.1"), // routerId
      folly::IPAddress("10.0.0.1"), // clusterId
      std::chrono::seconds(30), // holdTime
      std::nullopt, // listenAddr
      std::nullopt, // grRestartTime
      {}, // networksV4
      {}, // networksV6
  };
  nettools::bgplib::MonitoredBackPressuredQueue<RibInMessage> ribInQ_{
      nettools::bgplib::kMaxIngressQueueSize};
  MonitoredMPMCQueue<RibOutMessage> ribOutQ_;
  RibBB owner_{{}, config_, std::nullopt, ribInQ_, ribOutQ_, kDevPlatform};
};

class RibVrfNexthopTest : public ::testing::TestWithParam<bool> {
 protected:
  void verifyUpdate(const NexthopStatus& status) {
    const auto prefix = folly::IPAddress::createNetwork("192.0.2.0/24");
    cache_->addOrUpdateNextHopStatus(
        {NexthopStatus({.ip = nexthop_}, /*isReachable=*/true, 10)});
    auto attrs = std::make_shared<BgpPath>(*buildBgpPathFields(1, 0, 0, 0));
    attrs->setNexthop(nexthop_);
    attrs->publish();
    auto* info = owner_.getNexthopInfo(attrs);
    ASSERT_NE(nullptr, info);

    auto& vrf = owner_.createVrf(fboss::kDefaultVrf);
    vrf.processSingleRibInUpdate(
        peer_, attrs, {prefix, kDefaultPathID}, info, [](RouteInfo& route) {
          return route.unlinkFromNexthopInfo();
        });
    auto& entry = vrf.ribEntries().at(prefix);
    owner_.runBestPathSelection(vrf.ribCounters(), entry);
    ASSERT_FALSE(entry.needPathSelection());
    ASSERT_FALSE(vrf.fibBatchTimer()->isScheduled());

    if (GetParam()) {
      vrf.markRibEoRReceived();
    }
    auto updates = cache_->addOrUpdateNextHopStatus({status});
    ASSERT_EQ(1, updates.size());
    owner_.processRibInNexthopUpdate(RibInNexthopUpdate(std::move(updates)));

    EXPECT_EQ(GetParam(), entry.needPathSelection());
    EXPECT_EQ(GetParam(), vrf.fibBatchTimer()->isScheduled());
    EXPECT_EQ(status.getIgpCost(), info->getIgpCost());
    EXPECT_EQ(status.isResolvedForSelection(), info->isResolvedForSelection());
  }

  const folly::IPAddress nexthop_{"10.0.0.2"};
  const TinyPeerInfo peer_{nexthop_, 65000, 2, BgpSessionType::IBGP, false};
  BgpGlobalConfig config_{makeNexthopTrackingTestConfig()};
  nettools::bgplib::MonitoredBackPressuredQueue<RibInMessage> ribInQ_{
      nettools::bgplib::kMaxIngressQueueSize};
  MonitoredMPMCQueue<RibOutMessage> ribOutQ_;
  std::shared_ptr<NexthopCache> cache_{std::make_shared<NexthopCache>()};
  RibBB owner_{
      {},
      config_,
      std::nullopt,
      ribInQ_,
      ribOutQ_,
      kDevPlatform,
      cache_};
};

TEST_P(RibVrfNexthopTest, CostChangeReselectsAfterDefaultVrfConvergence) {
  verifyUpdate(NexthopStatus({.ip = nexthop_}, /*isReachable=*/true, 20));
}

TEST_P(RibVrfNexthopTest, ResolutionChangeReselectsAfterDefaultVrfConvergence) {
  verifyUpdate(NexthopStatus({.ip = nexthop_}, /*isReachable=*/false));
}

INSTANTIATE_TEST_SUITE_P(
    DefaultVrfConvergence,
    RibVrfNexthopTest,
    ::testing::Bool());

TEST_F(VrfProgrammingRequestsTest, NhVrfPendingFibBatchTracksLifecycle) {
  const auto prefix = folly::IPAddress::createNetwork("10.1.0.0/24");
  auto& first = owner_.createVrf(1);
  auto& second = owner_.createVrf(2);
  auto& entry = first.ribEntries().try_emplace(prefix, prefix).first->second;
  auto& other = second.ribEntries().try_emplace(prefix, prefix).first->second;
  const NexthopKey key{
      .ip = folly::IPAddress("10.0.0.2"), .nextHopVrfId = fboss::kDefaultVrf};
  owner_.nexthopCache_ = std::make_shared<NexthopCache>();
  owner_.nexthopCache_->registerAndGetNexthopStatus(key);
  owner_.nexthopInfoMap_.try_emplace(key.ip, NexthopStatus(key, true, 1));
  RibStats::incrNexthopInfoCount();
  first.addToFibBatch(entry);
  first.addToFibBatch(entry);
  second.addToFibBatch(other);
  EXPECT_EQ(2, owner_.pendingFibBatchVrfs_.size());
  EXPECT_FALSE(owner_.checkAndDeleteNexthopInfo(key.ip));

  first.clearFibBatch();
  EXPECT_EQ(1, owner_.pendingFibBatchVrfs_.size());
  EXPECT_FALSE(owner_.checkAndDeleteNexthopInfo(key.ip));
  second.clear();
  EXPECT_TRUE(owner_.pendingFibBatchVrfs_.empty());
  EXPECT_TRUE(owner_.checkAndDeleteNexthopInfo(key.ip));

  auto& replacement =
      first.ribEntries().try_emplace(prefix, prefix).first->second;
  first.addToFibBatch(replacement);
  first.remove(replacement);
  EXPECT_TRUE(owner_.pendingFibBatchVrfs_.empty());

  auto& last = first.ribEntries().try_emplace(prefix, prefix).first->second;
  first.addToFibBatch(last);
  first.stop();
  EXPECT_TRUE(owner_.pendingFibBatchVrfs_.empty());
}

TEST_F(VrfProgrammingRequestsTest, NhVrfBulkCleanupWaitsForAllBatches) {
  auto& vrf = owner_.createVrf(1);
  const auto prefix = folly::IPAddress::createNetwork("10.1.0.0/24");
  auto& entry = vrf.ribEntries().try_emplace(prefix, prefix).first->second;
  const NexthopKey key{
      .ip = folly::IPAddress("10.0.0.2"), .nextHopVrfId = fboss::kDefaultVrf};
  owner_.nexthopCache_ = std::make_shared<NexthopCache>();
  owner_.nexthopCache_->registerAndGetNexthopStatus(key);
  owner_.nexthopInfoMap_.try_emplace(key.ip, NexthopStatus(key, true, 1));
  RibStats::incrNexthopInfoCount();
  vrf.addToFibBatch(entry);

  owner_.deleteUnusedNexthopInfos();
  EXPECT_TRUE(owner_.nexthopInfoMap_.contains(key.ip));
  vrf.clearFibBatch();
  owner_.deleteUnusedNexthopInfos();
  EXPECT_FALSE(owner_.nexthopInfoMap_.contains(key.ip));
}

CO_TEST_F(VrfProgrammingRequestsTest, PopsVrfsInPushOrder) {
  RibVrf::VrfProgrammingRequests requests;
  RibVrf vrf0{0, owner_};
  RibVrf vrf1{1, owner_};
  RibVrf vrf2{2, owner_};

  requests.push(vrf1);
  requests.push(vrf0);
  requests.push(vrf2);
  // Already linked, so the second push is ignored.
  requests.push(vrf1);

  EXPECT_EQ(1, (co_await requests.pop()).vrfId());
  EXPECT_EQ(0, (co_await requests.pop()).vrfId());
  EXPECT_EQ(2, (co_await requests.pop()).vrfId());
  EXPECT_TRUE(requests.requests.empty());
}

CO_TEST_F(VrfProgrammingRequestsTest, PushWakesWaitingPop) {
  RibVrf::VrfProgrammingRequests requests;
  RibVrf vrf1{1, owner_};

  auto [popped, _] = co_await folly::coro::collectAll(
      popVrfId(&requests),
      [](auto* requests, RibVrf* vrf) -> folly::coro::movable_task<void> {
        requests->push(*vrf);
        co_return;
      }(&requests, &vrf1));

  EXPECT_EQ(1, popped);
  EXPECT_TRUE(requests.requests.empty());
}

/*
 * A VRF destroyed while pending unlinks itself. pop() must skip it and keep
 * waiting instead of returning a destroyed VRF.
 */
CO_TEST_F(VrfProgrammingRequestsTest, DeletedPendingVrfIsSkipped) {
  RibVrf::VrfProgrammingRequests requests;
  std::vector<std::unique_ptr<RibVrf>> vrfs;
  for (VrfId vrfId = 0; vrfId < 5; ++vrfId) {
    vrfs.push_back(std::make_unique<RibVrf>(vrfId, owner_));
    requests.push(*vrfs.back());
  }

  vrfs[2].reset();

  for (VrfId expected : {0, 1, 3, 4}) {
    EXPECT_EQ(expected, (co_await requests.pop()).vrfId());
  }
  EXPECT_TRUE(requests.requests.empty());

  // The list is empty, so pop() waits until the timeout cancels it.
  auto extraPop = co_await folly::coro::co_awaitTry(
      folly::coro::timeout(requests.pop(), kPopTimeout));
  EXPECT_TRUE(extraPop.hasException<folly::FutureTimeout>());

  RibVrf vrf5{5, owner_};
  requests.push(vrf5);
  EXPECT_EQ(5, (co_await requests.pop()).vrfId());
  EXPECT_TRUE(requests.requests.empty());
}

/*
 * The push that wakes pop() can link a VRF that is destroyed before pop()
 * resumes. pop() must find the list empty and wait for the next push.
 */
CO_TEST_F(VrfProgrammingRequestsTest, WaitsAgainWhenWokenVrfIsDeleted) {
  RibVrf::VrfProgrammingRequests requests;
  auto vrf1 = std::make_unique<RibVrf>(1, owner_);
  RibVrf vrf2{2, owner_};

  auto [popped, _] = co_await folly::coro::collectAll(
      popVrfId(&requests),
      [](auto* requests,
         std::unique_ptr<RibVrf>* vrf1,
         RibVrf* vrf2) -> folly::coro::movable_task<void> {
        requests->push(**vrf1);
        vrf1->reset();
        // Let pop() resume, find the list empty and wait again.
        co_await folly::coro::co_reschedule_on_current_executor;
        requests->push(*vrf2);
      }(&requests, &vrf1, &vrf2));

  EXPECT_EQ(2, popped);
  EXPECT_TRUE(requests.requests.empty());
}

CO_TEST_F(VrfProgrammingRequestsTest, CancellationEndsWaitingPop) {
  RibVrf::VrfProgrammingRequests requests;
  folly::CancellationSource cancelSource;

  auto [popped, _] = co_await folly::coro::collectAllTry(
      folly::coro::co_withCancellation(
          cancelSource.getToken(), popVrfId(&requests)),
      [](folly::CancellationSource* cancelSource)
          -> folly::coro::movable_task<void> {
        cancelSource->requestCancellation();
        co_return;
      }(&cancelSource));

  EXPECT_TRUE(popped.hasException<folly::OperationCancelled>());

  // A later pop() is not affected by the cancelled one.
  RibVrf vrf1{1, owner_};
  requests.push(vrf1);
  EXPECT_EQ(1, (co_await requests.pop()).vrfId());
}

CO_TEST_F(VrfProgrammingRequestsTest, StoppedVrfIsDroppedAndNotRequeued) {
  RibVrf::VrfProgrammingRequests requests;
  RibVrf vrf1{1, owner_};
  RibVrf vrf2{2, owner_};
  requests.push(vrf1);
  requests.push(vrf2);

  vrf1.stop();

  EXPECT_EQ(2, (co_await requests.pop()).vrfId());
  requests.push(vrf1);
  EXPECT_TRUE(requests.requests.empty());
}

TEST_F(VrfProgrammingRequestsTest, StopCancelsTimersAndClearsVrf) {
  RibVrf vrf{1, owner_};
  const auto prefix = folly::IPAddress::createNetwork("10.0.0.0/24");
  vrf.ribEntries().emplace(prefix, RibEntry(prefix));
  vrf.fibBatchTimer()->scheduleTimeout(std::chrono::hours(1));
  vrf.nexthopResolutionTimer()->scheduleTimeout(std::chrono::hours(1));

  vrf.stop();

  EXPECT_TRUE(vrf.isStopped());
  EXPECT_FALSE(vrf.fibBatchTimer()->isScheduled());
  EXPECT_FALSE(vrf.nexthopResolutionTimer()->isScheduled());
  EXPECT_TRUE(vrf.ribEntries().empty());

  vrf.schedulePrepareFibProgrammingTimer();
  EXPECT_FALSE(vrf.fibBatchTimer()->isScheduled());

  // A second stop is a no-op.
  vrf.stop();
}

TEST_F(
    VrfProgrammingRequestsTest,
    CancelAndJoinTasksStopsEveryVrfOnEventBaseThread) {
  const std::vector<RibVrf*> vrfs{
      &owner_.createVrf(fboss::kDefaultVrf),
      &owner_.createVrf(1),
      &owner_.createVrf(2),
  };
  std::thread eventBaseThread(
      [this]() { owner_.getEventBase().loopForever(); });
  owner_.getEventBase().waitUntilRunning();
  owner_.getEventBase().runInEventBaseThreadAndWait([&]() {
    for (auto* vrf : vrfs) {
      ASSERT_TRUE(vrf->fibBatchTimer()->scheduleTimeout(std::chrono::hours(1)));
      ASSERT_TRUE(vrf->nexthopResolutionTimer()->scheduleTimeout(
          std::chrono::hours(1)));
    }
  });

  owner_.cancelAndJoinTasks();

  owner_.getEventBase().runInEventBaseThreadAndWait([&]() {
    for (auto* vrf : vrfs) {
      EXPECT_TRUE(vrf->isStopped());
      EXPECT_FALSE(vrf->fibBatchTimer()->isScheduled());
      EXPECT_FALSE(vrf->nexthopResolutionTimer()->isScheduled());
    }
  });
  owner_.getEventBase().terminateLoopSoon();
  eventBaseThread.join();
}

/*
 * A stopped VRF ignores RibInInitialPathComputation: it neither arms
 * nexthopResolutionTimer_ nor runs the initial full-sync.
 */
TEST_F(VrfProgrammingRequestsTest, StoppedVrfIgnoresInitialPathComputation) {
  constexpr VrfId kVrfId{1};
  auto& vrf = owner_.createVrf(kVrfId);
  vrf.stop();

  owner_.processRibInInitialPathComputation(kVrfId, std::chrono::hours(1));

  EXPECT_FALSE(vrf.nexthopResolutionTimer()->isScheduled());
  EXPECT_FALSE(vrf.pendingInitialPathComputation());
  EXPECT_FALSE(vrf.ribEoRReceived());
}

} // namespace facebook::bgp
