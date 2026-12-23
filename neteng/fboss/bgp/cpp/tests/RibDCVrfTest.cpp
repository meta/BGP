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

#include <vector>

#include <gtest/gtest.h>

#include "neteng/fboss/bgp/cpp/common/Consts.h"
#include "neteng/fboss/bgp/cpp/lib/BgpStructs.h"
#define RibBase_TEST_FRIENDS         \
  friend class RibDcNexthopTestBase; \
  friend class RibDcDefaultVrfConvergenceTest;
#include "neteng/fboss/bgp/cpp/rib/RibDC.h"
#include "neteng/fboss/bgp/cpp/rib/RibVrf.h"
#undef RibBase_TEST_FRIENDS
#include "neteng/fboss/bgp/cpp/tests/Utils.h"

namespace facebook::bgp {

class RibDcNexthopTestBase : public ::testing::Test {
 protected:
  /*
   * Marks the VRF converged as runInitialPathComputation() does, without the
   * full sync.
   */
  void markConverged(RibVrf& vrf) {
    vrf.markRibEoRReceived();
    if (vrf.vrfId() == fboss::kDefaultVrf) {
      owner_.reselectVrfsConvergedBeforeDefaultVrf();
    }
  }

  // Clears the marks and timers that convergence leaves behind.
  void clearPathSelectionState() {
    for (auto& vrfEntry : owner_.ribVrfs_) {
      auto& vrf = *vrfEntry.second;
      for (auto& ribEntry : vrf.ribEntries()) {
        owner_.runBestPathSelection(vrf.ribCounters(), ribEntry.second);
      }
      vrf.fibBatchTimer()->cancelTimeout();
    }
  }

  void verifyUpdate(
      const NexthopStatus& status,
      const std::vector<VrfId>& convergedVrfIds) {
    const auto prefix = folly::IPAddress::createNetwork("192.0.2.0/24");
    cache_->addOrUpdateNextHopStatus(
        {NexthopStatus({.ip = nexthop_}, /*isReachable=*/true, 10)});
    auto attrs = std::make_shared<BgpPath>(*buildBgpPathFields(1, 0, 0, 0));
    attrs->setNexthop(nexthop_);
    attrs->publish();
    auto* info = owner_.getNexthopInfo(attrs);
    ASSERT_NE(nullptr, info);

    auto& defaultVrf = owner_.createVrf(fboss::kDefaultVrf);
    auto& otherVrf = owner_.createVrf(2);
    auto& pendingVrf = owner_.createVrf(3);
    for (auto* vrf : {&defaultVrf, &otherVrf, &pendingVrf}) {
      vrf->processSingleRibInUpdate(
          peer_, attrs, {prefix, kDefaultPathID}, info, [](RouteInfo& route) {
            return route.unlinkFromNexthopInfo();
          });
      auto& entry = vrf->ribEntries().at(prefix);
      owner_.runBestPathSelection(vrf->ribCounters(), entry);
      ASSERT_FALSE(entry.needPathSelection());
      ASSERT_FALSE(vrf->fibBatchTimer()->isScheduled());
    }

    auto& unaffectedVrf = owner_.createVrf(4);
    ASSERT_TRUE(unaffectedVrf.ribEntries().empty());
    for (const auto vrfId : convergedVrfIds) {
      auto* convergedVrf = owner_.findVrf(vrfId);
      ASSERT_NE(nullptr, convergedVrf);
      markConverged(*convergedVrf);
    }
    clearPathSelectionState();
    const bool defaultVrfConverged = defaultVrf.ribEoRReceived();
    auto updates = cache_->addOrUpdateNextHopStatus({status});
    ASSERT_EQ(1, updates.size());
    owner_.processRibInNexthopUpdate(RibInNexthopUpdate(std::move(updates)));

    for (auto* vrf : {&defaultVrf, &otherVrf, &pendingVrf, &unaffectedVrf}) {
      EXPECT_EQ(
          defaultVrfConverged && vrf->ribEoRReceived() && vrf != &unaffectedVrf,
          vrf->fibBatchTimer()->isScheduled());
    }
    for (auto* vrf : {&defaultVrf, &otherVrf, &pendingVrf}) {
      EXPECT_EQ(
          defaultVrfConverged,
          vrf->ribEntries().at(prefix).needPathSelection());
    }
    EXPECT_EQ(status.getIgpCost(), info->getIgpCost());
    EXPECT_EQ(status.isResolvedForSelection(), info->isResolvedForSelection());
  }

  void verifySingleVrfUpdate(const NexthopStatus& status, bool converged) {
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
    if (converged) {
      markConverged(vrf);
    }

    auto updates = cache_->addOrUpdateNextHopStatus({status});
    ASSERT_EQ(1, updates.size());
    owner_.processRibInNexthopUpdate(RibInNexthopUpdate(std::move(updates)));

    EXPECT_EQ(converged, entry.needPathSelection());
    EXPECT_EQ(converged, vrf.fibBatchTimer()->isScheduled());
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
  RibDC owner_{
      {},
      config_,
      std::nullopt,
      ribInQ_,
      ribOutQ_,
      kDevPlatform,
      nullptr,
      cache_};
};

class RibDcVrfNexthopTest
    : public RibDcNexthopTestBase,
      public ::testing::WithParamInterface<std::vector<VrfId>> {};

class RibDcSingleVrfNexthopTest : public RibDcNexthopTestBase,
                                  public ::testing::WithParamInterface<bool> {};

class RibDcDefaultVrfConvergenceTest : public RibDcNexthopTestBase {
 protected:
  /*
   * Creates the default VRF and tenant VRF 2. Each VRF in vrfsWithRoute holds
   * a route through the nexthop, and each VRF in convergedVrfs converges.
   */
  void addVrfs(
      const std::vector<VrfId>& vrfsWithRoute,
      const std::vector<VrfId>& convergedVrfs) {
    cache_->addOrUpdateNextHopStatus(
        {NexthopStatus({.ip = nexthop_}, /*isReachable=*/true, 10)});
    owner_.createVrf(fboss::kDefaultVrf);
    owner_.createVrf(kTenantVrfId);
    for (const auto vrfId : vrfsWithRoute) {
      ASSERT_NO_FATAL_FAILURE(addRoute(vrfId, peer_));
    }
    for (const auto vrfId : convergedVrfs) {
      markConverged(*owner_.findVrf(vrfId));
    }
    clearPathSelectionState();
  }

  // Adds a route through the nexthop from the peer and selects its best path.
  void addRoute(VrfId vrfId, const TinyPeerInfo& peer) {
    auto attrs = std::make_shared<BgpPath>(*buildBgpPathFields(1, 0, 0, 0));
    attrs->setNexthop(nexthop_);
    attrs->publish();
    auto* info = owner_.getNexthopInfo(attrs);
    ASSERT_NE(nullptr, info);
    auto& vrf = *owner_.findVrf(vrfId);
    vrf.processSingleRibInUpdate(
        peer, attrs, {prefix_, kDefaultPathID}, info, [](RouteInfo& route) {
          return route.unlinkFromNexthopInfo();
        });
    owner_.runBestPathSelection(
        vrf.ribCounters(), vrf.ribEntries().at(prefix_));
  }

  void changeNexthopCost() {
    auto updates = cache_->addOrUpdateNextHopStatus(
        {NexthopStatus({.ip = nexthop_}, /*isReachable=*/true, 20)});
    ASSERT_EQ(1, updates.size());
    owner_.processRibInNexthopUpdate(RibInNexthopUpdate(std::move(updates)));
  }

  void convergeDefaultVrf() {
    markConverged(*owner_.findVrf(fboss::kDefaultVrf));
  }

  bool isMarked(VrfId vrfId) const {
    return owner_.findVrf(vrfId)->ribEntries().at(prefix_).needPathSelection();
  }

  bool isTimerArmed(VrfId vrfId) {
    return owner_.findVrf(vrfId)->fibBatchTimer()->isScheduled();
  }

  static constexpr VrfId kTenantVrfId{2};
  const folly::CIDRNetwork prefix_{
      folly::IPAddress::createNetwork("192.0.2.0/24")};
};

TEST_P(RibDcVrfNexthopTest, CostChangeMarksRoutesAfterDefaultVrfConverges) {
  verifyUpdate(
      NexthopStatus({.ip = nexthop_}, /*isReachable=*/true, 20), GetParam());
}

TEST_P(
    RibDcVrfNexthopTest,
    ResolutionChangeMarksRoutesAfterDefaultVrfConverges) {
  verifyUpdate(
      NexthopStatus({.ip = nexthop_}, /*isReachable=*/false), GetParam());
}

TEST_P(
    RibDcSingleVrfNexthopTest,
    SingleVrfCostChangeWaitsForDefaultConvergence) {
  verifySingleVrfUpdate(
      NexthopStatus({.ip = nexthop_}, /*isReachable=*/true, 20), GetParam());
}

TEST_P(
    RibDcSingleVrfNexthopTest,
    SingleVrfResolutionChangeWaitsForDefaultConvergence) {
  verifySingleVrfUpdate(
      NexthopStatus({.ip = nexthop_}, /*isReachable=*/false), GetParam());
}

TEST_F(
    RibDcDefaultVrfConvergenceTest,
    DefaultVrfConvergenceReselectsEarlierConvergedVrfs) {
  ASSERT_NO_FATAL_FAILURE(addVrfs(
      /*vrfsWithRoute=*/{fboss::kDefaultVrf, kTenantVrfId},
      /*convergedVrfs=*/{kTenantVrfId}));
  ASSERT_NO_FATAL_FAILURE(changeNexthopCost());
  ASSERT_FALSE(isMarked(kTenantVrfId));

  convergeDefaultVrf();

  EXPECT_TRUE(isMarked(kTenantVrfId));
  EXPECT_TRUE(isTimerArmed(kTenantVrfId));
  EXPECT_FALSE(isTimerArmed(fboss::kDefaultVrf));
}

// A controller route reacts to its VTEP like any route reacts to its nexthop.
TEST_F(RibDcDefaultVrfConvergenceTest, ControllerRouteFollowsVtepChanges) {
  ASSERT_NO_FATAL_FAILURE(addVrfs(
      /*vrfsWithRoute=*/{}, /*convergedVrfs=*/{}));
  ASSERT_NO_FATAL_FAILURE(addRoute(kTenantVrfId, kVrfControllerPeerInfo));
  markConverged(*owner_.findVrf(kTenantVrfId));
  ASSERT_FALSE(isMarked(kTenantVrfId));

  convergeDefaultVrf();
  EXPECT_TRUE(isMarked(kTenantVrfId));
  EXPECT_TRUE(isTimerArmed(kTenantVrfId));

  clearPathSelectionState();
  ASSERT_NO_FATAL_FAILURE(changeNexthopCost());
  EXPECT_TRUE(isMarked(kTenantVrfId));
  EXPECT_TRUE(isTimerArmed(kTenantVrfId));
}

TEST_F(
    RibDcDefaultVrfConvergenceTest,
    DefaultVrfConvergenceDoesNotReselectPendingVrfs) {
  ASSERT_NO_FATAL_FAILURE(addVrfs(
      /*vrfsWithRoute=*/{fboss::kDefaultVrf, kTenantVrfId},
      /*convergedVrfs=*/{}));
  ASSERT_NO_FATAL_FAILURE(changeNexthopCost());

  convergeDefaultVrf();

  EXPECT_FALSE(isMarked(kTenantVrfId));
  EXPECT_FALSE(isTimerArmed(kTenantVrfId));
}

TEST_F(
    RibDcDefaultVrfConvergenceTest,
    EmptyTenantVrfDoesNotHoldDefaultVrfUpdates) {
  ASSERT_NO_FATAL_FAILURE(addVrfs(
      /*vrfsWithRoute=*/{fboss::kDefaultVrf},
      /*convergedVrfs=*/{fboss::kDefaultVrf}));

  ASSERT_NO_FATAL_FAILURE(changeNexthopCost());

  EXPECT_TRUE(isMarked(fboss::kDefaultVrf));
  EXPECT_TRUE(isTimerArmed(fboss::kDefaultVrf));
  EXPECT_FALSE(isTimerArmed(kTenantVrfId));
}

INSTANTIATE_TEST_SUITE_P(
    ConvergedVrfs,
    RibDcVrfNexthopTest,
    ::testing::Values(
        std::vector<VrfId>{},
        std::vector<VrfId>{fboss::kDefaultVrf},
        std::vector<VrfId>{2},
        std::vector<VrfId>{fboss::kDefaultVrf, 2, 4},
        std::vector<VrfId>{fboss::kDefaultVrf, 2, 3, 4}));

INSTANTIATE_TEST_SUITE_P(
    DefaultVrfConvergence,
    RibDcSingleVrfNexthopTest,
    ::testing::Bool());

} // namespace facebook::bgp
