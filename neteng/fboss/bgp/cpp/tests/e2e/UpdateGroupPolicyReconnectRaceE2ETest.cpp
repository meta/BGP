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

#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <fmt/core.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <folly/coro/BlockingWait.h>

#include <thrift/lib/cpp2/util/ScopedServerInterfaceThread.h>

#include "fboss/agent/Constants.h"
#include "neteng/fboss/bgp/cpp/BgpServiceBB.h"
#include "neteng/fboss/bgp/cpp/tests/AdjRibOutUtils.h"
#include "neteng/fboss/bgp/cpp/tests/PolicyUtils.h"
#include "neteng/fboss/bgp/cpp/tests/e2e/E2ESessionTestFixture.h"
#include "neteng/fboss/bgp/cpp/watchdog/Watchdog.h"
#include "neteng/fboss/bgp/if/gen-cpp2/TBgpService.h"

namespace facebook::bgp {
namespace {

constexpr auto kAcceptPolicyName = "RECONNECT_ACCEPT";
constexpr auto kTagPolicyName = "RECONNECT_TAG";
constexpr auto kTagCommunity = "64512:99";
constexpr auto kOtherTagPolicyName = "RECONNECT_OTHER_TAG";
constexpr auto kOtherTagCommunity = "64512:77";

using testing::ElementsAre;
using testing::UnorderedElementsAre;

class UpdateGroupPolicyReconnectRaceE2ETest : public E2ESessionTestFixture {
 protected:
  using BgpClient =
      apache::thrift::Client<neteng::fboss::bgp::thrift::TBgpService>;

  void SetUp() override {
    setupPolicies();

    /* Peer3 and peer4 share an update group, peer5 and peer6 share another */
    auto peer3 = kDefaultPeerSpec3;
    peer3.egressPolicyName = kTagPolicyName;
    auto peer4 = kDefaultPeerSpec4;
    peer4.egressPolicyName = kTagPolicyName;
    auto peer5 = kDefaultPeerSpec5;
    peer5.egressPolicyName = kAcceptPolicyName;
    BgpPeerSpec peer6{
        .asn = kPeerAsn6,
        .localAddr = kLocalAddr6,
        .peerAddr = kPeerAddr6,
        .v4Nexthop = kNextHopV4_6,
        .v6Nexthop = kNextHopV6_6,
        .egressPolicyName = kAcceptPolicyName,
    };
    addPeer(peer3);
    addPeer(peer4);
    addPeer(peer5);
    addPeer(peer6);

    createRib();
    createPeerManager(
        /*enableUpdateGroup=*/true,
        /*enableSerializeGroupPdu=*/true);

    watchdog_ = std::make_unique<Watchdog>(config_);
    bgpService_ = std::make_shared<BgpServiceBB>(
        *peerManager_,
        configManager_,
        *rib_,
        *watchdog_,
        /*nlWrapper=*/nullptr,
        /*enable_thrift_protection=*/false);
    bgpClient_ = apache::thrift::makeTestClient<BgpClient>(bgpService_);
  }

  void TearDown() override {
    bgpClient_.reset();
    bgpService_.reset();
    watchdog_.reset();
    E2ESessionTestFixture::TearDown();
  }

  void setupPolicies() {
    auto acceptStatement = createBgpPolicyStatement(
        kAcceptPolicyName,
        {createBgpPolicyTerm(
            "accept-all",
            "Accept all routes",
            {},
            {createBgpPolicyAction(bgp_policy::BgpPolicyActionType::PERMIT)},
            bgp_policy::FlowControlAction::NEXT_TERM)});
    const auto createTagStatement = [](const char* policyName,
                                       const char* community) {
      return createBgpPolicyStatement(
          policyName,
          {createBgpPolicyTerm(
              "tag-all",
              "Accept and tag all routes",
              {},
              {createBgpPolicyCommunityAction(
                   bgp_policy::CommunityActionType::ADD, {community}),
               createBgpPolicyAction(bgp_policy::BgpPolicyActionType::PERMIT)},
              bgp_policy::FlowControlAction::NEXT_TERM)});
    };
    bgp_policy::BgpPolicies policies;
    policies.bgp_policy_statements()->emplace_back(std::move(acceptStatement));
    policies.bgp_policy_statements()->emplace_back(
        createTagStatement(kTagPolicyName, kTagCommunity));
    policies.bgp_policy_statements()->emplace_back(
        createTagStatement(kOtherTagPolicyName, kOtherTagCommunity));
    setPolicyConfig(policies);
  }

  neteng::fboss::bgp::thrift::BgpPolicyChangeResult setPeerPolicy(
      const folly::IPAddress& peerAddr,
      const std::string& policyName) {
    std::map<std::string, std::map<bgp_policy::DIRECTION, std::string>>
        peersPolicy;
    peersPolicy[peerAddr.str()][bgp_policy::DIRECTION::OUT] = policyName;
    return folly::coro::blockingWait(
        bgpClient_->co_setPeersPolicy(peersPolicy));
  }

  bool waitForPeerUpdateState(
      const folly::IPAddress& peerAddr,
      PeerUpdateState targetState,
      int maxRetries = 50) {
    auto& eventBase = peerManager_->getEventBase();
    PeerUpdateState state = PeerUpdateState::DOWN;
    WITH_RETRIES_N(maxRetries, {
      eventBase.runInEventBaseThreadAndWait([&] {
        auto adjRib = getAdjRibByAddr(peerAddr);
        state = adjRib ? adjRib->getPeerState() : PeerUpdateState::DOWN;
      });
      EXPECT_EVENTUALLY_EQ(targetState, state);
    });
    return state == targetState;
  }

  /*
   * List in order what a peer receives until its queue stays empty: each route
   * with its communities, each withdrawn route and each EoR. Wait until there
   * are at least expectedCount of them, because a group sends on a timer.
   */
  std::vector<std::string> receiveAll(
      const BgpPeerId& peerId,
      const folly::IPAddress& nexthop,
      size_t expectedCount) {
    std::vector<std::string> received;
    WITH_RETRIES_N(30, {
      for (const auto& msg : drainAllOutboundMessagesToOrderedVec(peerId)) {
        if (msg.isEoR) {
          received.emplace_back("EoR");
        }
        if (!msg.update) {
          continue;
        }
        std::string communities;
        for (const auto& community : *msg.update->attrs()->communities()) {
          communities +=
              fmt::format(" {}:{}", *community.asn(), *community.value());
        }
        for (const auto& prefix : getAnnouncedPrefixes(*msg.update)) {
          EXPECT_TRUE(verifyRouteAttributes(
              *msg.update,
              nexthop.str(),
              /*expectedAsPath=*/"",
              /*expectedCommunity=*/""));
          received.push_back(
              folly::IPAddress::networkToString(prefix) + communities);
        }
        for (const auto& prefix : getWithdrawnPrefixes(*msg.update)) {
          received.push_back(
              "withdrawn " + folly::IPAddress::networkToString(prefix));
        }
      }
      EXPECT_EVENTUALLY_GE(received.size(), expectedCount);
    });
    return received;
  }

  void bringUpAllPeers() {
    /*
     * Peer5 and peer4 are the first peers of their groups and have the same
     * bit there. So peer5 needs another bit when it moves to peer4's group.
     */
    bringUpPeerAndWait(kPeerAddr5);
    bringUpPeerAndWait(kPeerAddr4);
    bringUpPeerAndWait(kPeerAddr3);
    bringUpPeerAndWait(kPeerAddr6);
    for (const auto& peerId : {peerId3, peerId4, peerId5, peerId6}) {
      sendEoRToPeer(peerId);
    }
    for (const auto& peerId : {peerId3, peerId4, peerId5, peerId6}) {
      ASSERT_TRUE(waitForEoR(peerId));
      ASSERT_TRUE(waitForEoR(peerId));
    }
  }

  /*
   * The policy of peer5 changes while its dump after a reconnect is pending.
   * Peer5 has to get what this dump owes, once and only with the new policy.
   * otherPeer is in the group that peer5 joins or leaves, and must not notice
   * the move. Each tag is what the policy of the peer appends to a route.
   */
  void changePolicyDuringReconnect(
      const char* newPolicyName,
      const std::string& newTag,
      const folly::IPAddress& otherPeerAddr,
      const folly::IPAddress& otherNexthop,
      const std::string& otherTag) {
    const BgpPeerId otherPeerId{
        otherPeerAddr, otherPeerAddr.asV4().toLongHBO()};
    ASSERT_NO_FATAL_FAILURE(bringUpAllPeers());

    addRoute("v4", "10.0.0.0", 8, kPeerAddr3, "11.0.0.1", "65001");
    ASSERT_THAT(
        receiveAll(peerId5, kNextHopV4_5, /*expectedCount=*/1),
        ElementsAre("10.0.0.0/8"));

    addRoute("v4", "30.0.0.0", 8, kPeerAddr5, "31.0.0.1", "65005");
    ASSERT_THAT(
        receiveAll(otherPeerId, otherNexthop, /*expectedCount=*/2),
        UnorderedElementsAre("10.0.0.0/8" + otherTag, "30.0.0.0/8" + otherTag));
    bringDownPeerAndWait(kPeerAddr5);
    ASSERT_THAT(
        receiveAll(otherPeerId, otherNexthop, /*expectedCount=*/1),
        ElementsAre("withdrawn 30.0.0.0/8"));

    /*
     * Hold back the dump of the reconnecting peer and never release it. The
     * policy change then always finds a scheduled dump. It has to cancel this
     * dump and to send what the dump owes to peer5.
     */
    testOnlyDeferInitDump(kPeerAddr5, /*defer=*/true, fboss::kDefaultVrf);
    bringUpPeerAndWait(kPeerAddr5);
    ASSERT_TRUE(waitForPeerUpdateState(
        kPeerAddr5, PeerUpdateState::DETACHED_INIT_DUMP));
    sendEoRToPeer(peerId5);

    ASSERT_EQ(
        neteng::fboss::bgp::thrift::BgpPolicyChangeResult::POLICIES_APPLIED,
        setPeerPolicy(kPeerAddr5, newPolicyName));
    ASSERT_TRUE(
        waitForPeerUpdateState(kPeerAddr5, PeerUpdateState::JOINED_RUNNING));

    std::string groupPolicyName;
    bool heldBackDumpCancelled{false};
    peerManager_->getEventBase().runInEventBaseThreadAndWait([&]() {
      auto adjRib = getAdjRibByAddr(kPeerAddr5);
      auto group = adjRib ? adjRib->getUpdateGroup() : nullptr;
      groupPolicyName =
          group ? group->getGroupKey().egressPolicyName.value_or("") : "";
      heldBackDumpCancelled = adjRib && !adjRib->isRibDumpScheduled();
    });
    ASSERT_EQ(newPolicyName, groupPolicyName);
    EXPECT_TRUE(heldBackDumpCancelled);

    /* The route, then the EoRs for v4 and v6 */
    ASSERT_THAT(
        receiveAll(peerId5, kNextHopV4_5, /*expectedCount=*/3),
        ElementsAre("10.0.0.0/8" + newTag, "EoR", "EoR"));

    addRoute("v4", "20.0.0.0", 8, kPeerAddr3, "11.0.0.1", "65001");
    EXPECT_THAT(
        receiveAll(peerId5, kNextHopV4_5, /*expectedCount=*/1),
        ElementsAre("20.0.0.0/8" + newTag));
    EXPECT_THAT(
        receiveAll(otherPeerId, otherNexthop, /*expectedCount=*/1),
        ElementsAre("20.0.0.0/8" + otherTag));
  }

  const BgpPeerId peerId3{kPeerAddr3, kPeerAddr3.asV4().toLongHBO()};
  const BgpPeerId peerId4{kPeerAddr4, kPeerAddr4.asV4().toLongHBO()};
  const BgpPeerId peerId5{kPeerAddr5, kPeerAddr5.asV4().toLongHBO()};
  const BgpPeerId peerId6{kPeerAddr6, kPeerAddr6.asV4().toLongHBO()};

  std::unique_ptr<Watchdog> watchdog_;
  std::shared_ptr<BgpServiceBB> bgpService_;
  std::unique_ptr<BgpClient> bgpClient_;
};

/* Peer5 joins the group of peer4, which has the new policy already */
TEST_F(
    UpdateGroupPolicyReconnectRaceE2ETest,
    PolicyReevaluationCancellingReconnectDumpKeepsIncrementalUpdatesFlowing) {
  changePolicyDuringReconnect(
      kTagPolicyName,
      /*newTag=*/fmt::format(" {}", kTagCommunity),
      kPeerAddr4,
      kNextHopV4_4,
      /*otherTag=*/fmt::format(" {}", kTagCommunity));
}

/* No group has the new policy. Peer5 gets its own and leaves peer6 alone */
TEST_F(
    UpdateGroupPolicyReconnectRaceE2ETest,
    PolicyReevaluationCancellingReconnectDumpCreatesGroup) {
  changePolicyDuringReconnect(
      kOtherTagPolicyName,
      /*newTag=*/fmt::format(" {}", kOtherTagCommunity),
      kPeerAddr6,
      kNextHopV4_6,
      /*otherTag=*/"");
}

/* A dump without any route still owes both EoRs */
TEST_F(UpdateGroupPolicyReconnectRaceE2ETest, ReconnectWithoutRoutesSendsEoRs) {
  ASSERT_NO_FATAL_FAILURE(bringUpAllPeers());
  bringDownPeerAndWait(kPeerAddr5);
  bringUpPeerAndWait(kPeerAddr5);
  EXPECT_THAT(
      receiveAll(peerId5, kNextHopV4_5, /*expectedCount=*/2),
      ElementsAre("EoR", "EoR"));
}

} // namespace
} // namespace facebook::bgp
