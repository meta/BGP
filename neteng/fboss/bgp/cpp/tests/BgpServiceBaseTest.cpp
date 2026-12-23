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

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <functional>
#include <stdexcept>
#include <thread>
#include <tuple>

#include <folly/CancellationToken.h>
#include <folly/ScopeGuard.h>
#include <folly/coro/Baton.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Invoke.h>
#include <folly/coro/Task.h>
#include <folly/coro/WithCancellation.h>
#include <folly/io/async/EventBase.h>
#include <folly/logging/LoggerDB.h>
#include <folly/logging/testing/TestLogHandler.h>

#include <fb303/ThreadCachedServiceData.h>
#include <fmt/format.h>
#include <thrift/lib/cpp2/util/ScopedServerInterfaceThread.h>

/*
 * Grant the exit-sentinel test access to the protected exitInitiated_ flag, so
 * it can exercise the -1 "unavailable" return of co_getRibVersion /
 * co_getNumPrefixes without a running RIB evb -- the exit guard short-circuits
 * before the evb hop.
 */
#define BgpServiceBase_TEST_FRIENDS                                            \
  FRIEND_TEST(                                                                 \
      BgpServiceBaseTestFixture,                                               \
      GetRibVersionAndNumPrefixesReturnNegativeOnExit);                        \
  FRIEND_TEST(BgpServiceBaseTestFixture, GetFibOutPrefixThrowsOnExit);         \
  FRIEND_TEST(BgpServiceBaseTestFixture, GetFibNexthopDatabaseThrowsOnExit);   \
  FRIEND_TEST(BgpServiceBaseTestFixture, GetAdjRibStatsReturnsEmptyOnExit);    \
  FRIEND_TEST(BgpCreateVrfRpcTest, RejectsOnExit);                             \
  FRIEND_TEST(BgpCreateVrfRpcTest, ProtectionClosedRejectsWithoutCounterLeak); \
  FRIEND_TEST(BgpDeleteVrfRpcTest, RejectsOnExit);                             \
  FRIEND_TEST(BgpDeleteVrfRpcTest, ProtectionClosedRejectsWithoutCounterLeak); \
  FRIEND_TEST(BgpControllerRouteRpcTest, RequestProtectionRejectsBothRpcs);

#define PeerManager_TEST_FRIENDS                  \
  friend class BgpServiceDCPeerPolicyTestFixture; \
  friend class BgpServiceDCQueuedPeerPolicyTestFixture;

#define AdjRib_TEST_FRIENDS \
  friend class BgpServiceDCQueuedPeerPolicyTestFixture;

#include "common/network/AddressUtil.h"
#include "neteng/fboss/bgp/cpp/BgpServiceBase.h"
#include "neteng/fboss/bgp/cpp/BgpServiceDC.h"
#include "neteng/fboss/bgp/cpp/adjrib/AdjRib.h"
#include "neteng/fboss/bgp/cpp/config/ConfigManager.h"
#include "neteng/fboss/bgp/cpp/peer/PeerManagerBase.h"
#include "neteng/fboss/bgp/cpp/stats/StatsBase.h"
#include "neteng/fboss/bgp/cpp/tests/PolicyUtils.h"
#include "neteng/fboss/bgp/cpp/tests/RibUtils.h"
#include "neteng/fboss/bgp/cpp/tests/Utils.h"
#include "neteng/fboss/bgp/cpp/watchdog/Watchdog.h"
#include "neteng/fboss/bgp/if/gen-cpp2/bgp_thrift_types.h"

DECLARE_bool(enable_quarantine_vrf);

using namespace ::testing;
using namespace facebook::neteng::fboss::bgp_attr;
using namespace facebook::neteng::fboss::bgp::thrift;

namespace facebook::bgp {

static const std::string kExitNullPtrLogPrefix = "ExitOrNullPtr";

namespace {
constexpr int64_t kExpectedBgpPathEntries = 1;
constexpr int64_t kExpectedBgpAttributesEntries = 2;
constexpr int64_t kExpectedAsPathEntries = 3;
constexpr int64_t kExpectedCommunitiesEntries = 4;
constexpr int64_t kExpectedClusterListEntries = 5;
constexpr int64_t kExpectedExtCommunitiesEntries = 6;
constexpr uint16_t kEphemeralPort = 0;
constexpr int64_t kEmptyAttributeCount = 0;
constexpr double kEmptyAttributeAverage = 0.0;

void clearAttributeDeduplicators() {
  nettools::bgplib::DeDuplicatedBgpPath::clearDeduplicator();
  nettools::bgplib::DeDuplicatedBgpAttributesC::clearDeduplicator();
  nettools::bgplib::DeDuplicatedAsPath::clearDeduplicator();
  nettools::bgplib::DeDuplicatedCommunities::clearDeduplicator();
  nettools::bgplib::DeDuplicatedClusterList::clearDeduplicator();
  nettools::bgplib::DeDuplicatedExtCommunities::clearDeduplicator();
}

void expectEmptyAttributeStats(const TAttributeStats& stats) {
  EXPECT_EQ(kEmptyAttributeCount, stats.total_num_of_attributes().value());
  EXPECT_EQ(kEmptyAttributeCount, stats.total_unique_attributes().value());
  EXPECT_EQ(kEmptyAttributeAverage, stats.avg_attribute_refcount().value());
  EXPECT_EQ(kEmptyAttributeAverage, stats.avg_community_list_len().value());
  EXPECT_EQ(kEmptyAttributeAverage, stats.avg_extcommunity_list_len().value());
  EXPECT_EQ(kEmptyAttributeAverage, stats.avg_as_path_len().value());
  EXPECT_EQ(kEmptyAttributeAverage, stats.avg_cluster_list_len().value());
  EXPECT_EQ(kEmptyAttributeAverage, stats.avg_topology_info_len().value());
  EXPECT_FALSE(stats.dedup_bgp_path().has_value());
  EXPECT_FALSE(stats.dedup_bgp_attributes().has_value());
  EXPECT_FALSE(stats.dedup_as_path().has_value());
  EXPECT_FALSE(stats.dedup_communities().has_value());
  EXPECT_FALSE(stats.dedup_cluster_list().has_value());
  EXPECT_FALSE(stats.dedup_ext_communities().has_value());
  EXPECT_EQ(TAttributeStatsPayloadKind::UNKNOWN, stats.payload_kind().value());
}
} // namespace

class BgpServiceBaseTestFixture : public ::testing::Test {
 public:
  void SetUp() override {
    // Create config
    config_ = createConfig();
    configManager_ = std::make_shared<ConfigManager>(config_);

    // Create RIB
    rib_ = std::make_unique<MockRib>(
        std::unordered_map<folly::CIDRNetwork, thrift::BgpNetwork>{},
        globalConfig_,
        std::nullopt /* policyConfig */,
        ribInQ_,
        ribOutQ_,
        "dev" /* platform */,
        nullptr /* fsdbSyncer*/);

    // Create PeerManagerBase with PolicyManager
    policyManager_ = createPolicyManager();
    peerManager_ = std::make_shared<PeerManagerBase>(
        configManager_, policyManager_, ribInQ_, ribOutQ_, neighborEventQ_);

    // Create watchdog
    watchdog_ = std::make_unique<Watchdog>(config_);

    // Create BgpServiceBase
    service_ = std::make_unique<BgpServiceBase>(
        *peerManager_,
        configManager_,
        *rib_,
        *watchdog_,
        false /* thrift protection */);

    // Initialize stats counters
    BgpStats::initCounters();
    counters_ = fb303::ThreadCachedServiceData::getShared();

    // Setup log handler
    logHandler_ = std::make_shared<folly::TestLogHandler>();
    auto logCategory = folly::LoggerDB::get().getCategory("");
    logCategory->addHandler(std::shared_ptr<folly::LogHandler>(logHandler_));
    logCategory->setLevel(folly::LogLevel::INFO);
  }

  void TearDown() override {
    service_.reset();
    peerManager_.reset();
    rib_.reset();
  }

 protected:
  virtual std::shared_ptr<Config> createConfig() {
    thrift::BgpConfig thriftConfig;
    thriftConfig.router_id() = kLocalAddr1.str();
    thriftConfig.local_as() = kAsn1;
    thriftConfig.hold_time() = kHoldTime.count();
    thriftConfig.graceful_restart_convergence_seconds() =
        kGrRestartTime.count();
    thriftConfig.listen_addr() = kLocalAddr1.str();
    thriftConfig.eor_time_s() = 45;

    // Add test peers using thrift BgpPeer
    std::vector<thrift::BgpPeer> testPeers;

    thrift::BgpPeer peer1;
    peer1.peer_addr() = kPeerAddr1.str();
    peer1.local_addr() = kLocalAddr1.str();
    peer1.remote_as() = kAsn2;
    peer1.next_hop4() = kV4Nexthop1.str();
    peer1.next_hop6() = kV6Nexthop1.str();
    testPeers.push_back(peer1);

    thrift::BgpPeer peer2;
    peer2.peer_addr() = kPeerAddr2.str();
    peer2.local_addr() = kLocalAddr1.str();
    peer2.remote_as() = kAsn2;
    peer2.next_hop4() = kV4Nexthop1.str();
    peer2.next_hop6() = kV6Nexthop1.str();
    testPeers.push_back(peer2);

    thriftConfig.peers() = testPeers;

    // Add test peer groups
    std::vector<thrift::PeerGroup> testPeerGroups;
    thrift::PeerGroup peerGroup1;
    peerGroup1.name() = "test-peer-group-1";
    testPeerGroups.push_back(peerGroup1);

    thrift::PeerGroup peerGroup2;
    peerGroup2.name() = "test-peer-group-2";
    testPeerGroups.push_back(peerGroup2);

    thriftConfig.peer_groups() = testPeerGroups;

    return std::make_shared<Config>(std::move(thriftConfig));
  }

  virtual std::shared_ptr<PolicyManager> createPolicyManager() {
    return setupPolicyManagerWithMultiplePolicies(
        {"test-ingress-policy",
         "test-egress-policy",
         "ingress-policy-1",
         "ingress-policy-2",
         "egress-policy-1",
         "egress-policy-2"});
  }

  std::unique_ptr<MockRib> rib_;
  std::shared_ptr<PeerManagerBase> peerManager_;
  std::shared_ptr<PolicyManager> policyManager_;
  std::unique_ptr<BgpServiceBase> service_;
  std::shared_ptr<Config> config_;
  std::shared_ptr<ConfigManager> configManager_;
  std::unique_ptr<Watchdog> watchdog_;
  std::shared_ptr<folly::TestLogHandler> logHandler_;
  std::shared_ptr<fb303::ThreadCachedServiceData> counters_;

 private:
  BgpGlobalConfig globalConfig_{
      kAsn1, // localAsn
      kLocalAddr1, // routerId
      kPeerAddr3, // clusterId
      kHoldTime, // holdTime
      std::nullopt, // listenAddr
      kGrRestartTime, // grRestartTime
      {}, // networksV4
      {} // networksV6
  };

  // Rib
  nettools::bgplib::MonitoredBackPressuredQueue<RibInMessage> ribInQ_{
      nettools::bgplib::kMaxIngressQueueSize};
  MonitoredMPMCQueue<RibOutMessage> ribOutQ_;

  // Peer Manager
  std::optional<MonitoredMPMCQueue<NeighborWatcherMessage>> neighborEventQ_;
};

class BgpServiceDCPeerPolicyTestFixture : public BgpServiceBaseTestFixture {
 public:
  using PolicyAssignments =
      std::map<std::string, std::map<bgp_policy::DIRECTION, std::string>>;

  void SetUp() override {
    BgpServiceBaseTestFixture::SetUp();
    service_ = std::make_unique<BgpServiceDC>(
        *peerManager_, configManager_, *rib_, nullptr, *watchdog_, false);
    server_ = std::make_unique<apache::thrift::ScopedServerInterfaceThread>(
        std::shared_ptr<BgpServiceBase>(service_.get(), [](auto*) {}),
        kLoopBackAddressV4.str(),
        kEphemeralPort);
    client_ = server_->newClient<apache::thrift::Client<TBgpService>>();
    setInitialized(true);
  }

  void TearDown() override {
    client_.reset();
    server_.reset();
    BgpServiceBaseTestFixture::TearDown();
  }

  void setInitialized(bool initialized) {
    peerManager_->getDefaultVrf().setInitialized(initialized);
  }

 protected:
  std::shared_ptr<Config> createConfig() override {
    auto config = BgpServiceBaseTestFixture::createConfig()->getConfig();
    for (auto& peer : *config.peers()) {
      peer.peer_group_name() = "test-peer-group-1";
    }
    config.policies() = createPolicyManager()->getPolicy();
    return std::make_shared<Config>(std::move(config));
  }

  std::unique_ptr<apache::thrift::ScopedServerInterfaceThread> server_;
  std::unique_ptr<apache::thrift::Client<TBgpService>> client_;
};

class BgpServiceDCQueuedPeerPolicyTestFixture
    : public BgpServiceDCPeerPolicyTestFixture,
      public ::testing::WithParamInterface<bool> {
 public:
  void SetUp() override {
    BgpServiceDCPeerPolicyTestFixture::SetUp();
    for (const auto& address : {kPeerAddr1, kPeerAddr2}) {
      nettools::bgplib::BgpPeerId peerId{address, 1};
      auto adjRib = std::make_shared<AdjRib>(
          peerId,
          config_->getPeeringParamsForPeer(
              *config_->getPeerToConfig().at(address)),
          peerManager_->getEventBase(),
          ribInQ_,
          fromAdjRibQ_,
          std::make_shared<folly::coro::Baton>(),
          policyManager_,
          peerManager_->isSafeModeOn_,
          std::nullopt,
          std::nullopt,
          nullptr,
          std::nullopt,
          configManager_);
      adjRib->markStateEstablished();
      adjRib->setPeerState(PeerUpdateState::INIT);
      adjRib->setInInitialAnnouncement();
      peerManager_->adjRibs_.emplace(peerId, adjRib);
      adjRibs_.emplace(address, std::move(adjRib));
    }
  }

  void TearDown() override {
    drainPolicyUpdates();
    folly::coro::blockingWait(peerManager_->asyncScope_.cancelAndJoinAsync());
    adjRibs_.clear();
    BgpServiceDCPeerPolicyTestFixture::TearDown();
  }

 protected:
  std::shared_ptr<Config> createConfig() override {
    auto config =
        BgpServiceDCPeerPolicyTestFixture::createConfig()->getConfig();
    thrift::BgpSettingConfig settings;
    settings.enable_update_group() = GetParam();
    thrift::UpdateGroupConfig updateGroup;
    updateGroup.enableSerializeGroupPdu() = GetParam();
    settings.update_group_config() = std::move(updateGroup);
    config.bgp_setting_config() = std::move(settings);
    return std::make_shared<Config>(std::move(config));
  }

  void drainPolicyUpdates() {
    auto& evb = peerManager_->getEventBase();
    bool barrierReached = false;
    evb.runInEventBaseThread([&] { barrierReached = true; });
    while (!barrierReached || peerManager_->asyncScope_.remaining() != 0) {
      evb.loopOnce();
    }
  }

  void expectPolicies(
      const folly::IPAddress& address,
      const std::optional<std::string>& ingress,
      const std::optional<std::string>& egress) {
    const auto& adjRib = adjRibs_.at(address);
    EXPECT_EQ(ingress, adjRib->getIngressPolicyName());
    EXPECT_EQ(egress, adjRib->getEgressPolicyName());
  }

  std::shared_ptr<AdjRib> addLearnedRoute(const folly::IPAddress& address) {
    auto adjRib = adjRibs_.at(address);
    auto entry = std::make_unique<AdjRibEntry>(kDefaultPathID);
    auto path = std::make_shared<BgpPath>();
    path->setNexthop(kV4Nexthop1);
    entry->setPreIn(std::move(path));
    adjRib->adjRibInLiteTree_.insert(
        kV4Prefix1.first, kV4Prefix1.second, std::move(entry));
    return adjRib;
  }

  std::shared_ptr<AdjRib> getAdjRib(const folly::IPAddress& address) {
    return adjRibs_.at(address);
  }

  void enableDynamicEvaluation() {
    peerManager_->enableDynamicPolicyEvaluation_ = true;
  }

  void expectNoAffectedPeers() {
    counters_->publishStats();
    EXPECT_EQ(
        0, counters_->getCounter(BgpStats::kIngressRoutingPolicyAffectedPeers));
    EXPECT_EQ(
        0, counters_->getCounter(BgpStats::kEgressRoutingPolicyAffectedPeers));
  }

 private:
  nettools::bgplib::MonitoredBackPressuredQueue<RibInMessage> ribInQ_{
      nettools::bgplib::kMaxIngressQueueSize};
  MonitoredMPMCQueue<AdjRib::ObservableMessageT> fromAdjRibQ_;
  std::map<folly::IPAddress, std::shared_ptr<AdjRib>> adjRibs_;
};

TEST_P(BgpServiceDCQueuedPeerPolicyTestFixture, LatestAssignmentWins) {
  PolicyAssignments policies{
      {kPeerAddr1.str(),
       {{bgp_policy::DIRECTION::IN, "ingress-policy-1"},
        {bgp_policy::DIRECTION::OUT, "egress-policy-1"}}}};
  ASSERT_EQ(
      BgpPolicyChangeResult::POLICIES_APPLIED,
      folly::coro::blockingWait(client_->co_setPeersPolicy(policies)));
  policies.at(kPeerAddr1.str())[bgp_policy::DIRECTION::IN] = "ingress-policy-2";
  policies.at(kPeerAddr1.str())[bgp_policy::DIRECTION::OUT] = "egress-policy-2";
  ASSERT_EQ(
      BgpPolicyChangeResult::POLICIES_APPLIED,
      folly::coro::blockingWait(client_->co_setPeersPolicy(policies)));

  expectPolicies(kPeerAddr1, std::nullopt, std::nullopt);
  drainPolicyUpdates();
  expectPolicies(kPeerAddr1, "ingress-policy-2", "egress-policy-2");
  expectPolicies(kPeerAddr2, std::nullopt, std::nullopt);
}

TEST_P(
    BgpServiceDCQueuedPeerPolicyTestFixture,
    DisabledDynamicEvaluationDoesNotLeaveIngressPending) {
  auto adjRib = addLearnedRoute(kPeerAddr1);
  PolicyAssignments policies{
      {kPeerAddr1.str(), {{bgp_policy::DIRECTION::IN, "ingress-policy-1"}}}};
  ASSERT_EQ(
      BgpPolicyChangeResult::POLICIES_APPLIED,
      folly::coro::blockingWait(client_->co_setPeersPolicy(policies)));

  drainPolicyUpdates();
  expectPolicies(kPeerAddr1, "ingress-policy-1", std::nullopt);
  EXPECT_FALSE(adjRib->isPendingIngressPolicyUpdate());
  expectNoAffectedPeers();
}

TEST_P(
    BgpServiceDCQueuedPeerPolicyTestFixture,
    UnchangedSnapshotPreservesPendingWorkWithoutRecounting) {
  PolicyAssignments policies{
      {kPeerAddr1.str(),
       {{bgp_policy::DIRECTION::IN, "ingress-policy-1"},
        {bgp_policy::DIRECTION::OUT, "egress-policy-1"}}}};
  ASSERT_EQ(
      BgpPolicyChangeResult::POLICIES_APPLIED,
      folly::coro::blockingWait(client_->co_setPeersPolicy(policies)));
  drainPolicyUpdates();

  enableDynamicEvaluation();
  auto adjRib = addLearnedRoute(kPeerAddr1);
  adjRib->setPendingIngressPolicyUpdate(true);
  adjRib->resetInInitialAnnouncement();
  adjRib->setPendingEgressPolicyUpdate(true);
  ASSERT_TRUE(adjRib->isPendingIngressPolicyUpdate());
  ASSERT_TRUE(adjRib->isEgressPolicyUpdateRequired());

  PolicyAssignments unusedGroupPolicies{
      {"test-peer-group-2",
       {{bgp_policy::DIRECTION::IN, "test-ingress-policy"}}}};
  ASSERT_EQ(
      BgpPolicyChangeResult::POLICIES_APPLIED,
      folly::coro::blockingWait(
          client_->co_setPeerGroupsPolicy(unusedGroupPolicies)));

  drainPolicyUpdates();
  EXPECT_TRUE(adjRib->isPendingIngressPolicyUpdate());
  EXPECT_TRUE(adjRib->isEgressPolicyUpdateRequired());
  expectNoAffectedPeers();
}

TEST_P(
    BgpServiceDCQueuedPeerPolicyTestFixture,
    DownPeerDoesNotLeaveEgressPending) {
  auto adjRib = getAdjRib(kPeerAddr1);
  adjRib->resetInInitialAnnouncement();
  adjRib->markStateTerminated();
  adjRib->setPeerState(PeerUpdateState::DOWN);
  PolicyAssignments policies{
      {kPeerAddr1.str(), {{bgp_policy::DIRECTION::OUT, "egress-policy-1"}}}};
  ASSERT_EQ(
      BgpPolicyChangeResult::POLICIES_APPLIED,
      folly::coro::blockingWait(client_->co_setPeersPolicy(policies)));

  drainPolicyUpdates();
  expectPolicies(kPeerAddr1, std::nullopt, "egress-policy-1");
  EXPECT_FALSE(adjRib->isEgressPolicyUpdateRequired());
  expectNoAffectedPeers();
}

TEST_P(BgpServiceDCQueuedPeerPolicyTestFixture, DisjointAssignmentsAreApplied) {
  for (const auto& [address, ingress, egress] :
       {std::tuple{kPeerAddr1, "ingress-policy-1", "egress-policy-1"},
        std::tuple{kPeerAddr2, "ingress-policy-2", "egress-policy-2"}}) {
    PolicyAssignments policies{
        {address.str(),
         {{bgp_policy::DIRECTION::IN, ingress},
          {bgp_policy::DIRECTION::OUT, egress}}}};
    ASSERT_EQ(
        BgpPolicyChangeResult::POLICIES_APPLIED,
        folly::coro::blockingWait(client_->co_setPeersPolicy(policies)));
  }

  drainPolicyUpdates();
  expectPolicies(kPeerAddr1, "ingress-policy-1", "egress-policy-1");
  expectPolicies(kPeerAddr2, "ingress-policy-2", "egress-policy-2");
}

TEST_P(
    BgpServiceDCQueuedPeerPolicyTestFixture,
    QueuedGroupAssignmentsPreservePeerOverrides) {
  PolicyAssignments groupPolicies{
      {"test-peer-group-1",
       {{bgp_policy::DIRECTION::IN, "test-ingress-policy"},
        {bgp_policy::DIRECTION::OUT, "test-egress-policy"}}}};
  ASSERT_EQ(
      BgpPolicyChangeResult::POLICIES_APPLIED,
      folly::coro::blockingWait(
          client_->co_setPeerGroupsPolicy(groupPolicies)));
  PolicyAssignments peerPolicies{
      {kPeerAddr1.str(), {{bgp_policy::DIRECTION::OUT, "egress-policy-1"}}}};
  ASSERT_EQ(
      BgpPolicyChangeResult::POLICIES_APPLIED,
      folly::coro::blockingWait(client_->co_setPeersPolicy(peerPolicies)));
  groupPolicies.at("test-peer-group-1")[bgp_policy::DIRECTION::OUT] =
      "egress-policy-2";
  ASSERT_EQ(
      BgpPolicyChangeResult::POLICIES_APPLIED,
      folly::coro::blockingWait(
          client_->co_setPeerGroupsPolicy(groupPolicies)));

  drainPolicyUpdates();
  expectPolicies(kPeerAddr1, "test-ingress-policy", "egress-policy-1");
  expectPolicies(kPeerAddr2, "test-ingress-policy", "egress-policy-2");
}

TEST_P(
    BgpServiceDCQueuedPeerPolicyTestFixture,
    QueuedUnsetRestoresGroupPolicy) {
  PolicyAssignments groupPolicies{
      {"test-peer-group-1",
       {{bgp_policy::DIRECTION::IN, "test-ingress-policy"},
        {bgp_policy::DIRECTION::OUT, "test-egress-policy"}}}};
  ASSERT_EQ(
      BgpPolicyChangeResult::POLICIES_APPLIED,
      folly::coro::blockingWait(
          client_->co_setPeerGroupsPolicy(groupPolicies)));
  PolicyAssignments peerPolicies{
      {kPeerAddr1.str(), {{bgp_policy::DIRECTION::OUT, "egress-policy-1"}}}};
  ASSERT_EQ(
      BgpPolicyChangeResult::POLICIES_APPLIED,
      folly::coro::blockingWait(client_->co_setPeersPolicy(peerPolicies)));
  drainPolicyUpdates();
  expectPolicies(kPeerAddr1, "test-ingress-policy", "egress-policy-1");

  peerPolicies.at(kPeerAddr1.str())[bgp_policy::DIRECTION::OUT] =
      "egress-policy-2";
  ASSERT_EQ(
      BgpPolicyChangeResult::POLICIES_APPLIED,
      folly::coro::blockingWait(client_->co_setPeersPolicy(peerPolicies)));
  std::map<std::string, std::set<bgp_policy::DIRECTION>> policiesToUnset{
      {kPeerAddr1.str(), {bgp_policy::DIRECTION::OUT}}};
  ASSERT_EQ(
      BgpPolicyChangeResult::POLICIES_APPLIED,
      folly::coro::blockingWait(client_->co_unsetPeersPolicy(policiesToUnset)));

  drainPolicyUpdates();
  expectPolicies(kPeerAddr1, "test-ingress-policy", "test-egress-policy");
  expectPolicies(kPeerAddr2, "test-ingress-policy", "test-egress-policy");
}

INSTANTIATE_TEST_SUITE_P(
    PolicyApplyModes,
    BgpServiceDCQueuedPeerPolicyTestFixture,
    ::testing::Bool(),
    [](const auto& info) { return info.param ? "UpdateGroups" : "PerPeer"; });

TEST_F(BgpServiceDCPeerPolicyTestFixture, PolicyAssignmentsOverThrift) {
  PolicyAssignments groupPolicies{
      {"test-peer-group-1",
       {{bgp_policy::DIRECTION::IN, "test-ingress-policy"},
        {bgp_policy::DIRECTION::OUT, "test-egress-policy"}}}};

  ASSERT_EQ(
      BgpPolicyChangeResult::POLICIES_APPLIED,
      folly::coro::blockingWait(
          client_->co_setPeerGroupsPolicy(groupPolicies)));
  auto config = configManager_->getConfig();
  EXPECT_EQ(
      "test-ingress-policy",
      config->getPeerToConfig()
          .at(kPeerAddr1)
          ->commonPeerGroupConfig.ingressPolicyName);
  EXPECT_EQ(
      "test-egress-policy",
      config->getPeerToConfig()
          .at(kPeerAddr2)
          ->commonPeerGroupConfig.egressPolicyName);

  PolicyAssignments peerPolicies{
      {kPeerAddr1.str(), {{bgp_policy::DIRECTION::OUT, "egress-policy-1"}}}};
  ASSERT_EQ(
      BgpPolicyChangeResult::POLICIES_APPLIED,
      folly::coro::blockingWait(client_->co_setPeersPolicy(peerPolicies)));
  groupPolicies.at("test-peer-group-1")[bgp_policy::DIRECTION::OUT] =
      "egress-policy-2";
  ASSERT_EQ(
      BgpPolicyChangeResult::POLICIES_APPLIED,
      folly::coro::blockingWait(
          client_->co_setPeerGroupsPolicy(groupPolicies)));
  config = configManager_->getConfig();
  EXPECT_EQ(
      "egress-policy-1",
      config->getPeerToConfig()
          .at(kPeerAddr1)
          ->commonPeerGroupConfig.egressPolicyName);
  EXPECT_EQ(
      "egress-policy-2",
      config->getPeerToConfig()
          .at(kPeerAddr2)
          ->commonPeerGroupConfig.egressPolicyName);

  std::map<std::string, std::set<bgp_policy::DIRECTION>> policiesToUnset{
      {kPeerAddr1.str(), {bgp_policy::DIRECTION::OUT}}};
  ASSERT_EQ(
      BgpPolicyChangeResult::POLICIES_APPLIED,
      folly::coro::blockingWait(client_->co_unsetPeersPolicy(policiesToUnset)));
  config = configManager_->getConfig();
  EXPECT_FALSE(config->getConfig().peers()->front().egress_policy_name());
  EXPECT_EQ(
      "egress-policy-2",
      config->getPeerToConfig()
          .at(kPeerAddr1)
          ->commonPeerGroupConfig.egressPolicyName);
  EXPECT_EQ(
      "test-ingress-policy",
      config->getPeerToConfig()
          .at(kPeerAddr1)
          ->commonPeerGroupConfig.ingressPolicyName);
  counters_->publishStats();
  EXPECT_EQ(1, counters_->getCounter(BgpStats::kSetPeersPolicySuccess));
  EXPECT_EQ(2, counters_->getCounter(BgpStats::kSetPeerGroupsPolicySuccess));
  EXPECT_EQ(1, counters_->getCounter(BgpStats::kUnsetPeersPolicySuccess));
}

TEST_F(BgpServiceDCPeerPolicyTestFixture, InvalidAssignmentsPreserveConfig) {
  const auto version = configManager_->getConfigVersion();
  const auto config = configManager_->getConfig();
  for (const PolicyAssignments& policies :
       {PolicyAssignments{
            {"2001:db8::ffff",
             {{bgp_policy::DIRECTION::OUT, "test-egress-policy"}}}},
        PolicyAssignments{
            {kPeerAddr1.str(),
             {{bgp_policy::DIRECTION::OUT, "unknown-policy"}}}}}) {
    EXPECT_EQ(
        BgpPolicyChangeResult::INPUT_ERROR,
        folly::coro::blockingWait(client_->co_setPeersPolicy(policies)));
  }
  PolicyAssignments groupPolicies{
      {"unknown-group", {{bgp_policy::DIRECTION::IN, "test-ingress-policy"}}}};
  EXPECT_EQ(
      BgpPolicyChangeResult::INPUT_ERROR,
      folly::coro::blockingWait(
          client_->co_setPeerGroupsPolicy(groupPolicies)));
  std::map<std::string, std::set<bgp_policy::DIRECTION>> policiesToUnset{
      {"2001:db8::ffff", {bgp_policy::DIRECTION::OUT}}};
  EXPECT_EQ(
      BgpPolicyChangeResult::INPUT_ERROR,
      folly::coro::blockingWait(client_->co_unsetPeersPolicy(policiesToUnset)));
  EXPECT_EQ(version, configManager_->getConfigVersion());
  EXPECT_EQ(config, configManager_->getConfig());
}

TEST_F(
    BgpServiceDCPeerPolicyTestFixture,
    AssignmentBeforeInitializationRejected) {
  setInitialized(false);
  const auto version = configManager_->getConfigVersion();
  PolicyAssignments peerPolicies{
      {kPeerAddr1.str(), {{bgp_policy::DIRECTION::OUT, "test-egress-policy"}}}};
  EXPECT_EQ(
      BgpPolicyChangeResult::INPUT_ERROR,
      folly::coro::blockingWait(client_->co_setPeersPolicy(peerPolicies)));
  PolicyAssignments groupPolicies{
      {"test-peer-group-1",
       {{bgp_policy::DIRECTION::OUT, "test-egress-policy"}}}};
  EXPECT_EQ(
      BgpPolicyChangeResult::INPUT_ERROR,
      folly::coro::blockingWait(
          client_->co_setPeerGroupsPolicy(groupPolicies)));
  EXPECT_EQ(version, configManager_->getConfigVersion());
}

class BgpCreateVrfRpcTest : public BgpServiceBaseTestFixture {
 public:
  void SetUp() override {
    BgpServiceBaseTestFixture::SetUp();
    if (usesDcService()) {
      service_ = std::make_unique<BgpServiceDC>(
          *peerManager_, configManager_, *rib_, nullptr, *watchdog_, false);
    }
    ribThread_ = std::thread([this] { rib_->getEventBase().loopForever(); });
    bool setupComplete = false;
    SCOPE_EXIT {
      if (!setupComplete) {
        stopEventBases();
      }
    };
    rib_->getEventBase().waitUntilRunning();
    peerThread_ =
        std::thread([this] { peerManager_->getEventBase().loopForever(); });
    peerManager_->getEventBase().waitUntilRunning();
    server_ = std::make_unique<apache::thrift::ScopedServerInterfaceThread>(
        std::shared_ptr<BgpServiceBase>(service_.get(), [](BgpServiceBase*) {}),
        "127.0.0.1",
        kEphemeralPort);
    client_ = server_->newClient<apache::thrift::Client<TBgpService>>();
    setupComplete = true;
  }

  void TearDown() override {
    stopEventBases();
    BgpServiceBaseTestFixture::TearDown();
  }

 protected:
  static constexpr int32_t kCreationVrfId = 42;

  // Controller route RPCs are DC-only, so their fixtures serve BgpServiceDC.
  virtual bool usesDcService() const {
    return false;
  }

  struct Contexts {
    RibVrf* rib{nullptr};
    PeerManagerVrf* peer{nullptr};
  };

  /* Reads both contexts of the VRF on their own EventBases. */
  Contexts getContexts(int32_t id) {
    Contexts contexts;
    rib_->getEventBase().runInEventBaseThreadAndWait(
        [&] { contexts.rib = rib_->findVrf(VrfId(id)); });
    peerManager_->getEventBase().runInEventBaseThreadAndWait(
        [&] { contexts.peer = peerManager_->findVrf(VrfId(id)); });
    return contexts;
  }

  std::unique_ptr<apache::thrift::Client<TBgpService>> client_;

 private:
  void stopEventBases() {
    client_.reset();
    server_.reset();
    if (ribThread_.joinable()) {
      rib_->getEventBase().terminateLoopSoon();
      ribThread_.join();
    }
    if (peerThread_.joinable()) {
      peerManager_->getEventBase().terminateLoopSoon();
      peerThread_.join();
    }
  }

  std::thread ribThread_;
  std::thread peerThread_;
  std::unique_ptr<apache::thrift::ScopedServerInterfaceThread> server_;
};

TEST_F(BgpCreateVrfRpcTest, RejectsNegativeVrfId) {
  constexpr int32_t kNegativeVrfId = -1;
  EXPECT_THROW(client_->sync_createVrf(kNegativeVrfId), thrift::BgpBaseError);
  const auto contexts = getContexts(kNegativeVrfId);
  EXPECT_EQ(nullptr, contexts.rib);
  EXPECT_EQ(nullptr, contexts.peer);
  EXPECT_EQ(0, service_->numRequestsInExecution());
}

TEST_F(BgpCreateVrfRpcTest, RejectsOnExit) {
  service_->exitInitiated_.store(true, std::memory_order_relaxed);
  EXPECT_THROW(client_->sync_createVrf(kCreationVrfId), thrift::BgpBaseError);
  EXPECT_EQ(nullptr, getContexts(kCreationVrfId).rib);
  EXPECT_EQ(0, service_->numRequestsInExecution());
}

TEST_F(BgpCreateVrfRpcTest, ProtectionClosedRejectsWithoutCounterLeak) {
  service_->setThriftProtection(true);
  service_->allowedWindow_ = 0;
  service_->setRejectRequestWindow(0);
  service_->incrRequestsInExecution();
  SCOPE_EXIT {
    service_->decrRequestsInExecution();
  };
  counters_->publishStats();
  const auto rejects = counters_->getCounter(BgpStats::kThriftReject);
  EXPECT_THROW(client_->sync_createVrf(kCreationVrfId), thrift::BgpBaseError);
  counters_->publishStats();
  EXPECT_EQ(rejects + 1, counters_->getCounter(BgpStats::kThriftReject));
  EXPECT_EQ(1, service_->numRequestsInExecution());
  EXPECT_EQ(nullptr, getContexts(kCreationVrfId).rib);
  EXPECT_EQ(nullptr, getContexts(kCreationVrfId).peer);
}

/* BGP++ owns the default and quarantine VRFs; createVrf leaves them as is. */
TEST_F(BgpCreateVrfRpcTest, RejectsDefaultAndQuarantineVrfs) {
  for (const auto id : {fboss::kDefaultVrf, fboss::kQuarantineVrfId}) {
    const auto before = getContexts(id).rib;
    EXPECT_THROW(client_->sync_createVrf(id), thrift::BgpBaseError);
    EXPECT_EQ(before, getContexts(id).rib);
  }
  EXPECT_NE(nullptr, getContexts(0).rib);
  EXPECT_EQ(0, service_->numRequestsInExecution());
}

TEST_F(BgpCreateVrfRpcTest, CreatesTheRibContextAndRepeatsIdempotently) {
  ASSERT_EQ(nullptr, getContexts(kCreationVrfId).rib);
  client_->sync_createVrf(kCreationVrfId);
  const auto created = getContexts(kCreationVrfId).rib;
  ASSERT_NE(nullptr, created);
  client_->sync_createVrf(kCreationVrfId);
  EXPECT_EQ(created, getContexts(kCreationVrfId).rib);
  /* No PeerManagerVrf is created while BGP does not run inside a VRF. */
  EXPECT_EQ(nullptr, getContexts(kCreationVrfId).peer);
  EXPECT_EQ(0, service_->numRequestsInExecution());
  EXPECT_THAT(
      logHandler_->getMessageValues(),
      Contains(HasSubstr(
          fmt::format(
              "Successfully created RibVrf context for VRF: {}",
              kCreationVrfId))));
}

TEST_F(BgpCreateVrfRpcTest, ReusesAnExistingRibContext) {
  rib_->getEventBase().runInEventBaseThreadAndWait(
      [&] { rib_->createVrf(VrfId(kCreationVrfId)); });
  const auto existing = getContexts(kCreationVrfId).rib;
  ASSERT_NE(nullptr, existing);

  client_->sync_createVrf(kCreationVrfId);
  EXPECT_EQ(existing, getContexts(kCreationVrfId).rib);
}

TEST_F(BgpCreateVrfRpcTest, CancelledRequestStillCreatesTheRibContext) {
  folly::CancellationSource cancellation;
  cancellation.requestCancellation();
  folly::coro::blockingWait(
      folly::coro::co_withCancellation(
          cancellation.getToken(), service_->co_createVrf(kCreationVrfId)));
  EXPECT_NE(nullptr, getContexts(kCreationVrfId).rib);
  EXPECT_EQ(0, service_->numRequestsInExecution());
}

/* The deletion RPC tests reuse the creation fixture's service and EventBases.
 */
class BgpDeleteVrfRpcTest : public BgpCreateVrfRpcTest {};

TEST_F(BgpDeleteVrfRpcTest, RejectsInvalidAndProtectedRequests) {
  client_->sync_createVrf(kCreationVrfId);
  constexpr int32_t kNegativeVrfId = -1;
  EXPECT_THROW(client_->sync_deleteVrf(kNegativeVrfId), thrift::BgpBaseError);

  /* The protected VRFs are rejected and keep their contexts. */
  for (const auto id : {fboss::kDefaultVrf, fboss::kQuarantineVrfId}) {
    const auto before = getContexts(id);
    EXPECT_THROW(client_->sync_deleteVrf(id), thrift::BgpBaseError);
    const auto after = getContexts(id);
    EXPECT_EQ(before.rib, after.rib);
    EXPECT_EQ(before.peer, after.peer);
  }
  EXPECT_NE(nullptr, getContexts(0).rib);
  EXPECT_NE(nullptr, getContexts(0).peer);
  EXPECT_NE(nullptr, getContexts(kCreationVrfId).rib);
  EXPECT_EQ(0, service_->numRequestsInExecution());
}

TEST_F(BgpDeleteVrfRpcTest, RejectsOnExit) {
  client_->sync_createVrf(kCreationVrfId);
  service_->exitInitiated_.store(true, std::memory_order_relaxed);
  EXPECT_THROW(client_->sync_deleteVrf(kCreationVrfId), thrift::BgpBaseError);
  EXPECT_NE(nullptr, getContexts(kCreationVrfId).rib);
  EXPECT_EQ(0, service_->numRequestsInExecution());
}

TEST_F(BgpDeleteVrfRpcTest, ProtectionClosedRejectsWithoutCounterLeak) {
  client_->sync_createVrf(kCreationVrfId);
  service_->setThriftProtection(true);
  service_->allowedWindow_ = 0;
  service_->setRejectRequestWindow(0);
  service_->incrRequestsInExecution();
  SCOPE_EXIT {
    service_->decrRequestsInExecution();
  };
  EXPECT_THROW(client_->sync_deleteVrf(kCreationVrfId), thrift::BgpBaseError);
  EXPECT_EQ(1, service_->numRequestsInExecution());
  EXPECT_NE(nullptr, getContexts(kCreationVrfId).rib);
}

TEST_F(BgpDeleteVrfRpcTest, AbsentVrfSucceedsAndRepeats) {
  EXPECT_NO_THROW(client_->sync_deleteVrf(kCreationVrfId));
  EXPECT_NO_THROW(client_->sync_deleteVrf(kCreationVrfId));
  EXPECT_EQ(nullptr, getContexts(kCreationVrfId).rib);
  EXPECT_EQ(0, service_->numRequestsInExecution());
}

TEST_F(BgpDeleteVrfRpcTest, RemovesTheRibContextAndKeepsOthers) {
  constexpr auto kOtherVrfId = kCreationVrfId + 1;
  client_->sync_createVrf(kCreationVrfId);
  client_->sync_createVrf(kOtherVrfId);
  const auto other = getContexts(kOtherVrfId).rib;
  ASSERT_NE(nullptr, getContexts(kCreationVrfId).rib);
  ASSERT_NE(nullptr, other);

  client_->sync_deleteVrf(kCreationVrfId);
  EXPECT_EQ(nullptr, getContexts(kCreationVrfId).rib);
  EXPECT_EQ(other, getContexts(kOtherVrfId).rib);
  EXPECT_NE(nullptr, getContexts(0).rib);
  EXPECT_NE(nullptr, getContexts(0).peer);
  EXPECT_THAT(
      logHandler_->getMessageValues(),
      Contains(HasSubstr(
          fmt::format(
              "Successfully deleted RibVrf context for VRF: {}",
              kCreationVrfId))));

  /* Deletion is repeatable, and the VRF can be created again. */
  EXPECT_NO_THROW(client_->sync_deleteVrf(kCreationVrfId));
  client_->sync_createVrf(kCreationVrfId);
  EXPECT_NE(nullptr, getContexts(kCreationVrfId).rib);
  EXPECT_EQ(0, service_->numRequestsInExecution());
}

TEST_F(BgpDeleteVrfRpcTest, RibInUseRejectionKeepsTheRibContext) {
  client_->sync_createVrf(kCreationVrfId);
  const auto before = getContexts(kCreationVrfId).rib;
  ASSERT_NE(nullptr, before);
  rib_->getEventBase().runInEventBaseThreadAndWait([&] {
    auto attrs = std::make_shared<BgpPath>(BgpPathFields{});
    attrs->setNexthop(kLocalAddr1);
    attrs->setLocalPref(kDefaultLocalPref);
    attrs->publish();
    rib_->addRoutesInVrf(kCreationVrfId, {{attrs, {kV4Prefix1}}});
  });

  EXPECT_THROW(client_->sync_deleteVrf(kCreationVrfId), thrift::BgpBaseError);
  EXPECT_EQ(before, getContexts(kCreationVrfId).rib);
  EXPECT_EQ(0, service_->numRequestsInExecution());
}

TEST_F(BgpDeleteVrfRpcTest, CancelledRequestStillDeletesTheRibContext) {
  client_->sync_createVrf(kCreationVrfId);
  folly::CancellationSource cancellation;
  cancellation.requestCancellation();
  folly::coro::blockingWait(
      folly::coro::co_withCancellation(
          cancellation.getToken(), service_->co_deleteVrf(kCreationVrfId)));
  EXPECT_EQ(nullptr, getContexts(kCreationVrfId).rib);
  EXPECT_EQ(0, service_->numRequestsInExecution());
}

class BgpQuarantineVrfRpcTest : public BgpCreateVrfRpcTest {
 public:
  void SetUp() override {
    FLAGS_enable_quarantine_vrf = true;
    BgpCreateVrfRpcTest::SetUp();
  }

 private:
  gflags::FlagSaver flagSaver_;
};

TEST_F(
    BgpQuarantineVrfRpcTest,
    StartupContextKeepsReservedLifecycleProtection) {
  const auto quarantine = getContexts(fboss::kQuarantineVrfId);
  ASSERT_NE(nullptr, quarantine.rib);
  EXPECT_EQ(nullptr, quarantine.peer);
  for (const auto id : {fboss::kDefaultVrf, fboss::kQuarantineVrfId}) {
    const auto before = getContexts(id);
    EXPECT_THROW(client_->sync_createVrf(id), thrift::BgpBaseError);
    EXPECT_THROW(client_->sync_deleteVrf(id), thrift::BgpBaseError);
    EXPECT_EQ(before.rib, getContexts(id).rib);
    EXPECT_EQ(before.peer, getContexts(id).peer);
  }
  EXPECT_EQ(0, service_->numRequestsInExecution());
}

TEST_F(BgpCreateVrfRpcTest, StartupLeavesQuarantineDisabledByDefault) {
  EXPECT_FALSE(FLAGS_enable_quarantine_vrf);
  EXPECT_EQ(nullptr, getContexts(fboss::kQuarantineVrfId).rib);
  EXPECT_THROW(
      client_->sync_createVrf(fboss::kQuarantineVrfId), thrift::BgpBaseError);
  EXPECT_THROW(
      client_->sync_deleteVrf(fboss::kQuarantineVrfId), thrift::BgpBaseError);
  EXPECT_NE(nullptr, getContexts(fboss::kDefaultVrf).rib);
  EXPECT_EQ(0, service_->numRequestsInExecution());
}

class BgpControllerRouteRpcTest : public BgpCreateVrfRpcTest {
 protected:
  bool usesDcService() const override {
    return true;
  }

  static TControllerRouteDelta makeDelta() {
    TControllerRouteDelta delta;
    delta.version() = 1;
    auto& route = delta.upserts()->emplace_back();
    route.prefix() = network::toIPPrefix("2001:db8:100::", 64);
    route.remoteVtep() =
        network::toBinaryAddress(folly::IPAddress("2001:db8:200::1"));
    route.nextHopVrfId() = fboss::kDefaultVrf;
    return delta;
  }
};

class BgpQuarantineControllerRouteRpcTest : public BgpQuarantineVrfRpcTest {
 protected:
  bool usesDcService() const override {
    return true;
  }
};

TEST_F(BgpCreateVrfRpcTest, BaseServiceDoesNotImplementControllerRoutes) {
  TControllerRouteState state;
  EXPECT_THROW(
      client_->sync_getControllerRoutes(state, kCreationVrfId),
      apache::thrift::TApplicationException);
  EXPECT_THROW(
      client_->sync_applyControllerRouteDelta(
          kCreationVrfId, TControllerRouteDelta{}),
      apache::thrift::TApplicationException);
}

TEST_F(
    BgpQuarantineControllerRouteRpcTest,
    ControllerRouteRpcsPreserveOtherVrfs) {
  rib_->getEventBase().runInEventBaseThreadAndWait([&] { rib_->createFib(); });
  SCOPE_EXIT {
    folly::coro::blockingWait(rib_->getRibAsyncScope().cancelAndJoinAsync());
  };
  TControllerRouteDelta delta;
  delta.version() = 1;
  auto& route = delta.upserts()->emplace_back();
  route.prefix() = network::toIPPrefix("2001:db8:100::", 64);
  route.remoteVtep() =
      network::toBinaryAddress(folly::IPAddress("2001:db8:200::1"));
  route.nextHopVrfId() = fboss::kDefaultVrf;
  client_->sync_createVrf(kCreationVrfId);
  client_->sync_applyControllerRouteDelta(kCreationVrfId, delta);
  TControllerRouteState tenant;
  client_->sync_getControllerRoutes(tenant, kCreationVrfId);

  client_->sync_applyControllerRouteDelta(fboss::kQuarantineVrfId, delta);
  client_->sync_applyControllerRouteDelta(fboss::kQuarantineVrfId, delta);
  TControllerRouteState state;
  client_->sync_getControllerRoutes(state, fboss::kQuarantineVrfId);
  EXPECT_EQ(1, state.version().value_or(-1));
  EXPECT_EQ(*delta.upserts(), *state.routes());

  delta.version() = 2;
  delta.previousVersion() = 1;
  delta.replaceExisting() = true;
  delta.upserts()->front().remoteVtep() =
      network::toBinaryAddress(folly::IPAddress("2001:db8:200::2"));
  client_->sync_applyControllerRouteDelta(fboss::kQuarantineVrfId, delta);
  client_->sync_applyControllerRouteDelta(fboss::kQuarantineVrfId, delta);
  client_->sync_getControllerRoutes(state, fboss::kQuarantineVrfId);
  EXPECT_EQ(2, state.version().value_or(-1));
  EXPECT_EQ(*delta.upserts(), *state.routes());
  const auto before = state;
  auto invalid = delta;
  invalid.version() = 3;
  invalid.previousVersion() = 2;
  invalid.upserts()->front().nextHopVrfId() = fboss::kQuarantineVrfId;
  EXPECT_THROW(
      client_->sync_applyControllerRouteDelta(fboss::kQuarantineVrfId, invalid),
      thrift::BgpBaseError);
  client_->sync_getControllerRoutes(state, fboss::kQuarantineVrfId);
  EXPECT_EQ(before, state);

  TControllerRouteDelta withdrawal;
  withdrawal.version() = 3;
  withdrawal.previousVersion() = 2;
  withdrawal.withdrawals()->push_back(*delta.upserts()->front().prefix());
  client_->sync_applyControllerRouteDelta(fboss::kQuarantineVrfId, withdrawal);
  client_->sync_applyControllerRouteDelta(fboss::kQuarantineVrfId, withdrawal);
  client_->sync_getControllerRoutes(state, fboss::kQuarantineVrfId);
  EXPECT_EQ(3, state.version().value_or(-1));
  EXPECT_TRUE(state.routes()->empty());
  client_->sync_getControllerRoutes(state, kCreationVrfId);
  EXPECT_EQ(tenant, state);
  EXPECT_THROW(
      client_->sync_getControllerRoutes(state, fboss::kDefaultVrf),
      thrift::BgpBaseError);
  EXPECT_EQ(0, service_->numRequestsInExecution());
}

TEST_F(BgpControllerRouteRpcTest, QuarantineRpcsRejectAbsentStartupContext) {
  rib_->getEventBase().runInEventBaseThreadAndWait([&] { rib_->createFib(); });
  EXPECT_FALSE(FLAGS_enable_quarantine_vrf);
  TControllerRouteState state;
  EXPECT_THROW(
      client_->sync_getControllerRoutes(state, fboss::kQuarantineVrfId),
      thrift::BgpBaseError);
  EXPECT_THROW(
      client_->sync_applyControllerRouteDelta(
          fboss::kQuarantineVrfId, makeDelta()),
      thrift::BgpBaseError);
  EXPECT_EQ(nullptr, getContexts(fboss::kQuarantineVrfId).rib);
  EXPECT_EQ(0, service_->numRequestsInExecution());
}

TEST_F(BgpControllerRouteRpcTest, AppliesDeltaAndReadsItBackOverThrift) {
  rib_->getEventBase().runInEventBaseThreadAndWait([&] { rib_->createFib(); });
  client_->sync_createVrf(kCreationVrfId);
  SCOPE_EXIT {
    folly::coro::blockingWait(rib_->getRibAsyncScope().cancelAndJoinAsync());
  };

  TControllerRouteState state;
  client_->sync_getControllerRoutes(state, kCreationVrfId);
  EXPECT_FALSE(state.version().has_value());
  EXPECT_TRUE(state.routes()->empty());

  const auto delta = makeDelta();
  client_->sync_applyControllerRouteDelta(kCreationVrfId, delta);
  client_->sync_getControllerRoutes(state, kCreationVrfId);
  EXPECT_EQ(1, state.version().value_or(-1));
  EXPECT_EQ(*delta.upserts(), *state.routes());
  EXPECT_FALSE(*state.withdrawalsPending());
  EXPECT_EQ(0, service_->numRequestsInExecution());
}

TEST_F(BgpControllerRouteRpcTest, RejectsInvalidVrfAndMissingDelta) {
  TControllerRouteState state;
  for (const int32_t vrfId : {-1, fboss::kQuarantineVrfId - 1, 1 << 24}) {
    SCOPED_TRACE(vrfId);
    EXPECT_THROW(
        client_->sync_getControllerRoutes(state, vrfId), thrift::BgpBaseError);
    EXPECT_THROW(
        client_->sync_applyControllerRouteDelta(vrfId, makeDelta()),
        thrift::BgpBaseError);
  }
  EXPECT_THROW(
      folly::coro::blockingWait(
          service_->co_applyControllerRouteDelta(kCreationVrfId, nullptr)),
      thrift::BgpBaseError);
  EXPECT_EQ(0, service_->numRequestsInExecution());
}

TEST_F(BgpControllerRouteRpcTest, RibRejectionsReturnDeclaredThriftError) {
  TControllerRouteState state;
  EXPECT_THROW(
      client_->sync_getControllerRoutes(state, kCreationVrfId),
      thrift::BgpBaseError);

  rib_->getEventBase().runInEventBaseThreadAndWait([&] { rib_->createFib(); });
  client_->sync_createVrf(kCreationVrfId);

  auto delta = makeDelta();
  delta.previousVersion() = 0;
  EXPECT_THROW(
      client_->sync_applyControllerRouteDelta(kCreationVrfId, delta),
      thrift::BgpBaseError);
  EXPECT_EQ(0, service_->numRequestsInExecution());
}

TEST_F(BgpControllerRouteRpcTest, RequestProtectionRejectsBothRpcs) {
  service_->setThriftProtection(true);
  service_->allowedWindow_ = 0;
  service_->setRejectRequestWindow(0);
  service_->incrRequestsInExecution();
  SCOPE_EXIT {
    service_->decrRequestsInExecution();
  };
  counters_->publishStats();
  const auto rejects = counters_->getCounter(BgpStats::kThriftReject);

  TControllerRouteState state;
  EXPECT_THROW(
      client_->sync_getControllerRoutes(state, kCreationVrfId),
      thrift::BgpBaseError);
  EXPECT_THROW(
      client_->sync_applyControllerRouteDelta(kCreationVrfId, makeDelta()),
      thrift::BgpBaseError);
  counters_->publishStats();
  EXPECT_EQ(rejects + 2, counters_->getCounter(BgpStats::kThriftReject));
  EXPECT_EQ(1, service_->numRequestsInExecution());
}

// Test ConfigManager::addPeersToConfig adds peer to config
TEST_F(BgpServiceBaseTestFixture, AddPeersToConfigSuccessTest) {
  auto configManager = std::make_shared<ConfigManager>(config_);

  std::vector<thrift::BgpPeer> newPeers;
  thrift::BgpPeer peer;
  peer.peer_addr() = "3.3.3.3";
  peer.local_addr() = kLocalAddr1.str();
  peer.remote_as() = kAsn2;
  peer.next_hop4() = kV4Nexthop1.str();
  peer.next_hop6() = kV6Nexthop1.str();
  newPeers.push_back(peer);

  auto newConfig = configManager->addPeersToConfig(newPeers);

  auto newPeerAddr = folly::IPAddress("3.3.3.3");
  const auto& peerToConfig = newConfig->getPeerToConfig();
  EXPECT_EQ(3, peerToConfig.size());
  EXPECT_EQ(1, peerToConfig.count(newPeerAddr));
  EXPECT_EQ(newPeerAddr, peerToConfig.at(newPeerAddr)->peerAddr);
}

// Test ConfigManager::removePeersFromConfig removes peer from config
TEST_F(BgpServiceBaseTestFixture, RemovePeersFromConfigSuccessTest) {
  auto configManager = std::make_shared<ConfigManager>(config_);

  // Verify initial state has 2 peers
  auto initialConfig = configManager->getConfig();
  EXPECT_EQ(2, initialConfig->getPeerToConfig().size());

  // Remove one peer
  std::vector<folly::IPAddress> addrsToRemove = {kPeerAddr1};
  auto newConfig = configManager->removePeersFromConfig(addrsToRemove);

  const auto& peerToConfig = newConfig->getPeerToConfig();
  EXPECT_EQ(1, peerToConfig.size());
  EXPECT_EQ(0, peerToConfig.count(kPeerAddr1));
  EXPECT_EQ(1, peerToConfig.count(kPeerAddr2));
}

// Test ConfigManager::removePeersFromConfig with non-existent peer is no-op
TEST_F(BgpServiceBaseTestFixture, RemovePeersFromConfigNonExistentTest) {
  auto configManager = std::make_shared<ConfigManager>(config_);

  auto nonExistentAddr = folly::IPAddress("9.9.9.9");
  std::vector<folly::IPAddress> addrsToRemove = {nonExistentAddr};
  auto newConfig = configManager->removePeersFromConfig(addrsToRemove);

  // Config should be unchanged
  const auto& peerToConfig = newConfig->getPeerToConfig();
  EXPECT_EQ(2, peerToConfig.size());
}
// --- Session state handler tests ---

TEST_F(BgpServiceBaseTestFixture, ShutdownSessionNullPtrTest) {
  folly::coro::blockingWait(service_->co_shutdownSession(nullptr));
  EXPECT_THAT(
      logHandler_->getMessageValues(),
      Contains(ContainsRegex(kExitNullPtrLogPrefix)));
}

TEST_F(BgpServiceBaseTestFixture, RestartSessionNullPtrTest) {
  folly::coro::blockingWait(service_->co_restartSession(nullptr));
  EXPECT_THAT(
      logHandler_->getMessageValues(),
      Contains(ContainsRegex(kExitNullPtrLogPrefix)));
}

TEST_F(BgpServiceBaseTestFixture, StartSessionNullPtrTest) {
  folly::coro::blockingWait(service_->co_startSession(nullptr));
  EXPECT_THAT(
      logHandler_->getMessageValues(),
      Contains(ContainsRegex(kExitNullPtrLogPrefix)));
}

// --- Global summary getter handler tests ---

/*
 * co_getRibVersion / co_getNumPrefixes are coroutine handlers that read the RIB
 * through a timeout-protected evb hop (co_runOnEvbWithTimeout). That hop
 * requires a running RIB event base, which this MockRib fixture never starts,
 * so they are exercised in
 * RibTest.DISABLED_GetRibVersionAndNumPrefixesHandlers
 * (RibFixture: a real RIB evb driven by real route updates) -- mirroring how
 * co_getRouteFilterPolicy is tested in RibRouteFilterPolicyTest rather than
 * here.
 */

/*
 * When the session is exiting, the scalar RIB-read handlers short-circuit
 * before the evb hop and report -1 ("unavailable"), so a client can tell it
 * apart from a genuinely-empty RIB (which reports 0). This runs on the MockRib
 * fixture with no RIB evb precisely because the exit guard returns before any
 * hop -- exercising the sentinel without needing a real evb or a 30s timeout.
 */
TEST_F(
    BgpServiceBaseTestFixture,
    GetRibVersionAndNumPrefixesReturnNegativeOnExit) {
  service_->exitInitiated_ = true;
  EXPECT_EQ(-1, folly::coro::blockingWait(service_->co_getRibVersion()));
  EXPECT_EQ(-1, folly::coro::blockingWait(service_->co_getNumPrefixes()));
}

TEST_F(BgpServiceBaseTestFixture, GetFibOutPrefixThrowsOnExit) {
  service_->exitInitiated_ = true;
  auto handler = std::shared_ptr<BgpServiceBase>(service_.get(), [](auto*) {});
  apache::thrift::ScopedServerInterfaceThread server(
      handler, kLoopBackAddressV4.str(), kEphemeralPort);
  auto client = server.newClient<apache::thrift::Client<TBgpService>>();
  TFibOutPrefixRequest request;
  request.prefix() = "192.0.2.0/24";

  EXPECT_ANY_THROW(
      folly::coro::blockingWait(client->co_getFibOutPrefix(request)));
}

TEST_F(BgpServiceBaseTestFixture, GetFibNexthopDatabaseThrowsOnExit) {
  service_->exitInitiated_ = true;
  auto handler = std::shared_ptr<BgpServiceBase>(service_.get(), [](auto*) {});
  apache::thrift::ScopedServerInterfaceThread server(
      handler, kLoopBackAddressV4.str(), kEphemeralPort);
  auto client = server.newClient<apache::thrift::Client<TBgpService>>();

  EXPECT_ANY_THROW(
      folly::coro::blockingWait(client->co_getFibNexthopDatabase()));
}

TEST_F(BgpServiceBaseTestFixture, GetFibNexthopDatabaseReturnsDisabledState) {
  auto handler = std::shared_ptr<BgpServiceBase>(service_.get(), [](auto*) {});
  apache::thrift::ScopedServerInterfaceThread server(
      handler, kLoopBackAddressV4.str(), kEphemeralPort);
  auto client = server.newClient<apache::thrift::Client<TBgpService>>();

  const auto database =
      folly::coro::blockingWait(client->co_getFibNexthopDatabase());

  EXPECT_FALSE(*database.enabled());
  EXPECT_TRUE(database.nexthop_sets()->empty());
}

TEST_F(BgpServiceBaseTestFixture, GetDeduplicatorStatsReturnsTypedSnapshot) {
  clearAttributeDeduplicators();
  SCOPE_EXIT {
    clearAttributeDeduplicators();
  };

  std::vector<nettools::bgplib::DeDuplicatedBgpPath> bgpPaths;
  bgpPaths.emplace_back(
      std::make_shared<BgpPath>(*buildBgpPathFields(0, 0, 0, 0)));

  nettools::bgplib::BgpAttributesC attributes;
  attributes.med = kMed + 1;
  attributes.isMedSet = true;
  std::vector<nettools::bgplib::DeDuplicatedBgpAttributesC> bgpAttributes;
  bgpAttributes.emplace_back(std::move(attributes));

  std::vector<nettools::bgplib::DeDuplicatedAsPath> asPaths;
  for (int64_t value = 1; value <= kExpectedAsPathEntries; ++value) {
    nettools::bgplib::BgpAttrAsPathC asPath;
    asPath.push_back(
        nettools::bgplib::BgpAttrAsPathSegmentC::fromAsSeq(
            {static_cast<uint32_t>(value)}));
    asPaths.emplace_back(std::move(asPath));
  }

  std::vector<nettools::bgplib::DeDuplicatedCommunities> communities;
  for (int64_t value = 1; value <= kExpectedCommunitiesEntries; ++value) {
    nettools::bgplib::BgpAttrCommunitiesC communityList;
    communityList.emplace_back(
        /*asn=*/1, static_cast<uint16_t>(value));
    communities.emplace_back(std::move(communityList));
  }

  std::vector<nettools::bgplib::DeDuplicatedClusterList> clusterLists;
  for (int64_t value = 1; value <= kExpectedClusterListEntries; ++value) {
    nettools::bgplib::BgpAttrClusterListC clusterList;
    clusterList.push_back(static_cast<uint32_t>(value));
    clusterLists.emplace_back(std::move(clusterList));
  }

  std::vector<nettools::bgplib::DeDuplicatedExtCommunities> extCommunities;
  for (int64_t value = 1; value <= kExpectedExtCommunitiesEntries; ++value) {
    nettools::bgplib::BgpAttrExtCommunitiesC extCommunityList;
    extCommunityList.emplace_back(
        /*rawValHigh=*/0, static_cast<uint32_t>(value));
    extCommunities.emplace_back(std::move(extCommunityList));
  }

  auto response = folly::coro::blockingWait(service_->co_getDeduplicatorStats(
      std::make_unique<TGetDeduplicatorStatsRequest>()));
  ASSERT_NE(nullptr, response);
  EXPECT_EQ(
      kExpectedBgpPathEntries, response->bgp_path()->entry_count().value());
  EXPECT_EQ(
      kExpectedBgpAttributesEntries,
      response->bgp_attributes()->entry_count().value());
  EXPECT_EQ(kExpectedAsPathEntries, response->as_path()->entry_count().value());
  EXPECT_EQ(
      kExpectedCommunitiesEntries,
      response->communities()->entry_count().value());
  EXPECT_EQ(
      kExpectedClusterListEntries,
      response->cluster_list()->entry_count().value());
  EXPECT_EQ(
      kExpectedExtCommunitiesEntries,
      response->ext_communities()->entry_count().value());
}

TEST_F(
    BgpServiceBaseTestFixture,
    GetAttributeStatsReturnsEmptyCompatibilityPlaceholder) {
  auto response = folly::coro::blockingWait(service_->co_getAttributeStats());

  ASSERT_NE(nullptr, response);
  expectEmptyAttributeStats(*response);
}

TEST_F(
    BgpServiceBaseTestFixture,
    GetAttributeStatsFilteredReturnsEmptyCompatibilityPlaceholder) {
  auto filter = std::make_unique<TAttributeStatsFilter>();
  filter->direction() = TDirectionFilter::EGRESS;
  filter->policyStage() = TPolicyStageFilter::POST_POLICY;
  auto response = folly::coro::blockingWait(
      service_->co_getAttributeStatsFiltered(std::move(filter)));

  ASSERT_NE(nullptr, response);
  expectEmptyAttributeStats(*response);
}

TEST_F(BgpServiceBaseTestFixture, GetAdjRibStatsReturnsEmptyOnExit) {
  service_->exitInitiated_ = true;
  auto handler = std::shared_ptr<BgpServiceBase>(service_.get(), [](auto*) {});
  apache::thrift::ScopedServerInterfaceThread server(
      handler, kLoopBackAddressV4.str(), kEphemeralPort);
  auto client = server.newClient<apache::thrift::Client<TBgpService>>();
  auto response = folly::coro::blockingWait(
      client->co_getAdjRibStats(TGetAdjRibStatsRequest{}));

  EXPECT_TRUE(response.rib_in()->peers()->empty());
  EXPECT_TRUE(response.rib_out()->peers()->empty());
}

TEST_F(BgpServiceBaseTestFixture, AdjRibStatsRequestDefaultsToBothDirections) {
  TGetAdjRibStatsRequest request;

  EXPECT_EQ(TDirectionFilter::BOTH, request.direction().value());
}

/*
 * The getProcessUptimeSeconds handler returns a non-negative value that does
 * not go backwards across samples. (A deterministic positive value with a
 * controlled start time is verified in WatchdogTest.GetUptimeSecondsTest.)
 */
TEST_F(BgpServiceBaseTestFixture, GetProcessUptimeSecondsTest) {
  const int64_t uptime1 = service_->getProcessUptimeSeconds();
  EXPECT_GE(uptime1, 0);

  const int64_t uptime2 = service_->getProcessUptimeSeconds();
  EXPECT_GE(uptime2, uptime1);
}

/*
 * Runs the PeerManager event base so the VRF-qualified PeerManager reads can
 * hop onto it. The base fixture never starts that event base.
 */
class BgpServiceBasePeerManagerVrfTest : public BgpServiceBaseTestFixture {
 public:
  void SetUp() override {
    BgpServiceBaseTestFixture::SetUp();
    peerManager_->createVrf(fboss::kQuarantineVrfId, /*publishStats=*/false);
    peerManagerThread_ =
        std::thread([this]() { peerManager_->getEventBase().loopForever(); });
    peerManager_->getEventBase().waitUntilRunning();
    client_ =
        apache::thrift::makeTestClient<apache::thrift::Client<TBgpService>>(
            std::shared_ptr<BgpServiceBase>(service_.get(), [](auto*) {}));
  }

  void TearDown() override {
    client_.reset();
    peerManager_->getEventBase().terminateLoopSoon();
    peerManagerThread_.join();
    BgpServiceBaseTestFixture::TearDown();
  }

 protected:
  /* Calls each VRF-qualified shadow RIB, change list and version read. */
  void callEachTableRead(
      VrfId vrfId,
      const std::function<void(folly::coro::movable_task<void>)>& check) {
    check(
        folly::coro::co_invoke(
            [this, vrfId]() -> folly::coro::movable_task<void> {
              TGetShadowRibEntriesRequest request;
              request.vrf_id() = vrfId;
              request.afi() = TBgpAfi::AFI_IPV4;
              co_await client_->co_getShadowRibEntriesInVrf(request);
            }));
    check(
        folly::coro::co_invoke(
            [this, vrfId]() -> folly::coro::movable_task<void> {
              TGetChangeListEntriesRequest request;
              request.vrf_id() = vrfId;
              request.afi() = TBgpAfi::AFI_IPV4;
              co_await client_->co_getChangeListEntriesInVrf(request);
            }));
    check(
        folly::coro::co_invoke(
            [this, vrfId]() -> folly::coro::movable_task<void> {
              TGetRibVersionRequest request;
              request.vrf_id() = vrfId;
              co_await client_->co_getRibVersionInVrf(request);
            }));
  }

  /* Calls each VRF-qualified update-group read. */
  void callEachUpdateGroupRead(
      VrfId vrfId,
      const std::function<void(folly::coro::movable_task<void>)>& check) {
    check(
        folly::coro::co_invoke(
            [this, vrfId]() -> folly::coro::movable_task<void> {
              TGetUpdateGroupSummariesInVrfRequest request;
              request.vrf_id() = vrfId;
              co_await client_->co_getUpdateGroupSummariesInVrf(request);
            }));
    check(
        folly::coro::co_invoke(
            [this, vrfId]() -> folly::coro::movable_task<void> {
              TGetUpdateGroupInfoInVrfRequest request;
              request.vrf_id() = vrfId;
              request.group_id() = 1;
              co_await client_->co_getUpdateGroupInfoInVrf(request);
            }));
  }

  void callEachPeerManagerRead(
      VrfId vrfId,
      const std::function<void(folly::coro::movable_task<void>)>& check) {
    callEachTableRead(vrfId, check);
    callEachUpdateGroupRead(vrfId, check);
  }

  std::thread peerManagerThread_;
  std::unique_ptr<apache::thrift::Client<TBgpService>> client_;
};

TEST_F(BgpServiceBasePeerManagerVrfTest, DefaultVrfReadsSucceed) {
  callEachPeerManagerRead(
      fboss::kDefaultVrf, [](folly::coro::movable_task<void> read) {
        EXPECT_NO_THROW(folly::coro::blockingWait(std::move(read)));
      });
}

TEST_F(BgpServiceBasePeerManagerVrfTest, NonDefaultVrfReadsSucceed) {
  callEachPeerManagerRead(
      fboss::kQuarantineVrfId, [](folly::coro::movable_task<void> read) {
        EXPECT_NO_THROW(folly::coro::blockingWait(std::move(read)));
      });
}

TEST_F(BgpServiceBasePeerManagerVrfTest, NonExistentVrfReadsAreRejected) {
  static constexpr VrfId kMissingVrf{42};
  callEachPeerManagerRead(
      kMissingVrf, [](folly::coro::movable_task<void> read) {
        try {
          folly::coro::blockingWait(std::move(read));
          ADD_FAILURE() << "expected TVrfError";
        } catch (const TVrfError& error) {
          EXPECT_EQ(kMissingVrf, *error.vrf_id());
          EXPECT_EQ(TVrfErrorCode::NON_EXISTENT_VRF, *error.code());
        }
      });
}

/* Also runs the RIB event base, so getVrfs() can read both modules. */
class BgpServiceBaseGetVrfsTest : public BgpServiceBasePeerManagerVrfTest {
 public:
  void SetUp() override {
    BgpServiceBasePeerManagerVrfTest::SetUp();
    ribThread_ = std::thread([this]() { rib_->getEventBase().loopForever(); });
    rib_->getEventBase().waitUntilRunning();
  }

  void TearDown() override {
    rib_->getEventBase().terminateLoopSoon();
    ribThread_.join();
    BgpServiceBasePeerManagerVrfTest::TearDown();
  }

 protected:
  std::thread ribThread_;
};

TEST_F(BgpServiceBaseGetVrfsTest, ListsVrfsFromRibAndPeerManager) {
  constexpr VrfId kRibOnlyVrf{42};
  rib_->getEventBase().runInEventBaseThreadAndWait(
      [this]() { rib_->createVrf(kRibOnlyVrf); });

  const TGetVrfsRequest request;
  const auto response = folly::coro::blockingWait(client_->co_getVrfs(request));

  std::vector<VrfId> vrfIds;
  for (const auto& vrf : *response.vrfs()) {
    vrfIds.push_back(*vrf.vrf_id());
  }
  EXPECT_THAT(
      vrfIds,
      ElementsAre(fboss::kDefaultVrf, fboss::kQuarantineVrfId, kRibOnlyVrf));

  const auto& defaultVrf = response.vrfs()->at(0);
  EXPECT_TRUE(defaultVrf.rib().has_value());
  ASSERT_TRUE(defaultVrf.peers().has_value());
  EXPECT_EQ(
      static_cast<int64_t>(peerManager_->getDefaultVrf().getMaxRibVersion()),
      *defaultVrf.peers()->rib_version());

  const auto& ribOnlyVrf = response.vrfs()->at(2);
  EXPECT_TRUE(ribOnlyVrf.rib().has_value());
  EXPECT_FALSE(ribOnlyVrf.peers().has_value());
}

} // namespace facebook::bgp
