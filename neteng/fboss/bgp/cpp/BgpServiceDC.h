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

#pragma once

#include <folly/coro/SharedMutex.h>

#include "configerator/structs/neteng/bgp_policy/thrift/gen-cpp2/rib_policy_types.h"
#include "neteng/fboss/bgp/cpp/BgpServiceBase.h"
#include "neteng/fboss/bgp/cpp/peer/NeighborWatcher.h"
#include "neteng/fboss/bgp/cpp/rib/RibDC.h"
#include "neteng/fboss/bgp/if/gen-cpp2/bgp_thrift_types.h"

namespace facebook::bgp {

class BgpServiceDC : public BgpServiceBase {
 public:
  BgpServiceDC(
      PeerManagerBase& peerMgr,
      std::shared_ptr<ConfigManager> configManager,
      RibDC& rib,
      std::shared_ptr<NeighborWatcher> neighborWatcher,
      Watchdog& watchdog,
      bool enable_thrift_protection);
  ~BgpServiceDC() override = default;

  folly::coro::movable_task<
      std::unique_ptr<neteng::fboss::bgp::thrift::TCanonicalRibState>>
  co_getRibEntriesCanonical(neteng::fboss::bgp_attr::TBgpAfi afi) override;

  folly::coro::movable_task<
      std::unique_ptr<neteng::fboss::bgp::thrift::TCanonicalRibState>>
  co_getRibPrefixCanonical(std::unique_ptr<std::string> prefix) override;
  folly::coro::movable_task<
      std::unique_ptr<neteng::fboss::bgp::thrift::TCanonicalRibState>>
  co_getRibEntriesForCommunitiesCanonical(
      neteng::fboss::bgp_attr::TBgpAfi afi,
      std::unique_ptr<std::vector<std::string>> communities) override;
  folly::coro::movable_task<
      std::unique_ptr<neteng::fboss::bgp::thrift::TCanonicalRibState>>
  co_getRibEntriesForCommunityCanonical(
      neteng::fboss::bgp_attr::TBgpAfi afi,
      std::unique_ptr<std::string> community) override;
  folly::coro::movable_task<
      std::unique_ptr<neteng::fboss::bgp::thrift::TCanonicalRibState>>
  co_getRibSubprefixesCanonical(std::unique_ptr<std::string> prefix) override;

  /**
   * [RibPolicy] aggregate getter/clear
   */
  folly::coro::movable_task<std::unique_ptr<rib_policy::TRibPolicy>>
  co_getRibPolicy() override;

  folly::coro::movable_task<void> co_clearRibPolicy() override;

  /**
   * [Route Attribute Policy]
   */
  folly::coro::movable_task<
      std::unique_ptr<neteng::fboss::bgp::thrift::TResult>>
  co_setRouteAttributePolicy(
      std::unique_ptr<rib_policy::TRouteAttributePolicy> policy) override;

  folly::coro::movable_task<std::unique_ptr<rib_policy::TRouteAttributePolicy>>
  co_getRouteAttributePolicy() override;

  folly::coro::movable_task<void> co_clearRouteAttributePolicy() override;

  /**
   * [Golden Prefixes Policy]
   */
  folly::coro::movable_task<bool> co_getIsSafeModeOn() override;
  folly::coro::movable_task<void> co_removeSafeModeFile() override;
  folly::coro::movable_task<
      std::unique_ptr<neteng::fboss::bgp::thrift::TGoldenPrefixesPolicyStatus>>
  co_getGoldenPrefixesPolicyStatus() override;
  int64_t getGoldenVipsCount() override;

  /**
   * [Path Selection Policy — FILE_MODE gating]
   * Override base to reject Thrift-based CPS updates when FILE_MODE is active.
   */
  folly::coro::movable_task<
      std::unique_ptr<neteng::fboss::bgp::thrift::TResult>>
  co_setPathSelectionPolicy(
      std::unique_ptr<rib_policy::TPathSelectionPolicy> policy) override;

  folly::coro::movable_task<std::unique_ptr<rib_policy::TPathSelectionPolicy>>
  co_getPathSelectionPolicy() override;

  folly::coro::movable_task<void> co_clearPathSelectionPolicy() override;

  /**
   * [Path Selection Policy — File Mode]
   * Refresh CPS policy from the local artifact file.
   * Reads CpsPolicyArtifact, syncs dryrun mode, and applies policy if
   * dryrun=false (FILE_MODE).
   */
  folly::coro::movable_task<
      std::unique_ptr<neteng::fboss::bgp::thrift::TResult>>
  co_setCpsPolicyFromFile() override;

  folly::coro::movable_task<
      std::unique_ptr<std::vector<rib_policy::TPathSelector>>>
  co_getActivePathSelectionCriteria(
      std::unique_ptr<std::vector<std::string>> prefixes) override;

  /**
   * [Route Filter Policy — FILE_MODE gating]
   * Override base to reject Thrift-based CRF updates when FILE_MODE is active.
   */
  folly::coro::movable_task<
      std::unique_ptr<neteng::fboss::bgp::thrift::TResult>>
  co_setRouteFilterPolicy(
      std::unique_ptr<rib_policy::TRouteFilterPolicy> policy) override;

  folly::coro::movable_task<void> co_clearRouteFilterPolicy() override;

  /**
   * [Route Filter Policy — File Mode]
   * Refresh CRF policy from the local artifact file.
   * Reads CrfPolicyArtifact, syncs dryrun mode, and applies policy if
   * dryrun=false (FILE_MODE).
   */
  folly::coro::movable_task<
      std::unique_ptr<neteng::fboss::bgp::thrift::TResult>>
  co_setCrfPolicyFromFile() override;

  folly::coro::movable_task<void> co_clearIngressEgressRouteFiltersPolicy()
      override;
  folly::coro::movable_task<void> co_clearGoldenPrefixesPolicy() override;
  folly::coro::movable_task<std::unique_ptr<std::map<std::string, int>>>
  co_getGoldenPrefixSubnetCounts() override;

  /**
   * [Partial Drain]
   */
  folly::coro::movable_task<
      std::unique_ptr<neteng::fboss::bgp::thrift::TPartialDrainStatus>>
  co_getPartialDrainStatus() override;
  folly::coro::movable_task<
      std::unique_ptr<neteng::fboss::bgp::thrift::TPartialDrainState>>
  co_getPartialDrainState() override;
  folly::coro::movable_task<std::unique_ptr<
      std::vector<neteng::fboss::bgp::thrift::TPartiallyDrainedPrefix>>>
  co_getPartiallyDrainedPrefixes() override;

  /*
   * [Controller Routes] DC-only RPCs. Not declared in BgpServiceBase, so a
   * non-DC binary (e.g. BB) returns Thrift's default "unimplemented" error.
   */
  folly::coro::movable_task<
      std::unique_ptr<neteng::fboss::bgp::thrift::TControllerRouteState>>
  co_getControllerRoutes(int32_t vrfId) override;

  folly::coro::movable_task<void> co_applyControllerRouteDelta(
      int32_t vrfId,
      std::unique_ptr<neteng::fboss::bgp::thrift::TControllerRouteDelta> delta)
      override;

  /**
   * [Local Route Injection] DC-only RPCs. Not declared in BgpServiceBase —
   * Thrift's default behavior applies if a client calls these on a non-DC
   * binary (e.g. BB).
   */
  void addNetwork(
      std::unique_ptr<facebook::neteng::fboss::bgp_attr::TIpPrefix> prefix,
      std::unique_ptr<
          std::vector<facebook::neteng::fboss::bgp_attr::TBgpCommunity>>
          communities) override;

  void delNetwork(
      std::unique_ptr<facebook::neteng::fboss::bgp_attr::TIpPrefix> prefix)
      override;

  void addNetworks(
      std::unique_ptr<std::map<
          facebook::neteng::fboss::bgp_attr::TIpPrefix,
          facebook::neteng::fboss::bgp::thrift::TBgpAttributes>> networks)
      override;

  void delNetworks(
      std::unique_ptr<std::set<facebook::neteng::fboss::bgp_attr::TIpPrefix>>
          prefixes) override;

 private:
  void publishDrainConfig(const Config& config) override;

  std::optional<thrift::BgpBaseError> checkControllerRouteRequest(
      int32_t vrfId) const;

  RibDC& ribDC_;
  std::shared_ptr<NeighborWatcher> neighborWatcher_;

  /*
   * DC-typed reference to the same Rib instance that the base class
   * stores via RibBase&. Lets DC-only handlers reach RibDC's CPS
   * surfaces (setPathSelectionPolicy / getPathSelectionPolicy /
   * clearPathSelectionPolicy / getPathSelectionPolicyVersion /
   * getActivePathSelectionCriteria) without a downcast at every call
   * site. Initialized from the ctor parameter; lifetime mirrors rib_.
   */
  RibDC& dcRib_;
  folly::coro::SharedMutex crfPolicyMutex_;

  /*
   * Serializes CPS FILE_MODE refreshes against Thrift-based CPS updates.
   * co_setCpsPolicyFromFile() takes the exclusive lock; the Thrift setters
   * (co_setPathSelectionPolicy / co_clearPathSelectionPolicy) take a shared
   * lock and are gated on isCpsFileModeEnabled(), so a file-mode refresh and a
   * Thrift update can never interleave their reads of the file-mode flag.
   */
  folly::coro::SharedMutex cpsPolicyMutex_;
};

} // namespace facebook::bgp
