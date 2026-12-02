// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
import {
  ChartValues,
  CnChartVersion,
  DomainMigrationIndex,
  ExactNamespace,
  HELM_CHART_TIMEOUT_SEC,
  getAdditionalJvmOptions,
  getApiAudience,
  appsKubernetesScheduling,
  installSpliceHelmChart,
  type Auth0Config,
  type InstalledHelmChart,
  type SpliceCustomResourceOptions,
} from '@canton-network/splice-pulumi-common';
import { SingleDSyncNodeConfiguration } from '@canton-network/splice-pulumi-common-sv';
import { Postgres } from '@canton-network/splice-pulumi-common/src/postgres';

// Installs the dSync operator app of a dsync node. It talks to the sequencer of the node, which the sv-canton stack
// installs in the same namespace, and stores its state in a database of the participant's Postgres instance.
export function installSyncOperator(
  xns: ExactNamespace,
  syncOperator: SingleDSyncNodeConfiguration['syncOperator'],
  version: CnChartVersion,
  migrationId: DomainMigrationIndex,
  auth0: Auth0Config,
  db: Postgres,
  opts?: SpliceCustomResourceOptions
): InstalledHelmChart {
  const values: ChartValues = {
    sequencerAddress: `global-domain-${migrationId}-sequencer`,
    auth: {
      audience: getApiAudience('syncOperatorApi', xns.logicalName),
      jwksUrl: `https://${auth0.auth0Domain}/.well-known/jwks.json`,
    },
    persistence: {
      host: db.address,
      secretName: db.secretName,
      postgresName: db.instanceName,
    },
    metrics: {
      enable: true,
    },
    additionalEnvVars: syncOperator?.additionalEnvVars ?? [],
    additionalJvmOptions: getAdditionalJvmOptions(syncOperator?.additionalJvmOptions),
    resources: syncOperator?.resources,
  };
  return installSpliceHelmChart(
    xns,
    'sync-operator',
    'splice-sync-operator',
    values,
    version,
    {
      ...(opts ?? {}),
      dependsOn: [...(opts?.dependsOn ?? []), db],
    },
    true,
    appsKubernetesScheduling,
    HELM_CHART_TIMEOUT_SEC,
    // The operator only becomes ready once the dsync has been bootstrapped (the sequencer is initialized, traffic control is
    // on, ...), which happens after this stack is deployed, see build-tools/bootstrap-dsync.sc.
    true
  );
}
