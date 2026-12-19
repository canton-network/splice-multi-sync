// Copyright (c) 2024 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
import * as k8s from '@pulumi/kubernetes';
import { CLUSTER_BASENAME, MigrationInfo } from '@canton-network/splice-pulumi-common';
import {
  clusterDSyncsConfiguration,
  DSyncConfiguration,
} from '@canton-network/splice-pulumi-common-sv/src/dSyncNode';
import { deploymentConf } from '@canton-network/splice-pulumi-common/src/operator/config';
import {
  GitFluxRef,
  gitRepoForRef,
  StackFromRef,
} from '@canton-network/splice-pulumi-common/src/operator/flux-source';
import { createStackCR, EnvRefs } from '@canton-network/splice-pulumi-common/src/operator/stack';

// The stacks of the dsyncs in the cluster config, named as in the non-operator flow
// (dsync/pulumi.ts and sv-canton/pulumi.ts): a `dsync` stack per dsync node, and an
// `sv-canton` stack per dsync node and migration of its dsync.
// A migration with a `releaseReference` follows that reference, the other stacks of a dsync follow the dsync's
// `releaseReference`, else the main reference.

const dsyncStack = (nodeName: string): StackFromRef => ({
  project: 'dsync',
  stack: `dsync.${nodeName}.${CLUSTER_BASENAME}`,
});

const dsyncCantonStack = (nodeName: string, migration: MigrationInfo): StackFromRef => ({
  project: 'sv-canton',
  stack: `sv-canton.${nodeName}-migration-${migration.id}.${CLUSTER_BASENAME}`,
});

// The stacks of the dsync that follow its own reference, or the main one if it has none.
function dsyncStacksWithoutMigrationReference(dsync: DSyncConfiguration): StackFromRef[] {
  return Object.keys(dsync.nodes).flatMap(nodeName => [
    dsyncStack(nodeName),
    ...dsync.migrationConfig.allMigrations
      .filter(migration => !migration.releaseReference)
      .map(migration => dsyncCantonStack(nodeName, migration)),
  ]);
}

export function getDSyncStacksFromMainReference(): StackFromRef[] {
  if (!deploymentConf.projectsToDeploy.has('dsync')) {
    return [];
  }
  return Object.values(clusterDSyncsConfiguration)
    .filter(dsync => !dsync.releaseReference)
    .flatMap(dsyncStacksWithoutMigrationReference);
}

export function installDSyncStacks(
  mainReference: GitFluxRef,
  envRefs: EnvRefs,
  namespace: string,
  gcpSecret: k8s.core.v1.Secret
): void {
  if (!deploymentConf.projectsToDeploy.has('dsync')) {
    return;
  }
  Object.entries(clusterDSyncsConfiguration).forEach(([dsyncName, dsync]) => {
    const nodeNames = Object.keys(dsync.nodes);
    const dsyncReference = dsync.releaseReference
      ? gitRepoForRef(
          `dsync-${dsyncName}`,
          dsync.releaseReference,
          dsyncStacksWithoutMigrationReference(dsync)
        )
      : mainReference;
    nodeNames.forEach(nodeName => {
      createStackCR(`dsync.${nodeName}`, 'dsync', namespace, dsyncReference, envRefs, gcpSecret, {
        SPLICE_DSYNC_NODE: nodeName,
      });
    });
    dsync.migrationConfig.allMigrations.forEach(migration => {
      const reference = migration.releaseReference
        ? gitRepoForRef(
            `dsync-${dsyncName}-migration-${migration.id}`,
            migration.releaseReference,
            nodeNames.map(nodeName => dsyncCantonStack(nodeName, migration))
          )
        : dsyncReference;
      nodeNames.forEach(nodeName => {
        createStackCR(
          `sv-canton.${nodeName}-migration-${migration.id}`,
          'sv-canton',
          namespace,
          reference,
          envRefs,
          gcpSecret,
          {
            SPLICE_MIGRATION_ID: migration.id.toString(),
            SPLICE_DSYNC_NODE: nodeName,
          }
        );
      });
    });
  });
}
