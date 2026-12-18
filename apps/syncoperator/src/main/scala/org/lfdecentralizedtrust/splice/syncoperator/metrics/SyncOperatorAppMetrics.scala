// Copyright © Splice contributors

package org.lfdecentralizedtrust.splice.syncoperator.metrics

import com.daml.metrics.api.MetricHandle.LabeledMetricsFactory
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.metrics.DbStorageHistograms
import org.lfdecentralizedtrust.splice.BaseSpliceMetrics

class SyncOperatorAppMetrics(
    metricsFactory: LabeledMetricsFactory,
    storageHistograms: DbStorageHistograms,
    loggerFactory: NamedLoggerFactory,
) extends BaseSpliceMetrics("syncoperator", metricsFactory, storageHistograms, loggerFactory) {}
