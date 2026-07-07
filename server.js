require('dotenv').config();
const createApp = require('./src/app');
const { connectDatabases, getConnections } = require('./src/config/db');
const { getRecordModel } = require('./src/models/Record');
const { syncTransactionalDelta, DIRECTIONS } = require('./src/services/syncEngine');
const { syncReferenceData } = require('./src/services/referenceSync');
const logger = require('./src/utils/logger');

const TRANSACTIONAL_INTERVAL_MS = Number(process.env.TRANSACTIONAL_SYNC_INTERVAL_MS || 5000);
const REFERENCE_INTERVAL_MS = Number(process.env.REFERENCE_SYNC_INTERVAL_MS || 60000);

/**
 * MULTI-TENANT / MULTI-BUSINESS DISCOVERY ("advanced" requirement):
 * "Think of multiple systems trying to synchronize the data
 * simultaneously... the process should know what data to sync and what
 * to ignore."
 *
 * Rather than hard-coding a tenant list in config, we discover active
 * tenants by querying distinct `tenantId` values present in either DB.
 * This means onboarding a new business is zero-config: as soon as its
 * records exist with a new tenantId, the sync loop picks it up on the
 * next cycle. Every query in the engine is already scoped by tenantId,
 * so tenants never see each other's data (isolation is enforced at the
 * query layer, not by separate processes).
 */
async function discoverActiveTenants(localConn, cloudConn) {
  const LocalRecord = getRecordModel(localConn);
  const CloudRecord = getRecordModel(cloudConn);
  const [localTenants, cloudTenants] = await Promise.all([
    LocalRecord.distinct('tenantId'),
    CloudRecord.distinct('tenantId'),
  ]);
  return [...new Set([...localTenants, ...cloudTenants])];
}

async function runTransactionalCycle() {
  const { localConn, cloudConn } = getConnections();
  const tenants = await discoverActiveTenants(localConn, cloudConn);
  for (const tenantId of tenants) {
    for (const direction of [DIRECTIONS.LOCAL_TO_CLOUD, DIRECTIONS.CLOUD_TO_LOCAL]) {
      try {
        const result = await syncTransactionalDelta({ localConn, cloudConn, tenantId, direction });
        logger.info(`[transactional][${tenantId}][${direction}]`, result);
      } catch (err) {
        logger.error(`Transactional sync failed for ${tenantId}/${direction}:`, err.message);
      }
    }
  }
}

async function runReferenceCycle() {
  const { localConn, cloudConn } = getConnections();
  const tenants = await discoverActiveTenants(localConn, cloudConn);
  for (const tenantId of tenants) {
    for (const direction of [DIRECTIONS.LOCAL_TO_CLOUD, DIRECTIONS.CLOUD_TO_LOCAL]) {
      try {
        const result = await syncReferenceData({ localConn, cloudConn, tenantId, direction });
        logger.info(`[reference][${tenantId}][${direction}]`, result);
      } catch (err) {
        logger.error(`Reference sync failed for ${tenantId}/${direction}:`, err.message);
      }
    }
  }
}

async function main() {
  await connectDatabases();
  logger.info('Connected to local_db and cloud_db');

  setInterval(() => {
    runTransactionalCycle().catch((err) => logger.error('Transactional cycle error:', err));
  }, TRANSACTIONAL_INTERVAL_MS);

  setInterval(() => {
    runReferenceCycle().catch((err) => logger.error('Reference cycle error:', err));
  }, REFERENCE_INTERVAL_MS);

  const app = createApp();
  const port = process.env.PORT || 4000;
  app.listen(port, () => logger.info(`Sync server listening on port ${port}`));
}

main().catch((err) => {
  logger.error('Fatal startup error:', err);
  process.exit(1);
});
