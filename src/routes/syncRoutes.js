const express = require('express');
const { getConnections } = require('../config/db');
const { syncTransactionalDelta, DIRECTIONS } = require('../services/syncEngine');
const { syncReferenceData } = require('../services/referenceSync');
const { getDeadLetterModel } = require('../models/DeadLetterQueue');
const { getSyncLogModel } = require('../models/SyncLog');

const router = express.Router();

/**
 * POST /api/sync/run
 * body: { tenantId }
 * Manually triggers one full sync cycle (both directions, both data
 * types) for a tenant. The cron scheduler in server.js calls the same
 * underlying functions automatically - this endpoint exists so you can
 * demo/test on demand without waiting for the interval.
 */
router.post('/run', async (req, res) => {
  try {
    const { tenantId } = req.body;
    if (!tenantId) return res.status(400).json({ error: 'tenantId is required' });

    const { localConn, cloudConn } = getConnections();

    const results = {};
    for (const direction of [DIRECTIONS.LOCAL_TO_CLOUD, DIRECTIONS.CLOUD_TO_LOCAL]) {
      results[`transactional_${direction}`] = await syncTransactionalDelta({
        localConn,
        cloudConn,
        tenantId,
        direction,
      });
      results[`reference_${direction}`] = await syncReferenceData({
        localConn,
        cloudConn,
        tenantId,
        direction,
      });
    }

    res.json({ tenantId, results });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

/**
 * GET /api/sync/dead-letter?tenantId=...
 * Inspect unresolved critical-conflict items.
 */
router.get('/dead-letter', async (req, res) => {
  try {
    const { tenantId } = req.query;
    const { cloudConn } = getConnections();
    const DeadLetter = getDeadLetterModel(cloudConn);
    const query = tenantId ? { tenantId, resolved: false } : { resolved: false };
    const items = await DeadLetter.find(query).sort({ createdAt: -1 }).lean();
    res.json(items);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

/**
 * GET /api/sync/logs?tenantId=...
 * Audit trail of recent sync cycles.
 */
router.get('/logs', async (req, res) => {
  try {
    const { tenantId } = req.query;
    const { cloudConn } = getConnections();
    const SyncLog = getSyncLogModel(cloudConn);
    const query = tenantId ? { tenantId } : {};
    const logs = await SyncLog.find(query).sort({ createdAt: -1 }).limit(50).lean();
    res.json(logs);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

module.exports = router;
