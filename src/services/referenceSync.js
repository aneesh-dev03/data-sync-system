const { getRecordModel } = require('../models/Record');
const { getSyncLogModel } = require('../models/SyncLog');
const logger = require('../utils/logger');

/**
 * WHY REFERENCE DATA GETS A DIFFERENT STRATEGY THAN TRANSACTIONAL:
 * Reference data (lookup tables, config, categories, etc.) changes
 * rarely. Running an indexed watermark-delta query every few seconds
 * for data that changes once a week is wasted work, AND if a reference
 * record was touched by a direct DB edit that didn't update `updatedAt`
 * correctly, watermark-based sync would silently miss it forever.
 *
 * So for reference data we do a periodic (much less frequent, e.g. every
 * 60s or hourly) full comparison keyed on `contentHash` - a hash of the
 * payload. If hashes differ, we know content changed regardless of
 * whether updatedAt was reliable, and we sync just those.
 *
 * Trade-off we accepted: this is O(n) over the reference set every
 * cycle, but n is small and the cycle is infrequent, so the cost is
 * negligible - the opposite trade-off profile from transactional data.
 */
async function syncReferenceData({ localConn, cloudConn, tenantId, direction }) {
  const startedAt = new Date();
  const sourceConn = direction === 'local_to_cloud' ? localConn : cloudConn;
  const destConn = direction === 'local_to_cloud' ? cloudConn : localConn;

  const SourceRecord = getRecordModel(sourceConn);
  const DestRecord = getRecordModel(destConn);
  const SyncLog = getSyncLogModel(destConn);

  const dataType = 'reference';
  const sourceRecords = await SourceRecord.find({ tenantId, dataType }).lean();

  let applied = 0;

  for (const incoming of sourceRecords) {
    const existing = await DestRecord.findOne({ tenantId, recordId: incoming.recordId }).lean();

    if (!existing || existing.contentHash !== incoming.contentHash) {
      await DestRecord.findOneAndUpdate(
        { tenantId, recordId: incoming.recordId },
        {
          $set: {
            payload: incoming.payload,
            updatedAt: incoming.updatedAt,
            originNode: incoming.originNode,
            isCritical: incoming.isCritical,
            deletedAt: incoming.deletedAt,
            contentHash: incoming.contentHash,
            dataType,
            tenantId,
            recordId: incoming.recordId,
          },
          $setOnInsert: { version: 1 },
        },
        { upsert: true }
      );
      applied += 1;
    }
  }

  await SyncLog.create({
    tenantId,
    direction,
    dataType,
    recordsScanned: sourceRecords.length,
    recordsApplied: applied,
    conflictsDetected: 0, // reference data: source is treated as authoritative, no conflict branch
    deadLettered: 0,
    startedAt,
    finishedAt: new Date(),
  });

  return { scanned: sourceRecords.length, applied };
}

module.exports = { syncReferenceData };
