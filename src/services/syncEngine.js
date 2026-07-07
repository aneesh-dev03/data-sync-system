const { getRecordModel } = require('../models/Record');
const { getSyncWatermarkModel } = require('../models/SyncWatermark');
const { getDeadLetterModel } = require('../models/DeadLetterQueue');
const { getSyncLogModel } = require('../models/SyncLog');
const { resolveConflict, RESOLUTION } = require('./conflictResolver');
const logger = require('../utils/logger');

const DIRECTIONS = {
  LOCAL_TO_CLOUD: 'local_to_cloud',
  CLOUD_TO_LOCAL: 'cloud_to_local',
};

function oppositeDirection(direction) {
  return direction === DIRECTIONS.LOCAL_TO_CLOUD
    ? DIRECTIONS.CLOUD_TO_LOCAL
    : DIRECTIONS.LOCAL_TO_CLOUD;
}

async function getWatermark(WatermarkModel, tenantId, direction, dataType) {
  let wm = await WatermarkModel.findOne({ tenantId, direction, dataType });
  if (!wm) {
    wm = await WatermarkModel.create({
      tenantId,
      direction,
      dataType,
      lastSyncedAt: new Date(0),
    });
  }
  return wm;
}

/**
 * Runs ONE direction of TRANSACTIONAL delta sync for a tenant.
 *
 * Why delta-by-watermark for transactional data (vs reference data's
 * hash-diff approach, see referenceSync.js): transactional data changes
 * frequently, so we need every cycle to be O(changes-since-last-run),
 * not O(all-records). The watermark gives us that directly via an
 * indexed range query on `updatedAt`.
 */
async function syncTransactionalDelta({ localConn, cloudConn, tenantId, direction }) {
  const startedAt = new Date();

  const sourceConn = direction === DIRECTIONS.LOCAL_TO_CLOUD ? localConn : cloudConn;
  const destConn = direction === DIRECTIONS.LOCAL_TO_CLOUD ? cloudConn : localConn;

  const SourceRecord = getRecordModel(sourceConn);
  const DestRecord = getRecordModel(destConn);
  const WatermarkModel = getSyncWatermarkModel(destConn);
  const DeadLetter = getDeadLetterModel(destConn);
  const SyncLog = getSyncLogModel(destConn);

  const dataType = 'transactional';

  const watermark = await getWatermark(WatermarkModel, tenantId, direction, dataType);
  const reverseWatermark = await getWatermark(
    WatermarkModel,
    tenantId,
    oppositeDirection(direction),
    dataType
  );

  // Delta query: only records changed after our last successful sync point.
  const changedRecords = await SourceRecord.find({
    tenantId,
    dataType,
    updatedAt: { $gt: watermark.lastSyncedAt },
  }).lean();

  let applied = 0;
  let conflicts = 0;
  let deadLettered = 0;
  let maxSeenUpdatedAt = watermark.lastSyncedAt;

  for (const incoming of changedRecords) {
    if (incoming.updatedAt > maxSeenUpdatedAt) maxSeenUpdatedAt = incoming.updatedAt;

    const existing = await DestRecord.findOne({ tenantId, recordId: incoming.recordId }).lean();

    const decision = resolveConflict({
      incoming,
      existing,
      reverseWatermark: reverseWatermark.lastSyncedAt,
    });

    if (decision.action !== RESOLUTION.APPLY_NO_CONFLICT) {
      conflicts += decision.action !== RESOLUTION.APPLY_NO_CONFLICT ? 1 : 0;
    }

    switch (decision.action) {
      case RESOLUTION.APPLY_NO_CONFLICT:
      case RESOLUTION.APPLY_LWW: {
        await applyRecord(DestRecord, incoming, existing);
        applied += 1;
        break;
      }
      case RESOLUTION.DEAD_LETTER: {
        await DeadLetter.create({
          tenantId,
          recordId: incoming.recordId,
          reason: decision.reason,
          incoming,
          existing,
        });
        deadLettered += 1;
        break;
      }
      case RESOLUTION.IGNORE_LWW_LOST: {
        // Explicitly do nothing - existing (destination) copy is newer.
        break;
      }
      default:
        logger.warn('Unknown resolution action', decision);
    }
  }

  // Advance watermark to the latest updatedAt we actually observed,
  // not to "now" - protects against clock drift between processes and
  // against records written mid-cycle with a timestamp we haven't seen.
  watermark.lastSyncedAt = maxSeenUpdatedAt;
  await watermark.save();

  await SyncLog.create({
    tenantId,
    direction,
    dataType,
    recordsScanned: changedRecords.length,
    recordsApplied: applied,
    conflictsDetected: conflicts,
    deadLettered,
    startedAt,
    finishedAt: new Date(),
  });

  return { scanned: changedRecords.length, applied, conflicts, deadLettered };
}

/**
 * Applies an incoming record at the destination using optimistic
 * concurrency: we condition the update on the version we last observed.
 * If another process changed it in the meantime (version mismatch), we
 * back off rather than blindly overwrite - protecting against races when
 * multiple sync workers run concurrently for the same tenant.
 */
async function applyRecord(DestRecord, incoming, existing) {
  const nextVersion = (existing?.version || 0) + 1;

  if (!existing) {
    try {
      await DestRecord.create({
        ...incoming,
        _id: undefined,
        version: incoming.version || 1,
      });
    } catch (err) {
      // Duplicate key -> another concurrent sync already inserted it;
      // safe to ignore, that's the intended idempotency.
      if (err.code !== 11000) throw err;
    }
    return;
  }

  await DestRecord.findOneAndUpdate(
    { tenantId: incoming.tenantId, recordId: incoming.recordId, version: existing.version },
    {
      $set: {
        payload: incoming.payload,
        updatedAt: incoming.updatedAt,
        originNode: incoming.originNode,
        isCritical: incoming.isCritical,
        deletedAt: incoming.deletedAt,
        contentHash: incoming.contentHash,
      },
      $inc: { version: 1 },
    }
  );
  // If findOneAndUpdate matched nothing, someone else already advanced
  // the version - next sync cycle will re-evaluate from fresh state.
}

module.exports = {
  DIRECTIONS,
  oppositeDirection,
  syncTransactionalDelta,
  applyRecord,
  getWatermark,
};
