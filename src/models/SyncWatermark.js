const mongoose = require('mongoose');

/**
 * Watermark = "everything with updatedAt <= this, for this tenant/direction/
 * dataType, has already been synced". This is what lets us fetch ONLY the
 * delta on every cycle instead of re-scanning the whole collection.
 *
 * One document per (tenantId, direction, dataType) combination.
 * direction: 'local_to_cloud' | 'cloud_to_local'
 */
const syncWatermarkSchema = new mongoose.Schema({
  tenantId: { type: String, required: true, index: true },
  direction: { type: String, enum: ['local_to_cloud', 'cloud_to_local'], required: true },
  dataType: { type: String, enum: ['reference', 'transactional'], required: true },
  lastSyncedAt: { type: Date, required: true, default: () => new Date(0) },
});

syncWatermarkSchema.index(
  { tenantId: 1, direction: 1, dataType: 1 },
  { unique: true }
);

function getSyncWatermarkModel(connection) {
  return (
    connection.models.SyncWatermark ||
    connection.model('SyncWatermark', syncWatermarkSchema, 'sync_watermarks')
  );
}

module.exports = { syncWatermarkSchema, getSyncWatermarkModel };
