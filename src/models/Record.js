const mongoose = require('mongoose');

/**
 * IMPORTANT DESIGN NOTE:
 * Mongo's own `_id` is per-collection and will differ between the local
 * copy and the cloud copy of "the same" logical record. So we mint our
 * own stable `recordId` (uuid) at creation time on whichever side the
 * record originates, and that's what both sides use to recognize
 * "this is the same thing".
 *
 * version: incremented on every local mutation. Used for optimistic
 *          conflict detection instead of DB-level locking/transactions.
 * originNode: which client/node last wrote this record (e.g. 'desktop',
 *          'mobile', 'cloud'). Needed for the LWW / critical-flag rule.
 * isCritical: settable by desktop client per the spec: "unless the desktop
 *          client flagged the item as critical".
 * dataType: 'reference' | 'transactional' -> drives which sync cadence
 *          and strategy (diff-by-hash vs delta-by-watermark) picks it up.
 * deletedAt: soft delete, so deletions themselves are sync-able events.
 */
const recordSchema = new mongoose.Schema(
  {
    recordId: { type: String, required: true, index: true },
    tenantId: { type: String, required: true, index: true },
    dataType: { type: String, enum: ['reference', 'transactional'], required: true, index: true },
    payload: { type: mongoose.Schema.Types.Mixed, default: () => ({}) },
    version: { type: Number, required: true, default: 1 },
    originNode: { type: String, required: true }, // 'desktop' | 'mobile' | 'cloud' | custom
    isCritical: { type: Boolean, default: false },
    deletedAt: { type: Date, default: null },
    // contentHash is used for reference-data sync (cheap full-diff by hash
    // instead of relying purely on updatedAt, since reference data changes
    // rarely and we want a cheap way to confirm "truly unchanged").
    contentHash: { type: String, required: true },
    // NOTE: We deliberately do NOT use mongoose's automatic
    // `{ timestamps: true }` option here. That plugin overwrites
    // `updatedAt` with the current wall-clock time on every save/update,
    // which would silently corrupt our sync logic: when applying an
    // incoming record from the other side, we need `updatedAt` to stay
    // as the ORIGINAL write time (for correct watermark delta queries
    // and LWW comparisons), not the time it happened to be re-saved
    // locally. So these are plain fields, fully controlled by
    // application code (syncEngine.js / referenceSync.js).
    createdAt: { type: Date, default: () => new Date() },
    updatedAt: { type: Date, required: true, default: () => new Date(), index: true },
  }
);

recordSchema.index({ tenantId: 1, dataType: 1, updatedAt: 1 });
recordSchema.index({ tenantId: 1, recordId: 1 }, { unique: true });

/**
 * Factory: attach this schema to whichever connection (local or cloud)
 * is passed in, so both sides share identical validation/indexes but
 * remain fully independent collections/databases.
 */
function getRecordModel(connection) {
  return connection.models.Record || connection.model('Record', recordSchema, 'records');
}

module.exports = { recordSchema, getRecordModel };
