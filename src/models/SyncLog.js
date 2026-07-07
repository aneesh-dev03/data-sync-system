const mongoose = require('mongoose');

/**
 * Audit trail: every sync cycle writes one entry here. Useful for
 * debugging "why didn't X sync" and for demonstrating correctness
 * during the interview/defense.
 */
const syncLogSchema = new mongoose.Schema(
  {
    tenantId: { type: String, required: true },
    direction: { type: String, required: true },
    dataType: { type: String, required: true },
    recordsScanned: { type: Number, default: 0 },
    recordsApplied: { type: Number, default: 0 },
    conflictsDetected: { type: Number, default: 0 },
    deadLettered: { type: Number, default: 0 },
    startedAt: { type: Date, required: true },
    finishedAt: { type: Date, required: true },
  },
  { timestamps: true }
);

function getSyncLogModel(connection) {
  return (
    connection.models.SyncLog ||
    connection.model('SyncLog', syncLogSchema, 'sync_logs')
  );
}

module.exports = { syncLogSchema, getSyncLogModel };
