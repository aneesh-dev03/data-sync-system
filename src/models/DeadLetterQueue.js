const mongoose = require('mongoose');

/**
 * Per the spec: "...unless the desktop client flagged the item as
 * 'critical', in which case the mobile update goes into a dead-letter
 * queue" -- so instead of silently applying LWW, we persist the losing
 * update here for a human/admin process to review and decide.
 *
 * We store BOTH versions in conflict (incoming vs existing) so nothing
 * is lost even though it wasn't auto-applied.
 */
const deadLetterSchema = new mongoose.Schema(
  {
    tenantId: { type: String, required: true, index: true },
    recordId: { type: String, required: true, index: true },
    reason: { type: String, required: true }, // e.g. 'critical_conflict'
    incoming: { type: mongoose.Schema.Types.Mixed, required: true },
    existing: { type: mongoose.Schema.Types.Mixed, required: true },
    resolved: { type: Boolean, default: false },
  },
  { timestamps: true }
);

function getDeadLetterModel(connection) {
  return (
    connection.models.DeadLetterQueue ||
    connection.model('DeadLetterQueue', deadLetterSchema, 'dead_letter_queue')
  );
}

module.exports = { deadLetterSchema, getDeadLetterModel };
