/**
 * CONFLICT RESOLUTION LOGIC
 * =========================
 * This is the heart of the "advanced" part of the assignment:
 *   "If the mobile client goes offline, modifies a record, and reconnects
 *    after the desktop client has modified the same record, apply a
 *    custom 'last-write-wins' logic unless the desktop client flagged the
 *    item as 'critical', in which case the mobile update goes into a
 *    dead-letter queue."
 *
 * HOW WE DETECT "TRUE" CONFLICT (not just "something exists already"):
 * ----------------------------------------------------------------------
 * A naive approach overwrites on every incoming write (last write to
 * arrive wins) - but that's not the same as "last write BY TIME wins",
 * and it can't tell "this is a genuine conflict" from "this is just a
 * normal, non-conflicting update".
 *
 * We treat it as a genuine conflict only when the destination record was
 * ALSO modified after the last point these two sides were in agreement
 * (the reverse-direction watermark). That's exactly the offline-mobile
 * scenario: mobile's write is based on a stale snapshot from before the
 * desktop's update landed on the cloud.
 *
 *   existing.updatedAt <= reverseWatermark  -> destination hasn't moved
 *                                              independently -> NOT a
 *                                              conflict -> fast-forward
 *                                              apply.
 *   existing.updatedAt >  reverseWatermark  -> destination has an
 *                                              unsynced change of its own
 *                                              -> CONFLICT -> apply rule
 *                                              below.
 *
 * WHY NOT VECTOR CLOCKS?
 * We explicitly rejected vector clocks / version vectors. They're the
 * textbook-correct answer for N-node concurrent-edit detection, but for
 * a 2-copy (local <-> cloud) system with a well-defined watermark, a
 * single reverse-watermark comparison gives us the same conflict/no-
 * conflict answer with far less machinery, and is much easier to defend
 * and reason about live.
 *
 * WHY NOT DB-LEVEL LOCKS/TRANSACTIONS?
 * Locking the destination row for the duration of the compare-and-apply
 * would work, but couples us to a specific DB's transaction semantics
 * and hurts throughput under concurrency. Instead we use optimistic
 * concurrency: apply only if the `version` we expected still matches,
 * otherwise treat it as a fresh conflict and re-evaluate (see
 * syncEngine.js applyWithOptimisticConcurrency).
 */

const RESOLUTION = {
  APPLY_NO_CONFLICT: 'apply_no_conflict',
  APPLY_LWW: 'apply_lww',
  IGNORE_LWW_LOST: 'ignore_lww_lost',
  DEAD_LETTER: 'dead_letter',
};

/**
 * @param {Object} params
 * @param {Object} params.incoming - record being synced IN (from source side)
 * @param {Object|null} params.existing - current record at destination side (or null if new)
 * @param {Date} params.reverseWatermark - lastSyncedAt for the OPPOSITE direction
 *        (i.e. "as of when did the destination's own changes last get pulled out")
 * @returns {{ action: string, reason: string }}
 */
function resolveConflict({ incoming, existing, reverseWatermark }) {
  // Case 1: record doesn't exist at destination yet -> plain insert, no conflict.
  if (!existing) {
    return { action: RESOLUTION.APPLY_NO_CONFLICT, reason: 'new_record' };
  }

  // Case 2: destination hasn't changed independently since last sync point
  // -> safe fast-forward, no real conflict even though a copy exists.
  if (existing.updatedAt <= reverseWatermark) {
    return { action: RESOLUTION.APPLY_NO_CONFLICT, reason: 'destination_unchanged_since_watermark' };
  }

  // Case 3: genuine conflict - both sides changed since last mutual sync.
  const desktopFlaggedCritical = existing.isCritical === true && existing.originNode === 'desktop';
  const incomingIsFromMobile = incoming.originNode === 'mobile';

  if (desktopFlaggedCritical && incomingIsFromMobile) {
    // Spec-mandated exception: don't silently apply LWW, don't silently
    // drop it either - preserve the mobile update for human review.
    return { action: RESOLUTION.DEAD_LETTER, reason: 'critical_flagged_by_desktop' };
  }

  // Default: custom last-write-wins by wall-clock updatedAt.
  if (incoming.updatedAt > existing.updatedAt) {
    return { action: RESOLUTION.APPLY_LWW, reason: 'incoming_newer' };
  }

  return { action: RESOLUTION.IGNORE_LWW_LOST, reason: 'existing_newer_or_equal' };
}

module.exports = { resolveConflict, RESOLUTION };
