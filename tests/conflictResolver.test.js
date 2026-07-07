const { resolveConflict, RESOLUTION } = require('../src/services/conflictResolver');

describe('conflictResolver.resolveConflict', () => {
  const baseTime = new Date('2026-01-01T00:00:00Z');
  const later = new Date('2026-01-02T00:00:00Z');
  const earlier = new Date('2025-12-31T00:00:00Z');

  test('new record (no existing) is applied without conflict', () => {
    const result = resolveConflict({
      incoming: { updatedAt: baseTime, originNode: 'mobile' },
      existing: null,
      reverseWatermark: baseTime,
    });
    expect(result.action).toBe(RESOLUTION.APPLY_NO_CONFLICT);
    expect(result.reason).toBe('new_record');
  });

  test('destination unchanged since watermark -> fast-forward apply, not treated as conflict', () => {
    const result = resolveConflict({
      incoming: { updatedAt: later, originNode: 'desktop' },
      existing: { updatedAt: earlier, isCritical: false, originNode: 'cloud' },
      reverseWatermark: baseTime, // existing.updatedAt <= reverseWatermark
    });
    expect(result.action).toBe(RESOLUTION.APPLY_NO_CONFLICT);
    expect(result.reason).toBe('destination_unchanged_since_watermark');
  });

  test('genuine conflict: incoming newer than existing -> LWW applies incoming', () => {
    const result = resolveConflict({
      incoming: { updatedAt: later, originNode: 'mobile' },
      existing: { updatedAt: baseTime, isCritical: false, originNode: 'desktop' },
      reverseWatermark: earlier, // existing changed AFTER reverseWatermark -> real conflict
    });
    expect(result.action).toBe(RESOLUTION.APPLY_LWW);
    expect(result.reason).toBe('incoming_newer');
  });

  test('genuine conflict: existing newer than incoming -> incoming is discarded', () => {
    const result = resolveConflict({
      incoming: { updatedAt: baseTime, originNode: 'mobile' },
      existing: { updatedAt: later, isCritical: false, originNode: 'desktop' },
      reverseWatermark: earlier,
    });
    expect(result.action).toBe(RESOLUTION.IGNORE_LWW_LOST);
  });

  test('critical-flagged desktop record + incoming mobile conflict -> dead-lettered, NOT overwritten', () => {
    const result = resolveConflict({
      incoming: { updatedAt: later, originNode: 'mobile' }, // even though mobile is "newer"
      existing: { updatedAt: baseTime, isCritical: true, originNode: 'desktop' },
      reverseWatermark: earlier, // real conflict window
    });
    expect(result.action).toBe(RESOLUTION.DEAD_LETTER);
    expect(result.reason).toBe('critical_flagged_by_desktop');
  });

  test('critical flag on a record NOT from desktop does not trigger dead-letter rule', () => {
    // Spec says specifically "desktop client flagged the item as critical" -
    // critical flag set by e.g. cloud origin should not trigger the same override.
    const result = resolveConflict({
      incoming: { updatedAt: later, originNode: 'mobile' },
      existing: { updatedAt: baseTime, isCritical: true, originNode: 'cloud' },
      reverseWatermark: earlier,
    });
    expect(result.action).toBe(RESOLUTION.APPLY_LWW);
  });

  test('critical desktop record conflicting with a NON-mobile origin uses normal LWW, not dead-letter', () => {
    const result = resolveConflict({
      incoming: { updatedAt: later, originNode: 'cloud' },
      existing: { updatedAt: baseTime, isCritical: true, originNode: 'desktop' },
      reverseWatermark: earlier,
    });
    expect(result.action).toBe(RESOLUTION.APPLY_LWW);
  });
});
