const { v4: uuidv4 } = require('uuid');
const { getRecordModel } = require('../src/models/Record');
const { getSyncWatermarkModel } = require('../src/models/SyncWatermark');
const { getDeadLetterModel } = require('../src/models/DeadLetterQueue');
const { syncTransactionalDelta, DIRECTIONS } = require('../src/services/syncEngine');
const { setupTestDatabases, teardownTestDatabases, makeRecord } = require('./testUtils');

jest.setTimeout(30000);

describe('syncEngine.syncTransactionalDelta', () => {
  let localConn, cloudConn;

  beforeAll(async () => {
    ({ localConn, cloudConn } = await setupTestDatabases());
  });

  afterAll(async () => {
    await teardownTestDatabases({ localConn, cloudConn });
  });

  afterEach(async () => {
    // Clean all collections between tests so cases don't bleed into each other.
    const LocalRecord = getRecordModel(localConn);
    const CloudRecord = getRecordModel(cloudConn);
    const LocalWatermark = getSyncWatermarkModel(localConn);
    const CloudWatermark = getSyncWatermarkModel(cloudConn);
    const CloudDeadLetter = getDeadLetterModel(cloudConn);
    await Promise.all([
      LocalRecord.deleteMany({}),
      CloudRecord.deleteMany({}),
      LocalWatermark.deleteMany({}),
      CloudWatermark.deleteMany({}),
      CloudDeadLetter.deleteMany({}),
    ]);
  });

  test('new record on local syncs to cloud with no conflict', async () => {
    const LocalRecord = getRecordModel(localConn);
    const CloudRecord = getRecordModel(cloudConn);
    const tenantId = 'tenant-a';
    const recordId = uuidv4();

    await LocalRecord.create(
      makeRecord({ recordId, tenantId, payload: { name: 'Alice' }, originNode: 'desktop' })
    );

    const result = await syncTransactionalDelta({
      localConn,
      cloudConn,
      tenantId,
      direction: DIRECTIONS.LOCAL_TO_CLOUD,
    });

    expect(result.applied).toBe(1);
    expect(result.conflicts).toBe(0);

    const cloudCopy = await CloudRecord.findOne({ tenantId, recordId }).lean();
    expect(cloudCopy).not.toBeNull();
    expect(cloudCopy.payload.name).toBe('Alice');
  });

  test('only records changed AFTER the watermark are picked up (true delta, not full scan)', async () => {
    const LocalRecord = getRecordModel(localConn);
    const tenantId = 'tenant-delta';
    const recordId1 = uuidv4();
    const recordId2 = uuidv4();

    const oldTime = new Date('2026-01-01T00:00:00Z');
    await LocalRecord.create(
      makeRecord({ recordId: recordId1, tenantId, updatedAt: oldTime, originNode: 'desktop' })
    );

    // First sync establishes the watermark at oldTime.
    const first = await syncTransactionalDelta({
      localConn,
      cloudConn,
      tenantId,
      direction: DIRECTIONS.LOCAL_TO_CLOUD,
    });
    expect(first.applied).toBe(1);

    // A second record created AFTER the watermark.
    const newTime = new Date('2026-01-02T00:00:00Z');
    await LocalRecord.create(
      makeRecord({ recordId: recordId2, tenantId, updatedAt: newTime, originNode: 'desktop' })
    );

    const second = await syncTransactionalDelta({
      localConn,
      cloudConn,
      tenantId,
      direction: DIRECTIONS.LOCAL_TO_CLOUD,
    });

    // Only the NEW record should be scanned/applied - proves delta-only behavior.
    expect(second.scanned).toBe(1);
    expect(second.applied).toBe(1);
  });

  test('genuine conflict resolves via last-write-wins (newer update wins)', async () => {
    const LocalRecord = getRecordModel(localConn);
    const CloudRecord = getRecordModel(cloudConn);
    const tenantId = 'tenant-lww';
    const recordId = uuidv4();

    const t0 = new Date('2026-01-01T00:00:00Z');
    const t1 = new Date('2026-01-02T00:00:00Z'); // cloud's independent edit
    const t2 = new Date('2026-01-03T00:00:00Z'); // local's edit, arrives later, is newer

    // Seed the SAME logical record on both sides at t0 (already in sync).
    await LocalRecord.create(makeRecord({ recordId, tenantId, updatedAt: t0, originNode: 'desktop', payload: { v: 0 } }));
    await CloudRecord.create(makeRecord({ recordId, tenantId, updatedAt: t0, originNode: 'desktop', payload: { v: 0 } }));

    // Establish watermarks in both directions as "already synced at t0".
    const LocalWatermark = getSyncWatermarkModel(localConn);
    const CloudWatermark = getSyncWatermarkModel(cloudConn);
    await LocalWatermark.create({ tenantId, direction: DIRECTIONS.CLOUD_TO_LOCAL, dataType: 'transactional', lastSyncedAt: t0 });
    await CloudWatermark.create({ tenantId, direction: DIRECTIONS.LOCAL_TO_CLOUD, dataType: 'transactional', lastSyncedAt: t0 });

    // Cloud changes independently (simulating desktop editing directly against cloud).
    await CloudRecord.findOneAndUpdate({ tenantId, recordId }, { $set: { updatedAt: t1, payload: { v: 'cloud-edit' } } });

    // Local (mobile) changes too, with a LATER timestamp, based on stale data.
    await LocalRecord.findOneAndUpdate({ tenantId, recordId }, { $set: { updatedAt: t2, payload: { v: 'mobile-edit' }, originNode: 'mobile' } });

    const result = await syncTransactionalDelta({
      localConn,
      cloudConn,
      tenantId,
      direction: DIRECTIONS.LOCAL_TO_CLOUD,
    });

    expect(result.conflicts).toBe(1);
    expect(result.applied).toBe(1);

    const finalCloud = await CloudRecord.findOne({ tenantId, recordId }).lean();
    // Mobile's update (t2) is newer than cloud's (t1) -> LWW applies mobile's write.
    expect(finalCloud.payload.v).toBe('mobile-edit');
  });

  test('critical-flagged conflict routes mobile update to dead-letter queue instead of overwriting', async () => {
    const LocalRecord = getRecordModel(localConn);
    const CloudRecord = getRecordModel(cloudConn);
    const CloudDeadLetter = getDeadLetterModel(cloudConn);
    const tenantId = 'tenant-critical';
    const recordId = uuidv4();

    const t0 = new Date('2026-01-01T00:00:00Z');
    const t1 = new Date('2026-01-02T00:00:00Z'); // desktop flags critical + edits on cloud
    const t2 = new Date('2026-01-03T00:00:00Z'); // mobile edits later, offline-based, stale

    await LocalRecord.create(makeRecord({ recordId, tenantId, updatedAt: t0, originNode: 'desktop', payload: { v: 0 } }));
    await CloudRecord.create(makeRecord({ recordId, tenantId, updatedAt: t0, originNode: 'desktop', payload: { v: 0 } }));

    const LocalWatermark = getSyncWatermarkModel(localConn);
    const CloudWatermark = getSyncWatermarkModel(cloudConn);
    await LocalWatermark.create({ tenantId, direction: DIRECTIONS.CLOUD_TO_LOCAL, dataType: 'transactional', lastSyncedAt: t0 });
    await CloudWatermark.create({ tenantId, direction: DIRECTIONS.LOCAL_TO_CLOUD, dataType: 'transactional', lastSyncedAt: t0 });

    // Desktop's critical edit lands on cloud.
    await CloudRecord.findOneAndUpdate(
      { tenantId, recordId },
      { $set: { updatedAt: t1, payload: { v: 'desktop-critical-edit' }, isCritical: true, originNode: 'desktop' } }
    );

    // Mobile, unaware, edits its stale local copy - timestamp is even NEWER than desktop's.
    await LocalRecord.findOneAndUpdate(
      { tenantId, recordId },
      { $set: { updatedAt: t2, payload: { v: 'mobile-edit' }, originNode: 'mobile' } }
    );

    const result = await syncTransactionalDelta({
      localConn,
      cloudConn,
      tenantId,
      direction: DIRECTIONS.LOCAL_TO_CLOUD,
    });

    expect(result.deadLettered).toBe(1);
    expect(result.applied).toBe(0); // must NOT overwrite the critical desktop edit

    const finalCloud = await CloudRecord.findOne({ tenantId, recordId }).lean();
    expect(finalCloud.payload.v).toBe('desktop-critical-edit'); // untouched

    const dlqEntries = await CloudDeadLetter.find({ tenantId, recordId }).lean();
    expect(dlqEntries.length).toBe(1);
    expect(dlqEntries[0].reason).toBe('critical_flagged_by_desktop');
    expect(dlqEntries[0].incoming.payload.v).toBe('mobile-edit'); // nothing lost, just quarantined
  });

  test('watermark advances so a re-run with no new changes applies nothing', async () => {
    const LocalRecord = getRecordModel(localConn);
    const tenantId = 'tenant-idempotent';
    const recordId = uuidv4();

    await LocalRecord.create(makeRecord({ recordId, tenantId, originNode: 'desktop' }));

    const first = await syncTransactionalDelta({ localConn, cloudConn, tenantId, direction: DIRECTIONS.LOCAL_TO_CLOUD });
    expect(first.applied).toBe(1);

    const second = await syncTransactionalDelta({ localConn, cloudConn, tenantId, direction: DIRECTIONS.LOCAL_TO_CLOUD });
    expect(second.scanned).toBe(0);
    expect(second.applied).toBe(0);
  });
});
