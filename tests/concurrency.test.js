const { v4: uuidv4 } = require('uuid');
const { getRecordModel } = require('../src/models/Record');
const { getSyncWatermarkModel } = require('../src/models/SyncWatermark');
const { syncTransactionalDelta, applyRecord, DIRECTIONS } = require('../src/services/syncEngine');
const { setupTestDatabases, teardownTestDatabases, makeRecord } = require('./testUtils');

jest.setTimeout(30000);

describe('Concurrency handling', () => {
  let localConn, cloudConn;

  beforeAll(async () => {
    ({ localConn, cloudConn } = await setupTestDatabases());
  });

  afterAll(async () => {
    await teardownTestDatabases({ localConn, cloudConn });
  });

  afterEach(async () => {
    const LocalRecord = getRecordModel(localConn);
    const CloudRecord = getRecordModel(cloudConn);
    const LocalWatermark = getSyncWatermarkModel(localConn);
    const CloudWatermark = getSyncWatermarkModel(cloudConn);
    await Promise.all([
      LocalRecord.deleteMany({}),
      CloudRecord.deleteMany({}),
      LocalWatermark.deleteMany({}),
      CloudWatermark.deleteMany({}),
    ]);
  });

  test('multiple sync workers racing to insert the SAME new record do not create duplicates', async () => {
    const CloudRecord = getRecordModel(cloudConn);
    const tenantId = 'tenant-race';
    const recordId = uuidv4();
    const incoming = makeRecord({ recordId, tenantId, payload: { v: 'first' }, originNode: 'desktop' });

    // Simulate N concurrent sync workers all trying to apply the same
    // brand-new record at once (e.g. two sync processes triggered
    // simultaneously for the same tenant).
    const workers = Array.from({ length: 5 }, () => applyRecord(CloudRecord, incoming, null));
    await Promise.all(workers);

    const matches = await CloudRecord.find({ tenantId, recordId }).lean();
    // Exactly one document should exist - duplicate-key races are caught
    // and swallowed intentionally in applyRecord (see err.code === 11000).
    expect(matches.length).toBe(1);
  });

  test('concurrent updates to the same existing record use optimistic concurrency (no lost/corrupted writes)', async () => {
    const CloudRecord = getRecordModel(cloudConn);
    const tenantId = 'tenant-optimistic';
    const recordId = uuidv4();

    const existing = await CloudRecord.create(
      makeRecord({ recordId, tenantId, payload: { v: 'base' }, version: 1, originNode: 'desktop' })
    );

    // Two competing updates "at once", both believing version=1 is current.
    const updateA = makeRecord({ recordId, tenantId, payload: { v: 'A' }, originNode: 'desktop', updatedAt: new Date(Date.now() + 1000) });
    const updateB = makeRecord({ recordId, tenantId, payload: { v: 'B' }, originNode: 'mobile', updatedAt: new Date(Date.now() + 2000) });

    await Promise.all([
      applyRecord(CloudRecord, updateA, existing.toObject()),
      applyRecord(CloudRecord, updateB, existing.toObject()),
    ]);

    const final = await CloudRecord.findOne({ tenantId, recordId }).lean();
    // Exactly one of the two updates wins the conditional write (version
    // match), the other's findOneAndUpdate matches nothing and is a
    // silent no-op - version increments exactly once, never both times,
    // proving no double-counting / corruption under the race.
    expect(final.version).toBe(2);
    expect(['A', 'B']).toContain(final.payload.v);
  });

  test('concurrent sync cycles for DIFFERENT tenants stay fully isolated', async () => {
    const LocalRecord = getRecordModel(localConn);
    const CloudRecord = getRecordModel(cloudConn);

    const tenantX = 'tenant-x';
    const tenantY = 'tenant-y';
    const recordX = uuidv4();
    const recordY = uuidv4();

    await LocalRecord.create(makeRecord({ recordId: recordX, tenantId: tenantX, payload: { biz: 'X' }, originNode: 'desktop' }));
    await LocalRecord.create(makeRecord({ recordId: recordY, tenantId: tenantY, payload: { biz: 'Y' }, originNode: 'desktop' }));

    // Run both tenants' sync cycles concurrently, as would happen with
    // multiple businesses syncing simultaneously against the same server.
    const [resultX, resultY] = await Promise.all([
      syncTransactionalDelta({ localConn, cloudConn, tenantId: tenantX, direction: DIRECTIONS.LOCAL_TO_CLOUD }),
      syncTransactionalDelta({ localConn, cloudConn, tenantId: tenantY, direction: DIRECTIONS.LOCAL_TO_CLOUD }),
    ]);

    expect(resultX.applied).toBe(1);
    expect(resultY.applied).toBe(1);

    const cloudX = await CloudRecord.find({ tenantId: tenantX }).lean();
    const cloudY = await CloudRecord.find({ tenantId: tenantY }).lean();

    expect(cloudX.length).toBe(1);
    expect(cloudY.length).toBe(1);
    expect(cloudX[0].payload.biz).toBe('X');
    expect(cloudY[0].payload.biz).toBe('Y');

    // Cross-tenant leakage check: tenant X's cloud data must never contain tenant Y's record.
    const leaked = await CloudRecord.findOne({ tenantId: tenantX, recordId: recordY }).lean();
    expect(leaked).toBeNull();
  });
});
