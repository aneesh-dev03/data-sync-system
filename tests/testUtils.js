const mongoose = require('mongoose');
const { MongoMemoryServer } = require('mongodb-memory-server');
const { getRecordModel } = require('../src/models/Record');
const { getSyncWatermarkModel } = require('../src/models/SyncWatermark');
const { getDeadLetterModel } = require('../src/models/DeadLetterQueue');
const { getSyncLogModel } = require('../src/models/SyncLog');

let mongod;

async function setupTestDatabases() {
  mongod = await MongoMemoryServer.create();
  const uri = mongod.getUri();

  // Same physical server, two different DB names - mirrors production
  // db.js, which points local_db and cloud_db at two separate connections.
  const localConn = await mongoose.createConnection(`${uri}local_db`).asPromise();
  const cloudConn = await mongoose.createConnection(`${uri}cloud_db`).asPromise();

  // Same reasoning as production db.js: wait for indexes (especially the
  // unique {tenantId, recordId} constraint) to finish building BEFORE
  // any test writes happen, otherwise duplicate-race protection tests
  // would be testing against a not-yet-built index.
  await Promise.all([
    getRecordModel(localConn).init(),
    getRecordModel(cloudConn).init(),
    getSyncWatermarkModel(localConn).init(),
    getSyncWatermarkModel(cloudConn).init(),
    getDeadLetterModel(cloudConn).init(),
    getSyncLogModel(localConn).init(),
    getSyncLogModel(cloudConn).init(),
  ]);

  return { localConn, cloudConn };
}

async function teardownTestDatabases({ localConn, cloudConn }) {
  if (localConn) await localConn.close();
  if (cloudConn) await cloudConn.close();
  if (mongod) await mongod.stop();
}

function makeRecord({ recordId, tenantId = 'tenant-a', dataType = 'transactional', payload = {}, version = 1, originNode = 'desktop', isCritical = false, updatedAt, contentHash = 'hash1' }) {
  return {
    recordId,
    tenantId,
    dataType,
    payload,
    version,
    originNode,
    isCritical,
    updatedAt: updatedAt || new Date(),
    contentHash,
  };
}

module.exports = { setupTestDatabases, teardownTestDatabases, makeRecord };
