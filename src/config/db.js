const mongoose = require('mongoose');

/**
 * We maintain TWO independent connections on purpose:
 * - localConn  -> simulates the client machine's database
 * - cloudConn  -> simulates the cloud server's database
 *
 * They can point at the same physical MongoDB instance (different DB names),
 * which satisfies the assignment's "simplify by using 2 tables/collections
 * on the same server" guidance, while keeping the code honest about the
 * fact that in production these would be genuinely different hosts.
 */

let localConn = null;
let cloudConn = null;

async function connectDatabases() {
  const localUri = process.env.LOCAL_DB_URI || 'mongodb://127.0.0.1:27017/local_db';
  const cloudUri = process.env.CLOUD_DB_URI || 'mongodb://127.0.0.1:27017/cloud_db';

  localConn = await mongoose.createConnection(localUri).asPromise();
  cloudConn = await mongoose.createConnection(cloudUri).asPromise();

  return { localConn, cloudConn };
}

function getConnections() {
  if (!localConn || !cloudConn) {
    throw new Error('Databases not connected yet. Call connectDatabases() first.');
  }
  return { localConn, cloudConn };
}

async function closeDatabases() {
  if (localConn) await localConn.close();
  if (cloudConn) await cloudConn.close();
}

module.exports = { connectDatabases, getConnections, closeDatabases };
