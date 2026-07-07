const express = require('express');
const syncRoutes = require('./routes/syncRoutes');

function createApp() {
  const app = express();
  app.use(express.json());

  app.get('/health', (req, res) => res.json({ status: 'ok' }));
  app.use('/api/sync', syncRoutes);

  return app;
}

module.exports = createApp;
