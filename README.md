# Near Real-Time Data Synchronization System

A configurable, bidirectional data synchronization engine between a local (client) MongoDB store and a cloud server store, built with Node.js and MongoDB/Mongoose. Supports delta sync via watermarking, independent handling of reference vs. transactional data, conflict resolution with a custom last-write-wins policy, and a dead-letter queue for records flagged as critical.

---

## 1. Problem Being Solved

A client-side process previously synced its entire local database to a cloud server via periodic full dumps. This doesn't scale as the number of clients grows, and it can't cheaply support multiple concurrent clients (including offline-capable mobile clients) editing the same records.

This system replaces that with:
- Delta sync (only changed records since the last successful sync watermark)
- Separate sync strategies for reference data (rarely changes) vs. transactional data (changes often)
- Conflict detection when the same record is modified on two systems before syncing
- A custom LWW (last-write-wins) resolution policy, with an exception: if the desktop client has flagged a record `critical`, a conflicting mobile update is routed to a dead-letter queue instead of being silently overwritten or auto-merged
- Multi-tenant awareness (`tenantId`), so multiple businesses running independent sync processes don't cross-contaminate each other's data

---

## 2. Architecture Overview

```
┌─────────────────┐        ┌──────────────────┐        ┌─────────────────┐
│  Local Client DB │ <----> │   Sync Engine     │ <----> │   Cloud Server DB │
│  (source of      │        │  (conflict        │        │  (destination /  │
│   truth per      │        │   resolution +    │        │   authoritative  │
│   device)        │        │   watermarking)   │        │   store)         │
└─────────────────┘        └──────────────────┘        └─────────────────┘
                                     │
                                     ▼
                          ┌───────────────────┐
                          │  Dead Letter Queue │
                          │ (critical-flagged  │
                          │  conflicts)        │
                          └───────────────────┘
                                     │
                                     ▼
                          ┌───────────────────┐
                          │     Sync Log       │
                          │ (audit trail per   │
                          │  sync cycle)       │
                          └───────────────────┘
```

### Core Components (`src/`)

| File | Responsibility |
|---|---|
| `config/db.js` | Database connection setup |
| `models/Record.js` | Core data record schema (reference or transactional), tracks `updatedAt`, `origin`, `critical` flag |
| `models/SyncWatermark.js` | Tracks the last successfully synced timestamp per tenant/direction/data type, so only the delta since that point is processed |
| `models/DeadLetterQueue.js` | Stores conflicting updates that couldn't be auto-resolved because the record was flagged critical |
| `models/SyncLog.js` | Audit trail — one entry per sync cycle: records scanned, records applied, conflicts detected, records dead-lettered, start/finish time |
| `routes/syncRoutes.js` | Express endpoints to trigger and inspect sync runs |
| `services/` | Sync engine logic and conflict resolver |
| `utils/` | Shared helpers |

### Data Flow (per sync cycle)

1. Read the last watermark for the given `tenantId` + `direction` + `dataType`.
2. Query only records changed since that watermark (the delta).
3. For each changed record, check if the same record was also changed on the other side since the last sync.
4. If no conflict: apply the change directly.
5. If conflict:
   - If the desktop-side version is **not** flagged `critical`: apply standard last-write-wins (the record with the later `updatedAt` timestamp wins).
   - If the desktop-side version **is** flagged `critical` and the mobile client's update conflicts with it: the mobile update is written to the dead-letter queue instead of being applied, for manual review.
6. Advance the watermark to the current sync cycle's timestamp.
7. Write a `SyncLog` entry summarizing the cycle.

---

## 3. Key Design Decisions & Trade-offs

*(Full explanation with alternatives considered is in the video walkthrough — this is a summary.)*

- **Watermark-based delta sync** instead of diffing entire collections each cycle: O(delta size) per sync instead of O(full collection size). Trade-off: requires trustworthy, monotonically increasing `updatedAt` timestamps on every write; clock skew between client and server is a real risk this design accepts and doesn't fully solve.
- **Separate handling of reference vs. transactional data**: reference data is synced on a slower cadence / simpler overwrite policy since it changes rarely and conflicts are unlikely; transactional data always goes through full conflict detection. This avoids paying the conflict-resolution cost on data that essentially never needs it.
- **Custom LWW with a critical-flag override** rather than pure LWW or full CRDT-style merging: pure LWW is simple but silently loses data on genuine conflicts. Full CRDT merge logic was rejected as out of scope for the time available and overkill for this record shape. The dead-letter queue is the compromise — critical data never gets silently overwritten, but we don't have to build general-purpose merge logic.
- **Single MongoDB instance with two logical collections** (local vs. cloud) rather than two separate database servers, per the assignment's "for simplicity" allowance — this was a deliberate scope reduction to fit the time box, not a claim that this is production topology.

---

## 4. Prerequisites

- Node.js: v18.x or later (uses native `fetch`/modern async features — check with `node -v`)
- npm: v9.x or later
- MongoDB: local instance running (v6.x+), or a connection string to a hosted instance (e.g. MongoDB Atlas)

---

## 5. Setup & Installation

```bash
# 1. Clone the repository
git clone https://github.com/aneesh-dev03/data-sync-system.git
cd data-sync-system

# 2. Install dependencies
npm install

# 3. Configure environment variables
cp .env.example .env
# then edit .env and set your MongoDB connection string(s), e.g.:
# MONGO_URI=mongodb://localhost:27017/data-sync-system
# PORT=3000

# 4. Start MongoDB locally if you don't already have it running
# (skip this step if using a hosted MongoDB URI instead)
mongod --dbpath /your/data/directory

# 5. Run the server
npm start
```

The server will start on the port defined in `.env` (default `3000`). Sync endpoints are exposed under the routes defined in `src/routes/syncRoutes.js`.

---

## 6. Running Tests

Automated tests cover unit-level conflict resolution logic and integration-level sync engine behavior, including concurrency scenarios.

```bash
npm test
```

This runs Jest in-band (`--runInBand`) to avoid parallel test workers stepping on the same test database state.

**Current status:** 3 test suites, 15 tests, all passing:
- `tests/syncEngine.test.js` — integration tests for delta sync and watermark advancement
- `tests/conflictResolver.test.js` — unit tests for last-write-wins logic and the critical-flag dead-letter override
- `tests/concurrency.test.js` — tests simulating two clients modifying the same record around the same time, verifying no duplicate inserts and correct conflict detection

---

## 7. AI Assistance Disclosure

Per the assignment's AI policy, here is an honest, specific account of where AI assistance (Claude) was used during this project, and where it wasn't:

**Used for:**
- Scaffolding initial project structure (folder layout, `package.json`, boilerplate Express server setup)
- Boilerplate for Mongoose schema files (`SyncLog.js`, `SyncWatermark.js`, `DeadLetterQueue.js`) — I specified the fields and logic requirements, AI helped generate the schema syntax
- Debugging assistance: diagnosing a bug where a `Mixed`-type field's `required: true` validation was incorrectly rejecting valid payloads, and a race condition causing duplicate inserts due to an index not being fully built before sync started
- Writing unit and integration test boilerplate (test harness setup, Jest config) — test *scenarios* and expected behavior were specified by me
- Git/GitHub troubleshooting: recovering from an accidental `node_modules` commit that exceeded GitHub's file size limit, using `git filter-repo` to strip it from history without losing the existing commit history
- Drafting this README document itself

**Not used for:**
- The core system design decisions — watermark strategy, conflict resolution policy, the critical-flag/dead-letter approach, reference-vs-transactional split — were my own design choices, which I can walk through and defend in the interview
- The actual sync engine and conflict resolution algorithm logic were written and reasoned through by me; AI was used to sanity-check syntax and debug specific errors, not to originate the algorithmic approach

**Note on commit granularity:** Partway through the assignment, `node_modules` was accidentally committed to git, and a later push was rejected by GitHub because one of the cached test binaries exceeded the 100MB file size limit. Fixing this required rewriting git history with `git filter-repo` to strip `node_modules` out entirely. This preserved the 4 commits made during actual development (project scaffold → core sync/conflict engine → bugfix iteration → node_modules cleanup) but does mean the commit granularity is coarser than the ideal "every 30-45 minutes" — I'm disclosing this rather than trying to hide it, since I think an honest account of a real mid-project mistake and recovery is more useful to evaluate than pretending it didn't happen.

---

## 8. Known Limitations / Not Implemented

- Clock skew between client and server is not explicitly handled; the system assumes reasonably synchronized system clocks
- The dead-letter queue is written to but there's no admin UI/endpoint to review and manually resolve entries — only the queue itself
- Multi-tenant isolation is enforced at the query level (`tenantId` scoping) but there's no authentication/authorization layer restricting which tenant a given request can act as
