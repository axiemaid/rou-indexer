/**
 * ROU Indexer — JungleBus subscription + REST API + SSE
 *
 * Listens for OP_FALSE OP_RETURN "ROU" <image_data> transactions.
 * Txid-keyed ledger, image cache, real-time SSE updates.
 *
 * Usage:
 *   node server.cjs                # Start from last block
 *   node server.cjs --from <height># Start from specific block
 *   node server.cjs --status       # Show index status
 */

// localStorage polyfill (required by js-junglebus)
const _store = {}
const _ls = {
  getItem: k => _store[k] ?? null,
  setItem: (k, v) => { _store[k] = String(v) },
  removeItem: k => { delete _store[k] },
  clear: () => { for (const k in _store) delete _store[k] },
  get length() { return Object.keys(_store).length },
  key: i => Object.keys(_store)[i] ?? null
}
try { Object.defineProperty(globalThis, 'localStorage', { value: _ls, writable: true, configurable: true }) } catch { globalThis.localStorage = _ls }

const fs = require('fs')
const path = require('path')
const crypto = require('crypto')
const express = require('express')
const { JungleBusClient } = require('@gorillapool/js-junglebus')

// --- Config ---
const ROOT = __dirname
const LEDGER_PATH = path.join(ROOT, 'ledger.json')
const MEMPOOL_PATH = path.join(ROOT, 'mempool.json')
const IMAGES_DIR = path.join(ROOT, 'images')
const WoC_API = 'https://api.whatsonchain.com/v1/bsv/main'
const JB_HOST = 'junglebus.gorillapool.io'
const ROU_SUB = 'a6bfa374f996fb658c04126705c8679523d9adeca3f9d8dc42fba270dad320fd'
const START_BLOCK = 906000  // ~mid 2026, adjust if needed

fs.mkdirSync(IMAGES_DIR, { recursive: true })

// --- State ---
function loadJSON(p, fallback) {
  try { return JSON.parse(fs.readFileSync(p, 'utf8')) } catch { return fallback }
}
function saveJSON(p, data) {
  fs.writeFileSync(p, JSON.stringify(data, null, 2))
}

// ledger.json: { txids: [{ txid, hash, blockHeight, size, uploadedAt }], lastBlock }
function loadLedger() {
  const l = loadJSON(LEDGER_PATH, { txids: [], lastBlock: START_BLOCK, byTxid: {} })
  // Rebuild index if missing
  if (!l.byTxid) {
    l.byTxid = {}
    for (const e of l.txids) l.byTxid[e.txid] = e
  }
  return l
}
function loadMempool() {
  return loadJSON(MEMPOOL_PATH, { txids: [], byTxid: {} })
}

// --- TX parsing ---
function parsePushData(buf, offset) {
  const b = buf[offset]
  if (b <= 0x4b) return { data: buf.slice(offset + 1, offset + 1 + b), next: offset + 1 + b }
  if (b === 0x4c) { const l = buf[offset + 1]; return { data: buf.slice(offset + 2, offset + 2 + l), next: offset + 2 + l } }
  if (b === 0x4d) { const l = buf.readUInt16LE(offset + 1); return { data: buf.slice(offset + 3, offset + 3 + l), next: offset + 3 + l } }
  if (b === 0x4e) { const l = buf.readUInt32LE(offset + 1); return { data: buf.slice(offset + 5, offset + 5 + l), next: offset + 5 + l } }
  return null
}

// Parse raw TX hex → find ROU image data
function parseRouTx(txHex) {
  const buf = Buffer.from(txHex, 'hex')
  let offset = 4 // skip version

  // Input count
  let vinCount = buf[offset]; offset++
  if (vinCount >= 0xfd) {
    if (vinCount === 0xfd) { vinCount = buf.readUInt16LE(offset); offset += 2 }
    else if (vinCount === 0xfe) { vinCount = buf.readUInt32LE(offset); offset += 4 }
  }
  // Skip inputs
  for (let i = 0; i < vinCount; i++) {
    offset += 36
    let sl = buf[offset]; offset++
    if (sl >= 0xfd) {
      if (sl === 0xfd) { sl = buf.readUInt16LE(offset); offset += 2 }
      else if (sl === 0xfe) { sl = buf.readUInt32LE(offset); offset += 4 }
    }
    offset += sl + 4
  }
  // Output count
  let voutCount = buf[offset]; offset++
  if (voutCount >= 0xfd) {
    if (voutCount === 0xfd) { voutCount = buf.readUInt16LE(offset); offset += 2 }
    else if (voutCount === 0xfe) { voutCount = buf.readUInt32LE(offset); offset += 4 }
  }
  // Parse outputs
  for (let i = 0; i < voutCount; i++) {
    offset += 8 // value
    let sl = buf[offset]; offset++
    if (sl >= 0xfd) {
      if (sl === 0xfd) { sl = buf.readUInt16LE(offset); offset += 2 }
      else if (sl === 0xfe) { sl = buf.readUInt32LE(offset); offset += 4 }
    }
    const script = buf.slice(offset, offset + sl)
    offset += sl

    // OP_FALSE OP_RETURN: 00 6a
    if (script.length > 2 && script[0] === 0x00 && script[1] === 0x6a) {
      let s = 2
      const pushes = []
      while (s < script.length) {
        const push = parsePushData(script, s)
        if (!push) break
        pushes.push(push.data)
        s = push.next
      }
      if (pushes.length >= 2 && pushes[0].toString('ascii') === 'ROU') {
        const imgBuf = pushes[1]
        const hash = crypto.createHash('sha256').update(imgBuf).digest('hex')
        return { image: imgBuf, hash, size: imgBuf.length }
      }
    }
  }
  return null
}

// --- WoC helpers (plain fetch, no retry — used for gap repair only) ---
async function wocTxHex(txid) {
  const r = await fetch(`${WoC_API}/tx/${txid}/hex`)
  if (!r.ok) return null
  const hex = (await r.text()).trim().replace(/^"|"$/g, '').trim()
  if (!hex || !/^[0-9a-fA-F]+$/.test(hex) || hex.length < 100) return null
  return hex
}

async function wocTxInfo(txid) {
  const r = await fetch(`${WoC_API}/tx/hash/${txid}`)
  if (!r.ok) return null
  return r.json()
}

async function wocChainTip() {
  const r = await fetch(`${WoC_API}/chain/info`)
  if (!r.ok) return null
  const d = await r.json()
  return d.blocks
}

// --- Image cache (txid-keyed) ---
function cacheImage(txid, imgBuf) {
  const p = path.join(IMAGES_DIR, `${txid}.bin`)
  if (!fs.existsSync(p)) fs.writeFileSync(p, imgBuf)
}
function getImagePath(txid) {
  return path.join(IMAGES_DIR, `${txid}.bin`)
}

// --- Indexing ---
async function indexTxid(txid, blockHeight, ledger, mempool) {
  if (ledger.byTxid[txid]) return false

  const txHex = await wocTxHex(txid)
  if (!txHex) return false

  const parsed = parseRouTx(txHex)
  if (!parsed) return false

  cacheImage(txid, parsed.image)

  const entry = {
    txid,
    hash: parsed.hash,
    blockHeight: blockHeight || null,
    size: parsed.size,
    uploadedAt: new Date().toISOString()
  }

  ledger.txids.push(entry)
  ledger.byTxid[txid] = entry
  ledger.lastBlock = Math.max(ledger.lastBlock || 0, blockHeight || 0)
  saveJSON(LEDGER_PATH, ledger)

  // Remove from mempool if present
  if (mempool.byTxid[txid]) {
    mempool.txids = mempool.txids.filter(t => t.txid !== txid)
    delete mempool.byTxid[txid]
    saveJSON(MEMPOOL_PATH, mempool)
  }

  // Notify SSE clients
  broadcastSSE({ type: 'indexed', entry })

  console.log(`  📸 ${txid.substring(0, 16)}... | ${(parsed.size / 1024).toFixed(0)}KB | block ${blockHeight || 'mempool'}`)
  return true
}

async function indexMempool(txid, mempool) {
  if (mempool.byTxid[txid]) return
  if (ledger.byTxid[txid]) return  // check global

  const txHex = await wocTxHex(txid)
  if (!txHex) return

  const parsed = parseRouTx(txHex)
  if (!parsed) return

  cacheImage(txid, parsed.image)

  const entry = {
    txid,
    hash: parsed.hash,
    blockHeight: null,
    size: parsed.size,
    uploadedAt: new Date().toISOString()
  }

  mempool.txids.push(entry)
  mempool.byTxid[txid] = entry
  saveJSON(MEMPOOL_PATH, mempool)

  broadcastSSE({ type: 'mempool', entry })

  console.log(`  📸 [mempool] ${txid.substring(0, 16)}... | ${(parsed.size / 1024).toFixed(0)}KB`)
}

// --- SSE ---
const sseClients = new Set()

function broadcastSSE(data) {
  const msg = `data: ${JSON.stringify(data)}\n\n`
  for (const res of sseClients) {
    try { res.write(msg) } catch {}
  }
}

// --- Gap repair ---
async function repairGaps(ledger, mempool) {
  const chainTip = await wocChainTip()
  if (!chainTip) return

  const fromBlock = (ledger.lastBlock || START_BLOCK) + 1
  const scanFrom = Math.max(Math.min(fromBlock, chainTip - 20), START_BLOCK)

  let found = 0
  for (let height = scanFrom; height <= chainTip; height++) {
    try {
      const r = await fetch(`${WoC_API}/block/height/${height}`)
      if (!r.ok) continue
      const data = await r.json()
      const txids = data.tx
      if (!txids) continue

      for (const txid of txids) {
        if (ledger.byTxid[txid]) continue
        if (mempool.byTxid[txid]) continue

        const txHex = await wocTxHex(txid)
        if (!txHex) continue
        const parsed = parseRouTx(txHex)
        if (!parsed) continue

        cacheImage(txid, parsed.image)
        const entry = {
          txid, hash: parsed.hash, blockHeight: height,
          size: parsed.size, uploadedAt: new Date().toISOString()
        }
        ledger.txids.push(entry)
        ledger.byTxid[txid] = entry
        ledger.lastBlock = Math.max(ledger.lastBlock || 0, height)
        console.log(`  📸 [repair] ${txid.substring(0, 16)}... | ${(parsed.size / 1024).toFixed(0)}KB | block ${height}`)
        found++
      }
    } catch (e) {
      // skip block errors
    }
  }

  saveJSON(LEDGER_PATH, ledger)
  if (found > 0) {
    console.log(`[repair] Found ${found} missed ROU tx(s)`)
    broadcastSSE({ type: 'repair', count: found })
  }
}

// --- JungleBus ---
async function startSubscription(fromBlock, onPublish, onMempool) {
  let retryCount = 0

  const connect = async () => {
    const jungle = new JungleBusClient(JB_HOST, {
      onConnected() { console.log('[ROU] connected'); retryCount = 0 },
      onConnecting() { console.log('[ROU] connecting...') },
      onDisconnected() {
        const delay = Math.min(30000, 5000 * (retryCount + 1))
        console.log(`[ROU] disconnected — reconnect in ${delay/1000}s`)
        retryCount++
        setTimeout(() => connect().catch(e => console.error('[ROU] reconnect failed:', e.message)), delay)
      },
      onError(ctx) { console.error('[ROU] error:', ctx) }
    })

    await jungle.Subscribe(ROU_SUB, fromBlock, onPublish, (ctx) => {}, (ctx) => console.error('[ROU] subscribe error:', ctx), onMempool)
    return jungle
  }

  return connect()
}

// --- Express API ---
const app = express()

// GET /list — all ROU txids, newest first
app.get('/list', (req, res) => {
  const ledger = loadLedger()
  const mempool = loadMempool()
  const all = [
    ...mempool.txids.map(e => ({ ...e, confirmed: false })),
    ...ledger.txids.slice().reverse().map(e => ({ ...e, confirmed: true }))
  ]
  res.json(all)
})

// GET /tx/:txid — single tx info
app.get('/tx/:txid', (req, res) => {
  const { txid } = req.params
  const ledger = loadLedger()
  const mempool = loadMempool()
  const entry = ledger.byTxid[txid] || mempool.byTxid[txid]
  if (!entry) return res.status(404).json({ error: 'Not found' })
  res.json({ ...entry, confirmed: entry.blockHeight != null })
})

// GET /img/:txid — raw image bytes
app.get('/img/:txid', (req, res) => {
  const { txid } = req.params
  const imgPath = getImagePath(txid)
  if (fs.existsSync(imgPath)) {
    res.set('Content-Type', 'image/jpeg')
    res.set('Cache-Control', 'public, max-age=86400')
    return res.send(fs.readFileSync(imgPath))
  }
  res.status(404).send('Not cached')
})

// GET /stats — index statistics
app.get('/stats', (req, res) => {
  const ledger = loadLedger()
  const mempool = loadMempool()
  const totalSize = ledger.txids.reduce((s, e) => s + (e.size || 0), 0)
  res.json({
    confirmed: ledger.txids.length,
    mempool: mempool.txids.length,
    totalSize,
    lastBlock: ledger.lastBlock
  })
})

// GET /events — SSE stream
app.get('/events', (req, res) => {
  res.set('Content-Type', 'text/event-stream')
  res.set('Cache-Control', 'no-cache')
  res.set('Connection', 'keep-alive')
  res.flushHeaders()

  // Send initial hello
  res.write(`data: ${JSON.stringify({ type: 'connected', count: loadLedger().txids.length })}\n\n`)

  sseClients.add(res)
  req.on('close', () => sseClients.delete(res))
})

// --- Main ---
async function main() {
  const args = process.argv.slice(2)
  const statusOnly = args.includes('--status')
  const fromArg = args.indexOf('--from')
  const fromBlockArg = fromArg >= 0 ? parseInt(args[fromArg + 1]) : null

  let ledger = loadLedger()
  let mempool = loadMempool()

  if (statusOnly) {
    console.log('=== ROU Index Status ===')
    console.log(`Confirmed: ${ledger.txids.length}`)
    console.log(`Mempool:   ${mempool.txids.length}`)
    console.log(`Last block: ${ledger.lastBlock}`)
    console.log(`Images cached: ${fs.existsSync(IMAGES_DIR) ? fs.readdirSync(IMAGES_DIR).filter(f => f.endsWith('.bin')).length : 0}`)
    process.exit(0)
  }

  // Seed from existing rou-uploader ledger if empty
  if (ledger.txids.length === 0) {
    const oldLedgerPath = path.join(process.env.HOME || '/root', '.openclaw', 'rou-uploader', 'rou-ledger.json')
    if (fs.existsSync(oldLedgerPath)) {
      console.log('Seeding from existing rou-uploader ledger...')
      const old = JSON.parse(fs.readFileSync(oldLedgerPath, 'utf8'))
      for (const e of old) {
        // Fetch and cache image if not already cached
        const imgPath = getImagePath(e.txid)
        if (!fs.existsSync(imgPath)) {
          console.log(`  Fetching image for ${e.txid.substring(0, 16)}...`)
          const txHex = await wocTxHex(e.txid)
          if (txHex) {
            const parsed = parseRouTx(txHex)
            if (parsed) cacheImage(e.txid, parsed.image)
          }
          await new Promise(r => setTimeout(r, 1000)) // rate limit
        }
        const entry = {
          txid: e.txid,
          hash: e.hash,
          blockHeight: null,
          size: e.size,
          uploadedAt: e.uploadedAt
        }
        // Try to get block height
        const info = await wocTxInfo(e.txid).catch(() => null)
        if (info && info.blockheight != null) {
          entry.blockHeight = info.blockheight
          ledger.lastBlock = Math.max(ledger.lastBlock || START_BLOCK, info.blockheight)
        }
        ledger.txids.push(entry)
        ledger.byTxid[entry.txid] = entry
        console.log(`  ✓ ${e.txid.substring(0, 16)}... (${(e.size / 1024).toFixed(0)}KB)`)
      }
      saveJSON(LEDGER_PATH, ledger)
      console.log(`Seeded ${ledger.txids.length} tx(s)`)
    }
  }

  const fromBlock = fromBlockArg || ledger.lastBlock || START_BLOCK

  console.log(`ROU Indexer — ${ledger.txids.length} confirmed, ${mempool.txids.length} mempool, from block ${fromBlock}`)

  // Start API server
  const PORT = 3067
  app.listen(PORT, () => console.log(`ROU Indexer API: http://localhost:${PORT}`))

  // Start JungleBus subscription
  console.log('[ROU] Starting JungleBus subscription...')
  await startSubscription(
    fromBlock,
    async (tx) => {
      try {
        await indexTxid(tx.id, tx.block_height, ledger, mempool)
      } catch (e) {
        console.error(`[ROU] index error ${tx.id}:`, e.message)
      }
    },
    async (tx) => {
      try {
        await indexMempool(tx.id, mempool)
      } catch (e) {
        console.error(`[ROU] mempool error ${tx.id}:`, e.message)
      }
    }
  )

  // Gap repair on startup, then every 5 minutes
  await repairGaps(ledger, mempool)

  console.log('\nListening for ROU transactions...')
  console.log('(Press Ctrl+C to stop)')

  setInterval(() => {
    console.log(`[stats] ${ledger.txids.length} confirmed, ${mempool.txids.length} mempool, block ${ledger.lastBlock}`)
    repairGaps(ledger, mempool).catch(e => console.error('[repair] error:', e.message))
  }, 300000)
}

main().catch(e => {
  console.error('Fatal:', e.message)
  process.exit(1)
})
