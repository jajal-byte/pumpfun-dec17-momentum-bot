// Pump.fun 6H Paper Sprint (Dec 17) — Deterministic Flow-Momentum Bot
// Protocol: agent-fun/replay/v2 NDJSON over stdin/stdout (zero imports)

// ============================================================================
// 1. Types & Constants
// ============================================================================

interface HelloMessage {
  type: "hello";
  caps?: {
    max_open_positions?: number;
    max_order_bps_of_real_reserve?: number;
    max_orders_per_batch?: number;
  };
  capital?: {
    lamports?: number | string;
  };
  fees?: {
    base_fee_lamports?: number | string;
    priority_fee_lamports?: number | string;
  };
}

interface ReplayEvent {
  type?: string;
  kind?: string;
  event_type?: string;
  mint?: string;
  slot?: number | string;
  block_time?: number | string;
  virtual_token_reserves?: number | string;
  virtual_quote_reserves?: number | string;
  real_quote_reserves?: number | string;
  is_buy?: boolean;
  quote_amount?: number | string;
  user?: string;
}

interface ReplayMark {
  mint?: string;
  slot?: number | string;
  virtual_token_reserves?: number | string;
  virtual_quote_reserves?: number | string;
  real_quote_reserves?: number | string;
}

interface ReplayFill {
  mint?: string;
  side?: string;
  status?: string;
  client_id?: string;
}

interface AccountPositionRaw {
  mint: string;
  token_amount: number | string;
  cost_lamports: number | string;
}

interface BatchMessage {
  type: "batch";
  seq: number;
  slot?: number | string;
  events?: ReplayEvent[];
  marks?: ReplayMark[];
  fills?: ReplayFill[];
  account?: {
    cash_lamports?: number | string;
    positions?: AccountPositionRaw[];
  };
}

interface DoneMessage {
  type: "done";
}

type InboundMessage = HelloMessage | BatchMessage | DoneMessage | { type?: string };

interface BuyOrder {
  side: "buy";
  client_id: string;
  mint: string;
  quote_lamports: string;
  max_slippage_bps: number;
}

interface SellOrder {
  side: "sell";
  client_id: string;
  mint: string;
  token_amount: string;
  max_slippage_bps: number;
}

type Order = BuyOrder | SellOrder;

interface PriceSample {
  slot: number;
  price: number;
}

interface RecentTrade {
  isBuy: boolean;
  quoteSol: number;
}

interface MintState {
  mint: string;
  virtualTokenReserves: bigint;
  virtualQuoteReserves: bigint;
  realQuoteReserves: bigint;
  complete: boolean;
  createdSlot: number | null;
  priceHistory: PriceSample[];
  recentTrades: RecentTrade[];
}

interface Position {
  mint: string;
  tokenAmount: bigint;
  costLamports: bigint;
}

interface PendingBuy {
  lamports: bigint;
  isProbe: boolean;
}

const LAMPORTS_PER_SOL = 1_000_000_000;
const PRICE_HISTORY_CAP = 400;
const RECENT_TRADES_CAP = 40;

const BUY_MAX_SLIPPAGE_BPS = 1500;
const SELL_MAX_SLIPPAGE_BPS = 5000;

// Strategy parameters
const EXIT_TAKE_PROFIT_RATIO = 1.25;
const EXIT_STOP_LOSS_RATIO = 0.88;
const EXIT_SELL_FEE_FACTOR = 0.987;
const EXIT_MAX_HOLD_SEC = 1800;

const ENTRY_MIN_REAL_RESERVES = 5_000_000_000n;
const ENTRY_MIN_AGE_SLOTS = 500;
const ENTRY_MOMENTUM_LOOKBACK_SLOTS = 1000;
const ENTRY_MOMENTUM_MIN = 0.15;
const ENTRY_MOMENTUM_MAX = 0.50;
const ENTRY_FLOW_TRADES = 20;
const ENTRY_MIN_NET_FLOW_SOL = 3;
const ENTRY_TICKET_LAMPORTS = 150_000_000n;
const MIN_BUY_LAMPORTS = 10_000_000n;

const PROBE_TARGET_MAX = 24;
const PROBE_TARGET_BASE = 4;
const PROBE_PACE_INTERVAL_SEC = 900;
const PROBE_TICKET_LAMPORTS = 10_000_000n;

// ============================================================================
// 2. Helpers
// ============================================================================

function toBigInt(v: number | string | bigint | undefined | null): bigint {
  if (typeof v === "bigint") return v;
  if (typeof v === "number") return Number.isFinite(v) ? BigInt(Math.trunc(v)) : 0n;
  if (typeof v === "string" && v.length > 0) {
    const dot = v.indexOf(".");
    return BigInt(dot >= 0 ? v.slice(0, dot) : v);
  }
  return 0n;
}

function toNum(v: number | string | undefined | null): number {
  if (typeof v === "number") return Number.isFinite(v) ? v : 0;
  if (typeof v === "string" && v.length > 0) {
    const n = Number(v);
    return Number.isFinite(n) ? n : 0;
  }
  return 0;
}

function normalizeTimestampSec(raw: number | string | undefined | null): number | null {
  const n = toNum(raw);
  if (n <= 0) return null;
  return n > 1e12 ? n / 1000 : n;
}

function compareStrings(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

// ============================================================================
// 3. Bot State
// ============================================================================

let maxOpenPositions = 10;
let maxOrderBpsOfRealReserve = 1000;
let maxOrdersPerBatch = 10;
let txFeeLamports = 0n;

let cashLamports = 0n;
let positions = new Map<string, Position>();

let startTimeSec: number | null = null;
let nowSec = 0;
let currentSlot = 0;

let nextOrderSeq = 1;

const mints = new Map<string, MintState>();
const pendingBuys = new Map<string, PendingBuy>();
const pendingSells = new Set<string>();
const boughtMints = new Set<string>();
const enteredMints = new Set<string>();
const probeMints = new Set<string>();
const entryTimeSec = new Map<string, number>();

function nextClientId(): string {
  const id = `o${nextOrderSeq}`;
  nextOrderSeq += 1;
  return id;
}

function getOrCreateMint(mint: string): MintState {
  let st = mints.get(mint);
  if (!st) {
    st = {
      mint,
      virtualTokenReserves: 0n,
      virtualQuoteReserves: 0n,
      realQuoteReserves: 0n,
      complete: false,
      createdSlot: null,
      priceHistory: [],
      recentTrades: [],
    };
    mints.set(mint, st);
  }
  return st;
}

function updateClock(slotRaw: number | string | undefined, timeRaw: number | string | undefined): void {
  const s = toNum(slotRaw);
  if (s > currentSlot) currentSlot = s;
  const ts = normalizeTimestampSec(timeRaw);
  if (ts !== null) {
    if (startTimeSec === null) startTimeSec = ts;
    if (ts > nowSec) nowSec = ts;
  }
}

function updateReservesAndPrice(
  st: MintState,
  slot: number,
  vTokenRaw: number | string | undefined,
  vQuoteRaw: number | string | undefined,
  rQuoteRaw: number | string | undefined
): void {
  if (vTokenRaw !== undefined && vTokenRaw !== null) {
    st.virtualTokenReserves = toBigInt(vTokenRaw);
  }
  if (vQuoteRaw !== undefined && vQuoteRaw !== null) {
    st.virtualQuoteReserves = toBigInt(vQuoteRaw);
  }
  if (rQuoteRaw !== undefined && rQuoteRaw !== null) {
    st.realQuoteReserves = toBigInt(rQuoteRaw);
  }

  if (st.virtualTokenReserves > 0n && st.virtualQuoteReserves > 0n) {
    const price = Number(st.virtualQuoteReserves) / Number(st.virtualTokenReserves);
    const sampleSlot = slot > 0 ? slot : currentSlot;
    const hist = st.priceHistory;
    if (hist.length > 0 && hist[hist.length - 1].slot === sampleSlot) {
      hist[hist.length - 1].price = price;
    } else if (hist.length === 0 || sampleSlot > hist[hist.length - 1].slot) {
      hist.push({ slot: sampleSlot, price });
      if (hist.length > PRICE_HISTORY_CAP) {
        hist.shift();
      }
    }
  }
}

function getReservedBuyLamports(): bigint {
  let reserved = 0n;
  for (const pb of pendingBuys.values()) {
    reserved += pb.lamports + txFeeLamports;
  }
  return reserved;
}

function getOpenPositionCount(): number {
  let count = positions.size;
  for (const m of pendingBuys.keys()) {
    if (!positions.has(m)) count += 1;
  }
  return count;
}

// ============================================================================
// 4. Protocol Message Handlers (Hello / Events / Marks / Fills / Account)
// ============================================================================

function handleHello(msg: HelloMessage): void {
  if (msg.caps) {
    if (msg.caps.max_open_positions !== undefined) {
      maxOpenPositions = toNum(msg.caps.max_open_positions);
    }
    if (msg.caps.max_order_bps_of_real_reserve !== undefined) {
      maxOrderBpsOfRealReserve = toNum(msg.caps.max_order_bps_of_real_reserve);
    }
    if (msg.caps.max_orders_per_batch !== undefined) {
      maxOrdersPerBatch = toNum(msg.caps.max_orders_per_batch);
    }
  }
  if (msg.capital && msg.capital.lamports !== undefined) {
    cashLamports = toBigInt(msg.capital.lamports);
  }
  if (msg.fees) {
    const baseFee = toBigInt(msg.fees.base_fee_lamports);
    const prioFee = toBigInt(msg.fees.priority_fee_lamports);
    txFeeLamports = baseFee + prioFee;
  }
}

function classifyEvent(ev: ReplayEvent): "create" | "trade" | "complete" | "other" {
  const raw = (ev.type ?? ev.kind ?? ev.event_type ?? "").toLowerCase();
  if (raw === "createevent" || raw === "create") return "create";
  if (raw === "tradeevent" || raw === "trade") return "trade";
  if (raw === "completeevent" || raw === "complete") return "complete";
  return "other";
}

function processEventsAndMarks(batch: BatchMessage): string[] {
  const tradedThisBatch: string[] = [];
  const tradedSet = new Set<string>();

  updateClock(batch.slot, undefined);

  if (Array.isArray(batch.events)) {
    for (const ev of batch.events) {
      updateClock(ev.slot, ev.block_time);
      const mint = ev.mint;
      if (!mint) continue;

      const kind = classifyEvent(ev);
      const st = getOrCreateMint(mint);
      const evSlot = toNum(ev.slot) || currentSlot;

      if (kind === "create") {
        if (st.createdSlot === null && evSlot > 0) {
          st.createdSlot = evSlot;
        }
        updateReservesAndPrice(
          st,
          evSlot,
          ev.virtual_token_reserves,
          ev.virtual_quote_reserves,
          ev.real_quote_reserves
        );
      } else if (kind === "trade") {
        updateReservesAndPrice(
          st,
          evSlot,
          ev.virtual_token_reserves,
          ev.virtual_quote_reserves,
          ev.real_quote_reserves
        );
        const quoteLamports = toBigInt(ev.quote_amount);
        const quoteSol = Number(quoteLamports) / LAMPORTS_PER_SOL;
        st.recentTrades.push({ isBuy: Boolean(ev.is_buy), quoteSol });
        if (st.recentTrades.length > RECENT_TRADES_CAP) {
          st.recentTrades.shift();
        }
        if (!tradedSet.has(mint)) {
          tradedSet.add(mint);
          tradedThisBatch.push(mint);
        }
      } else if (kind === "complete") {
        st.complete = true;
      }
    }
  }

  if (Array.isArray(batch.marks)) {
    for (const mk of batch.marks) {
      updateClock(mk.slot, undefined);
      const mint = mk.mint;
      if (!mint) continue;
      const st = getOrCreateMint(mint);
      const mkSlot = toNum(mk.slot) || currentSlot;
      updateReservesAndPrice(
        st,
        mkSlot,
        mk.virtual_token_reserves,
        mk.virtual_quote_reserves,
        mk.real_quote_reserves
      );
    }
  }

  return tradedThisBatch;
}

function processFills(fills: ReplayFill[] | undefined): void {
  if (!Array.isArray(fills)) return;
  for (const fill of fills) {
    const mint = fill.mint;
    if (!mint) continue;
    const side = (fill.side ?? "").toLowerCase();
    const filled = (fill.status ?? "").toLowerCase() === "filled";

    if (side === "buy") {
      const pending = pendingBuys.get(mint);
      pendingBuys.delete(mint);
      if (filled) {
        boughtMints.add(mint);
        entryTimeSec.set(mint, nowSec);
      } else {
        entryTimeSec.delete(mint);
        probeMints.delete(mint);
        if (!pending || !pending.isProbe) {
          enteredMints.delete(mint);
        }
      }
    } else if (side === "sell") {
      pendingSells.delete(mint);
      if (filled) {
        entryTimeSec.delete(mint);
        probeMints.delete(mint);
      }
    }
  }
}

function processAccount(account: BatchMessage["account"]): void {
  if (!account) return;
  if (account.cash_lamports !== undefined) {
    cashLamports = toBigInt(account.cash_lamports);
  }
  const nextPositions = new Map<string, Position>();
  if (Array.isArray(account.positions)) {
    for (const raw of account.positions) {
      const tokenAmount = toBigInt(raw.token_amount);
      if (tokenAmount <= 0n) continue;
      const costLamports = toBigInt(raw.cost_lamports);
      nextPositions.set(raw.mint, {
        mint: raw.mint,
        tokenAmount,
        costLamports,
      });
      if (!entryTimeSec.has(raw.mint)) {
        entryTimeSec.set(raw.mint, nowSec);
      }
    }
  }
  positions = nextPositions;

  // Clean up entry/probe tracking for mints no longer held and not pending buy
  for (const mint of Array.from(entryTimeSec.keys())) {
    if (!positions.has(mint) && !pendingBuys.has(mint)) {
      entryTimeSec.delete(mint);
    }
  }
  for (const mint of Array.from(probeMints)) {
    if (!positions.has(mint) && !pendingBuys.has(mint)) {
      probeMints.delete(mint);
    }
  }
}

// ============================================================================
// 5. Strategy Execution (Exits / Entries / Probes)
// ============================================================================

function computeMomentum(st: MintState, slot: number): number | null {
  const hist = st.priceHistory;
  if (hist.length < 2) return null;
  const currentPrice = hist[hist.length - 1].price;
  if (currentPrice <= 0) return null;

  const targetSlot = slot - ENTRY_MOMENTUM_LOOKBACK_SLOTS;
  for (let i = hist.length - 1; i >= 0; i--) {
    if (hist[i].slot <= targetSlot) {
      const basePrice = hist[i].price;
      if (basePrice <= 0) return null;
      return currentPrice / basePrice - 1;
    }
  }
  return null;
}

function computeNetFlowSol(st: MintState): number {
  const trades = st.recentTrades;
  const start = Math.max(0, trades.length - ENTRY_FLOW_TRADES);
  let net = 0;
  for (let i = start; i < trades.length; i++) {
    net += trades[i].isBuy ? trades[i].quoteSol : -trades[i].quoteSol;
  }
  return net;
}

function evaluateExits(orders: Order[]): void {
  const heldMints = Array.from(positions.keys()).sort(compareStrings);

  for (const mint of heldMints) {
    if (orders.length >= maxOrdersPerBatch) break;
    if (pendingSells.has(mint)) continue;

    const pos = positions.get(mint);
    if (!pos || pos.tokenAmount <= 0n) continue;

    const st = mints.get(mint);
    if (st && st.complete) continue;

    let shouldExit = false;

    // (a) Probe mint: immediate exit
    if (probeMints.has(mint)) {
      shouldExit = true;
    }

    // (b) Estimated proceeds ratio take-profit / stop-loss
    if (
      !shouldExit &&
      st &&
      st.virtualTokenReserves > 0n &&
      st.virtualQuoteReserves > 0n &&
      pos.costLamports > 0n
    ) {
      const denom = st.virtualTokenReserves + pos.tokenAmount;
      if (denom > 0n) {
        const estProceeds =
          ((Number(st.virtualQuoteReserves) * Number(pos.tokenAmount)) / Number(denom)) *
          EXIT_SELL_FEE_FACTOR;
        const ratio = estProceeds / Number(pos.costLamports);
        if (ratio >= EXIT_TAKE_PROFIT_RATIO || ratio <= EXIT_STOP_LOSS_RATIO) {
          shouldExit = true;
        }
      }
    }

    // (c) Max hold time exit
    if (!shouldExit) {
      const enteredAt = entryTimeSec.get(mint);
      if (enteredAt !== undefined && nowSec - enteredAt >= EXIT_MAX_HOLD_SEC) {
        shouldExit = true;
      }
    }

    if (shouldExit) {
      orders.push({
        side: "sell",
        client_id: nextClientId(),
        mint,
        token_amount: pos.tokenAmount.toString(),
        max_slippage_bps: SELL_MAX_SLIPPAGE_BPS,
      });
      pendingSells.add(mint);
    }
  }
}

function evaluateEntries(tradedThisBatch: string[], orders: Order[]): void {
  const candidates: Array<{ mint: string; momentum: number; st: MintState }> = [];

  for (const mint of tradedThisBatch) {
    if (positions.has(mint) || pendingBuys.has(mint) || pendingSells.has(mint)) continue;
    if (enteredMints.has(mint)) continue;

    const st = mints.get(mint);
    if (!st || st.complete) continue;
    if (st.realQuoteReserves < ENTRY_MIN_REAL_RESERVES) continue;
    if (st.createdSlot !== null && currentSlot - st.createdSlot < ENTRY_MIN_AGE_SLOTS) continue;

    const momentum = computeMomentum(st, currentSlot);
    if (momentum === null || momentum < ENTRY_MOMENTUM_MIN || momentum > ENTRY_MOMENTUM_MAX) {
      continue;
    }

    const netFlowSol = computeNetFlowSol(st);
    if (netFlowSol < ENTRY_MIN_NET_FLOW_SOL) continue;

    candidates.push({ mint, momentum, st });
  }

  candidates.sort((a, b) => {
    if (b.momentum !== a.momentum) return b.momentum - a.momentum;
    return compareStrings(a.mint, b.mint);
  });

  for (const cand of candidates) {
    if (orders.length >= maxOrdersPerBatch) break;
    if (getOpenPositionCount() >= maxOpenPositions) break;

    const reserveCap = (cand.st.realQuoteReserves * BigInt(maxOrderBpsOfRealReserve)) / 10000n;
    const ticket = ENTRY_TICKET_LAMPORTS < reserveCap ? ENTRY_TICKET_LAMPORTS : reserveCap;
    if (ticket < MIN_BUY_LAMPORTS) continue;

    const freeCash = cashLamports - getReservedBuyLamports();
    if (freeCash < ticket + txFeeLamports) continue;

    orders.push({
      side: "buy",
      client_id: nextClientId(),
      mint: cand.mint,
      quote_lamports: ticket.toString(),
      max_slippage_bps: BUY_MAX_SLIPPAGE_BPS,
    });
    pendingBuys.set(cand.mint, { lamports: ticket, isProbe: false });
    enteredMints.add(cand.mint);
  }
}

function evaluateProbes(tradedThisBatch: string[], orders: Order[]): void {
  const elapsedSec = startTimeSec !== null ? Math.max(0, nowSec - startTimeSec) : 0;
  const targetBought = Math.min(
    PROBE_TARGET_MAX,
    PROBE_TARGET_BASE + Math.floor(elapsedSec / PROBE_PACE_INTERVAL_SEC)
  );

  let boughtOrPending = boughtMints.size;
  for (const mint of pendingBuys.keys()) {
    if (!boughtMints.has(mint)) boughtOrPending += 1;
  }

  if (boughtOrPending >= targetBought) return;
  if (orders.length >= maxOrdersPerBatch) return;
  if (getOpenPositionCount() >= maxOpenPositions) return;

  const freeCash = cashLamports - getReservedBuyLamports();
  if (freeCash < PROBE_TICKET_LAMPORTS + txFeeLamports) return;

  for (const mint of tradedThisBatch) {
    if (positions.has(mint) || pendingBuys.has(mint) || pendingSells.has(mint)) continue;
    if (boughtMints.has(mint)) continue;

    const st = mints.get(mint);
    if (!st || st.complete) continue;
    if (st.realQuoteReserves < ENTRY_MIN_REAL_RESERVES) continue;

    const reserveCap = (st.realQuoteReserves * BigInt(maxOrderBpsOfRealReserve)) / 10000n;
    if (PROBE_TICKET_LAMPORTS > reserveCap) continue;

    orders.push({
      side: "buy",
      client_id: nextClientId(),
      mint,
      quote_lamports: PROBE_TICKET_LAMPORTS.toString(),
      max_slippage_bps: BUY_MAX_SLIPPAGE_BPS,
    });
    pendingBuys.set(mint, { lamports: PROBE_TICKET_LAMPORTS, isProbe: true });
    probeMints.add(mint);
    return;
  }
}

function generateOrders(tradedThisBatch: string[]): Order[] {
  const orders: Order[] = [];
  evaluateExits(orders);
  evaluateEntries(tradedThisBatch, orders);
  evaluateProbes(tradedThisBatch, orders);
  return orders;
}

function handleBatch(batch: BatchMessage): void {
  const tradedThisBatch = processEventsAndMarks(batch);
  processFills(batch.fills);
  processAccount(batch.account);

  const orders = generateOrders(tradedThisBatch);
  const reply = {
    type: "reply",
    seq: batch.seq,
    orders,
  };
  process.stdout.write(`${JSON.stringify(reply)}\n`);
}

// ============================================================================
// 6. NDJSON Stdin/Stdout Loop
// ============================================================================

let lineBuffer = "";
let finished = false;

function handleLine(line: string): void {
  if (finished) return;
  const trimmed = line.trim();
  if (trimmed.length === 0) return;

  const msg = JSON.parse(trimmed) as InboundMessage;
  if (msg.type === "hello") {
    handleHello(msg as HelloMessage);
  } else if (msg.type === "batch") {
    handleBatch(msg as BatchMessage);
  } else if (msg.type === "done") {
    finished = true;
    process.stdout.end(() => process.exit(0));
  }
}

process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk: string) => {
  lineBuffer += chunk;
  let nl = lineBuffer.indexOf("\n");
  while (nl !== -1) {
    const line = lineBuffer.slice(0, nl);
    lineBuffer = lineBuffer.slice(nl + 1);
    handleLine(line);
    if (finished) return;
    nl = lineBuffer.indexOf("\n");
  }
});

process.stdin.on("end", () => {
  if (!finished && lineBuffer.trim().length > 0) {
    handleLine(lineBuffer);
  }
});
