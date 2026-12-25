import crypto from 'node:crypto';

interface Actor {
  id: string;
  token: string;
  capacity?: number;
}

interface SimConfig {
  url: string;
  riders: number;
  restaurants: number;
  customers: number;
  orders: number;
  concurrency: number;
  riderCapacity: number;
  webhookSecret: string;
  pollMs: number;
  timeoutMs: number;
}

function parseArgs(argv: string[]): SimConfig {
  const get = (flag: string, fallback: string) => {
    const idx = argv.indexOf(flag);
    return idx >= 0 && argv[idx + 1] ? argv[idx + 1] : fallback;
  };
  return {
    url: get('--url', process.env.SIM_URL || 'http://127.0.0.1:3000').replace(/\/$/, ''),
    riders: Number(get('--riders', process.env.SIM_RIDERS || '100')),
    restaurants: Number(get('--restaurants', process.env.SIM_RESTAURANTS || '10')),
    customers: Number(get('--customers', process.env.SIM_CUSTOMERS || '50')),
    orders: Number(get('--orders', process.env.SIM_ORDERS || '200')),
    concurrency: Number(get('--concurrency', process.env.SIM_CONCURRENCY || '20')),
    riderCapacity: Number(get('--capacity', process.env.SIM_RIDER_CAPACITY || '2')),
    webhookSecret: get('--webhook-secret', process.env.WEBHOOK_SECRET || 'whsec_aiopen_r2_test'),
    pollMs: Number(get('--poll-ms', '200')),
    timeoutMs: Number(get('--timeout-ms', '60000')),
  };
}

function signWebhook(rawBody: string, secret: string): string {
  const ts = Math.floor(Date.now() / 1000);
  const sig = crypto.createHmac('sha256', secret).update(`${ts}.${rawBody}`).digest('hex');
  return `t=${ts},v1=${sig}`;
}

async function apiJson<T>(url: string, opts: RequestInit = {}): Promise<{ status: number; data: T }> {
  const res = await fetch(url, opts);
  const data = (await res.json().catch(() => ({}))) as T;
  return { status: res.status, data };
}

async function runPool<T>(items: T[], concurrency: number, fn: (item: T, index: number) => Promise<void>) {
  let cursor = 0;
  const workers = Array.from({ length: Math.min(concurrency, items.length) }, async () => {
    while (true) {
      const idx = cursor++;
      if (idx >= items.length) break;
      await fn(items[idx], idx);
    }
  });
  await Promise.all(workers);
}

function percentile(values: number[], p: number): number {
  if (values.length === 0) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  const idx = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return Math.round(sorted[idx]);
}

async function sleep(ms: number) {
  await new Promise((r) => setTimeout(r, ms));
}

async function main() {
  const cfg = parseArgs(process.argv.slice(2));
  const center = { lat: 28.6139, lng: 77.209 };

  console.log(`Starting Tomato Live simulator against ${cfg.url}`);
  console.log(
    `Actors: ${cfg.riders} riders (cap=${cfg.riderCapacity}), ${cfg.restaurants} restaurants, ${cfg.customers} customers, ${cfg.orders} orders`,
  );

  // 1. Seed eval actors
  const actorsResp = await apiJson<{ riders: Actor[]; restaurants: Actor[]; customers: Actor[] }>(
    `${cfg.url}/api/eval/actors`,
    {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        riders: cfg.riders,
        restaurants: cfg.restaurants,
        customers: cfg.customers,
        near: center,
        rider_capacity: cfg.riderCapacity,
      }),
    },
  );
  if (actorsResp.status !== 200) {
    throw new Error(`POST /api/eval/actors failed (${actorsResp.status}): ${JSON.stringify(actorsResp.data)}`);
  }
  const { riders, restaurants, customers } = actorsResp.data;

  const riderCoords = new Map<string, { lat: number; lng: number }>();
  for (const r of riders) {
    riderCoords.set(r.id, {
      lat: center.lat + (Math.random() - 0.5) * 0.02,
      lng: center.lng + (Math.random() - 0.5) * 0.02,
    });
  }

  // 2. Push initial rider GPS pings so Redis GEO is warm before orders hit READY
  await runPool(riders, cfg.concurrency, async (rider) => {
    const pos = riderCoords.get(rider.id)!;
    const res = await apiJson(`${cfg.url}/api/riders/${rider.id}/location`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${rider.token}` },
      body: JSON.stringify(pos),
    });
    if (res.status !== 200) {
      throw new Error(`Rider ping failed for ${rider.id}: ${res.status}`);
    }
  });

  // 3. Create orders, pay via signed webhook, move ACCEPTED -> READY
  const readyAtByOrder = new Map<string, number>();
  const restaurantByOrder = new Map<string, Actor>();
  const orderIndices = Array.from({ length: cfg.orders }, (_, i) => i);

  await runPool(orderIndices, cfg.concurrency, async (idx) => {
    const customer = customers[idx % customers.length];
    const restaurant = restaurants[idx % restaurants.length];
    const total = 150 + (idx % 5) * 50;

    const created = await apiJson<{ id: string; total: number }>(`${cfg.url}/api/orders`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${customer.token}`,
        'idempotency-key': `sim-${Date.now()}-${idx}`,
      },
      body: JSON.stringify({
        restaurant_id: restaurant.id,
        items: [{ name: 'Simulator Meal', qty: 1, price: total }],
      }),
    });
    if (created.status !== 201 && created.status !== 200) {
      throw new Error(`Order create failed (${created.status}): ${JSON.stringify(created.data)}`);
    }
    const orderId = created.data.id;
    restaurantByOrder.set(orderId, restaurant);

    const hookRaw = JSON.stringify({
      id: `sim_evt_${crypto.randomUUID()}`,
      type: 'payment.succeeded',
      data: { order_id: orderId, amount: created.data.total },
    });
    const paid = await apiJson(`${cfg.url}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-signature': signWebhook(hookRaw, cfg.webhookSecret) },
      body: hookRaw,
    });
    if (paid.status !== 200) {
      throw new Error(`Webhook failed (${paid.status}): ${JSON.stringify(paid.data)}`);
    }

    const acc = await apiJson(`${cfg.url}/api/orders/${orderId}/status`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${restaurant.token}` },
      body: JSON.stringify({ status: 'ACCEPTED' }),
    });
    if (acc.status !== 200) {
      throw new Error(`ACCEPTED failed (${acc.status}): ${JSON.stringify(acc.data)}`);
    }

    const ready = await apiJson(`${cfg.url}/api/orders/${orderId}/status`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${restaurant.token}` },
      body: JSON.stringify({ status: 'READY' }),
    });
    if (ready.status !== 200) {
      throw new Error(`READY failed (${ready.status}): ${JSON.stringify(ready.data)}`);
    }
    readyAtByOrder.set(orderId, Date.now());
  });

  // 4. Poll offers, accept, track invariants, move riders, deliver orders
  const assignedRiderByOrder = new Map<string, string>();
  const activeOrdersByRider = new Map<string, number>();
  const assignLatenciesMs: number[] = [];
  let delivered = 0;
  let doubleAssignments = 0;
  let overCapacityRiders = 0;

  const deadline = Date.now() + cfg.timeoutMs;
  while (delivered < cfg.orders && Date.now() < deadline) {
    await runPool(riders, cfg.concurrency, async (rider) => {
      // Slightly jitter rider coordinates to exercise Redis GEO hot path
      const pos = riderCoords.get(rider.id)!;
      pos.lat += (Math.random() - 0.5) * 0.0008;
      pos.lng += (Math.random() - 0.5) * 0.0008;
      await apiJson(`${cfg.url}/api/riders/${rider.id}/location`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${rider.token}` },
        body: JSON.stringify(pos),
      });

      const offersResp = await apiJson<{ offers: Array<{ offer_id: string; order_id: string }> }>(
        `${cfg.url}/api/riders/${rider.id}/offers`,
        { headers: { authorization: `Bearer ${rider.token}` } },
      );
      if (offersResp.status !== 200) return;

      for (const offer of offersResp.data.offers ?? []) {
        const acceptResp = await apiJson<{ offer_id: string; status: string; order: { id: string; rider_id: string } }>(
          `${cfg.url}/api/riders/${rider.id}/offers/${offer.offer_id}/accept`,
          { method: 'POST', headers: { authorization: `Bearer ${rider.token}` } },
        );
        if (acceptResp.status !== 200) continue;

        const prevRider = assignedRiderByOrder.get(offer.order_id);
        if (prevRider && prevRider !== rider.id) {
          doubleAssignments++;
        } else if (!prevRider) {
          assignedRiderByOrder.set(offer.order_id, rider.id);
          const readyAt = readyAtByOrder.get(offer.order_id);
          if (readyAt) assignLatenciesMs.push(Date.now() - readyAt);

          const load = (activeOrdersByRider.get(rider.id) ?? 0) + 1;
          activeOrdersByRider.set(rider.id, load);
          if (load > (rider.capacity ?? cfg.riderCapacity)) {
            overCapacityRiders++;
          }
        }

        const picked = await apiJson(`${cfg.url}/api/orders/${offer.order_id}/status`, {
          method: 'POST',
          headers: { 'content-type': 'application/json', authorization: `Bearer ${rider.token}` },
          body: JSON.stringify({ status: 'PICKED_UP' }),
        });
        if (picked.status === 200) {
          const del = await apiJson(`${cfg.url}/api/orders/${offer.order_id}/status`, {
            method: 'POST',
            headers: { 'content-type': 'application/json', authorization: `Bearer ${rider.token}` },
            body: JSON.stringify({ status: 'DELIVERED' }),
          });
          if (del.status === 200) {
            delivered++;
            activeOrdersByRider.set(rider.id, Math.max(0, (activeOrdersByRider.get(rider.id) ?? 1) - 1));
          }
        }
      }
    });

    if (delivered < cfg.orders) {
      await sleep(cfg.pollMs);
    }
  }

  const avgAssignMs =
    assignLatenciesMs.length > 0
      ? Math.round(assignLatenciesMs.reduce((a, b) => a + b, 0) / assignLatenciesMs.length)
      : 0;
  const p95AssignMs = percentile(assignLatenciesMs, 95);

  console.log('\n=== Simulator Summary ===');
  console.log(
    JSON.stringify(
      {
        totalOrders: cfg.orders,
        assigned: assignedRiderByOrder.size,
        delivered,
        doubleAssignments,
        overCapacityRiders,
        avgAssignMs,
        p95AssignMs,
      },
      null,
      2,
    ),
  );

  if (doubleAssignments > 0 || overCapacityRiders > 0) {
    process.exitCode = 1;
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
