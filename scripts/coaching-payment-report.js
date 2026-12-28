// Run: node scripts/coaching-payment-report.js 2027
require('dotenv').config({ quiet: true });

const zone = 'America/New_York';
const monthFormat = new Intl.DateTimeFormat('en-CA', {timeZone: zone, year: 'numeric', month: '2-digit'});
const products = new Set(['8433048879275', '9030247710891', '8682171564203']);
const coaching = item => products.has(String(item.product_id)) ||
  /^(?:women.s )?cricket coaching(?:\s*[-–].*)?$/i.test(item.title || item.name || '');
const categories = ['Coaching — Seal Subscriptions', 'One-on-One Coaching', 'Lane Rental'];
function category(item) {
  const title = String(item.title || item.name || '').replace(/[-–—]/g, ' ');
  if (/\b(?:one|1)\s+on\s+(?:one|1)\b/i.test(title)) return 1;
  if (/\b(?:lane|cage|bowling machine|pitching machine)\s+rental\b/i.test(title)) return 2;
  if (coaching(item)) return 0;
  return -1;
}
const recurring = item => Number(item.is_one_time_item ?? item.one_time ?? 0) !== 1;
const cents = value => {
  if (value == null || value === '' || !Number.isFinite(Number(value))) throw Error('Missing or invalid payment amount');
  return Math.round(Number(value) * 100);
};
const monthKey = date => {
  if (/^\d{4}-\d{2}-\d{2}$/.test(date)) return date.slice(0, 7);
  const parts = Object.fromEntries(monthFormat.formatToParts(new Date(date)).map(p => [p.type, p.value]));
  return parts.year + '-' + parts.month;
};
function interval(value) {
  const s = String(value || '').trim().toLowerCase();
  const aliases = {monthly: 1, quarterly: 3, 'semi-annual': 6, annual: 12, yearly: 12};
  if (aliases[s]) return aliases[s];
  const m = s.match(/^(\d+)\s*(months?|years?)$/);
  return m ? Number(m[1]) * (m[2].startsWith('year') ? 12 : 1) : 0;
}
function projectedDate(anchor, months) {
  const d = new Date(anchor + 'T00:00:00Z');
  const day = d.getUTCDate();
  d.setUTCDate(1);
  d.setUTCMonth(d.getUTCMonth() + months);
  const last = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 0)).getUTCDate();
  d.setUTCDate(Math.min(day, last));
  return d.toISOString().slice(0, 10);
}
async function request(url, headers) {
  const response = await fetch(url, {headers, signal: AbortSignal.timeout(30000)});
  if (!response.ok) throw Error(new URL(url).hostname + ' returned HTTP ' + response.status);
  return {body: await response.json(), next: response.headers.get('link')?.match(/<([^>]+)>; rel="next"/)?.[1]};
}
async function buildCoachingPaymentReport(year = 2027) {
  if (!Number.isInteger(year) || year < 2000 || year > 2100) throw Error('Supply a four-digit report year');
  const {SHOP, SHOPIFY_ADMIN_TOKEN, SEAL_TOKEN, SUPERSAAS_API_KEY} = process.env;
  if (!SHOP || !SHOPIFY_ADMIN_TOKEN || !SEAL_TOKEN || !SUPERSAAS_API_KEY) throw Error('Set SHOP, SHOPIFY_ADMIN_TOKEN, SEAL_TOKEN and SUPERSAAS_API_KEY');
  const host = SHOP.replace(/^https?:\/\//, '').replace(/\/$/, '');
  const asOf = new Date();
  const today = new Intl.DateTimeFormat('en-CA', {timeZone: zone, dateStyle: 'short'}).format(asOf);
  const parts = Object.fromEntries(new Intl.DateTimeFormat('en-US', {timeZone: zone, year: 'numeric', month: '2-digit', day: '2-digit'}).formatToParts(asOf).map(p => [p.type,p.value]));
  const todayKey = [parts.year,parts.month,parts.day].join('-');
  const actual = categories.map(() => Array(12).fill(0));
  const previousActual = categories.map(() => Array(12).fill(0));
  const gauravPrevious = Array(12).fill(0);
  const estimated = Array(12).fill(0);
  const add = (row, date, value, targetYear = year) => {
    const key = monthKey(date);
    if (key.startsWith(targetYear + '-')) row[Number(key.slice(5)) - 1] += value;
  };
  const seal = 'https://app.sealsubscriptions.com/shopify/merchant/api/';
  const sh = {'X-Seal-Token': SEAL_TOKEN};
  const subscriptions = new Map();
  for (let page = 1; ; page++) {
    const {body} = await request(seal + 'subscriptions?page=' + page, sh);
    const batch = body.payload?.subscriptions;
    if (!Array.isArray(batch)) throw Error('Unexpected Seal list response');
    if (!batch.length) break;
    if (batch.every(s => subscriptions.has(String(s.id)))) throw Error('Seal pagination repeated a page');
    for (const s of batch) subscriptions.set(String(s.id), s);
  }
  const active = [...subscriptions.values()].filter(s => String(s.status).toLowerCase() === 'active');
  for (const sub of active) {
    const {body} = await request(seal + 'subscription?id=' + encodeURIComponent(sub.id), sh);
    const detail = body.payload;
    if (!Array.isArray(detail?.items)) throw Error('Missing Seal items for subscription ' + sub.id);
    const items = detail.items.filter(i => recurring(i) && coaching(i));
    if (!items.length) continue;
    const amount = items.reduce((n,i) => n + cents(i.final_price ?? i.price) * Number(i.quantity || 1), 0);
    if (!Array.isArray(detail.billing_attempts)) throw Error('Missing Seal schedule for subscription ' + sub.id);
    const scheduled = detail.billing_attempts.filter(a => a.date && String(a.date).slice(0,10) >= todayKey &&
      !a.order_id && !a.completed_at && !/completed|cancel|skip|fail/i.test(a.status || ''))
      .map(a => String(a.date).slice(0,10)).sort();
    for (const date of scheduled) add(estimated, date, amount);
    const anchor = scheduled.at(-1);
    if (!anchor || anchor >= (year + '-12-31')) continue;
    const months = interval(detail.billing_interval || sub.billing_interval);
    if (!months) throw Error('Unknown billing interval for subscription ' + sub.id);
    for (let n = months; ; n += months) {
      const date = projectedDate(anchor, n);
      if (date > year + '-12-31') break;
      add(estimated, date, amount);
    }
  }
  const headers = {'X-Shopify-Access-Token': SHOPIFY_ADMIN_TOKEN};
  const previousYear = year - 1;
  const start = previousYear + '-01-01T00:00:00-05:00';
  const historical = asOf.getTime() - Date.parse(start) > 60 * 86400000;
  let historicalAccess = true;
  if (historical) {
    const {body} = await request('https://' + host + '/admin/oauth/access_scopes.json', headers);
    historicalAccess = Array.isArray(body.access_scopes) && body.access_scopes.some(scope => scope.handle === 'read_all_orders');
  }
  const seen = new Set();
  // Order-date basis: paid orders only, net of line discounts, before tax.
  const params = new URLSearchParams({status:'any',financial_status:'paid',limit:'250',
    processed_at_min:historicalAccess ? start : year+'-01-01T00:00:00-05:00',processed_at_max:asOf.toISOString(),
    fields:'id,processed_at,cancelled_at,currency,line_items'});
  if (todayKey >= (historicalAccess ? previousYear : year)+'-01-01') {
    let url = 'https://' + host + '/admin/api/2026-10/orders.json?' + params;
    while (url) {
      if (new URL(url).hostname !== host) throw Error('Unexpected Shopify pagination host');
      const {body,next} = await request(url, headers);
      if (!Array.isArray(body.orders)) throw Error('Unexpected Shopify orders response');
      for (const order of body.orders) {
        if (seen.has(order.id) || order.cancelled_at) continue;
        seen.add(order.id);
        for (const item of order.line_items) {
          const group = category(item);
          if (group < 0) continue;
          if (order.currency !== 'USD') throw Error('Non-USD order requires separate reporting');
          const discounts = (item.discount_allocations || []).reduce((n,d) => n+cents(d.amount),0);
          add(actual[group], order.processed_at, cents(item.price)*item.quantity-discounts);
          add(previousActual[group], order.processed_at, cents(item.price)*item.quantity-discounts, previousYear);
          if (group === 1 && /\bgaurav\b/i.test(item.variant_title || '')) {
            add(gauravPrevious, order.processed_at, cents(item.price)*item.quantity-discounts, previousYear);
          }
        }
      }
      url = next;
    }
  }
  const laneEstimated = Array(12).fill(0);
  const paypalLanePaid = Array(12).fill(0);
  const laneServices = new Set([
    'Lane Rental with Machine 30 Mins', 'Lane Rental with Machine 1 Hour',
    'Lane Rental with Machine 2 Hour', 'Lane Rental 30 Mins',
    'Lane Rental 1 Hour', 'Lane Rental 2 Hours'
  ]);
  const laneExclude = /Indoor Tournament|Gaurav Placeholder|Jeff Sottnick|Nick Ventresca|Matt Viereck|BOCC|Philip Bandini|Group Coaching/i;
  const laneAuth = 'Basic ' + Buffer.from('StarSportsUS:' + SUPERSAAS_API_KEY).toString('base64');
  const laneResponse = await request('https://www.supersaas.com/api/range/126967.json?from=' + year + '-01-01&to=' + year + '-12-31&limit=1000', {Authorization: laneAuth});
  const laneEvents = new Set();
  for (const booking of (laneResponse.body.bookings || [])) {
    if (booking.deleted || !laneServices.has(booking.service_name) || /payment received|paid/i.test(booking.status_message || '') || laneExclude.test(booking.full_name || '')) continue;
    const start = String(booking.start || '');
    const hours = (new Date(booking.finish) - new Date(booking.start)) / 3600000;
    const resource = String(booking.field_2_r || '');
    const pmm = /PMM (Cricket|MLK Tournament)/i.test(booking.full_name || '');
    const eventKey = pmm ? [booking.full_name, start, booking.finish].join('|') : '';
    if (eventKey && laneEvents.has(eventKey)) continue;
    if (eventKey) laneEvents.add(eventKey);
    let amount;
    if (pmm) amount = hours * 4 * 3500;
    else if (booking.service_name === 'Lane Rental 30 Mins') amount = 2500;
    else if (booking.service_name === 'Lane Rental 1 Hour') amount = 4000;
    else if (booking.service_name === 'Lane Rental 2 Hours') amount = 8000;
    else if (booking.service_name === 'Lane Rental with Machine 30 Mins') amount = /cricket/i.test(resource) ? 3500 : 3000;
    else if (booking.service_name === 'Lane Rental with Machine 1 Hour') amount = /cricket/i.test(resource) ? 6000 : 5000;
    else amount = hours * 6000;
    add(laneEstimated, start, amount);
  }
  // PayPal revenue is recognized by PayPal payment date. It is included in
  // both Actual and Estimated for that payment month, even when the booking
  // itself is scheduled for a later month.
  const paypalMode = String(process.env.PAYPAL_MODE || 'live').toLowerCase();
  const paypalBase = paypalMode === 'sandbox' ? 'https://api-m.sandbox.paypal.com' : 'https://api-m.paypal.com';
  const paypalId = process.env.PAYPAL_CLIENT_ID;
  const paypalSecret = process.env.PAYPAL_CLIENT_SECRET;
  if (paypalId && paypalSecret) {
    const basic = Buffer.from(paypalId + ':' + paypalSecret).toString('base64');
    // PayPal token endpoint requires form data rather than JSON.
    const tokenRaw = await fetch(paypalBase + '/v1/oauth2/token', {
      method: 'POST',
      headers: {Authorization: 'Basic ' + basic, Accept: 'application/json', 'Accept-Language': 'en_US', 'Content-Type': 'application/x-www-form-urlencoded'},
      body: 'grant_type=client_credentials',
      signal: AbortSignal.timeout(30000)
    });
    if (!tokenRaw.ok) throw Error('PayPal authentication failed');
    const token = await tokenRaw.json();
    const end = asOf.toISOString();
    const startDate = previousYear + '-01-01T00:00:00-05:00';
    const paypalUrl = paypalBase + '/v1/reporting/transactions?start_date=' +
      encodeURIComponent(new Date(startDate).toISOString()) + '&end_date=' + encodeURIComponent(end) + '&page_size=100';
    const paypalResponse = await request(paypalUrl, {Authorization: 'Bearer ' + token.access_token, Accept: 'application/json'});
    for (const tx of (paypalResponse.body.transaction_details || [])) {
      const info = tx.transaction_info || {};
      if (String(info.transaction_status || '').toUpperCase() !== 'S') continue;
      const amount = Number(info.transaction_amount?.value);
      if (!Number.isFinite(amount) || amount <= 0) continue;
      const subject = [info.transaction_subject, info.invoice_id, info.paypal_reference_id].filter(Boolean).join(' ');
      if (!/lane|cage|pitch|bowling|cricket|machine|reservation/i.test(subject)) continue;
      const paidAt = info.transaction_initiation_date || info.transaction_updated_date;
      add(actual[2], paidAt, cents(amount));
      add(previousActual[2], paidAt, cents(amount), previousYear);
      add(paypalLanePaid, paidAt, cents(amount));
    }
  }
  const labels = 'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split(' ').map(m => m+'-'+String(year).slice(2));
  // Booked hours by weekday, Sunday first. Shared slots are billed once.
  const imranHours = [0, 1, 1, 1, 1.5, 3, 0];
  const privateEstimate = gauravPrevious.map((amount, month) => {
    const days = new Date(Date.UTC(year, month + 1, 0)).getUTCDate();
    for (let day = 1; day <= days; day++) {
      amount += imranHours[new Date(Date.UTC(year, month, day)).getUTCDay()] * 10000;
    }
    return amount;
  });
  const total = row => row.reduce((a,b)=>a+b,0);
  const row = (name, values) => [name,...values,total(values)].map((v,i) => i ? (v/100).toFixed(2) : v).join(',');
  const csv = [
    ['Month',...labels,'Total'].join(','),
    ...categories.flatMap((name, group) => {
      const previousLabel = name + ' — ' + previousYear + ' Actual';
      return [
        ...(group === 0 ? [row(name + ' — Estimated', estimated.map((v,i) => v + actual[group][i]))] : []),
        ...(group === 1 ? [historicalAccess ? row(name + ' — Estimated', privateEstimate)
          : [name + ' — Estimated', ...Array(13).fill('N/A')].join(',')] : []),
        row(name + ' — Actual', actual[group]),
        historicalAccess ? row(previousLabel, previousActual[group])
          : [previousLabel, ...Array(13).fill('N/A')].join(',')
      ];
    }),
    row('Lane Rental — Estimated', laneEstimated.map((v, i) => v + paypalLanePaid[i]))
  ].join('\n') + '\n';
  return { csv, asOf: today };
}
module.exports = { buildCoachingPaymentReport };
if (require.main === module) {
  buildCoachingPaymentReport(Number(process.argv[2] || 2027))
    .then(({ csv, asOf }) => { console.error('As of ' + asOf + ' Eastern. USD.'); process.stdout.write(csv); })
    .catch(error => { console.error(error.message); process.exitCode = 1; });
}
