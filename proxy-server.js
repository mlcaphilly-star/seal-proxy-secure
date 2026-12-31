// proxy-server.js
require('dotenv').config();
const express = require('express');
const fetch = require('node-fetch');
const cors = require('cors');
const helmet = require('helmet');
const { Pool } = require('pg');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const app = express();
const PORT = process.env.PORT || 3000;
const SEAL_TOKEN = process.env.SEAL_TOKEN;
const ALLOWED_ORIGIN = process.env.ALLOWED_ORIGIN;
const COACHING_ENROLLMENT_GUIDE_PATH = path.join(__dirname, 'assets', 'coaching-enrollment-user-guide-v2.pdf');

const isActiveSubscription = (subscription = {}) =>
  (subscription.status || '').toUpperCase() === 'ACTIVE';

const requireAdminKey = (req, res) => {
  const adminKey = req.query.key || req.body?.key;
  if (!process.env.ADMIN_REPORT_KEY || adminKey !== process.env.ADMIN_REPORT_KEY) {
    res.status(403).json({ success: false, error: 'Unauthorized' });
    return false;
  }

  return true;
};

const getDateStringInTimeZone = (date, timeZone = 'America/New_York') => {
  const parts = new Intl.DateTimeFormat('en-US', {
    timeZone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit'
  }).formatToParts(date);

  const values = Object.fromEntries(parts.map(part => [part.type, part.value]));
  return `${values.year}-${values.month}-${values.day}`;
};

const normalizeProductName = (value = '') =>
  String(value).trim().toLowerCase().replace(/[^a-z0-9]+/g, ' ');

const isWomensCricketProduct = (value = '') => {
  const normalized = normalizeProductName(value);
  return normalized.includes('women') && normalized.includes('cricket');
};

const normalizeSearchText = (value = '') =>
  String(value).trim().toLowerCase().replace(/\s+/g, ' ');

const findSubscriptionItemByProduct = (subscription, normalizedProductName) =>
  (subscription.items || []).find(item =>
    normalizeProductName(item.title || '') === normalizedProductName
  ) || null;

const normalizePropertyKey = (value = '') =>
  String(value).replace(/^_+|:+$/g, '').trim().toLowerCase().replace(/[^a-z0-9]+/g, ' ');

const normalizeItemProperties = (properties = []) => {
  let source = properties;

  if (typeof source === 'string') {
    try {
      source = JSON.parse(source);
    } catch (_) {
      return [];
    }
  }

  if (Array.isArray(source)) return source;
  if (source && typeof source === 'object') {
    return Object.entries(source).map(([key, value]) => ({ key, value }));
  }

  return [];
};

const getItemProperties = (item = {}) => [
  ...normalizeItemProperties(item.properties),
  ...normalizeItemProperties(item.product_properties)
];

const getItemProperty = (properties = [], key) => {
  const searchKey = normalizePropertyKey(key);

  for (const property of normalizeItemProperties(properties)) {
    const normalized = normalizePropertyKey(property?.key ?? property?.name ?? property?.label);
    if (normalized === searchKey) return property?.value ?? property?.value_text ?? '';
  }

  return '';
};

const getFirstItemProperty = (properties = [], keys = []) => {
  for (const key of keys) {
    const value = getItemProperty(properties, key);
    if (String(value).trim()) return value;
  }
  return '';
};

const escapeCsv = (value = '') =>
  `"${String(value ?? '').replace(/"/g, '""')}"`;

const addDaysToDateString = (dateValue, days) => {
  const date = new Date(dateValue);
  date.setDate(date.getDate() + Number(days));
  return getDateStringInTimeZone(date, 'UTC');
};

const daysBetweenInclusive = (fromDate, toDate) => {
  const from = new Date(`${fromDate}T00:00:00Z`);
  const to = new Date(`${toDate}T00:00:00Z`);
  return Math.floor((to - from) / (1000 * 60 * 60 * 24)) + 1;
};

const getDateRange = (fromDate, toDate) => {
  const dates = [];
  const current = new Date(`${fromDate}T00:00:00Z`);
  const end = new Date(`${toDate}T00:00:00Z`);

  while (current <= end) {
    dates.push(current.toISOString().slice(0, 10));
    current.setUTCDate(current.getUTCDate() + 1);
  }

  return dates;
};

const getHolidayCalculation = (fromDate, toDate, holidays = []) => {
  const vacationDates = new Set(getDateRange(fromDate, toDate));
  const overlappingHolidays = holidays
    .map(holiday => {
      const holidayDates = getDateRange(holiday.from_date, holiday.to_date)
        .filter(date => vacationDates.has(date));

      return holidayDates.length
        ? { ...holiday, overlapping_days: holidayDates.length, dates: holidayDates }
        : null;
    })
    .filter(Boolean);

  const holidayDates = new Set(
    overlappingHolidays.flatMap(holiday => holiday.dates)
  );

  return {
    calendar_days: vacationDates.size,
    holiday_days: holidayDates.size,
    shift_days: vacationDates.size - holidayDates.size,
    holidays: overlappingHolidays.map(holiday => ({
      id: holiday.id,
      name: holiday.name,
      from_date: holiday.from_date,
      to_date: holiday.to_date,
      overlapping_days: holiday.overlapping_days
    }))
  };
};

const previousDateString = (dateValue) => addDaysToDateString(dateValue, -1);

const parseBoolean = (value) =>
  value === true || value === 'true' || value === '1' || value === 1 || value === 'on';

const dayNames = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'];

const getNextDatesForDay = (dayName, count = 6) => {
  const targetIndex = dayNames.findIndex(day => day.toLowerCase() === String(dayName || '').toLowerCase());
  if (targetIndex < 0) return [];

  const dates = [];
  const cursor = new Date();
  cursor.setHours(0, 0, 0, 0);

  while (dates.length < count) {
    if (cursor.getDay() === targetIndex) {
      dates.push(getDateStringInTimeZone(cursor, 'UTC'));
    }
    cursor.setDate(cursor.getDate() + 1);
  }

  return dates;
};

if (!SEAL_TOKEN || !ALLOWED_ORIGIN) {
  console.error('ERROR: SEAL_TOKEN and ALLOWED_ORIGIN must be set in .env file');
  process.exit(1);
}

// Create Postgres pool (use DATABASE_URL if provided)

const pool = new Pool({
  connectionString: process.env.DATABASE_URL || 'postgresql://apps:pI9skLOqhlZsVTCpUae0E4YnvgzhG7o8@dpg-d3k8q9l6ubrc73dp5afg-a.oregon-postgres.render.com/vacation_db_gdge',
  connectionTimeoutMillis: 15000,
  ssl: {
    rejectUnauthorized: false  // Required for Render Postgres
  }
});


// Test connection
pool.connect()
  .then(client => {
    client.release();
    console.log('Connected to Postgres');
  })
  .catch(err => {
    console.error('Postgres connection error', err);
  });

app.use(helmet());
app.use(cors({ origin: ALLOWED_ORIGIN }));

const handleShopifyOrderWebhook = async (req, res) => {
  try {
    if (!isValidShopifyWebhook(req)) {
      return res.status(401).json({ success: false, error: 'Invalid webhook signature' });
    }

    const order = JSON.parse(req.body.toString('utf8'));
    const waiverResult = await finalizeCoachingWaiversForPaidOrder(order);
    const trialResult = await finalizeTrialSessionsForPaidOrder(order);
    return res.json({ success: true, waivers: waiverResult, trials: trialResult });
  } catch (err) {
    console.error('Error processing Shopify order paid webhook:', err);
    return res.status(500).json({ success: false, error: 'Webhook processing failed' });
  }
};

app.post('/shopify/order-paid', express.raw({ type: 'application/json' }), handleShopifyOrderWebhook);
app.post('/shopify/order-created', express.raw({ type: 'application/json' }), handleShopifyOrderWebhook);
app.use(express.json({ limit: '8mb' }));
app.use(express.urlencoded({ extended: true }));

const createTimesheetTablesSQL = `
CREATE TABLE IF NOT EXISTS coach_timesheet_activities (
  id SERIAL PRIMARY KEY, name TEXT NOT NULL UNIQUE, is_active BOOLEAN NOT NULL DEFAULT true,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS coach_timesheet_headers (
  timesheet_id BIGSERIAL PRIMARY KEY, coach_id TEXT, coach_name TEXT NOT NULL,
  period_month DATE NOT NULL, status TEXT NOT NULL DEFAULT 'draft',
  submitted_by TEXT, submitted_at TIMESTAMPTZ, approved_by TEXT, approved_at TIMESTAMPTZ,
  rejected_by TEXT, rejected_at TIMESTAMPTZ, rejection_comments TEXT,
  created_by TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_by TEXT, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (coach_name, period_month)
);
CREATE TABLE IF NOT EXISTS coach_timesheet_details (
  detail_id BIGSERIAL PRIMARY KEY, timesheet_id BIGINT NOT NULL REFERENCES coach_timesheet_headers(timesheet_id) ON DELETE CASCADE,
  entry_date DATE NOT NULL, day TEXT, activities TEXT NOT NULL, notes TEXT,
  created_by TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_by TEXT, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (timesheet_id, entry_date)
);
CREATE TABLE IF NOT EXISTS coach_timesheet_entries (
  id SERIAL PRIMARY KEY, coach_name TEXT NOT NULL, period_month DATE NOT NULL,
  entry_date DATE NOT NULL, activity TEXT NOT NULL, notes TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  status TEXT NOT NULL DEFAULT 'draft', submitted_at TIMESTAMPTZ, rejected_at TIMESTAMPTZ, rejection_comments TEXT,
  UNIQUE (coach_name, period_month, entry_date)
);
CREATE TABLE IF NOT EXISTS coach_timesheet_summaries (
  id SERIAL PRIMARY KEY, coach_name TEXT NOT NULL, period_month DATE NOT NULL,
  working_days INT NOT NULL DEFAULT 0, hours NUMERIC(12,6) NOT NULL DEFAULT 0,
  hours_per_day NUMERIC(12,9) NOT NULL DEFAULT 6.666538462,
  unpaid_days INT NOT NULL DEFAULT 0, unpaid_hours NUMERIC(12,6) NOT NULL DEFAULT 0,
  net_hours NUMERIC(12,6) NOT NULL DEFAULT 0, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), UNIQUE (coach_name, period_month)
);`;
pool.query(createTimesheetTablesSQL)
  .then(async () => {
    await pool.query(`INSERT INTO coach_timesheet_headers (coach_name, period_month, status, submitted_at, rejected_at, rejection_comments, created_by, updated_by)
      SELECT coach_name, period_month, COALESCE(MAX(status), 'draft'), MAX(submitted_at), MAX(rejected_at), MAX(rejection_comments), 'migration', 'migration'
      FROM coach_timesheet_entries GROUP BY coach_name, period_month ON CONFLICT (coach_name, period_month) DO NOTHING`);
    await pool.query(`INSERT INTO coach_timesheet_details (timesheet_id, entry_date, day, activities, notes, created_by, updated_by)
      SELECT h.timesheet_id, e.entry_date, TRIM(TO_CHAR(e.entry_date, 'Day')), e.activity, e.notes, 'migration', 'migration'
      FROM coach_timesheet_entries e JOIN coach_timesheet_headers h ON h.coach_name=e.coach_name AND h.period_month=e.period_month
      ON CONFLICT (timesheet_id, entry_date) DO NOTHING`);
    await pool.query(`INSERT INTO coach_timesheet_activities (name) VALUES
      ('Group Coaching'), ('One-on-One Coaching'), ('Coaching Plan Preparation'),
      ('Plan Distribution & Monitoring'), ('Assistant Coach Scheduling'), ('Organizing Practice Matches'),
      ('Team Structure & Role Assignment'), ('National Tournament Coordination'), ('Travel for Competitions'),
      ('Participant Progress Reports'), ('Goal Setting'), ('Progress Feedback'), ('Paid Time Off'),
      ('Unpaid Personal Time Off') ON CONFLICT (name) DO NOTHING`);
    console.log('coach timesheet tables ready');
  })
  .catch(err => console.error('Error creating coach timesheet tables:', err));
pool.query("ALTER TABLE coach_timesheet_entries ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'draft', ADD COLUMN IF NOT EXISTS submitted_at TIMESTAMPTZ, ADD COLUMN IF NOT EXISTS rejected_at TIMESTAMPTZ, ADD COLUMN IF NOT EXISTS rejection_comments TEXT")
  .catch(err => console.error('Error adding timesheet status columns:', err));

// Initialize DB table if not exists (keeps schema similar to your SQLite original)
const createTableSQL = `
CREATE TABLE IF NOT EXISTS vacation_requests (
  id SERIAL PRIMARY KEY,
  customer_id TEXT NOT NULL,
  child_name TEXT NOT NULL,
  from_date DATE NOT NULL,
  to_date DATE NOT NULL,
  shift_days INT NOT NULL,
  reason TEXT,
  product_title TEXT,
  subscription_id TEXT NOT NULL,
  billing_attempt_id TEXT
);
`;
pool.query(createTableSQL)
  .then(() => console.log('vacation_requests table ready'))
  .catch(err => console.error('Error creating vacation_requests table:', err));

pool.query('ALTER TABLE vacation_requests ADD COLUMN IF NOT EXISTS product_title TEXT')
  .then(() => console.log('vacation_requests product_title column ready'))
  .catch(err => console.error('Error creating vacation_requests product_title column:', err));

const createBulkCreditTableSQL = `
CREATE TABLE IF NOT EXISTS bulk_credit_requests (
  id SERIAL PRIMARY KEY,
  product_title TEXT NOT NULL,
  from_date DATE,
  to_date DATE,
  credit_days INT NOT NULL,
  dry_run BOOLEAN NOT NULL DEFAULT true,
  matched_count INT NOT NULL DEFAULT 0,
  updated_count INT NOT NULL DEFAULT 0,
  failed_count INT NOT NULL DEFAULT 0,
  results JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`;
pool.query(createBulkCreditTableSQL)
  .then(() => console.log('bulk_credit_requests table ready'))
  .catch(err => console.error('Error creating bulk_credit_requests table:', err));

const createHolidaysTableSQL = `
CREATE TABLE IF NOT EXISTS holidays (
  id SERIAL PRIMARY KEY,
  name TEXT NOT NULL,
  from_date DATE NOT NULL,
  to_date DATE NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT holidays_valid_dates CHECK (to_date >= from_date)
);
`;
pool.query(createHolidaysTableSQL)
  .then(() => console.log('holidays table ready'))
  .catch(err => console.error('Error creating holidays table:', err));

pool.query(`
  ALTER TABLE vacation_requests
    ADD COLUMN IF NOT EXISTS number_of_days INT,
    ADD COLUMN IF NOT EXISTS calendar_days INT,
    ADD COLUMN IF NOT EXISTS holiday_days INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS holiday_details JSONB
`)
  .then(() => console.log('vacation calculation columns ready'))
  .catch(err => console.error('Error adding vacation calculation columns:', err));

const createLocationsTableSQL = `
CREATE TABLE IF NOT EXISTS locations (
  location_id SERIAL PRIMARY KEY,
  location_name TEXT NOT NULL,
  address_1 TEXT NOT NULL,
  address_2 TEXT,
  city TEXT NOT NULL,
  state TEXT NOT NULL,
  zip TEXT NOT NULL,
  country TEXT NOT NULL
);
`;
pool.query(createLocationsTableSQL)
  .then(() => console.log('locations table ready'))
  .catch(err => console.error('Error creating locations table:', err));

const createBatchesTableSQL = `
CREATE TABLE IF NOT EXISTS batches (
  batch_id SERIAL PRIMARY KEY,
  location_id INT,
  batch_name TEXT NOT NULL,
  day TEXT NOT NULL,
  time TEXT NOT NULL,
  end_time TEXT,
  comments TEXT
);
`;
pool.query(createBatchesTableSQL)
  .then(() => console.log('batches table ready'))
  .catch(err => console.error('Error creating batches table:', err));

pool.query('ALTER TABLE batches ADD COLUMN IF NOT EXISTS end_time TEXT')
  .then(() => console.log('batches end_time column ready'))
  .catch(err => console.error('Error creating batches end_time column:', err));

pool.query('ALTER TABLE batches ADD COLUMN IF NOT EXISTS location_id INT')
  .then(() => console.log('batches location_id column ready'))
  .catch(err => console.error('Error creating batches location_id column:', err));

pool.query('ALTER TABLE locations ADD COLUMN IF NOT EXISTS is_indoor BOOLEAN NOT NULL DEFAULT false')
  .then(() => console.log('locations is_indoor column ready'))
  .catch(err => console.error('Error creating locations is_indoor column:', err));

pool.query('ALTER TABLE batches ADD COLUMN IF NOT EXISTS is_trial_batch BOOLEAN NOT NULL DEFAULT false')
  .then(() => console.log('batches is_trial_batch column ready'))
  .catch(err => console.error('Error creating batches is_trial_batch column:', err));

pool.query(`
  DO $$
  BEGIN
    IF NOT EXISTS (
      SELECT 1
      FROM pg_constraint
      WHERE conname = 'batches_location_id_fkey'
    ) THEN
      ALTER TABLE batches
      ADD CONSTRAINT batches_location_id_fkey
      FOREIGN KEY (location_id) REFERENCES locations(location_id);
    END IF;
  END $$;
`)
  .then(() => console.log('batches location foreign key ready'))
  .catch(err => console.error('Error creating batches location foreign key:', err));

const createBatchAssignmentTableSQL = `
CREATE TABLE IF NOT EXISTS batch_assignment (
  id SERIAL PRIMARY KEY,
  batch_id INT NOT NULL REFERENCES batches(batch_id),
  subscription_id TEXT NOT NULL,
  from_date DATE NOT NULL,
  to_date DATE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`;
pool.query(createBatchAssignmentTableSQL)
  .then(() => console.log('batch_assignment table ready'))
  .catch(err => console.error('Error creating batch_assignment table:', err));

pool.query('CREATE INDEX IF NOT EXISTS idx_batch_assignment_subscription_dates ON batch_assignment(subscription_id, from_date, to_date)')
  .then(() => console.log('batch_assignment subscription/date index ready'))
  .catch(err => console.error('Error creating batch_assignment subscription/date index:', err));

pool.query('CREATE INDEX IF NOT EXISTS idx_batch_assignment_batch_id ON batch_assignment(batch_id)')
  .then(() => console.log('batch_assignment batch_id index ready'))
  .catch(err => console.error('Error creating batch_assignment batch_id index:', err));

const createCoachingWaiversTableSQL = `
CREATE TABLE IF NOT EXISTS coaching_waivers (
  waiver_id TEXT PRIMARY KEY,
  subscription_id TEXT,
  order_id TEXT,
  order_name TEXT,
  customer_email TEXT NOT NULL,
  parent_first_name TEXT NOT NULL,
  parent_last_name TEXT NOT NULL,
  participant_name TEXT,
  emergency_contact_name TEXT NOT NULL,
  emergency_contact_phone TEXT NOT NULL,
  client_ip TEXT,
  status TEXT NOT NULL DEFAULT 'pending_checkout',
  waiver_payload JSONB NOT NULL,
  pdf BYTEA NOT NULL,
  submitted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  emailed_at TIMESTAMPTZ,
  paid_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`;
pool.query(createCoachingWaiversTableSQL)
  .then(() => console.log('coaching_waivers table ready'))
  .catch(err => console.error('Error creating coaching_waivers table:', err));

pool.query('CREATE INDEX IF NOT EXISTS idx_coaching_waivers_subscription_id ON coaching_waivers(subscription_id)')
  .then(() => console.log('coaching_waivers subscription index ready'))
  .catch(err => console.error('Error creating coaching_waivers subscription index:', err));

pool.query('CREATE INDEX IF NOT EXISTS idx_coaching_waivers_email_status ON coaching_waivers(customer_email, status)')
  .then(() => console.log('coaching_waivers email/status index ready'))
  .catch(err => console.error('Error creating coaching_waivers email/status index:', err));

const createWaiverFormsTableSQL = `
CREATE TABLE IF NOT EXISTS waiver_forms (
  form_id TEXT PRIMARY KEY,
  title TEXT NOT NULL,
  waiver_text TEXT NOT NULL,
  is_active_standalone BOOLEAN NOT NULL DEFAULT false,
  is_active_registration BOOLEAN NOT NULL DEFAULT false,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`;
pool.query(createWaiverFormsTableSQL)
  .then(() => console.log('waiver_forms table ready'))
  .catch(err => console.error('Error creating waiver_forms table:', err));

pool.query('ALTER TABLE waiver_forms ADD COLUMN IF NOT EXISTS is_active_registration BOOLEAN NOT NULL DEFAULT false')
  .then(() => console.log('waiver_forms active registration column ready'))
  .catch(err => console.error('Error creating waiver_forms active registration column:', err));

pool.query('CREATE INDEX IF NOT EXISTS idx_waiver_forms_active_standalone ON waiver_forms(is_active_standalone, updated_at)')
  .then(() => console.log('waiver_forms active standalone index ready'))
  .catch(err => console.error('Error creating waiver_forms active standalone index:', err));

pool.query('CREATE INDEX IF NOT EXISTS idx_waiver_forms_active_registration ON waiver_forms(is_active_registration, updated_at)')
  .then(() => console.log('waiver_forms active registration index ready'))
  .catch(err => console.error('Error creating waiver_forms active registration index:', err));

const createCoachingTermsFormsTableSQL = `
CREATE TABLE IF NOT EXISTS coaching_terms_forms (
  form_id TEXT PRIMARY KEY,
  title TEXT NOT NULL,
  terms_text TEXT NOT NULL,
  is_active_registration BOOLEAN NOT NULL DEFAULT false,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`;
pool.query(createCoachingTermsFormsTableSQL)
  .then(() => console.log('coaching_terms_forms table ready'))
  .catch(err => console.error('Error creating coaching_terms_forms table:', err));

pool.query('CREATE INDEX IF NOT EXISTS idx_coaching_terms_forms_active ON coaching_terms_forms(is_active_registration, updated_at)')
  .then(() => console.log('coaching terms active index ready'))
  .catch(err => console.error('Error creating coaching terms active index:', err));

const createTrialSessionsTableSQL = `
CREATE TABLE IF NOT EXISTS trial_sessions (
  trial_session_id TEXT PRIMARY KEY,
  status TEXT NOT NULL DEFAULT 'pending_checkout',
  converted_to_coaching BOOLEAN NOT NULL DEFAULT false,
  order_id TEXT,
  order_name TEXT,
  customer_email TEXT NOT NULL,
  parent_first_name TEXT NOT NULL,
  parent_last_name TEXT NOT NULL,
  parent_mobile TEXT NOT NULL,
  referred_by TEXT,
  participant_first_name TEXT NOT NULL,
  participant_last_name TEXT NOT NULL,
  participant_dob DATE NOT NULL,
  location_id INT REFERENCES locations(location_id),
  batch_id INT REFERENCES batches(batch_id),
  trial_date DATE NOT NULL,
  trial_time TEXT,
  trial_end_time TEXT,
  recommended_batch_ids INT[],
  recommended_program_level TEXT,
  coach_notes TEXT,
  coach_form_token TEXT,
  customer_email_sent_at TIMESTAMPTZ,
  coach_email_sent_at TIMESTAMPTZ,
  coach_recommendations_submitted_at TIMESTAMPTZ,
  parent_batch_offer_email_sent_at TIMESTAMPTZ,
  paid_at TIMESTAMPTZ,
  converted_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`;
pool.query(createTrialSessionsTableSQL)
  .then(() => console.log('trial_sessions table ready'))
  .catch(err => console.error('Error creating trial_sessions table:', err));

pool.query('ALTER TABLE trial_sessions ADD COLUMN IF NOT EXISTS coach_form_token TEXT')
  .then(() => console.log('trial_sessions coach_form_token column ready'))
  .catch(err => console.error('Error creating trial_sessions coach_form_token column:', err));

pool.query('ALTER TABLE trial_sessions ADD COLUMN IF NOT EXISTS recommended_program_level TEXT')
  .then(() => console.log('trial_sessions recommended_program_level column ready'))
  .catch(err => console.error('Error creating trial_sessions recommended_program_level column:', err));

pool.query('ALTER TABLE trial_sessions ADD COLUMN IF NOT EXISTS coach_recommendations_submitted_at TIMESTAMPTZ')
  .then(() => console.log('trial_sessions coach_recommendations_submitted_at column ready'))
  .catch(err => console.error('Error creating trial_sessions coach_recommendations_submitted_at column:', err));

pool.query('ALTER TABLE trial_sessions ADD COLUMN IF NOT EXISTS parent_batch_offer_email_sent_at TIMESTAMPTZ')
  .then(() => console.log('trial_sessions parent_batch_offer_email_sent_at column ready'))
  .catch(err => console.error('Error creating trial_sessions parent_batch_offer_email_sent_at column:', err));

pool.query('CREATE INDEX IF NOT EXISTS idx_trial_sessions_email_status ON trial_sessions(customer_email, status, converted_to_coaching)')
  .then(() => console.log('trial_sessions email/status index ready'))
  .catch(err => console.error('Error creating trial_sessions email/status index:', err));

pool.query('CREATE INDEX IF NOT EXISTS idx_trial_sessions_batch_date ON trial_sessions(batch_id, trial_date)')
  .then(() => console.log('trial_sessions batch/date index ready'))
  .catch(err => console.error('Error creating trial_sessions batch/date index:', err));

pool.query('CREATE INDEX IF NOT EXISTS idx_trial_sessions_coach_form_token ON trial_sessions(coach_form_token)')
  .then(() => console.log('trial_sessions coach form token index ready'))
  .catch(err => console.error('Error creating trial_sessions coach form token index:', err));

// Root
app.get('/', (req, res) => {
  res.send('Seal Proxy Secure Server is running! ✅');
});

app.get('/coaching-enrollment-user-guide.pdf', (req, res) => {
  if (!fs.existsSync(COACHING_ENROLLMENT_GUIDE_PATH)) {
    return res.status(404).send('Coaching enrollment guide not found.');
  }

  res.setHeader('Content-Type', 'application/pdf');
  res.setHeader(
    'Content-Disposition',
    `${req.query.download === '1' ? 'attachment' : 'inline'}; filename="coaching-enrollment-user-guide.pdf"`
  );
  return res.sendFile(COACHING_ENROLLMENT_GUIDE_PATH);
});

app.get('/coaching-enrollment-user-guide/download', (req, res) => {
  if (!fs.existsSync(COACHING_ENROLLMENT_GUIDE_PATH)) {
    return res.status(404).send('Coaching enrollment guide not found.');
  }

  return res.download(COACHING_ENROLLMENT_GUIDE_PATH, 'coaching-enrollment-user-guide.pdf');
});

// -------------------- Seal Subscriptions (by email) --------------------
app.get('/seal-subscriptions', async (req, res) => {
  const email = req.query.email;
  if (!email) return res.status(400).json({ error: "Missing 'email' query parameter" });

  try {
    const apiRes = await fetch(`https://app.sealsubscriptions.com/shopify/merchant/api/subscriptions?query=${encodeURIComponent(email)}`, {
      headers: { 'X-Seal-Token': SEAL_TOKEN, 'Content-Type': 'application/json' },
    });

    if (!apiRes.ok) {
      const errorText = await apiRes.text();
      return res.status(apiRes.status).json({ error: `Seal API error: ${apiRes.status} - ${errorText}` });
    }

    const data = await apiRes.json();
    // 2026-04-25: Keep legacy subscription lookup active-only for vacation dropdown compatibility.
    const activeSubscriptions = (data.payload?.subscriptions || []).filter(isActiveSubscription);
    // keep response shape same as your old code
    res.json({ success: true, payload: { subscriptions: activeSubscriptions } });
  } catch (err) {
    console.error('Error in /seal-subscriptions:', err);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// -------------------- Seal Subscription detail --------------------
app.get('/seal-subscription', async (req, res) => {
  const subscriptionId = req.query.id;
  if (!subscriptionId) return res.status(400).json({ error: "Missing 'id' query parameter" });

  try {
    const apiRes = await fetch(`https://app.sealsubscriptions.com/shopify/merchant/api/subscription?id=${encodeURIComponent(subscriptionId)}`, {
      headers: { 'X-Seal-Token': SEAL_TOKEN, 'Content-Type': 'application/json' },
    });

    if (!apiRes.ok) {
      const errText = await apiRes.text();
      return res.status(apiRes.status).json({ error: `Seal API error: ${apiRes.status} - ${errText}` });
    }

    const data = await apiRes.json();
    // wrap in success/payload to keep front-end expectations consistent
    return res.json({ success: true, payload: data.payload || {} });
  } catch (err) {
    console.error('Error in /seal-subscription:', err);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// -------------------- Reschedule billing attempt (proxy to Seal) --------------------
app.put('/reschedule-billing-attempt', async (req, res) => {
  const { billing_attempt_id, subscription_id, date, time, timezone } = req.body;

  if (!billing_attempt_id || !subscription_id || !date || !time || !timezone) {
    return res.status(400).json({ error: "Missing required fields" });
  }

  try {
    const sealRes = await fetch('https://app.sealsubscriptions.com/shopify/merchant/api/subscription-billing-attempt', {
      method: 'PUT',
      headers: { 'X-Seal-Token': SEAL_TOKEN, 'Content-Type': 'application/json' },
      body: JSON.stringify({
        id: billing_attempt_id,
        subscription_id,
        date,
        time,
        timezone,
        action: "reschedule",
        reset_schedule: "true"
      })
    });

    const result = await sealRes.json();
    if (!sealRes.ok) {
      return res.status(sealRes.status).json({ error: result.error || 'Failed to reschedule' });
    }

    return res.json({ success: true, result });
  } catch (err) {
    console.error('Error rescheduling billing:', err);
    res.status(500).json({ error: 'Internal server error' });
  }
});

async function fetchActiveSealSubscriptions() {
  let page = 1;
  let hasMore = true;
  const subscriptions = [];

  while (hasMore) {
    const apiRes = await fetch(
      `https://app.sealsubscriptions.com/shopify/merchant/api/subscriptions?page=${page}`,
      {
        headers: {
          'X-Seal-Token': SEAL_TOKEN,
          'Content-Type': 'application/json'
        }
      }
    );

    if (!apiRes.ok) {
      const errText = await apiRes.text();
      throw new Error(`Seal subscriptions fetch failed: ${errText}`);
    }

    const data = await apiRes.json();
    const batch = data.payload?.subscriptions || [];
    subscriptions.push(...batch.filter(isActiveSubscription));

    hasMore = batch.length >= 50;
    page++;
  }

  return subscriptions;
}

async function fetchSealSubscriptionDetail(subscriptionId) {
  const detailRes = await fetch(
    `https://app.sealsubscriptions.com/shopify/merchant/api/subscription?id=${encodeURIComponent(subscriptionId)}`,
    {
      headers: {
        'X-Seal-Token': SEAL_TOKEN,
        'Content-Type': 'application/json'
      }
    }
  );

  if (!detailRes.ok) {
    const errText = await detailRes.text();
    throw new Error(`Seal subscription detail fetch failed for ${subscriptionId}: ${errText}`);
  }

  const detailData = await detailRes.json();
  return detailData.payload || {};
}

function getNextUnpaidBillingAttempt(billingAttempts = []) {
  const now = new Date();

  return billingAttempts
    .filter(attempt => {
      const status = (attempt.status || '').toLowerCase();
      return attempt.date && status !== 'completed' && new Date(attempt.date) >= now;
    })
    .sort((a, b) => new Date(a.date) - new Date(b.date))[0] || null;
}

function participantFromSubscriptionDetail(sub, detail) {
  const item = detail.items?.[0];
  if (!item) return null;

  const props = item.properties || [];
  const childFullName = `${getItemProperty(props, 'Child First Name')} ${getItemProperty(props, 'Child Last Name')}`.trim();
  const participantName = getItemProperty(props, 'Participant Name') || childFullName;

  return {
    subscription_id: String(sub.id),
    product_title: item.title || '',
    participant_name: participantName,
    parent_name: `${getItemProperty(props, 'Parent First Name')} ${getItemProperty(props, 'Parent Last Name')}`.trim(),
    parent_first_name: getItemProperty(props, 'Parent First Name'),
    parent_last_name: getItemProperty(props, 'Parent Last Name'),
    child_first_name: getItemProperty(props, 'Child First Name'),
    child_last_name: getItemProperty(props, 'Child Last Name'),
    dob: getItemProperty(props, 'Child DOB'),
    cricclub_id: getItemProperty(props, 'Child CricClub ID'),
    program_level: getItemProperty(props, 'Program Level'),
    parent_email: getItemProperty(props, 'Parent Email') || detail.email || '',
    parent_mobile: getItemProperty(props, 'Parent Mobile')
  };
}

async function getShopifyOrderNames(orderIds = []) {
  const shop = String(process.env.SHOP || '').trim().replace(/^https?:\/\//, '').replace(/\/$/, '');
  const token = String(process.env.SHOPIFY_ADMIN_TOKEN || '').trim();
  const uniqueIds = [...new Set(orderIds.map(id => String(id || '').trim()).filter(Boolean))];
  const names = new Map();

  if (!shop || !token || uniqueIds.length === 0) return names;

  await Promise.all(uniqueIds.map(async orderId => {
    try {
      const response = await fetch(`https://${shop}/admin/api/2025-10/orders/${encodeURIComponent(orderId)}.json?fields=id,name,order_number`, {
        headers: { 'X-Shopify-Access-Token': token, 'Content-Type': 'application/json' }
      });
      if (!response.ok) return;
      const order = (await response.json()).order || {};
      const displayName = String(order.name || order.order_number || '').replace(/^#/, '');
      if (displayName) names.set(orderId, displayName);
    } catch (err) {
      console.error(`Unable to resolve Shopify order number ${orderId}:`, err.message || err);
    }
  }));

  return names;
}

async function getShopifyCustomerPhoneByEmail(email) {
  const normalizedEmail = String(email || '').trim().toLowerCase();
  const shop = String(process.env.SHOP || '').trim().replace(/^https?:\/\//, '').replace(/\/$/, '');
  const token = String(process.env.SHOPIFY_ADMIN_TOKEN || '').trim();

  if (!normalizedEmail || !shop || !token) return '';

  const apiVersion = process.env.SHOPIFY_API_VERSION || '2024-10';
  const url = `https://${shop}/admin/api/${apiVersion}/customers/search.json?query=${encodeURIComponent(`email:${normalizedEmail}`)}&limit=10`;
  const response = await fetch(url, {
    headers: {
      'X-Shopify-Access-Token': token,
      'Content-Type': 'application/json'
    }
  });

  if (!response.ok) {
    const body = await response.text();
    throw new Error(`Shopify customer phone lookup failed (${response.status}): ${body.slice(0, 160)}`);
  }

  const data = await response.json();
  const customers = Array.isArray(data.customers) ? data.customers : [];
  const customer = customers.find(candidate =>
    String(candidate.email || '').trim().toLowerCase() === normalizedEmail
  );

  if (!customer) return '';

  return String(
    customer.phone ||
    customer.default_address?.phone ||
    customer.addresses?.find(address => String(address?.phone || '').trim())?.phone ||
    ''
  ).trim();
}

function getProductTitleFromSubscriptionDetail(detail = {}) {
  const item = detail.items?.[0];
  return String(item?.title || '').trim();
}

async function fetchActiveParticipants() {
  const subscriptions = await fetchActiveSealSubscriptions();
  const participants = [];

  for (const sub of subscriptions) {
    try {
      const detail = await fetchSealSubscriptionDetail(sub.id);
      if (!isActiveSubscription({ status: detail.status || sub.status })) continue;

      const participant = participantFromSubscriptionDetail(sub, detail);
      if (participant) participants.push(participant);
    } catch (err) {
      console.error('Error reading participant for', sub.id, err);
    }
  }

  participants.sort((a, b) =>
    (a.participant_name || '').localeCompare(b.participant_name || '', undefined, { sensitivity: 'base' }) ||
    (a.subscription_id || '').localeCompare(b.subscription_id || '', undefined, { sensitivity: 'base' })
  );

  return participants;
}

async function enrichVacationRowsWithParticipantDetails(rows = []) {
  const participants = await fetchActiveParticipants();
  const participantMap = new Map(participants.map(participant => [participant.subscription_id, participant]));

  return rows.map(row => {
    const participant = participantMap.get(String(row.subscription_id)) || {};
    return {
      ...row,
      participant_name: participant.participant_name || row.child_name || '',
      parent_name: participant.parent_name || '',
      parent_mobile: participant.parent_mobile || '',
      cricclub_id: participant.cricclub_id || '',
      program_level: participant.program_level || '',
      product_title: row.product_title || participant.product_title || ''
    };
  });
}

async function backfillVacationProductTitles() {
  const { rows } = await pool.query(`
    SELECT DISTINCT subscription_id
    FROM vacation_requests
    WHERE subscription_id IS NOT NULL
      AND subscription_id <> ''
      AND (product_title IS NULL OR product_title = '')
    ORDER BY subscription_id
  `);

  const results = [];
  let updatedRows = 0;
  let skippedCount = 0;
  let failedCount = 0;

  for (const row of rows) {
    const subscriptionId = String(row.subscription_id || '').trim();
    try {
      const detail = await fetchSealSubscriptionDetail(subscriptionId);
      const productTitle = getProductTitleFromSubscriptionDetail(detail);

      if (!productTitle) {
        skippedCount += 1;
        results.push({
          subscription_id: subscriptionId,
          status: 'skipped',
          error: 'No product title found in Seal subscription.'
        });
        continue;
      }

      const updateResult = await pool.query(
        `UPDATE vacation_requests
         SET product_title = $1
         WHERE subscription_id = $2
           AND (product_title IS NULL OR product_title = '')`,
        [productTitle, subscriptionId]
      );

      updatedRows += updateResult.rowCount || 0;
      results.push({
        subscription_id: subscriptionId,
        product_title: productTitle,
        updated_rows: updateResult.rowCount || 0,
        status: 'updated'
      });
    } catch (err) {
      failedCount += 1;
      results.push({
        subscription_id: subscriptionId,
        status: 'failed',
        error: err.message || 'Unable to backfill product title.'
      });
    }
  }

  return {
    success: true,
    subscriptions_checked: rows.length,
    updated_rows: updatedRows,
    skipped_count: skippedCount,
    failed_count: failedCount,
    results
  };
}

async function getCurrentBatchAssignments(subscriptionIds = [], asOfDate = null) {
  if (!subscriptionIds.length) return new Map();

  const effectiveDate = asOfDate || getDateStringInTimeZone(new Date());
  const sql = `
    SELECT
      ba.batch_id,
      ba.subscription_id,
      ba.from_date::text,
      ba.to_date::text,
      b.location_id,
      b.batch_name,
      b.day,
      b.time,
      b.end_time,
      b.comments,
      l.location_name,
      l.address_1,
      l.address_2,
      l.city,
      l.state,
      l.zip,
      l.country
    FROM batch_assignment ba
    JOIN batches b ON b.batch_id = ba.batch_id
    LEFT JOIN locations l ON l.location_id = b.location_id
    WHERE ba.subscription_id = ANY($1::text[])
      AND ba.from_date <= $2::date
      AND (ba.to_date IS NULL OR ba.to_date >= $2::date)
    ORDER BY
      l.location_name ASC,
      CASE b.day
        WHEN 'Monday' THEN 1
        WHEN 'Tuesday' THEN 2
        WHEN 'Wednesday' THEN 3
        WHEN 'Thursday' THEN 4
        WHEN 'Friday' THEN 5
        WHEN 'Saturday' THEN 6
        WHEN 'Sunday' THEN 7
        ELSE 8
      END,
      b.time ASC,
      b.batch_name ASC
  `;
  const { rows } = await pool.query(sql, [subscriptionIds, effectiveDate]);
  const assignmentMap = new Map();

  for (const row of rows) {
    const existing = assignmentMap.get(row.subscription_id) || [];
    existing.push(row);
    assignmentMap.set(row.subscription_id, existing);
  }

  return assignmentMap;
}

function normalizeBatchIds(batchIds = []) {
  const ids = Array.isArray(batchIds) ? batchIds : [batchIds];
  return [...new Set(ids.map(id => Number(id)).filter(id => Number.isInteger(id) && id > 0))];
}

async function saveBatchAssignments({ subscriptionId, batchIds, fromDate, closeExisting }) {
  const normalizedIds = normalizeBatchIds(batchIds);
  if (!subscriptionId) throw new Error('Subscription is required.');
  if (!normalizedIds.length) throw new Error('At least one batch is required.');

  const effectiveFromDate = fromDate || getDateStringInTimeZone(new Date());
  if (!/^\d{4}-\d{2}-\d{2}$/.test(effectiveFromDate)) {
    throw new Error('From date must use YYYY-MM-DD format.');
  }

  const client = await pool.connect();

  try {
    await client.query('BEGIN');
    const headerResult = await client.query(`INSERT INTO coach_timesheet_headers (coach_name, period_month, status, submitted_by, submitted_at, created_by, updated_by)
      VALUES ($1, ($2 || '-01')::date, $3, $1, CASE WHEN $3='submitted' THEN NOW() ELSE NULL END, $1, $1)
      ON CONFLICT (coach_name, period_month) DO UPDATE SET status=EXCLUDED.status, submitted_by=CASE WHEN EXCLUDED.status='submitted' THEN EXCLUDED.submitted_by ELSE coach_timesheet_headers.submitted_by END, submitted_at=CASE WHEN EXCLUDED.status='submitted' THEN NOW() ELSE coach_timesheet_headers.submitted_at END, updated_by=$1, updated_at=NOW()
      RETURNING timesheet_id`, [coachName, month, submit ? 'submitted' : 'draft']);
    const timesheetId = headerResult.rows[0].timesheet_id;

    const batchCheck = await client.query(
      'SELECT batch_id FROM batches WHERE batch_id = ANY($1::int[])',
      [normalizedIds]
    );
    if (batchCheck.rows.length !== normalizedIds.length) {
      throw new Error('One or more selected batches do not exist.');
    }

    if (closeExisting) {
      const closeDate = previousDateString(effectiveFromDate);
      await client.query(
        `UPDATE batch_assignment
         SET to_date = $1::date
         WHERE subscription_id = $2
           AND from_date <= $3::date
           AND (to_date IS NULL OR to_date >= $3::date)`,
        [closeDate, subscriptionId, effectiveFromDate]
      );
    } else {
      const currentCheck = await client.query(
        `SELECT id
         FROM batch_assignment
         WHERE subscription_id = $1
           AND from_date <= $2::date
           AND (to_date IS NULL OR to_date >= $2::date)
         LIMIT 1`,
        [subscriptionId, effectiveFromDate]
      );
      if (currentCheck.rows.length) {
        throw new Error('Participant already has a current batch assignment.');
      }
    }

    for (const batchId of normalizedIds) {
      await client.query(
        `INSERT INTO batch_assignment (batch_id, subscription_id, from_date, to_date)
         VALUES ($1, $2, $3::date, NULL)`,
        [batchId, subscriptionId, effectiveFromDate]
      );
    }

    await client.query('COMMIT');
    return { subscription_id: subscriptionId, batch_ids: normalizedIds, from_date: effectiveFromDate };
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}

async function rescheduleSealBillingAttempt({ billingAttemptId, subscriptionId, date }) {
  const sealRes = await fetch('https://app.sealsubscriptions.com/shopify/merchant/api/subscription-billing-attempt', {
    method: 'PUT',
    headers: { 'X-Seal-Token': SEAL_TOKEN, 'Content-Type': 'application/json' },
    body: JSON.stringify({
      id: billingAttemptId,
      subscription_id: subscriptionId,
      date,
      time: "14:30",
      timezone: "-04:00",
      action: "reschedule",
      reset_schedule: "true"
    })
  });

  let result = {};
  try {
    result = await sealRes.json();
  } catch (err) {
    result = {};
  }

  if (!sealRes.ok) {
    throw new Error(result.error || `Seal reschedule failed with status ${sealRes.status}`);
  }

  return result;
}

function isSealScheduleConflictError(err) {
  const message = String(err?.message || '').toLowerCase();
  return (
    message.includes('schedule') &&
    (
      message.includes('already') ||
      message.includes('exist') ||
      message.includes('conflict') ||
      message.includes('duplicate')
    )
  );
}

async function rescheduleSealBillingAttemptWithConflictRetry({ billingAttemptId, subscriptionId, date }) {
  try {
    const result = await rescheduleSealBillingAttempt({ billingAttemptId, subscriptionId, date });
    return { result, date, retry_used: false };
  } catch (err) {
    if (!isSealScheduleConflictError(err)) {
      throw err;
    }

    const retryDate = addDaysToDateString(date, -1);
    const result = await rescheduleSealBillingAttempt({
      billingAttemptId,
      subscriptionId,
      date: retryDate
    });

    return {
      result,
      date: retryDate,
      retry_used: true,
      first_error: err.message || 'Seal schedule conflict.'
    };
  }
}

app.get('/admin/coaching-payment-report', async (req, res) => {
  if (!requireAdminKey(req, res)) return;
  try {
    const { buildCoachingPaymentReport } = require('./scripts/coaching-payment-report');
    const requestedYear = Number(req.query.year || 2027);
    const report = await buildCoachingPaymentReport(requestedYear);
    const { csv, asOf } = report;
    res.set('Cache-Control', 'no-store');
    if (req.query.format === 'json') {
      return res.json(report);
    }
    res.attachment('coaching-payments-2027-as-of-' + asOf + '.csv').send(csv);
  } catch (err) {
    console.error('Coaching payment report failed:', err.message);
    res.status(502).send('Could not generate the coaching payment report. Please try again.');
  }
});

// -------------------- Admin Seal Report (ACTIVE ONLY) --------------------
app.get('/admin/seal-report', async (req, res) => {
  const adminKey = req.query.key;

  if (adminKey !== process.env.ADMIN_REPORT_KEY) {
    return res.status(403).send("Unauthorized");
  }

  try {
    let page = 1;
    let hasMore = true;
    const subscriptionsById = new Map();

    while (hasMore) {
      const apiRes = await fetch(
        `https://app.sealsubscriptions.com/shopify/merchant/api/subscriptions?page=${page}&with-items=true&with-billing-attempts=true`,
        {
          headers: {
            'X-Seal-Token': SEAL_TOKEN,
            'Content-Type': 'application/json'
          }
        }
      );

      if (!apiRes.ok) {
        const errText = await apiRes.text();
        throw new Error(errText);
      }

      const data = await apiRes.json();
      const subs = data.payload?.subscriptions || [];

      // Fetch every subscription type, including recurring invoices, and apply
      // the active-status check locally for consistent report results.
      const activeSubs = subs.filter(isActiveSubscription);

      for (const subscription of activeSubs) {
        subscriptionsById.set(String(subscription.id), subscription);
      }

      // A short page is not guaranteed to be the final page. Continue until
      // Seal explicitly returns no subscriptions.
      hasMore = subs.length > 0;
      page++;
    }

    const allSubscriptions = Array.from(subscriptionsById.values());

    const header = [
      'Subscription ID',
      'Product',
      'Participant Name',
      'Parent Name',
      'Parent Mobile',
      'Parent Email',
      'Program Level',
      'Participant DOB',
      'CricClubID',
      'Next Billing Date'
    ];
    const rows = [];

    let detailFallbackCount = 0;
    let missingItemCount = 0;
    let oneTimeOnlyCount = 0;
    let shopifyPhoneFallbackCount = 0;
    let shopifyPhoneLookupFailureCount = 0;
    const shopifyPhoneByEmail = new Map();

    for (const sub of allSubscriptions) {
      // The list request normally includes items. Some recurring-invoice and
      // manually edited subscriptions can omit them, so fetch details only for
      // those subscriptions instead of silently dropping the row.
      let reportSubscription = sub;
      let items = Array.isArray(sub.items) ? sub.items : [];
      let recurringItems = items.filter(item =>
        Number(item?.is_one_time_item ?? item?.one_time ?? 0) !== 1
      );
      let item = recurringItems[0] || items[0] || {};
      let props = getItemProperties(item);

      // List responses can contain item summaries without Shopify enrollment
      // properties. Fetch the full subscription only when those fields are absent.
      if (items.length === 0 || props.length === 0) {
        try {
          reportSubscription = await fetchSealSubscriptionDetail(sub.id);
          items = Array.isArray(reportSubscription.items) ? reportSubscription.items : [];
          recurringItems = items.filter(detailItem =>
            Number(detailItem?.is_one_time_item ?? detailItem?.one_time ?? 0) !== 1
          );
          item = recurringItems[0] || items[0] || {};
          props = getItemProperties(item);
          detailFallbackCount++;
        } catch (detailErr) {
          console.error(`Seal report detail fallback failed for subscription ${sub.id}:`, detailErr.message || detailErr);
        }
      }

      if (items.length === 0) missingItemCount++;
      if (items.length > 0 && recurringItems.length === 0) oneTimeOnlyCount++;

      const childFullName = `${getItemProperty(props, 'Child First Name')} ${getItemProperty(props, 'Child Last Name')}`.trim();
      const participantName = getFirstItemProperty(props, ['Participant Name', 'Child Name']) || childFullName;
      const parentFullName = `${getItemProperty(props, 'Parent First Name')} ${getItemProperty(props, 'Parent Last Name')}`.trim();
      const parentName = getFirstItemProperty(props, ['Parent Name', 'Guardian Name']) || parentFullName;

      const billingAttempts = reportSubscription.billing_attempts || sub.billing_attempts || [];
      const nextAttempt = getNextUnpaidBillingAttempt(billingAttempts);
      const parentEmail = getItemProperty(props, 'Parent Email') || reportSubscription.email || sub.email || '';
      let parentMobile = getFirstItemProperty(props, ['Parent Mobile', 'Parent Phone', 'Phone']);

      // Older or manually created Seal subscriptions may not carry the phone
      // item property. In that case, fall back to the matching Shopify customer.
      if (!parentMobile && parentEmail) {
        const normalizedEmail = String(parentEmail).trim().toLowerCase();
        try {
          if (!shopifyPhoneByEmail.has(normalizedEmail)) {
            shopifyPhoneByEmail.set(normalizedEmail, await getShopifyCustomerPhoneByEmail(normalizedEmail));
          }
          parentMobile = shopifyPhoneByEmail.get(normalizedEmail) || '';
          if (parentMobile) shopifyPhoneFallbackCount++;
        } catch (phoneLookupErr) {
          shopifyPhoneLookupFailureCount++;
          console.error(`Shopify phone fallback failed for subscription ${sub.id}:`, phoneLookupErr.message || phoneLookupErr);
        }
      }

      rows.push([
        sub.id,
        item.title,
        participantName,
        parentName,
        parentMobile,
        parentEmail,
        getFirstItemProperty(props, ['Program Level', 'Program']) || item.title || '',
        getFirstItemProperty(props, ['Child DOB', 'Participant DOB', 'Date of Birth', 'DOB']),
        getFirstItemProperty(props, ['Child CricClub ID', 'CricClub ID', 'CricClubID']),
        nextAttempt?.date || ''
      ]);
    }

    console.log('Active Seal subscription report reconciliation:', {
      active_subscriptions: allSubscriptions.length,
      exported_rows: rows.length,
      detail_fallbacks: detailFallbackCount,
      shopify_phone_fallbacks: shopifyPhoneFallbackCount,
      shopify_phone_lookup_failures: shopifyPhoneLookupFailureCount,
      subscriptions_without_items: missingItemCount,
      subscriptions_with_only_one_time_items: oneTimeOnlyCount
    });

    const csv = [header, ...rows].map(row => row.map(escapeCsv).join(',')).join('\n') + '\n';

    res.setHeader('Content-Type', 'text/csv');
    res.setHeader('Content-Disposition', 'attachment; filename=active_seal_subscription_report.csv');
    res.send(csv);

  } catch (err) {
    console.error('Seal report error:', err);
    res.status(500).json({ error: 'Failed to generate report' });
  }
});

// -------------------- Admin Outdoor Warminster Participants Report --------------------
app.get('/admin/outdoor-warminster-participants', async (req, res) => {
  const adminKey = req.query.key;
  const itemNames = [
    'Outdoor Coaching - Warminster',
    'Outdoor Coaching Phoenixville'
  ];
  const normalizeItemName = (value = '') =>
    value.trim().toLowerCase().replace(/[^a-z0-9]+/g, ' ');
  const itemNameTokens = itemNames.map(normalizeItemName);

  if (adminKey !== process.env.ADMIN_REPORT_KEY) {
    return res.status(403).send("Unauthorized");
  }

  const escapeCsv = (value = '') =>
    `"${String(value ?? '').replace(/"/g, '""')}"`;

  const getProp = (properties, key) => {
    const searchKey = key.trim().toLowerCase();

    for (const p of properties || []) {
      const normalized = (p.key || '').replace(/:+$/, '').trim().toLowerCase();
      if (normalized === searchKey) return p.value || '';
    }

    return '';
  };

  const subscriptionHasItem = (subscription) =>
    (subscription.items || []).some(item =>
      itemNameTokens.includes(normalizeItemName(item.title))
    );

  try {
    let page = 1;
    let hasMore = true;
    const subscriptions = [];

    while (hasMore) {
      const apiRes = await fetch(
        `https://app.sealsubscriptions.com/shopify/merchant/api/subscriptions?page=${page}`,
        {
          headers: {
            'X-Seal-Token': SEAL_TOKEN,
            'Content-Type': 'application/json'
          }
        }
      );

      if (!apiRes.ok) {
        const errText = await apiRes.text();
        throw new Error(errText);
      }

      const data = await apiRes.json();
      const subs = data.payload?.subscriptions || [];

      subscriptions.push(...subs);

      hasMore = subs.length > 0;
      page++;
    }

    const rows = [['Item Name', 'Participant Name']];

    for (const sub of subscriptions) {
      if (Array.isArray(sub.items) && sub.items.length > 0 && !subscriptionHasItem(sub)) {
        continue;
      }

      const detailRes = await fetch(
        `https://app.sealsubscriptions.com/shopify/merchant/api/subscription?id=${encodeURIComponent(sub.id)}`,
        {
          headers: {
            'X-Seal-Token': SEAL_TOKEN,
            'Content-Type': 'application/json'
          }
        }
      );

      if (!detailRes.ok) continue;

      const detailData = await detailRes.json();
      const detail = detailData.payload || {};
      const item = (detail.items || []).find(i =>
        itemNameTokens.includes(normalizeItemName(i.title))
      );
      if (!item) continue;

      rows.push([
        item.title || '',
        getProp(item.properties, 'Participant Name')
      ]);
    }

    const [header, ...participantRows] = rows;
    participantRows.sort((a, b) =>
      (a[0] || '').localeCompare(b[0] || '', undefined, { sensitivity: 'base' }) ||
      (a[1] || '').localeCompare(b[1] || '', undefined, { sensitivity: 'base' })
    );

    const csv = [header, ...participantRows].map(row => row.map(escapeCsv).join(',')).join('\n') + '\n';

    res.setHeader('Content-Type', 'text/csv');
    res.setHeader('Content-Disposition', 'attachment; filename=outdoor_coaching_participants.csv');
    res.send(csv);
  } catch (err) {
    console.error('Outdoor Warminster participants report error:', err);
    res.status(500).json({ error: 'Failed to generate Outdoor Warminster participants report' });
  }
});

// -------------------- Admin Current Vacations --------------------
app.get('/admin/current-vacations', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  try {
    const today = getDateStringInTimeZone(new Date());
    const sql = `
      SELECT
        id,
        customer_id,
        child_name,
        from_date::text,
        to_date::text,
        number_of_days,
        calendar_days,
        holiday_days,
        shift_days,
        holiday_details,
        reason,
        product_title,
        subscription_id,
        billing_attempt_id
      FROM vacation_requests
      WHERE from_date <= $1::date
        AND to_date >= $1::date
      ORDER BY to_date ASC, child_name ASC
    `;
    const { rows } = await pool.query(sql, [today]);
    const vacations = await enrichVacationRowsWithParticipantDetails(rows);

    return res.json({
      success: true,
      report_date: today,
      count: vacations.length,
      vacations
    });
  } catch (err) {
    console.error('Admin current vacations error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load current vacations.' });
  }
});

app.post('/admin/vacations/backfill-products', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  try {
    const result = await backfillVacationProductTitles();
    return res.json(result);
  } catch (err) {
    console.error('Vacation product backfill error:', err);
    return res.status(500).json({ success: false, error: 'Failed to backfill vacation products.' });
  }
});

// -------------------- Holiday Schedule --------------------
app.get('/holidays', async (req, res) => {
  try {
    const { rows } = await pool.query(`
      SELECT id, name, from_date::text, to_date::text
      FROM holidays
      ORDER BY from_date, name
    `);

    return res.json({ success: true, holidays: rows });
  } catch (err) {
    console.error('Holiday schedule error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load holiday schedule.' });
  }
});

app.get('/admin/holidays', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  try {
    const { rows } = await pool.query(`
      SELECT id, name, from_date::text, to_date::text, created_at
      FROM holidays
      ORDER BY from_date, name
    `);

    return res.json({ success: true, holidays: rows });
  } catch (err) {
    console.error('Admin holidays error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load holidays.' });
  }
});

app.post('/admin/holidays', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const name = String(req.body.name || '').trim();
  const fromDate = req.body.from_date;
  const toDate = req.body.to_date;

  if (!name || !fromDate || !toDate) {
    return res.status(400).json({ success: false, error: 'Holiday name, from date, and to date are required.' });
  }

  if (toDate < fromDate) {
    return res.status(400).json({ success: false, error: 'Holiday end date must be on or after the start date.' });
  }

  try {
    const { rows } = await pool.query(`
      INSERT INTO holidays (name, from_date, to_date)
      VALUES ($1, $2, $3)
      RETURNING id, name, from_date::text, to_date::text, created_at
    `, [name, fromDate, toDate]);

    return res.status(201).json({ success: true, holiday: rows[0] });
  } catch (err) {
    console.error('Admin holiday creation error:', err);
    return res.status(500).json({ success: false, error: 'Failed to create holiday.' });
  }
});

app.delete('/admin/holidays/:id', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  try {
    const result = await pool.query('DELETE FROM holidays WHERE id = $1', [req.params.id]);
    if (!result.rowCount) {
      return res.status(404).json({ success: false, error: 'Holiday not found.' });
    }

    return res.json({ success: true });
  } catch (err) {
    console.error('Admin holiday deletion error:', err);
    return res.status(500).json({ success: false, error: 'Failed to delete holiday.' });
  }
});

// -------------------- Admin Product List for Bulk Credits --------------------
app.get('/admin/subscription-products', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  try {
    const subscriptions = await fetchActiveSealSubscriptions();
    const productMap = new Map();

    for (const sub of subscriptions) {
      try {
        const listItems = sub.items || [];
        const items = listItems.length
          ? listItems
          : (await fetchSealSubscriptionDetail(sub.id)).items || [];

        for (const item of items) {
          const productTitle = (item.title || '').trim();
          if (!productTitle) continue;

          const normalized = normalizeProductName(productTitle);
          const current = productMap.get(normalized) || {
            product_title: productTitle,
            active_subscription_count: 0
          };

          current.active_subscription_count += 1;
          productMap.set(normalized, current);
        }
      } catch (err) {
        console.error('Error reading subscription product for', sub.id, err);
      }
    }

    const products = Array.from(productMap.values()).sort((a, b) =>
      a.product_title.localeCompare(b.product_title, undefined, { sensitivity: 'base' })
    );

    return res.json({ success: true, products });
  } catch (err) {
    console.error('Admin subscription products error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load subscription products.' });
  }
});

// -------------------- Admin Subscription Product Change --------------------
const ADMIN_SUBSCRIPTION_PRODUCT_OPTIONS = {
  beginner_quarterly: { title: 'Cricket Coaching - Beginner', product_id: '8433048879275', variant_id: '45227285577899', sku: 'BEGINNER', price: 450, billing_interval: '3 month', selling_plan_id: '2112946347', program_level: 'coach-beginner' },
  beginner_semiannual: { title: 'Cricket Coaching - Beginner', product_id: '8433048879275', variant_id: '45227285577899', sku: 'BEGINNER', price: 900, billing_interval: '6 month', selling_plan_id: '2112913579', program_level: 'coach-beginner' },
  beginner_annual: { title: 'Cricket Coaching - Beginner', product_id: '8433048879275', variant_id: '45227285577899', sku: 'BEGINNER', price: 1800, billing_interval: '12 month', selling_plan_id: '2112880811', program_level: 'coach-beginner' },
  intermediate_quarterly: { title: 'Cricket Coaching - Intermediate', product_id: '8433048879275', variant_id: '45227285610667', sku: 'INTERMEDIATE', price: 575, billing_interval: '3 month', selling_plan_id: '2112848043', program_level: 'coach-intermediate' },
  intermediate_semiannual: { title: 'Cricket Coaching - Intermediate', product_id: '8433048879275', variant_id: '45227285610667', sku: 'INTERMEDIATE', price: 1100, billing_interval: '6 month', selling_plan_id: '2112815275', program_level: 'coach-intermediate' },
  intermediate_annual: { title: 'Cricket Coaching - Intermediate', product_id: '8433048879275', variant_id: '45227285610667', sku: 'INTERMEDIATE', price: 2200, billing_interval: '12 month', selling_plan_id: '2112585899', program_level: 'coach-intermediate' }
};

app.get('/admin/subscription-edit/options', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  try {
    const subscriptions = await fetchActiveSealSubscriptions();
    const studentMap = new Map();
    for (const subscription of subscriptions) {
      try {
        const detail = await fetchSealSubscriptionDetail(subscription.id);
        const item = (detail.items || [])[0];
        if (!item) continue;
        const properties = item.properties || [];
        const studentName = `${getItemProperty(properties, 'Child First Name')} ${getItemProperty(properties, 'Child Last Name')}`.trim();
        if (!studentName) continue;
        const key = normalizeSearchText(studentName);
        const current = studentMap.get(key) || { student_name: studentName, subscriptions: [] };
        current.subscriptions.push({
          subscription_id: String(detail.id || subscription.id),
          product_title: item.title || '',
          price: Number(item.price || 0),
          variant_sku: item.variant_sku || '',
          selling_plan_name: item.selling_plan_name || '',
          billing_interval: detail.billing_interval || ''
        });
        studentMap.set(key, current);
      } catch (err) {
        console.error('Error reading admin subscription option for', subscription.id, err);
      }
    }

    const students = Array.from(studentMap.values()).sort((a, b) =>
      a.student_name.localeCompare(b.student_name, undefined, { sensitivity: 'base' })
    );
    return res.json({
      success: true,
      students,
      target_products: Object.entries(ADMIN_SUBSCRIPTION_PRODUCT_OPTIONS).map(([key, option]) => ({ key, ...option }))
    });
  } catch (err) {
    console.error('Admin subscription options error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load student and subscription products.' });
  }
});

app.get('/admin/subscription-edit', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const subscriptionId = String(req.query.subscription_id || '').trim();
  const email = String(req.query.email || '').trim();
  if (!subscriptionId && !email) {
    return res.status(400).json({ success: false, error: 'Subscription ID or customer email is required.' });
  }

  try {
    let subscription;
    if (subscriptionId) {
      subscription = await fetchSealSubscriptionDetail(subscriptionId);
    } else {
      const response = await fetch(`https://app.sealsubscriptions.com/shopify/merchant/api/subscriptions?query=${encodeURIComponent(email)}`, {
        headers: { 'X-Seal-Token': SEAL_TOKEN, 'Content-Type': 'application/json' }
      });
      const data = await response.json();
      if (!response.ok) throw new Error(data.error || `Seal subscription search failed with status ${response.status}`);
      const subscriptions = (data.payload?.subscriptions || []).filter(isActiveSubscription);
      if (subscriptions.length !== 1) {
        return res.status(409).json({
          success: false,
          error: subscriptions.length
            ? 'Multiple active subscriptions found. Search by subscription ID.'
            : 'No active subscription found for that email.'
        });
      }
      subscription = await fetchSealSubscriptionDetail(subscriptions[0].id);
    }

    return res.json({
      success: true,
      subscription: {
        id: subscription.id,
        email: subscription.email,
        status: subscription.status,
        items: subscription.items || []
      },
      target_products: Object.entries(ADMIN_SUBSCRIPTION_PRODUCT_OPTIONS).map(([key, option]) => ({ key, ...option }))
    });
  } catch (err) {
    console.error('Admin subscription lookup error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load subscription.' });
  }
});

app.put('/admin/subscription-edit', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const subscriptionId = String(req.body?.subscription_id || '').trim();
  const targetKey = String(req.body?.target_product || '').trim();
  const target = ADMIN_SUBSCRIPTION_PRODUCT_OPTIONS[targetKey];
  if (!subscriptionId || !target) {
    return res.status(400).json({ success: false, error: 'Subscription ID and a valid target product are required.' });
  }

  try {
    const subscription = await fetchSealSubscriptionDetail(subscriptionId);
    const currentItem = (subscription.items || [])[0];
    if (!currentItem) {
      return res.status(400).json({ success: false, error: 'The subscription has no editable item.' });
    }

    const properties = (currentItem.properties || []).map(property => ({
      key: property.key,
      value: String(property.key || '').trim().toLowerCase() === 'program level'
        ? 'coach-intermediate'
        : property.value
    }));

    const sealResponse = await fetch('https://app.sealsubscriptions.com/shopify/merchant/api/subscription', {
      method: 'PUT',
      headers: { 'X-Seal-Token': SEAL_TOKEN, 'Content-Type': 'application/json' },
      body: JSON.stringify({
        id: subscriptionId,
        action: 'edit_items',
        edit_items: [{
          id: currentItem.id,
          product_id: target.product_id,
          variant_id: target.variant_id,
          quantity: currentItem.quantity,
          title: target.title,
          sku: target.sku,
          price: target.price,
          selling_plan_id: target.selling_plan_id,
          one_time: 0,
          properties: properties.map(property => ({
            ...property,
            value: String(property.key || '').trim().toLowerCase() === 'program level' ? target.program_level : property.value
          }))
        }]
      })
    });
    const result = await sealResponse.json();
    if (!sealResponse.ok || result.success === false) {
      throw new Error(result.error || `Seal update failed with status ${sealResponse.status}`);
    }

    const updated = await fetchSealSubscriptionDetail(subscriptionId);
    return res.json({
      success: true,
      message: 'Subscription product updated and verified.',
      subscription: {
        id: updated.id,
        email: updated.email,
        status: updated.status,
        items: updated.items || []
      }
    });
  } catch (err) {
    console.error('Admin subscription update error:', err);
    return res.status(500).json({ success: false, error: err.message || 'Failed to update subscription.' });
  }
});

// -------------------- Admin Active Participants by Product Report --------------------
app.get('/admin/product-participants', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const productTitle = (req.query.product_title || '').trim();
  if (!productTitle) {
    return res.status(400).json({ success: false, error: 'Product is required.' });
  }

  const requestedProduct = normalizeProductName(productTitle);

  try {
    const subscriptions = await fetchActiveSealSubscriptions();
    const rows = [[
      'Product',
      'Participant Name',
      'Subscription ID',
      'Parent First Name',
      'Parent Last Name',
      'Parent Email',
      'Parent Mobile',
      'Child First Name',
      'Child Last Name',
      'Child DOB',
      'CricClub ID',
      'Program Level',
      'Billing Interval',
      'Next Billing Date'
    ]];

    for (const sub of subscriptions) {
      try {
        const listMatchedItem = findSubscriptionItemByProduct(sub, requestedProduct);
        if (Array.isArray(sub.items) && sub.items.length > 0 && !listMatchedItem) {
          continue;
        }

        const detail = await fetchSealSubscriptionDetail(sub.id);
        if (!isActiveSubscription({ status: detail.status || sub.status })) continue;

        const matchedItem = (detail.items || []).find(item =>
          normalizeProductName(item.title || '') === requestedProduct
        ) || listMatchedItem;
        if (!matchedItem) continue;

        const props = matchedItem.properties || [];
        const childFullName = `${getItemProperty(props, 'Child First Name')} ${getItemProperty(props, 'Child Last Name')}`.trim();
        const participantName = getItemProperty(props, 'Participant Name') || childFullName;
        const nextAttempt = getNextUnpaidBillingAttempt(detail.billing_attempts || []);

        rows.push([
          matchedItem.title || productTitle,
          participantName,
          sub.id,
          getItemProperty(props, 'Parent First Name'),
          getItemProperty(props, 'Parent Last Name'),
          getItemProperty(props, 'Parent Email') || detail.email || '',
          getItemProperty(props, 'Parent Mobile'),
          getItemProperty(props, 'Child First Name'),
          getItemProperty(props, 'Child Last Name'),
          getItemProperty(props, 'Child DOB'),
          getItemProperty(props, 'Child CricClub ID'),
          getItemProperty(props, 'Program Level'),
          getItemProperty(props, 'Billing Interval') || sub.billing_interval || '',
          nextAttempt?.date || ''
        ]);
      } catch (err) {
        console.error('Error reading product participant for', sub.id, err);
      }
    }

    const [header, ...participantRows] = rows;
    participantRows.sort((a, b) =>
      (a[1] || '').localeCompare(b[1] || '', undefined, { sensitivity: 'base' }) ||
      (a[2] || '').localeCompare(b[2] || '', undefined, { sensitivity: 'base' })
    );

    const csv = [header, ...participantRows]
      .map(row => row.map(escapeCsv).join(','))
      .join('\n') + '\n';
    const safeProduct = normalizeProductName(productTitle).replace(/\s+/g, '_') || 'product';

    res.setHeader('Content-Type', 'text/csv');
    res.setHeader('Content-Disposition', `attachment; filename=active_participants_${safeProduct}.csv`);
    return res.send(csv);
  } catch (err) {
    console.error('Admin product participants report error:', err);
    return res.status(500).json({ success: false, error: 'Failed to generate product participants report.' });
  }
});

// -------------------- Admin Batch Management --------------------
app.get('/admin/locations', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  try {
    const { rows } = await pool.query(
      `SELECT location_id, location_name, address_1, address_2, city, state, zip, country, is_indoor
       FROM locations
       ORDER BY location_name ASC, city ASC`
    );
    return res.json({ success: true, locations: rows });
  } catch (err) {
    console.error('Admin locations list error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load locations.' });
  }
});

app.post('/admin/locations', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const locationName = String(req.body.location_name || '').trim();
  const address1 = String(req.body.address_1 || '').trim();
  const address2 = String(req.body.address_2 || '').trim();
  const city = String(req.body.city || '').trim();
  const state = String(req.body.state || '').trim();
  const zip = String(req.body.zip || '').trim();
  const country = String(req.body.country || '').trim();
  const isIndoor = parseBoolean(req.body.is_indoor);

  if (!locationName || !address1 || !city || !state || !zip || !country) {
    return res.status(400).json({
      success: false,
      error: 'Location name, address 1, city, state, zip, and country are required.'
    });
  }

  try {
    const { rows } = await pool.query(
      `INSERT INTO locations (location_name, address_1, address_2, city, state, zip, country, is_indoor)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
       RETURNING location_id, location_name, address_1, address_2, city, state, zip, country, is_indoor`,
      [locationName, address1, address2 || null, city, state, zip, country, isIndoor]
    );

    return res.json({ success: true, location: rows[0] });
  } catch (err) {
    console.error('Admin location create error:', err);
    return res.status(500).json({ success: false, error: 'Failed to create location.' });
  }
});

app.put('/admin/locations/:locationId', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const locationId = Number(req.params.locationId);
  const locationName = String(req.body.location_name || '').trim();
  const address1 = String(req.body.address_1 || '').trim();
  const address2 = String(req.body.address_2 || '').trim();
  const city = String(req.body.city || '').trim();
  const state = String(req.body.state || '').trim();
  const zip = String(req.body.zip || '').trim();
  const country = String(req.body.country || '').trim();
  const isIndoor = parseBoolean(req.body.is_indoor);

  if (!Number.isInteger(locationId) || locationId < 1) {
    return res.status(400).json({ success: false, error: 'Invalid location id.' });
  }

  if (!locationName || !address1 || !city || !state || !zip || !country) {
    return res.status(400).json({
      success: false,
      error: 'Location name, address 1, city, state, zip, and country are required.'
    });
  }

  try {
    const { rows } = await pool.query(
      `UPDATE locations
       SET location_name = $1,
           address_1 = $2,
           address_2 = $3,
           city = $4,
           state = $5,
           zip = $6,
           country = $7,
           is_indoor = $8
       WHERE location_id = $9
       RETURNING location_id, location_name, address_1, address_2, city, state, zip, country, is_indoor`,
      [locationName, address1, address2 || null, city, state, zip, country, isIndoor, locationId]
    );

    if (!rows.length) {
      return res.status(404).json({ success: false, error: 'Location not found.' });
    }

    return res.json({ success: true, location: rows[0] });
  } catch (err) {
    console.error('Admin location update error:', err);
    return res.status(500).json({ success: false, error: 'Failed to update location.' });
  }
});

app.get('/admin/batches', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  try {
    const { rows } = await pool.query(
      `SELECT
         b.batch_id,
         b.location_id,
         b.batch_name,
         b.day,
         b.time,
         b.end_time,
         b.is_trial_batch,
         b.comments,
         l.location_name,
         l.is_indoor
       FROM batches b
       LEFT JOIN locations l ON l.location_id = b.location_id
       ORDER BY
         l.location_name ASC,
         CASE b.day
           WHEN 'Monday' THEN 1
           WHEN 'Tuesday' THEN 2
           WHEN 'Wednesday' THEN 3
           WHEN 'Thursday' THEN 4
           WHEN 'Friday' THEN 5
           WHEN 'Saturday' THEN 6
           WHEN 'Sunday' THEN 7
           ELSE 8
         END,
         b.time ASC,
         b.batch_name ASC`
    );
    return res.json({ success: true, batches: rows });
  } catch (err) {
    console.error('Admin batches list error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load batches.' });
  }
});

app.post('/admin/batches', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const locationId = Number(req.body.location_id || 0);
  const batchName = String(req.body.batch_name || '').trim();
  const day = String(req.body.day || '').trim();
  const time = String(req.body.time || '').trim();
  const endTime = String(req.body.end_time || '').trim();
  const comments = String(req.body.comments || '').trim();
  const isTrialBatch = parseBoolean(req.body.is_trial_batch);

  if (!Number.isInteger(locationId) || locationId < 1 || !batchName || !day || !time) {
    return res.status(400).json({ success: false, error: 'Location, batch name, day, and time are required.' });
  }

  try {
    const { rows } = await pool.query(
      `INSERT INTO batches (location_id, batch_name, day, time, end_time, comments, is_trial_batch)
       VALUES ($1, $2, $3, $4, $5, $6, $7)
       RETURNING batch_id, location_id, batch_name, day, time, end_time, comments, is_trial_batch`,
      [locationId, batchName, day, time, endTime || null, comments, isTrialBatch]
    );

    return res.json({ success: true, batch: rows[0] });
  } catch (err) {
    console.error('Admin batch create error:', err);
    return res.status(500).json({ success: false, error: 'Failed to create batch.' });
  }
});

app.put('/admin/batches/:batchId', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const batchId = Number(req.params.batchId);
  const locationId = Number(req.body.location_id || 0);
  const batchName = String(req.body.batch_name || '').trim();
  const day = String(req.body.day || '').trim();
  const time = String(req.body.time || '').trim();
  const endTime = String(req.body.end_time || '').trim();
  const comments = String(req.body.comments || '').trim();
  const isTrialBatch = parseBoolean(req.body.is_trial_batch);

  if (!Number.isInteger(batchId) || batchId < 1) {
    return res.status(400).json({ success: false, error: 'Invalid batch id.' });
  }

  if (!Number.isInteger(locationId) || locationId < 1 || !batchName || !day || !time) {
    return res.status(400).json({ success: false, error: 'Location, batch name, day, and time are required.' });
  }

  try {
    const { rows } = await pool.query(
      `UPDATE batches
       SET location_id = $1, batch_name = $2, day = $3, time = $4, end_time = $5, comments = $6, is_trial_batch = $7
       WHERE batch_id = $8
       RETURNING batch_id, location_id, batch_name, day, time, end_time, comments, is_trial_batch`,
      [locationId, batchName, day, time, endTime || null, comments, isTrialBatch, batchId]
    );

    if (!rows.length) {
      return res.status(404).json({ success: false, error: 'Batch not found.' });
    }

    return res.json({ success: true, batch: rows[0] });
  } catch (err) {
    console.error('Admin batch update error:', err);
    return res.status(500).json({ success: false, error: 'Failed to update batch.' });
  }
});

app.delete('/admin/batches/:batchId', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const batchId = Number(req.params.batchId);
  if (!Number.isInteger(batchId) || batchId < 1) {
    return res.status(400).json({ success: false, error: 'Invalid batch id.' });
  }

  try {
    const activeAssignmentCheck = await pool.query(
      `SELECT id
       FROM batch_assignment
       WHERE batch_id = $1
         AND (to_date IS NULL OR to_date >= $2::date)
       LIMIT 1`,
      [batchId, getDateStringInTimeZone(new Date())]
    );

    if (activeAssignmentCheck.rows.length) {
      return res.status(400).json({
        success: false,
        error: 'Batch has current assignments and cannot be deleted.'
      });
    }

    const result = await pool.query('DELETE FROM batches WHERE batch_id = $1', [batchId]);
    if (!result.rowCount) {
      return res.status(404).json({ success: false, error: 'Batch not found.' });
    }

    return res.json({ success: true });
  } catch (err) {
    console.error('Admin batch delete error:', err);
    return res.status(500).json({ success: false, error: 'Failed to delete batch.' });
  }
});

app.get('/trial/locations', async (req, res) => {
  try {
    const { rows } = await pool.query(
      `
        SELECT DISTINCT
          l.location_id,
          l.location_name,
          l.address_1,
          l.address_2,
          l.city,
          l.state,
          l.zip,
          l.country
        FROM locations l
        JOIN batches b ON b.location_id = l.location_id
        WHERE l.is_indoor = true
          AND b.is_trial_batch = true
        ORDER BY l.location_name ASC, l.city ASC
      `
    );

    return res.json({ success: true, locations: rows });
  } catch (err) {
    console.error('Trial locations error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load trial locations.' });
  }
});

app.get('/trial/batches', async (req, res) => {
  const locationId = Number(req.query.location_id || 0);
  if (!Number.isInteger(locationId) || locationId < 1) {
    return res.status(400).json({ success: false, error: 'Location is required.' });
  }

  try {
    const { rows } = await pool.query(
      `
        SELECT
          b.batch_id,
          b.location_id,
          b.batch_name,
          b.day,
          b.time,
          b.end_time,
          b.comments,
          l.location_name
        FROM batches b
        JOIN locations l ON l.location_id = b.location_id
        WHERE b.location_id = $1
          AND b.is_trial_batch = true
          AND l.is_indoor = true
        ORDER BY
          CASE b.day
            WHEN 'Monday' THEN 1
            WHEN 'Tuesday' THEN 2
            WHEN 'Wednesday' THEN 3
            WHEN 'Thursday' THEN 4
            WHEN 'Friday' THEN 5
            WHEN 'Saturday' THEN 6
            WHEN 'Sunday' THEN 7
            ELSE 8
          END,
          b.time ASC,
          b.batch_name ASC
      `,
      [locationId]
    );

    return res.json({
      success: true,
      batches: rows.map(row => ({
        ...row,
        available_dates: getNextDatesForDay(row.day, 6)
      }))
    });
  } catch (err) {
    console.error('Trial batches error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load trial batches.' });
  }
});

app.get('/trial/pending', async (req, res) => {
  const email = String(req.query.email || '').trim();
  if (!email) return res.status(400).json({ success: false, error: 'Email is required.' });

  try {
    const { rows } = await pool.query(
      `
        SELECT
          ts.trial_session_id,
          ts.customer_email,
          ts.parent_first_name,
          ts.parent_last_name,
          ts.parent_mobile,
          ts.participant_first_name,
          ts.participant_last_name,
          ts.participant_dob::text,
          ts.location_id,
          ts.batch_id,
          ts.trial_date::text,
          ts.trial_time,
          ts.trial_end_time,
          ts.recommended_batch_ids,
          ts.recommended_program_level,
          ts.coach_notes,
          b.batch_name,
          l.location_name
        FROM trial_sessions ts
        LEFT JOIN batches b ON b.batch_id = ts.batch_id
        LEFT JOIN locations l ON l.location_id = ts.location_id
        WHERE lower(ts.customer_email) = lower($1)
          AND ts.status = 'paid'
          AND ts.converted_to_coaching = false
        ORDER BY ts.trial_date DESC, ts.created_at DESC
        LIMIT 10
      `,
      [email]
    );

    const recommendedIds = [...new Set(rows.flatMap(row => row.recommended_batch_ids || []))];
    let recommendedBatches = [];
    if (recommendedIds.length) {
      const batchResult = await pool.query(
        `
          SELECT
            b.batch_id,
            b.batch_name,
            b.day,
            b.time,
            b.end_time,
            b.location_id,
            l.location_name
          FROM batches b
          LEFT JOIN locations l ON l.location_id = b.location_id
          WHERE b.batch_id = ANY($1::int[])
          ORDER BY b.batch_name ASC
        `,
        [recommendedIds]
      );
      recommendedBatches = batchResult.rows;
    }

    return res.json({ success: true, trial_sessions: rows, recommended_batches: recommendedBatches });
  } catch (err) {
    console.error('Trial pending lookup error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load trial sessions.' });
  }
});

app.get('/admin/trial-sessions', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const status = String(req.query.status || '').trim();
  const where = status ? 'WHERE ts.status = $1' : '';
  const params = status ? [status] : [];

  try {
    const { rows } = await pool.query(
      `
        SELECT
          ts.*,
          ts.participant_dob::text,
          ts.trial_date::text,
          b.batch_name,
          l.location_name,
          l.address_1 AS location_address_1,
          l.address_2 AS location_address_2,
          l.city AS location_city,
          l.state AS location_state,
          l.zip AS location_zip,
          l.country AS location_country
        FROM trial_sessions ts
        LEFT JOIN batches b ON b.batch_id = ts.batch_id
        LEFT JOIN locations l ON l.location_id = ts.location_id
        ${where}
        ORDER BY ts.trial_date DESC, ts.created_at DESC
        LIMIT 100
      `,
      params
    );

    return res.json({ success: true, trial_sessions: rows });
  } catch (err) {
    console.error('Admin trial sessions error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load trial sessions.' });
  }
});

app.put('/coach/trial-sessions/:trialSessionId/recommendations', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const rawRecommendedBatchIds = Array.isArray(req.body.recommended_batch_ids)
    ? req.body.recommended_batch_ids
    : [req.body.recommended_batch_ids];
  const recommendedBatchIds = rawRecommendedBatchIds
    .map(id => Number(id))
    .filter(id => Number.isInteger(id) && id > 0)
    .slice(0, 4);
  const recommendedProgramLevel = String(req.body.recommended_program_level || '').trim();
  const coachNotes = String(req.body.coach_notes || '').trim();

  try {
    const trialSession = await saveTrialCoachRecommendations(req.params.trialSessionId, recommendedBatchIds, recommendedProgramLevel, coachNotes);
    if (!trialSession) return res.status(404).json({ success: false, error: 'Trial session not found.' });

    let parentEmailResult = null;
    try {
      parentEmailResult = await sendParentBatchOfferEmail(req, req.params.trialSessionId);
    } catch (emailErr) {
      console.error('Parent batch offer email error:', emailErr);
      parentEmailResult = { success: false, error: emailErr.message || 'Failed to send parent email.' };
    }

    return res.json({ success: true, trial_session: trialSession, parent_email: parentEmailResult });
  } catch (err) {
    console.error('Trial recommendations error:', err);
    return res.status(400).json({ success: false, error: err.message || 'Failed to save trial recommendations.' });
  }
});

app.get('/coach/trial-sessions/:trialSessionId/recommendations-form', async (req, res) => {
  const token = String(req.query.token || '').trim();
  if (!token) return res.status(403).send('Missing form token.');

  try {
    const trialSession = await getTrialSessionForCoachForm(req.params.trialSessionId, token);
    if (!trialSession) return res.status(404).send('Trial session not found or link is invalid.');

    const batches = await getExistingBatchOptions();
    return res.send(renderTrialCoachRecommendationForm({ trialSession, batches, token }));
  } catch (err) {
    console.error('Trial recommendation form error:', err);
    return res.status(500).send('Unable to load recommendation form.');
  }
});

app.post('/coach/trial-sessions/:trialSessionId/recommendations-form', async (req, res) => {
  const token = String(req.query.token || '').trim();
  if (!token) return res.status(403).send('Missing form token.');

  try {
    const trialSession = await getTrialSessionForCoachForm(req.params.trialSessionId, token);
    if (!trialSession) return res.status(404).send('Trial session not found or link is invalid.');

    const rawIds = Array.isArray(req.body.recommended_batch_ids)
      ? req.body.recommended_batch_ids
      : [req.body.recommended_batch_ids];
    const recommendedProgramLevel = String(req.body.recommended_program_level || '').trim();
    const coachNotes = String(req.body.coach_notes || '').trim();
    const updated = await saveTrialCoachRecommendations(req.params.trialSessionId, rawIds, recommendedProgramLevel, coachNotes);
    let successMessage = 'Recommendations saved.';
    try {
      const parentEmailResult = await sendParentBatchOfferEmail(req, req.params.trialSessionId);
      successMessage = parentEmailResult?.skipped
        ? 'Recommendations saved. Parent email was already sent earlier.'
        : 'Recommendations saved and parent email sent.';
    } catch (emailErr) {
      console.error('Parent batch offer email error:', emailErr);
      successMessage = `Recommendations saved, but parent email could not be sent: ${emailErr.message || 'unknown error'}`;
    }
    const batches = await getExistingBatchOptions();

    return res.send(renderTrialCoachRecommendationForm({
      trialSession: { ...trialSession, ...updated },
      batches,
      token,
      successMessage
    }));
  } catch (err) {
    console.error('Trial recommendation form submit error:', err);

    try {
      const trialSession = await getTrialSessionForCoachForm(req.params.trialSessionId, token);
      const batches = await getExistingBatchOptions();
      return res.status(400).send(renderTrialCoachRecommendationForm({
        trialSession: trialSession || { trial_session_id: req.params.trialSessionId },
        batches,
        token,
        errorMessage: err.message || 'Unable to save recommendations.'
      }));
    } catch {
      return res.status(400).send(err.message || 'Unable to save recommendations.');
    }
  }
});

app.get('/admin/trial-sessions-pending-customer-email', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  try {
    const { rows } = await pool.query(
      `
        SELECT
          ts.*,
          ts.participant_dob::text,
          ts.trial_date::text,
          b.batch_name,
          l.location_name,
          l.address_1 AS location_address_1,
          l.address_2 AS location_address_2,
          l.city AS location_city,
          l.state AS location_state,
          l.zip AS location_zip,
          l.country AS location_country
        FROM trial_sessions ts
        LEFT JOIN batches b ON b.batch_id = ts.batch_id
        LEFT JOIN locations l ON l.location_id = ts.location_id
        WHERE ts.status = 'paid'
          AND ts.customer_email_sent_at IS NULL
        ORDER BY ts.paid_at ASC NULLS LAST, ts.created_at ASC
        LIMIT 50
      `
    );
    return res.json({ success: true, trial_sessions: rows });
  } catch (err) {
    console.error('Trial customer email poll error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load trial sessions pending customer email.' });
  }
});

app.get('/admin/trial-sessions-today-for-coaches', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const today = req.query.date || getDateStringInTimeZone(new Date());

  try {
    const { rows } = await pool.query(
      `
        SELECT
          ts.*,
          ts.participant_dob::text,
          ts.trial_date::text,
          b.batch_name,
          l.location_name,
          l.address_1 AS location_address_1,
          l.address_2 AS location_address_2,
          l.city AS location_city,
          l.state AS location_state,
          l.zip AS location_zip,
          l.country AS location_country
        FROM trial_sessions ts
        LEFT JOIN batches b ON b.batch_id = ts.batch_id
        LEFT JOIN locations l ON l.location_id = ts.location_id
        WHERE ts.status = 'paid'
          AND ts.trial_date = $1::date
          AND ts.coach_email_sent_at IS NULL
        ORDER BY ts.trial_time ASC, ts.participant_first_name ASC
      `,
      [today]
    );
    return res.json({ success: true, date: today, trial_sessions: rows });
  } catch (err) {
    console.error('Trial coach email poll error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load today trial sessions.' });
  }
});

app.get('/admin/trial-sessions-completed-pending-coach-assignment-email', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const today = req.query.date || getDateStringInTimeZone(new Date());

  try {
    const { rows } = await pool.query(
      `
        SELECT
          ts.*,
          ts.participant_dob::text,
          ts.trial_date::text,
          b.batch_name,
          l.location_name,
          l.address_1 AS location_address_1,
          l.address_2 AS location_address_2,
          l.city AS location_city,
          l.state AS location_state,
          l.zip AS location_zip,
          l.country AS location_country
        FROM trial_sessions ts
        LEFT JOIN batches b ON b.batch_id = ts.batch_id
        LEFT JOIN locations l ON l.location_id = ts.location_id
        WHERE ts.status = 'paid'
          AND ts.converted_to_coaching = false
          AND ts.coach_email_sent_at IS NULL
          AND ts.trial_date <= $1::date
        ORDER BY ts.trial_date ASC, ts.trial_time ASC, ts.created_at ASC
        LIMIT 50
      `,
      [today]
    );
    return res.json({ success: true, date: today, trial_sessions: rows });
  } catch (err) {
    console.error('Trial completed coach assignment email poll error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load completed trial sessions pending coach assignment email.' });
  }
});

app.post('/admin/trial-sessions/send-coach-assignment-emails', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const today = req.body.date || req.query.date || getDateStringInTimeZone(new Date());
  const rawRequestedIds = Array.isArray(req.body.trial_session_ids)
    ? req.body.trial_session_ids
    : [req.body.trial_session_ids];
  const requestedIds = rawRequestedIds
    .map(id => String(id).trim())
    .filter(Boolean);
  const params = [today];
  const idFilter = requestedIds.length ? 'AND ts.trial_session_id = ANY($2::text[])' : '';
  if (requestedIds.length) params.push(requestedIds);

  try {
    const { rows } = await pool.query(
      `
        SELECT
          ts.*,
          ts.participant_dob::text,
          ts.trial_date::text,
          b.batch_name,
          l.location_name
        FROM trial_sessions ts
        LEFT JOIN batches b ON b.batch_id = ts.batch_id
        LEFT JOIN locations l ON l.location_id = ts.location_id
        WHERE ts.status = 'paid'
          AND ts.converted_to_coaching = false
          AND ts.coach_email_sent_at IS NULL
          AND ts.trial_date <= $1::date
          ${idFilter}
        ORDER BY ts.trial_date ASC, ts.trial_time ASC, ts.created_at ASC
        LIMIT 50
      `,
      params
    );

    const sent = [];
    const failed = [];

    for (const trialSession of rows) {
      try {
        const emailResult = await sendTrialCoachAssignmentEmail(req, trialSession);
        await pool.query(
          `UPDATE trial_sessions SET coach_email_sent_at = NOW(), updated_at = NOW()
           WHERE trial_session_id = $1`,
          [trialSession.trial_session_id]
        );
        sent.push({
          trial_session_id: trialSession.trial_session_id,
          recipients: emailResult.recipients,
          copied_recipients: emailResult.copied_recipients,
          form_url: emailResult.form_url
        });
      } catch (err) {
        console.error('Trial coach assignment email send failed:', trialSession.trial_session_id, err);
        failed.push({
          trial_session_id: trialSession.trial_session_id,
          error: err.message || 'Failed to send email.'
        });
      }
    }

    return res.json({ success: failed.length === 0, sent, failed });
  } catch (err) {
    console.error('Trial send coach assignment emails error:', err);
    return res.status(500).json({ success: false, error: 'Failed to send coach assignment emails.' });
  }
});

app.post('/admin/trial-sessions/:trialSessionId/mark-customer-emailed', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  try {
    const { rows } = await pool.query(
      `UPDATE trial_sessions SET customer_email_sent_at = NOW(), updated_at = NOW()
       WHERE trial_session_id = $1
       RETURNING trial_session_id, customer_email_sent_at`,
      [req.params.trialSessionId]
    );
    if (!rows.length) return res.status(404).json({ success: false, error: 'Trial session not found.' });
    return res.json({ success: true, trial_session: rows[0] });
  } catch (err) {
    console.error('Trial mark customer emailed error:', err);
    return res.status(500).json({ success: false, error: 'Failed to mark customer emailed.' });
  }
});

app.post('/admin/trial-sessions/mark-coach-emailed', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const ids = (req.body.trial_session_ids || [])
    .map(id => String(id).trim())
    .filter(Boolean);

  if (!ids.length) return res.status(400).json({ success: false, error: 'trial_session_ids are required.' });

  try {
    const { rows } = await pool.query(
      `UPDATE trial_sessions SET coach_email_sent_at = NOW(), updated_at = NOW()
       WHERE trial_session_id = ANY($1::text[])
       RETURNING trial_session_id, coach_email_sent_at`,
      [ids]
    );
    return res.json({ success: true, trial_sessions: rows });
  } catch (err) {
    console.error('Trial mark coach emailed error:', err);
    return res.status(500).json({ success: false, error: 'Failed to mark coach emailed.' });
  }
});

// -------------------- Coach Batch Assignment APIs --------------------
app.get('/coach/batches', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  try {
    const { rows } = await pool.query(
      `SELECT
         b.batch_id,
         b.location_id,
         b.batch_name,
         b.day,
         b.time,
         b.end_time,
         b.comments,
         l.location_name
       FROM batches b
       LEFT JOIN locations l ON l.location_id = b.location_id
       ORDER BY
         l.location_name ASC,
         CASE b.day
           WHEN 'Monday' THEN 1
           WHEN 'Tuesday' THEN 2
           WHEN 'Wednesday' THEN 3
           WHEN 'Thursday' THEN 4
           WHEN 'Friday' THEN 5
           WHEN 'Saturday' THEN 6
           WHEN 'Sunday' THEN 7
           ELSE 8
         END,
         b.time ASC,
         b.batch_name ASC`
    );
    return res.json({ success: true, batches: rows });
  } catch (err) {
    console.error('Coach batches error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load batches.' });
  }
});

app.get('/coach/unassigned-participants', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const asOfDate = String(req.query.as_of_date || getDateStringInTimeZone(new Date())).trim();
  const participantName = normalizeSearchText(req.query.participant_name || '');
  const cricclubId = normalizeSearchText(req.query.cricclub_id || '');

  if (!/^\d{4}-\d{2}-\d{2}$/.test(asOfDate)) {
    return res.status(400).json({ success: false, error: 'As-of date must use YYYY-MM-DD format.' });
  }

  try {
    const participants = (await fetchActiveParticipants()).filter(participant => {
      const participantMatches = !participantName || normalizeSearchText(participant.participant_name || '').includes(participantName);
      const cricclubMatches = !cricclubId || normalizeSearchText(participant.cricclub_id || '').includes(cricclubId);
      return participantMatches && cricclubMatches;
    });
    const assignmentMap = await getCurrentBatchAssignments(participants.map(p => p.subscription_id), asOfDate);
    const unassigned = participants.filter(p => !assignmentMap.has(p.subscription_id));

    return res.json({ success: true, as_of_date: asOfDate, participants: unassigned });
  } catch (err) {
    console.error('Coach unassigned participants error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load unassigned participants.' });
  }
});

app.get('/coach/participants/search', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const query = String(req.query.q || '').trim().toLowerCase();
  if (query.length < 2) {
    return res.status(400).json({ success: false, error: 'Search must be at least 2 characters.' });
  }

  try {
    const participants = await fetchActiveParticipants();
    const matches = participants.filter(participant => {
      const searchable = [
        participant.participant_name,
        participant.child_first_name,
        participant.child_last_name,
        participant.cricclub_id,
        participant.subscription_id
      ].join(' ').toLowerCase();

      return searchable.includes(query);
    });
    const assignmentMap = await getCurrentBatchAssignments(matches.map(p => p.subscription_id));

    return res.json({
      success: true,
      participants: matches.map(participant => ({
        ...participant,
        current_assignments: assignmentMap.get(participant.subscription_id) || []
      }))
    });
  } catch (err) {
    console.error('Coach participant search error:', err);
    return res.status(500).json({ success: false, error: 'Failed to search participants.' });
  }
});

app.get('/coach/participants/details-search', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const participantName = String(req.query.participant_name || '').trim().toLowerCase();
  const parentName = String(req.query.parent_name || '').trim().toLowerCase();
  const cricclubId = String(req.query.cricclub_id || '').trim().toLowerCase();
  const batchName = String(req.query.batch_name || '').trim().toLowerCase();

  if (!participantName && !parentName && !cricclubId && !batchName) {
    return res.status(400).json({
      success: false,
      error: 'Enter participant name, parent name, CricClub ID, or batch name.'
    });
  }

  try {
    const participants = await fetchActiveParticipants();
    const assignmentMap = await getCurrentBatchAssignments(participants.map(p => p.subscription_id));
    const matches = participants.filter(participant => {
      const assignments = assignmentMap.get(participant.subscription_id) || [];
      const participantMatches = !participantName || String(participant.participant_name || '').toLowerCase().includes(participantName);
      const parentMatches = !parentName || String(participant.parent_name || '').toLowerCase().includes(parentName);
      const cricclubMatches = !cricclubId || String(participant.cricclub_id || '').toLowerCase().includes(cricclubId);
      const batchMatches = !batchName || assignments.some(assignment =>
        String(assignment.batch_name || '').toLowerCase().includes(batchName)
      );

      return participantMatches && parentMatches && cricclubMatches && batchMatches;
    });

    return res.json({
      success: true,
      participants: matches.map(participant => ({
        ...participant,
        current_assignments: assignmentMap.get(participant.subscription_id) || []
      }))
    });
  } catch (err) {
    console.error('Coach participant details search error:', err);
    return res.status(500).json({ success: false, error: 'Failed to search participants.' });
  }
});

app.get('/coach/timesheet/activities', async (req, res) => {
  try {
    const { rows } = await pool.query('SELECT name FROM coach_timesheet_activities WHERE is_active = true ORDER BY name');
    return res.json({ success: true, activities: rows.map(row => row.name) });
  } catch (err) { console.error('Timesheet activities error:', err); return res.status(500).json({ success: false, error: 'Failed to load activities.' }); }
});

app.get('/coach/timesheet/coaches', async (req, res) => {
  try {
    const shop = String(process.env.SHOP || '').trim().replace(/^https?:\/\//, '').replace(/\/$/, '');
    const token = String(process.env.SHOPIFY_ADMIN_TOKEN || '').trim();
    if (!shop || !token) return res.status(503).json({ success: false, error: 'Shopify customer lookup is not configured.' });
    const apiVersion = process.env.SHOPIFY_API_VERSION || '2024-10';
    const response = await fetch(`https://${shop}/admin/api/${apiVersion}/customers/search.json?query=${encodeURIComponent('tag:COACH')}&limit=250`, { headers: { 'X-Shopify-Access-Token': token, 'Content-Type': 'application/json' } });
    if (!response.ok) return res.status(502).json({ success: false, error: 'Could not load coaches from Shopify.' });
    const data = await response.json();
    const coaches = (Array.isArray(data.customers) ? data.customers : [])
      .filter(customer => String(customer.tags || '').split(',').map(tag => tag.trim().toUpperCase()).includes('COACH'))
      .map(customer => ({ id: customer.id, name: String(`${customer.first_name || ''} ${customer.last_name || ''}`).trim() || customer.email }))
      .sort((a, b) => a.name.localeCompare(b.name));
    return res.json({ success: true, coaches });
  } catch (err) { console.error('Timesheet coaches error:', err); return res.status(500).json({ success: false, error: 'Failed to load coaches.' }); }
});

app.get('/coach/timesheet/pto', async (req, res) => {
  try {
    const coachName = String(req.query.coach_name || '').trim();
    const month = String(req.query.month || '').trim();
    const { rows } = await pool.query("SELECT COUNT(*)::int AS used FROM coach_timesheet_entries WHERE coach_name = $1 AND EXTRACT(YEAR FROM period_month) = $2 AND activity = 'Paid Time Off'", [coachName, Number(String(month).slice(0, 4))]);
    return res.json({ success: true, used: rows[0]?.used || 0, available: Math.max(0, 10 - (rows[0]?.used || 0)) });
  } catch (err) { console.error('Timesheet PTO error:', err); return res.status(500).json({ success: false, error: 'Failed to calculate PTO.' }); }
});

app.get('/coach/timesheet/entries', async (req, res) => {
  try {
    const { rows } = await pool.query(`SELECT d.entry_date, d.activities AS activity, d.notes, h.status, h.rejection_comments
      FROM coach_timesheet_headers h LEFT JOIN coach_timesheet_details d ON d.timesheet_id=h.timesheet_id
      WHERE h.coach_name=$1 AND h.period_month=($2 || '-01')::date ORDER BY d.entry_date`, [String(req.query.coach_name || '').trim(), String(req.query.month || '').trim()]);
    return res.json({ success: true, entries: rows, status: rows[0]?.status || 'draft', rejection_comments: rows[0]?.rejection_comments || null });
  } catch (err) { return res.status(500).json({ success: false, error: 'Failed to load saved entries.' }); }
});

app.post('/coach/timesheet', async (req, res) => {
  const coachName = String(req.body.coach_name || '').trim();
  const month = String(req.body.month || '').trim();
  const entries = Array.isArray(req.body.entries) ? req.body.entries : [];
  const submit = req.body.submit === true || req.body.submit === 'true' || req.body.submit === '1';
  if (!coachName || !/^\d{4}-\d{2}$/.test(month) || !entries.length) return res.status(400).json({ success: false, error: 'Coach, month, and entries are required.' });
  const normalizeActivities = entry => Array.isArray(entry.activity) ? entry.activity.map(value => String(value).trim()).filter(Boolean) : String(entry.activity || '').split(',').map(value => value.trim()).filter(Boolean);
  if (entries.some(entry => { const activities = normalizeActivities(entry); return activities.some(activity => activity === 'Paid Time Off' || activity === 'Unpaid Personal Time Off') && activities.length > 1; })) return res.status(400).json({ success: false, error: 'A PTO activity cannot be combined with another activity on the same day.' });
  const ptoCount = entries.filter(entry => normalizeActivities(entry).includes('Paid Time Off')).length;
  if (ptoCount > 10) return res.status(400).json({ success: false, error: 'A maximum of 10 PTO days is allowed per timesheet month.' });
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const { rows: lockedRows } = await client.query("SELECT 1 FROM coach_timesheet_entries WHERE coach_name = $1 AND period_month = ($2 || '-01')::date AND status = 'approved' LIMIT 1", [coachName, month]);
    if (lockedRows.length) { await client.query('ROLLBACK'); return res.status(400).json({ success: false, error: 'This timesheet has already been submitted and is locked.' }); }
    const { rows: existingPtoRows } = await client.query("SELECT COUNT(*)::int AS used FROM coach_timesheet_entries WHERE coach_name = $1 AND EXTRACT(YEAR FROM period_month) = $2 AND period_month <> ($3 || '-01')::date AND activity = 'Paid Time Off'", [coachName, Number(month.slice(0, 4)), month]);
    if ((existingPtoRows[0]?.used || 0) + ptoCount > 10) { await client.query('ROLLBACK'); return res.status(400).json({ success: false, error: 'This coach has reached the annual limit of 10 Paid Time Off days.' }); }
    const headerResult = await client.query(`INSERT INTO coach_timesheet_headers (coach_name, period_month, status, submitted_by, submitted_at, created_by, updated_by)
      VALUES ($1, ($2 || '-01')::date, $3, $1, CASE WHEN $3='submitted' THEN NOW() ELSE NULL END, $1, $1)
      ON CONFLICT (coach_name, period_month) DO UPDATE SET status=EXCLUDED.status, submitted_by=CASE WHEN EXCLUDED.status='submitted' THEN EXCLUDED.submitted_by ELSE coach_timesheet_headers.submitted_by END, submitted_at=CASE WHEN EXCLUDED.status='submitted' THEN NOW() ELSE coach_timesheet_headers.submitted_at END, updated_by=$1, updated_at=NOW()
      RETURNING timesheet_id`, [coachName, month, submit ? 'submitted' : 'draft']);
    const timesheetId = headerResult.rows[0].timesheet_id;
    for (const entry of entries) {
      const activities = normalizeActivities(entry);
      if (!/^\d{4}-\d{2}-\d{2}$/.test(String(entry.date || '')) || !activities.length) continue;
      await client.query(`INSERT INTO coach_timesheet_details (timesheet_id, entry_date, day, activities, notes, created_by, updated_by)
        VALUES ($1, $2::date, TRIM(TO_CHAR($2::date, 'Day')), $3, $4, $5, $5)
        ON CONFLICT (timesheet_id, entry_date) DO UPDATE SET activities=EXCLUDED.activities, notes=EXCLUDED.notes, updated_by=EXCLUDED.updated_by, updated_at=NOW()`,
        [timesheetId, entry.date, activities.join(', '), String(entry.notes || '').trim(), coachName]);
      await client.query(`INSERT INTO coach_timesheet_entries (coach_name, period_month, entry_date, activity, notes, status, submitted_at, rejected_at, rejection_comments, updated_at)
        VALUES ($1, ($2 || '-01')::date, $3::date, $4, $5, $6, CASE WHEN $6 = 'submitted' THEN NOW() ELSE NULL END, NULL, NULL, NOW())
        ON CONFLICT (coach_name, period_month, entry_date) DO UPDATE SET activity = EXCLUDED.activity, notes = EXCLUDED.notes, status = EXCLUDED.status, submitted_at = CASE WHEN EXCLUDED.status = 'submitted' THEN NOW() ELSE coach_timesheet_entries.submitted_at END, rejected_at = NULL, rejection_comments = NULL, updated_at = NOW()`,
        [coachName, month, entry.date, activities.join(', '), String(entry.notes || '').trim(), submit ? 'submitted' : 'draft']);
    }
    const hours = 173.33;
    const periodParts = month.split('-').map(Number);
    const startDate = new Date(Date.UTC(periodParts[0], periodParts[1] - 2, 26));
    const endDate = new Date(Date.UTC(periodParts[0], periodParts[1] - 1, 25));
    const periodDates = [];
    for (const cursor = new Date(startDate); cursor <= endDate; cursor.setUTCDate(cursor.getUTCDate() + 1)) {
      if (cursor.getUTCDay() !== 0) periodDates.push(cursor.toISOString().slice(0, 10));
    }
    const { rows: holidayRows } = await client.query('SELECT from_date::text, to_date::text FROM holidays WHERE to_date >= $1::date AND from_date <= $2::date', [periodDates[0], periodDates[periodDates.length - 1]]);
    const holidayDates = new Set();
    holidayRows.forEach(holiday => { for (const date of getDateRange(holiday.from_date, holiday.to_date)) if (periodDates.includes(date)) holidayDates.add(date); });
    const filledDates = new Set([...holidayDates, ...entries.filter(entry => periodDates.includes(entry.date) && String(entry.activity || '').trim()).map(entry => entry.date)]);
    const workingDays = periodDates.length;
    const unpaidActivity = entries.filter(entry => periodDates.includes(entry.date) && normalizeActivities(entry).includes('Unpaid Personal Time Off')).length;
    const unpaidDays = (workingDays - filledDates.size) + unpaidActivity;
    const hoursPerDay = hours / workingDays;
    const unpaidHours = unpaidDays * hoursPerDay;
    const netHours = hours - unpaidHours;
    await client.query(`INSERT INTO coach_timesheet_summaries
      (coach_name, period_month, working_days, hours, hours_per_day, unpaid_days, unpaid_hours, net_hours, updated_at)
      VALUES ($1, ($2 || '-01')::date, $3, $4, $5, $6, $7, $8, NOW())
      ON CONFLICT (coach_name, period_month) DO UPDATE SET working_days=EXCLUDED.working_days, hours=EXCLUDED.hours,
      hours_per_day=EXCLUDED.hours_per_day, unpaid_days=EXCLUDED.unpaid_days, unpaid_hours=EXCLUDED.unpaid_hours,
      net_hours=EXCLUDED.net_hours, updated_at=NOW()`,
      [coachName, month, workingDays, hours, hoursPerDay, unpaidDays, unpaidHours, netHours]);
    await client.query('COMMIT');
    return res.json({ success: true, summary: { coach_name: coachName, month, working_days: workingDays, hours, hours_per_day: hoursPerDay, unpaid_days: unpaidDays, unpaid_hours: unpaidHours, net_hours: netHours }, pto_used: ptoCount, pto_available: 10 - ptoCount });
  } catch (err) { await client.query('ROLLBACK'); console.error('Timesheet save error:', err); return res.status(500).json({ success: false, error: 'Could not save timesheet.' }); }
  finally { client.release(); }
});

app.post('/coach/timesheet/recall', async (req, res) => {
  const coachName = String(req.body.coach_name || '').trim();
  const month = String(req.body.month || '').trim();
  if (!coachName || !/^\d{4}-\d{2}$/.test(month)) return res.status(400).json({ success: false, error: 'Coach and month are required.' });
  try {
    const result = await pool.query("UPDATE coach_timesheet_headers SET status='draft', submitted_at=NULL, updated_by=$1, updated_at=NOW() WHERE coach_name=$1 AND period_month=($2 || '-01')::date AND status IN ('submitted','rejected')", [coachName, month]);
    if (!result.rowCount) return res.status(400).json({ success: false, error: 'Only submitted or rejected timesheets can be recalled.' });
    await pool.query("UPDATE coach_timesheet_entries SET status='draft', submitted_at=NULL, updated_at=NOW() WHERE coach_name=$1 AND period_month=($2 || '-01')::date", [coachName, month]);
    return res.json({ success: true, status: 'draft' });
  } catch (err) { return res.status(500).json({ success: false, error: 'Could not recall timesheet.' }); }
});

app.post('/coach/timesheet/submit', async (req, res) => {
  const coachName = String(req.body.coach_name || '').trim();
  const month = String(req.body.month || '').trim();
  if (!coachName || !/^\d{4}-\d{2}$/.test(month)) return res.status(400).json({ success: false, error: 'Coach and month are required.' });
  try {
    const result = await pool.query("UPDATE coach_timesheet_headers SET status='submitted', submitted_by=$1, submitted_at=NOW(), updated_by=$1, updated_at=NOW() WHERE coach_name=$1 AND period_month=($2 || '-01')::date AND status IN ('draft','rejected')", [coachName, month]);
    if (!result.rowCount) return res.status(400).json({ success: false, error: 'Save the timesheet before submitting it.' });
    return res.json({ success: true, status: 'submitted' });
  } catch (err) { return res.status(500).json({ success: false, error: 'Could not submit timesheet.' }); }
});

app.get('/admin/timesheets/pending', async (req, res) => {
  if (!requireAdminKey(req, res)) return;
  try { const { rows } = await pool.query("SELECT h.coach_name, h.period_month::text AS month, h.submitted_at, h.status, h.rejection_comments, s.working_days, s.net_hours, ((h.period_month - INTERVAL '1 month') + INTERVAL '25 days' - ((h.period_month - INTERVAL '1 month') + INTERVAL '0 days') + INTERVAL '1 day')::int AS total_days, s.unpaid_days, COALESCE(p.paid_days,0)::int AS paid_days FROM coach_timesheet_headers h LEFT JOIN coach_timesheet_summaries s ON s.coach_name=h.coach_name AND s.period_month=h.period_month LEFT JOIN (SELECT coach_name, period_month, COUNT(*)::int AS paid_days FROM coach_timesheet_entries WHERE activity='Paid Time Off' GROUP BY coach_name, period_month) p ON p.coach_name=h.coach_name AND p.period_month=h.period_month WHERE h.status IN ('submitted','rejected') ORDER BY h.submitted_at DESC NULLS LAST, h.updated_at DESC"); return res.json({ success: true, timesheets: rows }); }
  catch (err) { return res.status(500).json({ success: false, error: 'Failed to load pending timesheets.' }); }
});

app.post('/admin/timesheets/:coach/:month/approve', async (req, res) => {
  if (!requireAdminKey(req, res)) return;
  try { await pool.query("INSERT INTO coach_timesheet_headers (coach_name, period_month, status, approved_by, approved_at, created_by, updated_by) VALUES ($1, ($2 || '-01')::date, 'approved', 'admin', NOW(), 'admin', 'admin') ON CONFLICT (coach_name, period_month) DO UPDATE SET status='approved', approved_by='admin', approved_at=NOW(), updated_by='admin', updated_at=NOW()", [req.params.coach, req.params.month]); await pool.query("UPDATE coach_timesheet_entries SET status='approved', updated_at=NOW() WHERE coach_name=$1 AND period_month=($2 || '-01')::date", [req.params.coach, req.params.month]); return res.json({ success: true, status: 'approved' }); }
  catch (err) { return res.status(500).json({ success: false, error: 'Failed to approve timesheet.' }); }
});

app.post('/admin/timesheets/:coach/:month/reject', async (req, res) => {
  if (!requireAdminKey(req, res)) return;
  const comments = String(req.body.comments || '').trim();
  if (!comments) return res.status(400).json({ success: false, error: 'Rejection comments are required.' });
  try { await pool.query("INSERT INTO coach_timesheet_headers (coach_name, period_month, status, rejected_by, rejected_at, rejection_comments, created_by, updated_by) VALUES ($1, ($2 || '-01')::date, 'rejected', 'admin', NOW(), $3, 'admin', 'admin') ON CONFLICT (coach_name, period_month) DO UPDATE SET status='rejected', rejected_by='admin', rejected_at=NOW(), rejection_comments=$3, updated_by='admin', updated_at=NOW()", [req.params.coach, req.params.month, comments]); await pool.query("UPDATE coach_timesheet_entries SET status='rejected', rejected_at=NOW(), rejection_comments=$3, updated_at=NOW() WHERE coach_name=$1 AND period_month=($2 || '-01')::date", [req.params.coach, req.params.month, comments]); return res.json({ success: true, status: 'rejected', comments }); }
  catch (err) { return res.status(500).json({ success: false, error: 'Failed to reject timesheet.' }); }
});

app.get('/coach/vacation-report', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const today = getDateStringInTimeZone(new Date());
  const fromDate = String(req.query.from_date || today).trim();
  const toDate = String(req.query.to_date || fromDate).trim();

  if ((fromDate && !/^\d{4}-\d{2}-\d{2}$/.test(fromDate)) || (toDate && !/^\d{4}-\d{2}-\d{2}$/.test(toDate))) {
    return res.status(400).json({ success: false, error: 'Dates must use YYYY-MM-DD format.' });
  }

  if (fromDate && toDate && toDate < fromDate) {
    return res.status(400).json({ success: false, error: 'To date must be after or equal to from date.' });
  }

  try {
    const params = [];
    const where = [];

    if (fromDate) {
      params.push(fromDate);
      where.push(`vr.to_date >= $${params.length}::date`);
    }

    if (toDate) {
      params.push(toDate);
      where.push(`vr.from_date <= $${params.length}::date`);
    }

    const sql = `
      SELECT
        vr.id,
        vr.customer_id,
        vr.child_name,
        vr.from_date::text,
        vr.to_date::text,
        vr.shift_days,
        vr.reason,
        vr.product_title,
        vr.subscription_id,
        vr.billing_attempt_id
      FROM vacation_requests vr
      ${where.length ? `WHERE ${where.join(' AND ')}` : ''}
      ORDER BY vr.from_date DESC, vr.to_date DESC, vr.child_name ASC
    `;
    const { rows } = await pool.query(sql, params);
    const vacations = await enrichVacationRowsWithParticipantDetails(rows);

    return res.json({
      success: true,
      count: vacations.length,
      vacations
    });
  } catch (err) {
    console.error('Coach vacation report error:', err);
    return res.status(500).json({ success: false, error: 'Failed to load vacation report.' });
  }
});

app.post('/coach/batch-assignments', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  try {
    const result = await saveBatchAssignments({
      subscriptionId: String(req.body.subscription_id || '').trim(),
      batchIds: req.body.batch_ids,
      fromDate: req.body.from_date || null,
      closeExisting: false
    });

    return res.json({ success: true, assignment: result });
  } catch (err) {
    console.error('Coach batch assignment create error:', err);
    return res.status(400).json({ success: false, error: err.message || 'Failed to save batch assignment.' });
  }
});

app.put('/coach/batch-assignments', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  try {
    const result = await saveBatchAssignments({
      subscriptionId: String(req.body.subscription_id || '').trim(),
      batchIds: req.body.batch_ids,
      fromDate: req.body.from_date || null,
      closeExisting: true
    });

    return res.json({ success: true, assignment: result });
  } catch (err) {
    console.error('Coach batch assignment update error:', err);
    return res.status(400).json({ success: false, error: err.message || 'Failed to update batch assignment.' });
  }
});

app.post('/coach/batch-assignments/bulk', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const assignments = Array.isArray(req.body.assignments) ? req.body.assignments : [];
  const fromDate = req.body.from_date || getDateStringInTimeZone(new Date());
  const replaceExisting = req.body.replace_existing === true;
  const dryRun = req.body.dry_run === true;

  if (!assignments.length) {
    return res.status(400).json({ success: false, error: 'Assignments are required.' });
  }

  if (!/^\d{4}-\d{2}-\d{2}$/.test(fromDate)) {
    return res.status(400).json({ success: false, error: 'From date must use YYYY-MM-DD format.' });
  }

  try {
    const [participants, batchResult] = await Promise.all([
      fetchActiveParticipants(),
      pool.query('SELECT batch_id, batch_name FROM batches')
    ]);
    const batchMap = new Map();

    for (const batch of batchResult.rows) {
      const normalizedBatchName = normalizeProductName(batch.batch_name || '');
      if (!batchMap.has(normalizedBatchName)) batchMap.set(normalizedBatchName, []);
      batchMap.get(normalizedBatchName).push(batch);
    }

    const results = [];
    let assignedCount = 0;
    let failedCount = 0;

    for (const assignment of assignments) {
      const participantName = String(assignment.participant_name || '').trim();
      const productTitle = String(assignment.product_title || '').trim();
      const batchNames = [
        assignment.day1_batch || assignment.batch_day_1 || assignment.batch_1,
        assignment.day2_batch || assignment.batch_day_2 || assignment.batch_2
      ].filter(Boolean).map(value => String(value).trim());

      const result = {
        participant_name: participantName,
        product_title: productTitle,
        batch_names: batchNames,
        status: dryRun ? 'preview' : 'assigned'
      };

      try {
        if (!participantName) throw new Error('Participant name is required.');
        if (!batchNames.length) throw new Error('At least one batch is required.');

        const participantMatches = participants.filter(participant =>
          normalizeSearchText(participant.participant_name || '') === normalizeSearchText(participantName)
        );
        const productMatches = productTitle
          ? participantMatches.filter(participant =>
              normalizeProductName(participant.product_title || '') === normalizeProductName(productTitle)
            )
          : participantMatches;

        if (!productMatches.length) throw new Error('No active participant subscription matched.');
        if (productMatches.length > 1) throw new Error('Multiple active participant subscriptions matched.');

        const batchIds = [];
        for (const batchName of batchNames) {
          const matches = batchMap.get(normalizeProductName(batchName)) || [];
          if (!matches.length) throw new Error(`Batch not found: ${batchName}`);
          if (matches.length > 1) throw new Error(`Multiple batches matched: ${batchName}`);
          batchIds.push(matches[0].batch_id);
        }

        result.subscription_id = productMatches[0].subscription_id;
        result.batch_ids = batchIds;

        if (!dryRun) {
          await saveBatchAssignments({
            subscriptionId: productMatches[0].subscription_id,
            batchIds,
            fromDate,
            closeExisting: replaceExisting
          });
        }

        assignedCount += 1;
      } catch (err) {
        result.status = 'failed';
        result.error = err.message || 'Failed to assign batches.';
        failedCount += 1;
      }

      results.push(result);
    }

    return res.json({
      success: true,
      dry_run: dryRun,
      from_date: fromDate,
      replace_existing: replaceExisting,
      assigned_count: assignedCount,
      failed_count: failedCount,
      results
    });
  } catch (err) {
    console.error('Coach bulk batch assignment error:', err);
    return res.status(500).json({ success: false, error: 'Failed to process bulk batch assignments.' });
  }
});

// -------------------- Admin Bulk Holiday/Coaching Credit --------------------
app.post('/admin/bulk-credit', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const productTitle = (req.body.product_title || '').trim();
  const fromDate = req.body.from_date || null;
  const toDate = req.body.to_date || null;
  const dryRun = req.body.dry_run !== false;
  let creditDays = Number(req.body.credit_days || 0);

  if (!productTitle) {
    return res.status(400).json({ success: false, error: 'Product is required.' });
  }

  if ((!creditDays || Number.isNaN(creditDays)) && fromDate && toDate) {
    creditDays = daysBetweenInclusive(fromDate, toDate);
  }

  if (!Number.isInteger(creditDays) || creditDays < 1 || creditDays > 365) {
    return res.status(400).json({
      success: false,
      error: 'Credit days must be a whole number between 1 and 365.'
    });
  }

  if ((fromDate && !toDate) || (!fromDate && toDate)) {
    return res.status(400).json({
      success: false,
      error: 'Please provide both from date and to date, or provide only number of days.'
    });
  }

  if (fromDate && toDate && toDate < fromDate) {
    return res.status(400).json({
      success: false,
      error: 'To date must be after or equal to from date.'
    });
  }

  const requestedProduct = normalizeProductName(productTitle);
  const results = [];
  let matchedCount = 0;
  let updatedCount = 0;
  let failedCount = 0;

  try {
    const subscriptions = await fetchActiveSealSubscriptions();

    for (const sub of subscriptions) {
      try {
        const listMatchedItem = findSubscriptionItemByProduct(sub, requestedProduct);
        if (Array.isArray(sub.items) && sub.items.length > 0 && !listMatchedItem) {
          continue;
        }

        const detail = await fetchSealSubscriptionDetail(sub.id);
        if (!isActiveSubscription({ status: detail.status || sub.status })) continue;

        const matchedItem = (detail.items || []).find(item =>
          normalizeProductName(item.title || '') === requestedProduct
        ) || listMatchedItem;
        if (!matchedItem) continue;

        matchedCount += 1;

        const nextAttempt = getNextUnpaidBillingAttempt(detail.billing_attempts || []);
        if (!nextAttempt) {
          failedCount += 1;
          results.push({
            subscription_id: sub.id,
            product_title: matchedItem.title || '',
            status: 'skipped',
            error: 'No upcoming unpaid billing attempt found.'
          });
          continue;
        }

        if (!nextAttempt.id) {
          failedCount += 1;
          results.push({
            subscription_id: sub.id,
            product_title: matchedItem.title || '',
            status: 'skipped',
            error: 'Upcoming billing attempt is missing an ID.'
          });
          continue;
        }

        const newPaymentDate = addDaysToDateString(nextAttempt.date, creditDays);
        const result = {
          subscription_id: sub.id,
          product_title: matchedItem.title || '',
          email: detail.email || '',
          billing_attempt_id: nextAttempt.id || null,
          original_payment_date: nextAttempt.date,
          new_payment_date: newPaymentDate,
          credit_days: creditDays,
          status: dryRun ? 'preview' : 'updated'
        };

        if (!dryRun) {
          await rescheduleSealBillingAttempt({
            billingAttemptId: nextAttempt.id,
            subscriptionId: sub.id,
            date: newPaymentDate
          });
          updatedCount += 1;
        }

        results.push(result);
      } catch (err) {
        failedCount += 1;
        results.push({
          subscription_id: sub.id,
          status: 'failed',
          error: err.message || 'Failed to process subscription.'
        });
      }
    }

    const insertSql = `
      INSERT INTO bulk_credit_requests
      (product_title, from_date, to_date, credit_days, dry_run, matched_count, updated_count, failed_count, results)
      VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb)
      RETURNING id
    `;
    const insertParams = [
      productTitle,
      fromDate,
      toDate,
      creditDays,
      dryRun,
      matchedCount,
      updatedCount,
      failedCount,
      JSON.stringify(results)
    ];
    const insertResult = await pool.query(insertSql, insertParams);

    return res.json({
      success: true,
      dry_run: dryRun,
      bulk_credit_id: insertResult.rows[0].id,
      product_title: productTitle,
      from_date: fromDate,
      to_date: toDate,
      credit_days: creditDays,
      matched_count: matchedCount,
      updated_count: updatedCount,
      failed_count: failedCount,
      results
    });
  } catch (err) {
    console.error('Admin bulk credit error:', err);
    return res.status(500).json({ success: false, error: 'Failed to process bulk credit.' });
  }
});

// -------------------- Enrollments (combined endpoint) --------------------
app.get('/enrollments', async (req, res) => {
  const email = req.query.email;
  if (!email) return res.status(400).json({ success: false, error: 'Missing email' });

  try {
    const subsResponse = await fetch(`https://app.sealsubscriptions.com/shopify/merchant/api/subscriptions?query=${encodeURIComponent(email)}`, {
      headers: { 'X-Seal-Token': SEAL_TOKEN, 'Content-Type': 'application/json' },
    });

    if (!subsResponse.ok) {
      const txt = await subsResponse.text();
      return res.status(subsResponse.status).json({ success: false, error: `Seal API error: ${txt}` });
    }

    const subsData = await subsResponse.json();
    // 2026-04-25: Only return active Seal subscriptions so vacation dropdowns do not show inactive enrollments.
    const subs = (subsData.payload?.subscriptions || []).filter(isActiveSubscription);
    const now = new Date();
    const enrollments = [];

    for (const sub of subs) {
      try {
        const detailResponse = await fetch(`https://app.sealsubscriptions.com/shopify/merchant/api/subscription?id=${encodeURIComponent(sub.id)}`, {
          headers: { 'X-Seal-Token': SEAL_TOKEN, 'Content-Type': 'application/json' },
        });

        if (!detailResponse.ok) {
          const errText = await detailResponse.text();
          console.error(`Seal detail fetch failed for ${sub.id}: ${errText}`);
          continue;
        }

        const detailData = await detailResponse.json();
        const detail = detailData.payload || {};
        if (!isActiveSubscription({ status: detail.status || sub.status })) continue;
        if (!detail.items || detail.items.length === 0) continue;

        const item = detail.items[0];
        const props = item.properties || [];
        const getProp = (key) => {
          const searchKey = key.trim().toLowerCase();

          for (const p of props) {
            const normalized = (p.key || '').replace(/:+$/, '').trim().toLowerCase();
            if (normalized === searchKey) return p.value || "";
          }

          return "";
        };

        const billingAttempts = detail.billing_attempts || [];
        const nextAttempt = billingAttempts.find(a => new Date(a.date) >= now) || null;

        const paymentAmount = item.final_price || item.price || detail.final_amount || '';
        const normalizedAttempts = billingAttempts
          .filter(attempt => attempt.date)
          .map(attempt => ({
            id: attempt.id || null,
            date: attempt.date,
            completed_at: attempt.completed_at || '',
            status: attempt.status || '',
            order_id: attempt.order_id || ''
          }))
          .sort((a, b) => new Date(a.date) - new Date(b.date));

        const paymentHistory = [];
        if (detail.order_placed || detail.order_id) {
          paymentHistory.push({
            billing_attempt_id: null,
            order_id: detail.order_id || '',
            payment_date: detail.order_placed || '',
            amount: paymentAmount
          });
        }
        for (const attempt of normalizedAttempts) {
          const status = String(attempt.status || '').toLowerCase();
          if (!attempt.order_id && status !== 'completed' && !attempt.completed_at) continue;
          if (attempt.order_id && paymentHistory.some(payment => String(payment.order_id) === String(attempt.order_id))) continue;
          paymentHistory.push({
            billing_attempt_id: attempt.id,
            order_id: attempt.order_id,
            payment_date: attempt.completed_at || attempt.date,
            amount: paymentAmount
          });
        }
        const recentPaymentHistory = paymentHistory
          .sort((a, b) => new Date(a.payment_date) - new Date(b.payment_date))
          .slice(-5);

        enrollments.push({
          subscription_id: sub.id,
          status: detail.status || sub.status || "",
          product_title: item.title || "",
          participant_name: getProp('Participant Name') || `${getProp('Child First Name')} ${getProp('Child Last Name')}`.trim(),
          child_first_name: getProp('Child First Name'),
          child_last_name: getProp('Child Last Name'),
          cricclub_id: getProp('Child CricClub ID'),
          program: getProp('Program Level') || item.title || "",
          payment_frequency: getProp('Billing Interval') || sub.billing_interval || "",
          next_payment_date: nextAttempt?.date || "",
          next_billing_attempt_id: nextAttempt?.id || null,
          next_payment_amount: paymentAmount !== '' ? `$${paymentAmount}` : "",
          parent_email: email,
          payment_history: recentPaymentHistory,
          billing_attempts: normalizedAttempts,
          vacations: []
        });
      } catch (innerErr) {
        console.error('Error processing subscription detail for', sub.id, innerErr);
        continue;
      }
    }

    const assignmentMap = await getCurrentBatchAssignments(enrollments.map(enrollment => String(enrollment.subscription_id)));
    for (const enrollment of enrollments) {
      enrollment.current_assignments = assignmentMap.get(String(enrollment.subscription_id)) || [];
    }

    if (enrollments.length) {
      const subscriptionIds = enrollments.map(enrollment => String(enrollment.subscription_id));
      const { rows: vacationRows } = await pool.query(
        `SELECT subscription_id, billing_attempt_id, from_date::text, to_date::text,
                number_of_days, calendar_days, holiday_days, shift_days, holiday_details
         FROM vacation_requests
         WHERE subscription_id = ANY($1::text[])
         ORDER BY from_date ASC`,
        [subscriptionIds]
      );
      const vacationsBySubscription = new Map();
      for (const vacation of vacationRows) {
        const key = String(vacation.subscription_id);
        if (!vacationsBySubscription.has(key)) vacationsBySubscription.set(key, []);
        vacationsBySubscription.get(key).push(vacation);
      }
      for (const enrollment of enrollments) {
        enrollment.vacations = vacationsBySubscription.get(String(enrollment.subscription_id)) || [];
      }
    }

    const orderIds = enrollments.flatMap(enrollment =>
      (enrollment.payment_history || []).map(payment => payment.order_id)
    );
    const orderNames = await getShopifyOrderNames(orderIds);
    for (const enrollment of enrollments) {
      for (const payment of enrollment.payment_history || []) {
        payment.order_number = orderNames.get(String(payment.order_id || '')) || String(payment.order_id || '').replace(/^#/, '');
      }
    }

    // 2026-04-25: Sort active enrollments by child name for consistent dropdown ordering.
    enrollments.sort((a, b) => {
      const nameA = `${a.child_first_name || ''} ${a.child_last_name || ''}`.trim();
      const nameB = `${b.child_first_name || ''} ${b.child_last_name || ''}`.trim();
      return nameA.localeCompare(nameB, undefined, { sensitivity: 'base' });
    });

    return res.json({ success: true, enrollments });
  } catch (err) {
    console.error('Error in /enrollments:', err);
    return res.status(500).json({ success: false, error: err.message });
  }
});

// -------------------- Fetch vacations for a child --------------------
app.get('/vacations', async (req, res) => {
  const { customer_id, child_name } = req.query;
  if (!customer_id || !child_name) {
    return res.status(400).json({ success: false, error: 'Missing parameters' });
  }

  try {
    const sql = `
      SELECT from_date::text, to_date::text, shift_days, reason, product_title,
             number_of_days, calendar_days, holiday_days, holiday_details
      FROM vacation_requests
      WHERE customer_id = $1 AND child_name = $2
      ORDER BY from_date DESC
    `;
    const { rows } = await pool.query(sql, [customer_id, child_name]);
    return res.json({ success: true, vacations: rows });
  } catch (err) {
    console.error('Error fetching vacations:', err);
    return res.status(500).json({ success: false, error: 'Database error' });
  }
});

// SG Mail
const sgMail = require('@sendgrid/mail');
const PDFDocument = require('pdfkit');
sgMail.setApiKey(process.env.SENDGRID_API_KEY);

const escapeHtml = (value = '') =>
  String(value ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');

const parseEmailList = (value = '') =>
  String(value || '')
    .split(',')
    .map(email => email.trim())
    .filter(Boolean);

const getEmailFrom = () => {
  const raw = String(process.env.WAIVER_EMAIL_FROM || process.env.EMAIL_FROM || '').trim();
  const match = raw.match(/^(.*?)<([^>]+)>$/);
  if (match) {
    return {
      name: match[1].trim().replace(/^"|"$/g, '') || 'MLCA Coaching',
      email: match[2].trim()
    };
  }
  return raw;
};

const getSendgridErrorDetails = (err) => {
  const body = err?.response?.body;
  if (body?.errors?.length) {
    return body.errors.map(error => error.message).join('; ');
  }
  if (body) return JSON.stringify(body);
  return err?.message || 'Unknown email error';
};

const getMailchimpServerPrefix = () => {
  const configured = String(process.env.MAILCHIMP_SERVER_PREFIX || '').trim();
  if (configured) return configured;

  const apiKey = String(process.env.MAILCHIMP_API_KEY || '').trim();
  const suffix = apiKey.split('-').pop();
  return suffix && suffix !== apiKey ? suffix : '';
};

const getMailchimpErrorDetails = async (response) => {
  const text = await response.text().catch(() => '');
  if (!text) return `${response.status} ${response.statusText}`;
  try {
    const parsed = JSON.parse(text);
    return parsed.detail || parsed.title || text;
  } catch (_) {
    return text;
  }
};

async function subscribeWaiverContactToMailchimp(waiver = {}) {
  if (!parseBoolean(waiver.mailing_list)) {
    return { skipped: true, reason: 'mailing_list_not_checked' };
  }

  const apiKey = String(process.env.MAILCHIMP_API_KEY || '').trim();
  const audienceId = String(process.env.MAILCHIMP_AUDIENCE_ID || process.env.MAILCHIMP_LIST_ID || '').trim();
  const serverPrefix = getMailchimpServerPrefix();
  const email = String(waiver.parent_email || '').trim().toLowerCase();

  if (!apiKey || !audienceId || !serverPrefix) {
    return { skipped: true, reason: 'mailchimp_not_configured' };
  }

  if (!email) {
    return { skipped: true, reason: 'missing_email' };
  }

  const subscriberHash = crypto.createHash('md5').update(email).digest('hex');
  const url = `https://${serverPrefix}.api.mailchimp.com/3.0/lists/${encodeURIComponent(audienceId)}/members/${subscriberHash}`;
  const auth = Buffer.from(`anystring:${apiKey}`).toString('base64');
  const payload = {
    email_address: email,
    status_if_new: 'subscribed',
    status: 'subscribed',
    merge_fields: {
      FNAME: String(waiver.parent_first_name || '').trim(),
      LNAME: String(waiver.parent_last_name || '').trim(),
      PHONE: String(waiver.parent_mobile || '').trim()
    },
    tags: ['Waiver Mailing List']
  };

  const response = await fetch(url, {
    method: 'PUT',
    headers: {
      Authorization: `Basic ${auth}`,
      'Content-Type': 'application/json'
    },
    body: JSON.stringify(payload)
  });

  if (!response.ok) {
    throw new Error(await getMailchimpErrorDetails(response));
  }

  const result = await response.json();
  return {
    success: true,
    email_address: result.email_address || email,
    status: result.status || 'subscribed'
  };
}

const getClientIpAddress = (req) => {
  const forwardedFor = req.headers['x-forwarded-for'];
  if (forwardedFor) return String(forwardedFor).split(',')[0].trim();
  return req.headers['x-real-ip'] || req.ip || req.socket?.remoteAddress || '';
};

const COACHING_WAIVER_TITLE = 'StarSportsUS LLC Indoor Sports Facility / StarSportsUS Cricket Academy';
const COACHING_WAIVER_ITEMS = [
  'This form is valid for a minimum of six months from the date of signing.',
  'I the undersigned Participant / Parent or Guardian of the Participant recognize and acknowledge that activities at the StarSportsUS LLC indoor sports facility / StarSportsUS Cricket Academy could involve serious risk of injury or possibly accidental death.',
  'I understand that there may be unforeseeable risks and such risks shall be assumed and are understood by the undersigned.',
  'I authorize the employees, partners or coaches of StarSportsUS LLC / StarSportsUS Cricket Academy to call for Emergency Services for myself or my child/children. I authorize an attending physician at a hospital to administer necessary emergency medical care, and I accept responsibility for payment of any and all treatment provided, including emergency rescue services.',
  'I hereby waive, release, indemnify, absolve and hold harmless StarSportsUS LLC / StarSportsUS Cricket Academy, the organizers, sponsors, representatives, partners, coaches, and other participants, for any claim arising out of injury or accidental death to me / my child.',
  'I assume all risks, liabilities and hazards incidental to participating in an instructional clinic, practice session, bowling / pitching machine practice and / or party / function at StarSportsUS LLC / StarSportsUS Cricket Academy.',
  'I hereby acknowledge and agree that participation in any activity at StarSportsUS Cricket Academy comes with inherent risks. I have full knowledge and understanding of the inherent risks associated with participation, including but in no way limited to: (1) slips, trips, and falls, (2) athletic injuries, and (3) illness, including exposure to and infection with viruses or bacteria.',
  'I further acknowledge that the preceding list is not inclusive of all possible risks associated with participation and that said list in no way limits the operation of this Agreement.',
  'Coronavirus / COVID-19 Warning & Disclaimer - Coronavirus, COVID-19 and its variants are extremely contagious and spread easily through person-to-person contact. Participating in any activity at StarSportsUS Cricket Academy or accessing its facilities could increase the risk of infection. StarSportsUS Cricket Academy in no way warrants that infection will not occur through participation in any activity at the Academy.',
  'I further certify that I am in good health and have no conditions or impairments that would preclude my safe participation in any activity or service at StarSportsUS Cricket Academy. I agree to follow the StarSportsUS Cricket Academy health and safety policies as written.',
  'I will produce proof of vaccination if asked by an authorized StarSportsUS Cricket Academy official.'
];
const DEFAULT_WAIVER_TEXT = COACHING_WAIVER_ITEMS.join('\n\n');

const DEFAULT_COACHING_TERMS_TITLE = 'Coaching Enrollment Terms and Conditions';
const DEFAULT_COACHING_TERMS_TEXT = `<ol>
<li><strong>Year-round program.</strong> Coaching is offered year-round. Families are encouraged, but not required, to commit for at least one quarter.</li>
<li><strong>Recurring payments.</strong> I authorize recurring charges according to the participant's program level and billing option selected at checkout, plus applicable taxes. Charges continue until cancellation is requested and processed under this policy.</li>
<li><strong>Cancellation.</strong> Customers must submit a cancellation request through the Academy's official contact method at least five calendar days before the next scheduled payment. An Academy administrator will process the request, and cancellation takes effect at the end of the current paid period.</li>
<li><strong>Late cancellation requests.</strong> If a request is received fewer than five calendar days before the next payment, that payment may still be processed and cancellation will take effect at the end of the newly paid period.</li>
<li><strong>Processed payments.</strong> Payments already processed are non-refundable and are not prorated, except where required by law or expressly approved by the Academy.</li>
<li><strong>Participant absences.</strong> No refund or credit is provided for sessions missed because of personal conflicts, travel, short-term illness, or other participant circumstances.</li>
<li><strong>Extended medical absence.</strong> A participant medically unable to attend for more than three consecutive weeks may request a vacation credit by submitting the Academy's Vacation Credit Request and supporting documentation from a licensed medical provider. Approved credits apply to future coaching fees and are not cash refunds.</li>
<li><strong>Scheduled holidays.</strong> Fees account for published closures including Thanksgiving, Christmas, New Year's Day, Memorial Day, Independence Day, and Labor Day. No refund or credit is provided for these scheduled closures.</li>
<li><strong>Academy-canceled sessions.</strong> If the Academy cancels a session outside its published calendar, it will make reasonable efforts to provide a makeup class or may issue an account credit.</li>
<li><strong>Program changes.</strong> The Academy may reasonably change coaches, groups, locations, schedules, or program placement and will provide notice of material changes when practicable.</li>
<li><strong>Conduct and safety.</strong> Participants and parents must behave respectfully and follow all facility, supervision, pickup, drop-off, training-area, and emergency procedures. Unsafe, abusive, threatening, discriminatory, or harassing conduct may result in removal or termination of enrollment.</li>
<li><strong>Communication.</strong> Scheduling, payments, complaints, program changes, and Academy service requests must use official Academy channels. Nothing in these terms restricts a customer's right to provide an honest review or contact an appropriate authority.</li>
<li><strong>Failed payments.</strong> A declined, revoked, expired, disputed, or unsuccessful payment is not a cancellation request and does not create eligibility for a vacation or medical credit. The account becomes past due and participation may be suspended until payment is resolved or enrollment is formally canceled.</li>
<li><strong>Payment update and manual processing.</strong> The customer has five calendar days after notice of a failed payment to update the payment method and resolve the balance. If the payment is not resolved and Academy staff must manually contact the customer, review the account, issue an invoice, or restore enrollment, a one-time $25 failed-payment administration fee may be added for that failed billing cycle. It will not apply when the failure resulted from an Academy, Shopify, Seal, or payment-processing error and may be waived in documented exceptional circumstances.</li>
<li><strong>Reactivation.</strong> Before participation resumes, the customer must provide a valid payment method, pay legitimately outstanding coaching charges and any applicable disclosed administration fee, and receive confirmation from an Academy administrator.</li>
<li><strong>Medical information.</strong> Parents must provide accurate emergency-contact and relevant medical information, keep it current, and promptly report injuries or suspected concussions. The Academy may remove a participant from activity when reasonably necessary for safety.</li>
<li><strong>Volunteering.</strong> Volunteer assistance is welcomed but optional and is not a condition of enrollment.</li>
<li><strong>Separate agreements.</strong> I confirm that I have separately reviewed and accepted the current Liability Waiver. Media consent, when requested, is a separate choice and declining it will not affect enrollment.</li>
</ol>`;

const decodeHtmlEntities = (value = '') =>
  String(value || '')
    .replace(/&nbsp;/g, ' ')
    .replace(/&amp;/g, '&')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'");

const htmlToPlainWaiverText = (value = '') =>
  decodeHtmlEntities(String(value || '')
    .replace(/<\s*br\s*\/?>/gi, '\n')
    .replace(/<\s*\/\s*(p|div|h[1-6]|li|tr|table|ul|ol)\s*>/gi, '\n')
    .replace(/<\s*(p|div|h[1-6]|li|tr|table|ul|ol)(\s[^>]*)?>/gi, '\n')
    .replace(/<[^>]+>/g, ''))
    .replace(/\r/g, '')
    .replace(/[ \t]+\n/g, '\n')
    .replace(/\n{3,}/g, '\n\n')
    .trim();

const normalizeWaiverTextItems = (value) => {
  if (Array.isArray(value)) {
    return value.map(item => htmlToPlainWaiverText(item)).filter(Boolean);
  }

  return htmlToPlainWaiverText(value)
    .split(/\n\s*\n|\r?\n/)
    .map(item => item.replace(/^\s*\d+[\).]\s*/, '').trim())
    .filter(Boolean);
};

const getWaiverAgreementTitle = (waiver = {}) =>
  String(waiver.waiver_title || COACHING_WAIVER_TITLE).trim() || COACHING_WAIVER_TITLE;

const getWaiverAgreementItems = (waiver = {}) => {
  const items = normalizeWaiverTextItems(waiver.waiver_items || waiver.waiver_text);
  return items.length ? items : COACHING_WAIVER_ITEMS;
};

const isHtmlContent = (value = '') => /<\s*[a-z][\s\S]*>/i.test(String(value || ''));

const parseStyleAttribute = (attrs = '') => {
  const styleMatch = String(attrs || '').match(/\sstyle=(["'])(.*?)\1/i);
  const style = styleMatch ? styleMatch[2].toLowerCase() : '';
  return {
    align: style.includes('text-align:center') ? 'center' : style.includes('text-align:right') ? 'right' : 'left',
    bold: /font-weight\s*:\s*(bold|[6-9]00)/i.test(style),
    italic: /font-style\s*:\s*italic/i.test(style),
    underline: /text-decoration[^;]*underline/i.test(style)
  };
};

const stripHtmlForPdf = (value = '') =>
  htmlToPlainWaiverText(value).replace(/\n{3,}/g, '\n\n');

const buildWaiverTextBlocks = (value = '') => {
  const content = String(value || DEFAULT_WAIVER_TEXT);
  if (!isHtmlContent(content)) {
    return stripHtmlForPdf(content)
      .split(/\n{2,}/)
      .map(text => ({ type: 'paragraph', text: text.trim(), align: 'left' }))
      .filter(block => block.text);
  }

  const blocks = [];
  const blockRegex = /<(h[1-6]|p|div|li)([^>]*)>([\s\S]*?)<\/\1>/gi;
  let match;
  while ((match = blockRegex.exec(content))) {
    const tag = match[1].toLowerCase();
    const attrs = match[2] || '';
    const inner = match[3] || '';
    const text = stripHtmlForPdf(inner).trim();
    if (!text) continue;

    const inline = {
      bold: /<(strong|b)\b/i.test(inner),
      italic: /<(em|i)\b/i.test(inner),
      underline: /<u\b/i.test(inner)
    };
    const style = parseStyleAttribute(attrs);
    blocks.push({
      type: tag.startsWith('h') ? 'heading' : tag === 'li' ? 'listItem' : 'paragraph',
      text,
      align: style.align,
      bold: style.bold || inline.bold || tag.startsWith('h'),
      italic: style.italic || inline.italic,
      underline: style.underline || inline.underline
    });
  }

  if (!blocks.length) {
    return stripHtmlForPdf(content)
      .split(/\n{2,}/)
      .map(text => ({ type: 'paragraph', text: text.trim(), align: 'left' }))
      .filter(block => block.text);
  }

  return blocks;
};

const ensurePdfSpace = (doc, needed = 70) => {
  if (doc.y > doc.page.height - doc.page.margins.bottom - needed) {
    doc.addPage();
  }
};

const getPdfFontName = ({ bold, italic } = {}) => {
  if (bold && italic) return 'Helvetica-BoldOblique';
  if (bold) return 'Helvetica-Bold';
  if (italic) return 'Helvetica-Oblique';
  return 'Helvetica';
};

const renderWaiverTextInPdf = (doc, waiver) => {
  const sourceText = waiver.waiver_text || (Array.isArray(waiver.waiver_items) ? waiver.waiver_items.join('\n\n') : DEFAULT_WAIVER_TEXT);
  const blocks = buildWaiverTextBlocks(sourceText);

  blocks.forEach(block => {
    ensurePdfSpace(doc, block.type === 'heading' ? 60 : 45);
    const fontSize = block.type === 'heading' ? 12 : 10;
    doc.font(getPdfFontName(block)).fontSize(fontSize);

    if (block.type === 'listItem') {
      doc.text(`• ${block.text}`, { align: block.align || 'left', indent: 12 });
    } else {
      doc.text(block.text, {
        align: block.align || 'left',
        underline: Boolean(block.underline)
      });
    }

    doc.moveDown(block.type === 'heading' ? 0.35 : 0.45);
  });

  doc.font('Helvetica').fontSize(10);
};

const getSignatureImageBuffer = (signatureDataUrl = '') => {
  const match = String(signatureDataUrl || '').match(/^data:image\/(png|jpeg|jpg);base64,(.+)$/i);
  if (!match) return null;
  return Buffer.from(match[2], 'base64');
};

const replaceLegacyAcademyName = (value = '') => String(value || '')
  .replace(/StarSportsUS\s*\/\s*Major League Cricket Academy Philadelphia/gi, 'StarSportsUS Cricket Academy')
  .replace(/Major League Cricket Academy Philadelphia/gi, 'StarSportsUS Cricket Academy')
  .replace(/Major League Academy Philadelphia/gi, 'StarSportsUS Cricket Academy')
  .replace(/MLC Academy Philadelphia/gi, 'StarSportsUS Cricket Academy')
  .replace(/\bMLCAP\b/gi, 'StarSportsUS Cricket Academy');

const serializeWaiverForm = (row = {}) => {
  const title = replaceLegacyAcademyName(row.title);
  const waiverText = replaceLegacyAcademyName(row.waiver_text);
  return {
    form_id: row.form_id,
    title,
    waiver_text: waiverText,
    waiver_items: normalizeWaiverTextItems(waiverText),
    is_active_standalone: Boolean(row.is_active_standalone),
    is_active_registration: Boolean(row.is_active_registration),
    created_at: row.created_at,
    updated_at: row.updated_at
  };
};

async function getActiveWaiverFormByPlacement(placement) {
  const column = placement === 'registration' ? 'is_active_registration' : 'is_active_standalone';
  const { rows } = await pool.query(
    `
      SELECT form_id, title, waiver_text, is_active_standalone, is_active_registration, created_at, updated_at
      FROM waiver_forms
      WHERE ${column} = true
      ORDER BY updated_at DESC
      LIMIT 1
    `
  );

  return rows[0] ? serializeWaiverForm(rows[0]) : null;
}

const getDefaultWaiverForm = (placement) => ({
  form_id: '',
  title: COACHING_WAIVER_TITLE,
  waiver_text: DEFAULT_WAIVER_TEXT,
  waiver_items: COACHING_WAIVER_ITEMS,
  is_active_standalone: placement === 'standalone',
  is_active_registration: placement === 'registration'
});

const serializeCoachingTermsForm = (row = {}) => ({
  form_id: row.form_id,
  title: row.title,
  terms_text: row.terms_text,
  is_active_registration: Boolean(row.is_active_registration),
  created_at: row.created_at,
  updated_at: row.updated_at
});

async function getActiveCoachingTermsForm() {
  const { rows } = await pool.query(
    `SELECT form_id, title, terms_text, is_active_registration, created_at, updated_at
     FROM coaching_terms_forms
     WHERE is_active_registration = true
     ORDER BY updated_at DESC
     LIMIT 1`
  );
  return rows[0] ? serializeCoachingTermsForm(rows[0]) : null;
}

const getDefaultCoachingTermsForm = () => ({
  form_id: '',
  title: DEFAULT_COACHING_TERMS_TITLE,
  terms_text: DEFAULT_COACHING_TERMS_TEXT,
  is_active_registration: true
});

async function getShopifyCustomerEmailsByTag(tag) {
  const shop = String(process.env.SHOP || '').trim();
  const token = String(process.env.SHOPIFY_ADMIN_TOKEN || '').trim();
  if (!shop || !token) return [];

  const normalizedTag = String(tag || '').trim().toUpperCase();
  if (!normalizedTag) return [];

  const apiVersion = process.env.SHOPIFY_API_VERSION || '2024-10';
  const url = `https://${shop}/admin/api/${apiVersion}/customers/search.json?query=${encodeURIComponent(`tag:${normalizedTag}`)}&limit=250`;
  const response = await fetch(url, {
    headers: {
      'X-Shopify-Access-Token': token,
      'Content-Type': 'application/json'
    }
  });

  if (!response.ok) {
    const body = await response.text();
    throw new Error(`Shopify ${normalizedTag} lookup failed (${response.status}): ${body.slice(0, 160)}`);
  }

  const data = await response.json();
  const customers = Array.isArray(data.customers) ? data.customers : [];
  return [...new Set(customers
    .filter(customer => String(customer.tags || '')
      .split(',')
      .map(tag => tag.trim().toUpperCase())
      .includes(normalizedTag))
    .map(customer => String(customer.email || '').trim())
    .filter(Boolean))];
}

async function getTrialCoachEmails() {
  try {
    return await getShopifyCustomerEmailsByTag('COACH');
  } catch (err) {
    console.error('Unable to load COACH emails from Shopify:', err);
  }

  return [];
}

async function getTrialCoachCopyEmails() {
  const emails = [];

  for (const tag of ['ADMIN', 'SUPERUSER']) {
    try {
      emails.push(...await getShopifyCustomerEmailsByTag(tag));
    } catch (err) {
      console.error(`Unable to load ${tag} emails from Shopify:`, err);
    }
  }

  return [...new Set(emails)];
}

const getRequestBaseUrl = (req) => {
  const configured = String(process.env.APP_BASE_URL || process.env.PUBLIC_BASE_URL || '').trim().replace(/\/+$/, '');
  if (configured) return configured;

  const protocol = req.headers['x-forwarded-proto'] || req.protocol || 'https';
  const host = req.headers['x-forwarded-host'] || req.headers.host;
  return `${protocol}://${host}`;
};

const formatBatchLabel = (batch = {}) =>
  [
    batch.location_name,
    batch.batch_name,
    [batch.day, [batch.time, batch.end_time].filter(Boolean).join('-')].filter(Boolean).join(' ')
  ].filter(Boolean).join(' | ');

const coachingFeeOptionsByProgramLevel = {
  Beginner: [{label:'Quarterly',amount:475},{label:'Semi-Annual',amount:950},{label:'Annual',amount:1800}],
  Intermediate: [{label:'Quarterly',amount:600},{label:'Semi-Annual',amount:1150},{label:'Annual',amount:2200}]
};

const formatCurrency = (amount) =>
  `$${Number(amount || 0).toLocaleString('en-US', { maximumFractionDigits: 0 })}`;

const formatBatchScheduleLine = (batch = {}) => {
  const time = [batch.time, batch.end_time].filter(Boolean).join(' - ');
  const name = batch.batch_name ? `${batch.batch_name}: ` : '';
  return `${name}${[batch.day, time].filter(Boolean).join(': ')}`;
};

async function getTrialSessionWithRecommendedBatches(trialSessionId) {
  const { rows } = await pool.query(
    `
      SELECT
        ts.*,
        ts.participant_dob::text,
        ts.trial_date::text,
        b.batch_name AS trial_batch_name,
        l.location_name AS trial_location_name
      FROM trial_sessions ts
      LEFT JOIN batches b ON b.batch_id = ts.batch_id
      LEFT JOIN locations l ON l.location_id = ts.location_id
      WHERE ts.trial_session_id = $1
      LIMIT 1
    `,
    [trialSessionId]
  );

  const trialSession = rows[0] || null;
  if (!trialSession) return null;

  const recommendedIds = trialSession.recommended_batch_ids || [];
  if (!recommendedIds.length) {
    trialSession.recommended_batches = [];
    return trialSession;
  }

  const batchResult = await pool.query(
    `
      SELECT
        b.batch_id,
        b.batch_name,
        b.day,
        b.time,
        b.end_time,
        b.location_id,
        l.location_name
      FROM batches b
      LEFT JOIN locations l ON l.location_id = b.location_id
      WHERE b.batch_id = ANY($1::int[])
    `,
    [recommendedIds]
  );
  const batchMap = new Map(batchResult.rows.map(batch => [Number(batch.batch_id), batch]));
  trialSession.recommended_batches = recommendedIds
    .map(id => batchMap.get(Number(id)))
    .filter(Boolean);

  return trialSession;
}

function buildParentBatchOfferEmail(req, trialSession) {
  const participantName = `${trialSession.participant_first_name || ''} ${trialSession.participant_last_name || ''}`.trim() || 'your child';
  const programLevel = normalizeRecommendedProgramLevel(trialSession.recommended_program_level || '') || 'Beginner';
  const fees = coachingFeeOptionsByProgramLevel[programLevel] || coachingFeeOptionsByProgramLevel.Beginner;
  const batches = trialSession.recommended_batches || [];
  const primaryLocation = batches[0]?.location_name || trialSession.trial_location_name || '';
  const guideUrl = `${getRequestBaseUrl(req)}/coaching-enrollment-user-guide/download`;
  const feeRows = fees.map(fee => `<li>${escapeHtml(formatCurrency(fee.amount))} - ${escapeHtml(fee.label)}</li>`).join('');
  const batchRows = batches.length
    ? batches.map(batch => `<li>${escapeHtml(formatBatchScheduleLine(batch))}</li>`).join('')
    : '<li>Batch details will be confirmed by the coaching team.</li>';

  const html = `
    <p>Hi,</p>
    <p>We received feedback from our coaches regarding ${escapeHtml(participantName)}'s trial session.</p>
    <p>Based on the coach recommendation, we are offering enrollment in the <strong>${escapeHtml(programLevel)}</strong> program.</p>
    <h3>Batch Offer${primaryLocation ? ` - ${escapeHtml(primaryLocation)}` : ''} (${escapeHtml(programLevel)})</h3>
    <ul>${batchRows}</ul>
    <h3>Fee Options (Auto Pay Available)</h3>
    <ul>${feeRows}</ul>
    <h3>Enrollment Process</h3>
    <p><strong>Step 1: Create CricClubs ID</strong><br>
    Please register using this link:<br>
    <a href="https://cricclubs.com/StarSportsUSYouthCricketLeague">https://cricclubs.com/StarSportsUSYouthCricketLeague</a></p>
    <p><strong>Step 2: Coaching Enrollment &amp; Payment</strong><br>
    After obtaining the CricClubs ID, follow the enrollment guide:<br>
    <a href="${escapeHtml(guideUrl)}">Open Coaching Enrollment User Guide</a></p>
    <ul>
      <li>Login using your email and verification code.</li>
      <li>Fill in parent and child details, including CricClubs ID.</li>
      <li>Complete checkout to set up auto pay.</li>
    </ul>
    <p>Once completed, your child will be officially enrolled in the coaching program, and we will add you to the WhatsApp group for all coaching-related communication.</p>
    <p>Please let me know if you need any help with the process.</p>
    <p>Thank you,<br>MLCA Coaching</p>
  `;

  const text = [
    'Hi,',
    '',
    `We received feedback from our coaches regarding ${participantName}'s trial session.`,
    `Based on the coach recommendation, we are offering enrollment in the ${programLevel} program.`,
    '',
    `Batch Offer${primaryLocation ? ` - ${primaryLocation}` : ''} (${programLevel})`,
    ...(batches.length ? batches.map(formatBatchScheduleLine) : ['Batch details will be confirmed by the coaching team.']),
    '',
    'Fee Options (Auto Pay Available)',
    ...fees.map(fee => `${formatCurrency(fee.amount)} - ${fee.label}`),
    '',
    'Enrollment Process',
    'Step 1: Create CricClubs ID',
    'https://cricclubs.com/StarSportsUSYouthCricketLeague',
    '',
    'Step 2: Coaching Enrollment & Payment',
    `Follow the enrollment guide: ${guideUrl}`,
    '',
    'Login using your email and verification code.',
    'Fill in parent and child details, including CricClubs ID.',
    'Complete checkout to set up auto pay.',
    '',
    'Once completed, your child will be officially enrolled in the coaching program, and we will add you to the WhatsApp group for all coaching-related communication.',
    '',
    'Please let me know if you need any help with the process.',
    '',
    'Thank you,',
    'MLCA Coaching'
  ].join('\n');

  return { html, text, guideUrl, programLevel };
}

async function sendParentBatchOfferEmail(req, trialSessionId) {
  const trialSession = await getTrialSessionWithRecommendedBatches(trialSessionId);
  if (!trialSession) throw new Error('Trial session not found.');
  if (trialSession.parent_batch_offer_email_sent_at) {
    return { skipped: true, reason: 'Parent batch offer email already sent.' };
  }
  if (!trialSession.customer_email) throw new Error('Parent email is missing.');

  const email = buildParentBatchOfferEmail(req, trialSession);
  const participantName = `${trialSession.participant_first_name || ''} ${trialSession.participant_last_name || ''}`.trim() || 'your child';
  const msg = {
    to: trialSession.customer_email,
    from: process.env.EMAIL_FROM,
    subject: `Coaching enrollment offer for ${participantName}`,
    html: email.html,
    text: email.text
  };

  if (fs.existsSync(COACHING_ENROLLMENT_GUIDE_PATH)) {
    msg.attachments = [{
      content: fs.readFileSync(COACHING_ENROLLMENT_GUIDE_PATH).toString('base64'),
      filename: 'coaching-enrollment-user-guide.pdf',
      type: 'application/pdf',
      disposition: 'attachment'
    }];
  }

  await sgMail.send(msg);
  await pool.query(
    `UPDATE trial_sessions
     SET parent_batch_offer_email_sent_at = NOW(), updated_at = NOW()
     WHERE trial_session_id = $1`,
    [trialSessionId]
  );

  return {
    skipped: false,
    recipient: trialSession.customer_email,
    guide_url: email.guideUrl,
    program_level: email.programLevel
  };
}

async function ensureCoachFormToken(trialSessionId) {
  const token = crypto.randomBytes(24).toString('hex');
  const { rows } = await pool.query(
    `
      UPDATE trial_sessions
      SET coach_form_token = COALESCE(coach_form_token, $2),
          updated_at = NOW()
      WHERE trial_session_id = $1
      RETURNING coach_form_token
    `,
    [trialSessionId, token]
  );

  return rows[0]?.coach_form_token || token;
}

async function getTrialSessionForCoachForm(trialSessionId, token) {
  const { rows } = await pool.query(
    `
      SELECT
        ts.*,
        ts.participant_dob::text,
        ts.trial_date::text,
        b.batch_name,
        l.location_name,
        l.address_1 AS location_address_1,
        l.address_2 AS location_address_2,
        l.city AS location_city,
        l.state AS location_state,
        l.zip AS location_zip,
        l.country AS location_country
      FROM trial_sessions ts
      LEFT JOIN batches b ON b.batch_id = ts.batch_id
      LEFT JOIN locations l ON l.location_id = ts.location_id
      WHERE ts.trial_session_id = $1
        AND ts.coach_form_token = $2
      LIMIT 1
    `,
    [trialSessionId, token]
  );

  return rows[0] || null;
}

async function getExistingBatchOptions() {
  const { rows } = await pool.query(
    `
      SELECT
        b.batch_id,
        b.batch_name,
        b.day,
        b.time,
        b.end_time,
        b.comments,
        l.location_name
      FROM batches b
      LEFT JOIN locations l ON l.location_id = b.location_id
      WHERE b.is_trial_batch = false
      ORDER BY
        l.location_name ASC NULLS LAST,
        CASE b.day
          WHEN 'Monday' THEN 1
          WHEN 'Tuesday' THEN 2
          WHEN 'Wednesday' THEN 3
          WHEN 'Thursday' THEN 4
          WHEN 'Friday' THEN 5
          WHEN 'Saturday' THEN 6
          WHEN 'Sunday' THEN 7
          ELSE 8
        END,
        b.time ASC,
        b.batch_name ASC
    `
  );

  return rows;
}

const normalizeRecommendedProgramLevel = (value = '') => {
  const normalized = String(value || '').trim().toLowerCase();
  if (['beginner', 'coach-beginner'].includes(normalized)) return 'Beginner';
  if (['intermediate', 'coach-intermediate'].includes(normalized)) return 'Intermediate';
  return '';
};

async function saveTrialCoachRecommendations(trialSessionId, recommendedBatchIds, recommendedProgramLevel, coachNotes) {
  const ids = [...new Set((recommendedBatchIds || [])
    .map(id => Number(id))
    .filter(id => Number.isInteger(id) && id > 0))]
    .slice(0, 4);
  const programLevel = normalizeRecommendedProgramLevel(recommendedProgramLevel);

  if (!programLevel) {
    throw new Error('Program level must be Beginner or Intermediate.');
  }

  if (!ids.length) {
    throw new Error('At least one batch recommendation is required.');
  }

  if (ids.length) {
    const { rows } = await pool.query(
      'SELECT batch_id FROM batches WHERE batch_id = ANY($1::int[]) AND is_trial_batch = false',
      [ids]
    );
    if (rows.length !== ids.length) {
      throw new Error('One or more selected batches are not valid existing batches.');
    }
  }

  const { rows } = await pool.query(
    `
      UPDATE trial_sessions
      SET recommended_batch_ids = $2::int[],
          recommended_program_level = $3,
          coach_notes = $4,
          coach_recommendations_submitted_at = NOW(),
          updated_at = NOW()
      WHERE trial_session_id = $1
      RETURNING trial_session_id, recommended_batch_ids, recommended_program_level, coach_notes, coach_recommendations_submitted_at
    `,
    [trialSessionId, ids, programLevel, coachNotes || null]
  );

  return rows[0] || null;
}

function renderTrialCoachRecommendationForm({ trialSession, batches, token, successMessage = '', errorMessage = '' }) {
  const currentProgramLevel = normalizeRecommendedProgramLevel(trialSession.recommended_program_level || '');
  const optionsHtml = ['<option value="">Select batch</option>']
    .concat(batches.map(batch => {
      const id = String(batch.batch_id);
      return `<option value="${escapeHtml(id)}">${escapeHtml(formatBatchLabel(batch))}</option>`;
    }))
    .join('');
  const selectHtml = Array.from({ length: 4 }, (_, index) => {
    const currentId = String((trialSession.recommended_batch_ids || [])[index] || '');
    return `
      <label>
        Option ${index + 1}
        <select name="recommended_batch_ids"${index === 0 ? ' required' : ''}>
          ${optionsHtml.replace(`value="${escapeHtml(currentId)}"`, `value="${escapeHtml(currentId)}" selected`)}
        </select>
      </label>
    `;
  }).join('');

  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Trial Batch Recommendations</title>
  <style>
    body { font-family: Arial, sans-serif; margin: 0; background: #f6f7f9; color: #17202a; }
    main { max-width: 760px; margin: 0 auto; padding: 28px 16px 40px; }
    section, form { background: #fff; border: 1px solid #d9dee5; border-radius: 8px; padding: 18px; margin-bottom: 16px; }
    h1 { font-size: 24px; margin: 0 0 16px; }
    h2 { font-size: 18px; margin: 0 0 12px; }
    dl { display: grid; grid-template-columns: 150px 1fr; gap: 8px 14px; margin: 0; }
    dt { font-weight: 700; color: #44515f; }
    dd { margin: 0; }
    label { display: block; font-weight: 700; margin: 14px 0; }
    select, textarea { width: 100%; box-sizing: border-box; margin-top: 6px; padding: 10px; border: 1px solid #b8c0cc; border-radius: 6px; font: inherit; background: #fff; }
    textarea { min-height: 120px; resize: vertical; }
    button { background: #114f8a; color: #fff; border: 0; border-radius: 6px; padding: 11px 16px; font-weight: 700; cursor: pointer; }
    .notice { border-radius: 6px; padding: 12px; margin-bottom: 16px; }
    .success { background: #e7f6ed; border: 1px solid #9fd7b5; }
    .error { background: #fdeceb; border: 1px solid #e3aaa5; }
    @media (max-width: 560px) { dl { grid-template-columns: 1fr; } dt { margin-top: 8px; } }
  </style>
</head>
<body>
  <main>
    <h1>Trial Batch Recommendations</h1>
    ${successMessage ? `<div class="notice success">${escapeHtml(successMessage)}</div>` : ''}
    ${errorMessage ? `<div class="notice error">${escapeHtml(errorMessage)}</div>` : ''}
    <section>
      <h2>Participant</h2>
      <dl>
        <dt>Name</dt><dd>${escapeHtml(`${trialSession.participant_first_name || ''} ${trialSession.participant_last_name || ''}`.trim())}</dd>
        <dt>DOB</dt><dd>${escapeHtml(trialSession.participant_dob || '')}</dd>
        <dt>Parent</dt><dd>${escapeHtml(`${trialSession.parent_first_name || ''} ${trialSession.parent_last_name || ''}`.trim())}</dd>
        <dt>Email</dt><dd>${escapeHtml(trialSession.customer_email || '')}</dd>
        <dt>Trial</dt><dd>${escapeHtml([trialSession.trial_date, trialSession.trial_time].filter(Boolean).join(' '))}</dd>
        <dt>Trial batch</dt><dd>${escapeHtml([trialSession.location_name, trialSession.batch_name].filter(Boolean).join(' | '))}</dd>
      </dl>
    </section>
    <form method="post" action="/coach/trial-sessions/${encodeURIComponent(trialSession.trial_session_id)}/recommendations-form?token=${encodeURIComponent(token)}">
      <h2>Recommended Program and Existing Batches</h2>
      <label>
        Program level
        <select name="recommended_program_level" required>
          <option value="">Select program level</option>
          <option value="Beginner"${currentProgramLevel === 'Beginner' ? ' selected' : ''}>Beginner</option>
          <option value="Intermediate"${currentProgramLevel === 'Intermediate' ? ' selected' : ''}>Intermediate</option>
        </select>
      </label>
      ${selectHtml}
      <label>
        Notes
        <textarea name="coach_notes">${escapeHtml(trialSession.coach_notes || '')}</textarea>
      </label>
      <button type="submit">Submit Recommendations</button>
    </form>
  </main>
</body>
</html>`;
}

async function sendTrialCoachAssignmentEmail(req, trialSession) {
  const coachEmails = await getTrialCoachEmails();
  if (!coachEmails.length) {
    throw new Error('No Shopify customers tagged COACH have email addresses.');
  }
  const copyEmails = (await getTrialCoachCopyEmails())
    .filter(email => !coachEmails.some(coachEmail => coachEmail.toLowerCase() === email.toLowerCase()));

  const token = await ensureCoachFormToken(trialSession.trial_session_id);
  const formUrl = `${getRequestBaseUrl(req)}/coach/trial-sessions/${encodeURIComponent(trialSession.trial_session_id)}/recommendations-form?token=${encodeURIComponent(token)}`;
  const participantName = `${trialSession.participant_first_name || ''} ${trialSession.participant_last_name || ''}`.trim();

  const html = `
    <p>Hi coaches,</p>
    <p>The trial session is complete for <strong>${escapeHtml(participantName)}</strong>.</p>
    <p>Please choose the program level and propose up to 4 existing batch options for this participant.</p>
    <p><a href="${escapeHtml(formUrl)}">Open batch recommendation form</a></p>
    <p>Trial: ${escapeHtml([trialSession.trial_date, trialSession.trial_time].filter(Boolean).join(' '))}<br>
    Location: ${escapeHtml(trialSession.location_name || '')}<br>
    Trial batch: ${escapeHtml(trialSession.batch_name || '')}</p>
    <p>Thank you,<br>MLCA Coaching</p>
  `;

  await sgMail.send({
    to: coachEmails,
    ...(copyEmails.length ? { cc: copyEmails } : {}),
    from: process.env.EMAIL_FROM,
    subject: `Trial complete: recommend batches for ${participantName || 'participant'}`,
    html
  });

  return { recipients: coachEmails, copied_recipients: copyEmails, form_url: formUrl };
}

function isValidShopifyWebhook(req) {
  const secret = process.env.SHOPIFY_WEBHOOK_SECRET;
  const hmac = req.headers['x-shopify-hmac-sha256'];

  if (!secret || !hmac || !Buffer.isBuffer(req.body)) return false;

  const digest = crypto
    .createHmac('sha256', secret)
    .update(req.body)
    .digest('base64');

  const digestBuffer = Buffer.from(digest);
  const hmacBuffer = Buffer.from(String(hmac));
  return digestBuffer.length === hmacBuffer.length && crypto.timingSafeEqual(digestBuffer, hmacBuffer);
}

const getOrderLineProperty = (lineItem = {}, key) => {
  const searchKey = key.trim().toLowerCase();
  const properties = lineItem.properties || [];

  if (Array.isArray(properties)) {
    const match = properties.find(prop =>
      String(prop.name || prop.key || '').trim().toLowerCase() === searchKey
    );
    return match?.value || '';
  }

  if (properties && typeof properties === 'object') {
    const matchKey = Object.keys(properties).find(propKey =>
      propKey.trim().toLowerCase() === searchKey
    );
    return matchKey ? properties[matchKey] : '';
  }

  return '';
};

const getPaidOrderCustomerEmail = (order = {}) =>
  order.email || order.customer?.email || order.contact_email || '';

async function savePendingCoachingWaiver(waiver, pdfBuffer, options = {}) {
  await pool.query(createCoachingWaiversTableSQL);

  const waiverId = crypto.randomUUID();
  const childNames = (waiver.children || [])
    .map(child => `${child.first_name || ''} ${child.last_name || ''}`.trim())
    .filter(Boolean);
  const adultName = [waiver.adult_first_name, waiver.adult_last_name].filter(Boolean).join(' ').trim();
  const participantNames = [adultName, ...childNames].filter(Boolean);
  const payloadForStorage = { ...waiver };
  delete payloadForStorage.signature_data_url;
  const status = options.status || 'pending_checkout';

  await pool.query(
    `
      INSERT INTO coaching_waivers (
        waiver_id,
        customer_email,
        parent_first_name,
        parent_last_name,
        participant_name,
        emergency_contact_name,
        emergency_contact_phone,
        client_ip,
        status,
        waiver_payload,
        pdf,
        submitted_at
      )
      VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $12, $9::jsonb, $10, $11)
    `,
    [
      waiverId,
      waiver.parent_email,
      waiver.parent_first_name,
      waiver.parent_last_name,
      participantNames.join(', '),
      waiver.emergency_contact_name,
      waiver.emergency_contact_phone,
      waiver.client_ip,
      JSON.stringify(payloadForStorage),
      pdfBuffer,
      waiver.submitted_at,
      status
    ]
  );

  return waiverId;
}

async function markCoachingWaiverEmailed(waiverId) {
  await pool.query(
    'UPDATE coaching_waivers SET emailed_at = NOW(), updated_at = NOW() WHERE waiver_id = $1',
    [waiverId]
  );
}

async function findSubscriptionIdForOrderLine(order, lineItem) {
  const email = getPaidOrderCustomerEmail(order);
  const childFirstName = getOrderLineProperty(lineItem, 'Child First Name');
  const childLastName = getOrderLineProperty(lineItem, 'Child Last Name');
  const childDob = getOrderLineProperty(lineItem, 'Child DOB');

  if (!email || !childFirstName || !childLastName) return '';

  try {
    const searchRes = await fetch(`https://app.sealsubscriptions.com/shopify/merchant/api/subscriptions?query=${encodeURIComponent(email)}`, {
      headers: { 'X-Seal-Token': SEAL_TOKEN, 'Content-Type': 'application/json' },
    });

    if (!searchRes.ok) return '';

    const searchData = await searchRes.json();
    const subscriptions = searchData.payload?.subscriptions || [];

    for (const sub of subscriptions) {
      const detail = await fetchSealSubscriptionDetail(sub.id);
      const items = detail.items || detail.payload?.items || [];

      for (const item of items) {
        const props = item.properties || item.product_properties || [];
        const firstName = getItemProperty(props, 'Child First Name');
        const lastName = getItemProperty(props, 'Child Last Name');
        const dob = getItemProperty(props, 'Child DOB');

        if (
          normalizeSearchText(firstName) === normalizeSearchText(childFirstName) &&
          normalizeSearchText(lastName) === normalizeSearchText(childLastName) &&
          (!childDob || !dob || String(dob).slice(0, 10) === String(childDob).slice(0, 10))
        ) {
          return String(sub.id);
        }
      }
    }
  } catch (err) {
    console.error('Unable to match waiver to Seal subscription:', err);
  }

  return '';
}

async function finalizeCoachingWaiversForPaidOrder(order) {
  const financialStatus = String(order.financial_status || '').toLowerCase();
  const paymentStatus = String(order.payment_status || '').toLowerCase();
  const isPaid = ['paid', 'partially_paid'].includes(financialStatus) || ['paid', 'partially_paid'].includes(paymentStatus);

  if (!isPaid) {
    return {
      skipped: true,
      reason: `Order is not paid yet. financial_status=${financialStatus || 'unknown'}`
    };
  }

  const lineItems = order.line_items || [];
  const matchedWaiverIds = [];

  for (const lineItem of lineItems) {
    const waiverId = getOrderLineProperty(lineItem, 'Waiver ID') || getOrderLineProperty(lineItem, '_Waiver ID');
    if (!waiverId) continue;

    const subscriptionId = await findSubscriptionIdForOrderLine(order, lineItem);

    await pool.query(
      `
        UPDATE coaching_waivers
        SET
          subscription_id = COALESCE(NULLIF($2, ''), subscription_id),
          order_id = $3,
          order_name = $4,
          status = 'paid',
          paid_at = NOW(),
          updated_at = NOW()
        WHERE waiver_id = $1
      `,
      [
        waiverId,
        subscriptionId,
        String(order.id || ''),
        String(order.name || order.order_number || '')
      ]
    );

    matchedWaiverIds.push(waiverId);
  }

  return { matched_waiver_ids: matchedWaiverIds };
}

async function finalizeTrialSessionsForPaidOrder(order) {
  const financialStatus = String(order.financial_status || '').toLowerCase();
  const paymentStatus = String(order.payment_status || '').toLowerCase();
  const isPaid = ['paid', 'partially_paid'].includes(financialStatus) || ['paid', 'partially_paid'].includes(paymentStatus);

  if (!isPaid) {
    return { skipped: true, reason: `Order is not paid yet. financial_status=${financialStatus || 'unknown'}` };
  }

  const lineItems = order.line_items || [];
  const createdTrialIds = [];
  const convertedTrialIds = [];

  for (const lineItem of lineItems) {
    const trialCheckoutId = getOrderLineProperty(lineItem, 'Trial Checkout ID');
    if (trialCheckoutId) {
      await pool.query(
        `
          INSERT INTO trial_sessions (
            trial_session_id,
            status,
            order_id,
            order_name,
            customer_email,
            parent_first_name,
            parent_last_name,
            parent_mobile,
            referred_by,
            participant_first_name,
            participant_last_name,
            participant_dob,
            location_id,
            batch_id,
            trial_date,
            trial_time,
            trial_end_time,
            paid_at
          )
          VALUES ($1, 'paid', $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::date, $12, $13, $14::date, $15, $16, NOW())
          ON CONFLICT (trial_session_id) DO UPDATE
          SET
            status = 'paid',
            order_id = EXCLUDED.order_id,
            order_name = EXCLUDED.order_name,
            paid_at = COALESCE(trial_sessions.paid_at, NOW()),
            updated_at = NOW()
        `,
        [
          trialCheckoutId,
          String(order.id || ''),
          String(order.name || order.order_number || ''),
          getPaidOrderCustomerEmail(order) || getOrderLineProperty(lineItem, 'Parent Email'),
          getOrderLineProperty(lineItem, 'Parent First Name'),
          getOrderLineProperty(lineItem, 'Parent Last Name'),
          getOrderLineProperty(lineItem, 'Parent Mobile'),
          getOrderLineProperty(lineItem, 'Referred By'),
          getOrderLineProperty(lineItem, 'Participant First Name'),
          getOrderLineProperty(lineItem, 'Participant Last Name'),
          getOrderLineProperty(lineItem, 'Participant DOB'),
          Number(getOrderLineProperty(lineItem, 'Trial Location ID') || 0) || null,
          Number(getOrderLineProperty(lineItem, 'Trial Batch ID') || 0) || null,
          getOrderLineProperty(lineItem, 'Trial Date'),
          getOrderLineProperty(lineItem, 'Trial Time'),
          getOrderLineProperty(lineItem, 'Trial End Time') || null
        ]
      );
      createdTrialIds.push(trialCheckoutId);
    }

    const trialSessionId = getOrderLineProperty(lineItem, 'Trial Session ID');
    if (trialSessionId) {
      const subscriptionId = await findSubscriptionIdForOrderLine(order, lineItem);
      const day1BatchId = Number(getOrderLineProperty(lineItem, 'Day 1 Batch ID') || 0);
      const day2BatchId = Number(getOrderLineProperty(lineItem, 'Day 2 Batch ID') || 0);
      const batchIds = [day1BatchId, day2BatchId].filter(id => Number.isInteger(id) && id > 0);

      await pool.query(
        `
          UPDATE trial_sessions
          SET converted_to_coaching = true,
              converted_at = NOW(),
              updated_at = NOW()
          WHERE trial_session_id = $1
        `,
        [trialSessionId]
      );

      if (subscriptionId && batchIds.length) {
        await replaceBatchAssignmentsForSubscription({
          subscriptionId,
          batchIds,
          effectiveFromDate: getDateStringInTimeZone(new Date()),
          closeExisting: true
        });
      }

      convertedTrialIds.push(trialSessionId);
    }
  }

  return { created_trial_ids: createdTrialIds, converted_trial_ids: convertedTrialIds };
}

const buildCoachingWaiverPdf = (waiver) => new Promise((resolve, reject) => {
  const doc = new PDFDocument({ margin: 50, size: 'LETTER' });
  const chunks = [];

  doc.on('data', chunk => chunks.push(chunk));
  doc.on('error', reject);
  doc.on('end', () => resolve(Buffer.concat(chunks)));

  const children = Array.isArray(waiver.children) ? waiver.children : [];
  const submittedAt = waiver.submitted_at || new Date().toISOString();
  const adultName = [waiver.adult_first_name, waiver.adult_last_name].filter(Boolean).join(' ').trim();
  const waiverTitle = getWaiverAgreementTitle(waiver);

  doc.fontSize(18).text('Liability Waiver', { align: 'center' });
  doc.moveDown();
  doc.fontSize(10).text(`Submitted: ${new Date(submittedAt).toLocaleString('en-US', { timeZone: 'America/New_York' })} ET`);
  doc.text(`Client IP Address: ${waiver.client_ip || ''}`);
  doc.moveDown();

  doc.fontSize(13).text('Signee Information', { underline: true });
  doc.fontSize(10)
    .text(`Name: ${waiver.parent_first_name || ''} ${waiver.parent_last_name || ''}`)
    .text(`Date of Birth: ${waiver.parent_dob || ''}`)
    .text(`Email: ${waiver.parent_email || ''}`)
    .text(`Mobile: ${waiver.parent_mobile || ''}`)
    .text(`Address: ${[waiver.parent_address1, waiver.parent_address2, waiver.parent_city, waiver.parent_state, waiver.parent_zip].filter(Boolean).join(', ')}`)
    .text(`Emergency Contact: ${waiver.emergency_contact_name || ''} ${waiver.emergency_contact_phone ? `(${waiver.emergency_contact_phone})` : ''}`);
  doc.moveDown();

  doc.fontSize(13).text('Participant Information', { underline: true });
  doc.fontSize(10).text(`Participation Type: ${waiver.participant_type || ''}`);
  if (adultName) {
    doc.text(`Adult: ${adultName} | DOB: ${waiver.adult_dob || waiver.parent_dob || ''}`);
  }
  children.forEach((child, index) => {
    doc.fontSize(10).text(`${index + 1}. ${child.first_name || ''} ${child.last_name || ''} | DOB: ${child.dob || ''} | Program: ${child.program || ''} | Billing: ${child.billing_interval || ''}`);
  });
  if (!adultName && children.length === 0) {
    doc.fontSize(10).text('No participants provided.');
  }
  doc.moveDown();

  doc.fontSize(13).text('Waiver Agreement', { underline: true });
  doc.font('Helvetica-Bold').fontSize(10).text(waiverTitle, { align: 'left' });
  doc.font('Helvetica').moveDown(0.5);
  renderWaiverTextInPdf(doc, waiver);
  doc.moveDown();

  ensurePdfSpace(doc, 180);
  doc.fontSize(13).text('Signature', { underline: true });
  doc.fontSize(10).text(`Signed Name: ${waiver.signature_name || ''}`);
  doc.text(`Signed At: ${new Date(submittedAt).toLocaleString('en-US', { timeZone: 'America/New_York' })} ET`);
  doc.moveDown(0.5);

  const signatureBuffer = getSignatureImageBuffer(waiver.signature_data_url);
  if (signatureBuffer) {
    ensurePdfSpace(doc, 125);
    doc.rect(doc.x, doc.y, 260, 105).stroke('#cccccc');
    doc.image(signatureBuffer, doc.x + 5, doc.y + 5, { fit: [250, 95] });
    doc.moveDown(6);
  } else {
    doc.fontSize(9).fillColor('#b00020').text('Signature image was not available in the submitted waiver payload.');
    doc.fillColor('black').fontSize(10);
  }

  doc.end();
});

async function sendCoachingWaiverEmail(toEmail, pdfBuffer, waiver) {
  const childNames = (waiver.children || [])
    .map(child => `${child.first_name || ''} ${child.last_name || ''}`.trim())
    .filter(Boolean)
    .join(', ');
  const adultName = [waiver.adult_first_name, waiver.adult_last_name].filter(Boolean).join(' ').trim();
  const participantNames = [adultName, childNames].filter(Boolean).join(', ');

  const html = `
    <p>Hi ${escapeHtml(waiver.parent_first_name || '')},</p>
    <p>Attached is a copy of your signed coaching waiver${participantNames ? ` for ${escapeHtml(participantNames)}` : ''}.</p>
    <p>Client IP Address captured at signing: ${escapeHtml(waiver.client_ip || '')}</p>
    <p>Thank you,<br>MLCA Coaching</p>
  `;

  const adminEmails = parseEmailList(process.env.WAIVER_ADMIN_EMAILS || process.env.ADMIN_EMAILS || '');
  const recipients = [...new Set([toEmail, ...adminEmails].filter(Boolean))];

  if (!recipients.length) {
    throw new Error('No waiver email recipients configured.');
  }

  await sgMail.send({
    to: recipients,
    from: getEmailFrom(),
    subject: 'Signed Coaching Waiver',
    html,
    attachments: [{
      content: pdfBuffer.toString('base64'),
      filename: 'mlca-coaching-waiver.pdf',
      type: 'application/pdf',
      disposition: 'attachment'
    }]
  });
}

const hasValidWaiverParticipants = (waiver) => {
  const participantType = String(waiver.participant_type || '').trim();
  const children = Array.isArray(waiver.children) ? waiver.children : [];
  const hasAdult = Boolean((waiver.adult_first_name || waiver.parent_first_name) && (waiver.adult_last_name || waiver.parent_last_name));
  const hasChild = children.some(child => child.first_name && child.last_name);

  if (participantType === 'adult') return hasAdult;
  if (participantType === 'adult_children') return hasAdult && hasChild;
  if (participantType === 'children') return hasChild;
  return hasAdult || hasChild;
};

const validateCoachingWaiver = (waiver, options = {}) => {
  if (!waiver.parent_first_name || !waiver.parent_last_name || !waiver.parent_email || !waiver.parent_mobile) {
    return 'Missing required signee information.';
  }

  if (!waiver.emergency_contact_name || !waiver.emergency_contact_phone) {
    return 'Missing emergency contact information.';
  }

  if (options.requireParticipants !== false && !hasValidWaiverParticipants(waiver)) {
    return 'Missing participant information.';
  }

  if (!waiver.signature_name || !/^data:image\/(png|jpeg|jpg);base64,/i.test(String(waiver.signature_data_url || ''))) {
    return 'Missing signature.';
  }

  return '';
};

app.post('/coaching-waiver', async (req, res) => {
  const waiver = {
    ...req.body,
    client_ip: getClientIpAddress(req),
    submitted_at: new Date().toISOString()
  };

  if (!waiver.waiver_text && !waiver.waiver_items) {
    try {
      const activeForm = await getActiveWaiverFormByPlacement('registration');
      if (activeForm) {
        waiver.waiver_form_id = activeForm.form_id;
        waiver.waiver_title = activeForm.title;
        waiver.waiver_text = activeForm.waiver_text;
      }
    } catch (err) {
      console.error('Unable to attach active registration waiver form text:', err);
    }
  }
  waiver.waiver_title = waiver.waiver_title || COACHING_WAIVER_TITLE;
  waiver.waiver_items = getWaiverAgreementItems(waiver);

  const validationError = validateCoachingWaiver(waiver);
  if (validationError) return res.status(400).json({ success: false, error: validationError });

  let pdfBuffer;
  let waiverId;

  try {
    pdfBuffer = await buildCoachingWaiverPdf(waiver);
  } catch (err) {
    console.error('Error creating coaching waiver PDF:', err);
    return res.status(500).json({ success: false, error: 'Unable to create waiver PDF. Please try again.' });
  }

  try {
    waiverId = await savePendingCoachingWaiver(waiver, pdfBuffer);
  } catch (err) {
    console.error('Error saving coaching waiver:', err);
    return res.status(500).json({ success: false, error: 'Unable to save waiver. Please try again.' });
  }

  return res.json({ success: true, waiver_id: waiverId });
});

app.get('/standalone-waiver-form/active', async (req, res) => {
  try {
    const form = await getActiveWaiverFormByPlacement('standalone');
    return res.json({ success: true, form: form || getDefaultWaiverForm('standalone') });
  } catch (err) {
    console.error('Error loading active standalone waiver form:', err);
    return res.status(500).json({ success: false, error: 'Unable to load waiver form.' });
  }
});

app.get('/registration-waiver-form/active', async (req, res) => {
  try {
    const form = await getActiveWaiverFormByPlacement('registration');
    return res.json({ success: true, form: form || getDefaultWaiverForm('registration') });
  } catch (err) {
    console.error('Error loading active registration waiver form:', err);
    return res.status(500).json({ success: false, error: 'Unable to load waiver form.' });
  }
});

app.get('/registration-terms/active', async (req, res) => {
  try {
    const form = await getActiveCoachingTermsForm();
    return res.json({ success: true, form: form || getDefaultCoachingTermsForm() });
  } catch (err) {
    console.error('Error loading active coaching terms:', err);
    return res.status(500).json({ success: false, error: 'Unable to load coaching terms.' });
  }
});

app.get('/admin/coaching-terms', async (req, res) => {
  if (!requireAdminKey(req, res)) return;
  try {
    const { rows } = await pool.query(
      `SELECT form_id, title, terms_text, is_active_registration, created_at, updated_at
       FROM coaching_terms_forms
       ORDER BY is_active_registration DESC, updated_at DESC, created_at DESC`
    );
    return res.json({ success: true, forms: rows.map(serializeCoachingTermsForm) });
  } catch (err) {
    console.error('Error listing coaching terms:', err);
    return res.status(500).json({ success: false, error: 'Unable to list coaching terms.' });
  }
});

app.post('/admin/coaching-terms', async (req, res) => {
  if (!requireAdminKey(req, res)) return;
  const title = String(req.body?.title || '').trim();
  const termsText = String(req.body?.terms_text || '').trim();
  const isActive = parseBoolean(req.body?.is_active_registration);
  if (!title || !termsText) return res.status(400).json({ success: false, error: 'Title and terms text are required.' });

  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    if (isActive) await client.query('UPDATE coaching_terms_forms SET is_active_registration = false, updated_at = NOW() WHERE is_active_registration = true');
    const { rows } = await client.query(
      `INSERT INTO coaching_terms_forms (form_id, title, terms_text, is_active_registration)
       VALUES ($1, $2, $3, $4)
       RETURNING form_id, title, terms_text, is_active_registration, created_at, updated_at`,
      [crypto.randomUUID(), title, termsText, isActive]
    );
    await client.query('COMMIT');
    return res.json({ success: true, form: serializeCoachingTermsForm(rows[0]) });
  } catch (err) {
    await client.query('ROLLBACK');
    console.error('Error creating coaching terms:', err);
    return res.status(500).json({ success: false, error: 'Unable to create coaching terms.' });
  } finally {
    client.release();
  }
});

app.put('/admin/coaching-terms/:formId', async (req, res) => {
  if (!requireAdminKey(req, res)) return;
  const title = String(req.body?.title || '').trim();
  const termsText = String(req.body?.terms_text || '').trim();
  const isActive = parseBoolean(req.body?.is_active_registration);
  if (!title || !termsText) return res.status(400).json({ success: false, error: 'Title and terms text are required.' });

  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    if (isActive) await client.query('UPDATE coaching_terms_forms SET is_active_registration = false, updated_at = NOW() WHERE form_id <> $1', [req.params.formId]);
    const { rows } = await client.query(
      `UPDATE coaching_terms_forms
       SET title = $2, terms_text = $3, is_active_registration = $4, updated_at = NOW()
       WHERE form_id = $1
       RETURNING form_id, title, terms_text, is_active_registration, created_at, updated_at`,
      [req.params.formId, title, termsText, isActive]
    );
    if (!rows.length) {
      await client.query('ROLLBACK');
      return res.status(404).json({ success: false, error: 'Coaching terms form not found.' });
    }
    await client.query('COMMIT');
    return res.json({ success: true, form: serializeCoachingTermsForm(rows[0]) });
  } catch (err) {
    await client.query('ROLLBACK');
    console.error('Error updating coaching terms:', err);
    return res.status(500).json({ success: false, error: 'Unable to update coaching terms.' });
  } finally {
    client.release();
  }
});

app.get('/admin/waiver-forms', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  try {
    const { rows } = await pool.query(
      `
        SELECT form_id, title, waiver_text, is_active_standalone, is_active_registration, created_at, updated_at
        FROM waiver_forms
        ORDER BY is_active_standalone DESC, is_active_registration DESC, updated_at DESC, created_at DESC
      `
    );

    return res.json({ success: true, forms: rows.map(serializeWaiverForm) });
  } catch (err) {
    console.error('Error listing waiver forms:', err);
    return res.status(500).json({ success: false, error: 'Unable to list waiver forms.' });
  }
});

app.post('/admin/waiver-forms', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const title = String(req.body?.title || '').trim();
  const waiverText = String(req.body?.waiver_text || '').trim();
  const isActiveStandalone = parseBoolean(req.body?.is_active_standalone);
  const isActiveRegistration = parseBoolean(req.body?.is_active_registration);

  if (!title || !waiverText) {
    return res.status(400).json({ success: false, error: 'Title and waiver text are required.' });
  }

  const formId = crypto.randomUUID();
  const client = await pool.connect();

  try {
    await client.query('BEGIN');
    if (isActiveStandalone) {
      await client.query('UPDATE waiver_forms SET is_active_standalone = false, updated_at = NOW() WHERE is_active_standalone = true');
    }
    if (isActiveRegistration) {
      await client.query('UPDATE waiver_forms SET is_active_registration = false, updated_at = NOW() WHERE is_active_registration = true');
    }

    const { rows } = await client.query(
      `
        INSERT INTO waiver_forms (form_id, title, waiver_text, is_active_standalone, is_active_registration)
        VALUES ($1, $2, $3, $4, $5)
        RETURNING form_id, title, waiver_text, is_active_standalone, is_active_registration, created_at, updated_at
      `,
      [formId, title, waiverText, isActiveStandalone, isActiveRegistration]
    );
    await client.query('COMMIT');

    return res.json({ success: true, form: serializeWaiverForm(rows[0]) });
  } catch (err) {
    await client.query('ROLLBACK');
    console.error('Error creating waiver form:', err);
    return res.status(500).json({ success: false, error: 'Unable to create waiver form.' });
  } finally {
    client.release();
  }
});

app.put('/admin/waiver-forms/:formId', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const title = String(req.body?.title || '').trim();
  const waiverText = String(req.body?.waiver_text || '').trim();
  const isActiveStandalone = parseBoolean(req.body?.is_active_standalone);
  const isActiveRegistration = parseBoolean(req.body?.is_active_registration);

  if (!title || !waiverText) {
    return res.status(400).json({ success: false, error: 'Title and waiver text are required.' });
  }

  const client = await pool.connect();

  try {
    await client.query('BEGIN');
    if (isActiveStandalone) {
      await client.query('UPDATE waiver_forms SET is_active_standalone = false, updated_at = NOW() WHERE form_id <> $1', [req.params.formId]);
    }
    if (isActiveRegistration) {
      await client.query('UPDATE waiver_forms SET is_active_registration = false, updated_at = NOW() WHERE form_id <> $1', [req.params.formId]);
    }

    const { rows } = await client.query(
      `
        UPDATE waiver_forms
        SET title = $2,
            waiver_text = $3,
            is_active_standalone = $4,
            is_active_registration = $5,
            updated_at = NOW()
        WHERE form_id = $1
        RETURNING form_id, title, waiver_text, is_active_standalone, is_active_registration, created_at, updated_at
      `,
      [req.params.formId, title, waiverText, isActiveStandalone, isActiveRegistration]
    );

    if (!rows.length) {
      await client.query('ROLLBACK');
      return res.status(404).json({ success: false, error: 'Waiver form not found.' });
    }

    await client.query('COMMIT');
    return res.json({ success: true, form: serializeWaiverForm(rows[0]) });
  } catch (err) {
    await client.query('ROLLBACK');
    console.error('Error updating waiver form:', err);
    return res.status(500).json({ success: false, error: 'Unable to update waiver form.' });
  } finally {
    client.release();
  }
});

app.post('/standalone-waiver', async (req, res) => {
  const waiver = {
    ...req.body,
    client_ip: getClientIpAddress(req),
    submitted_at: new Date().toISOString()
  };

  if (!waiver.participant_type) waiver.participant_type = 'adult';
  if (!Array.isArray(waiver.children)) waiver.children = [];
  if (!waiver.waiver_text && !waiver.waiver_items) {
    try {
      const { rows } = await pool.query(
        `
          SELECT form_id, title, waiver_text
          FROM waiver_forms
          WHERE is_active_standalone = true
          ORDER BY updated_at DESC
          LIMIT 1
        `
      );
      if (rows.length) {
        waiver.waiver_form_id = rows[0].form_id;
        waiver.waiver_title = rows[0].title;
        waiver.waiver_text = rows[0].waiver_text;
      }
    } catch (err) {
      console.error('Unable to attach active waiver form text:', err);
    }
  }
  waiver.waiver_title = waiver.waiver_title || COACHING_WAIVER_TITLE;
  waiver.waiver_items = getWaiverAgreementItems(waiver);

  if (waiver.participant_type === 'adult' || waiver.participant_type === 'adult_children') {
    waiver.adult_first_name = waiver.adult_first_name || waiver.parent_first_name;
    waiver.adult_last_name = waiver.adult_last_name || waiver.parent_last_name;
    waiver.adult_dob = waiver.adult_dob || waiver.parent_dob;
  }

  const validationError = validateCoachingWaiver(waiver);
  if (validationError) return res.status(400).json({ success: false, error: validationError });

  let pdfBuffer;
  let waiverId;

  try {
    pdfBuffer = await buildCoachingWaiverPdf(waiver);
  } catch (err) {
    console.error('Error creating standalone waiver PDF:', err);
    return res.status(500).json({ success: false, error: 'Unable to create waiver PDF. Please try again.' });
  }

  try {
    waiverId = await savePendingCoachingWaiver(waiver, pdfBuffer, { status: 'submitted' });
  } catch (err) {
    console.error('Error saving standalone waiver:', err);
    return res.status(500).json({ success: false, error: 'Unable to save waiver. Please try again.' });
  }

  let mailingListResult = { skipped: true, reason: 'mailing_list_not_checked' };
  try {
    mailingListResult = await subscribeWaiverContactToMailchimp(waiver);
  } catch (err) {
    mailingListResult = { success: false, error: err.message || 'Mailchimp subscription failed.' };
    console.error('Standalone waiver Mailchimp subscription failed:', {
      waiver_id: waiverId,
      email: waiver.parent_email,
      error: mailingListResult.error
    });
  }

  return res.json({
    success: true,
    waiver_id: waiverId,
    email_status: 'pending_make_email',
    mailing_list: mailingListResult
  });
});

app.get('/admin/coaching-waivers', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const limit = Math.min(Math.max(parseInt(req.query.limit || '25', 10) || 25, 1), 100);
  const search = String(req.query.q || '').trim();
  const status = String(req.query.status || '').trim();

  try {
    const filters = [];
    const params = [];
    if (search) {
      params.push(`%${search.toLowerCase()}%`);
      filters.push(`(
        LOWER(customer_email) LIKE $${params.length}
        OR LOWER(parent_first_name) LIKE $${params.length}
        OR LOWER(parent_last_name) LIKE $${params.length}
        OR LOWER(COALESCE(participant_name, '')) LIKE $${params.length}
        OR LOWER(waiver_id) LIKE $${params.length}
        OR LOWER(COALESCE(order_name, '')) LIKE $${params.length}
      )`);
    }
    if (status) {
      params.push(status);
      filters.push(`status = $${params.length}`);
    }
    params.push(limit);

    const { rows } = await pool.query(
      `
        SELECT
          waiver_id,
          subscription_id,
          order_id,
          order_name,
          customer_email,
          parent_first_name,
          parent_last_name,
          participant_name,
          emergency_contact_name,
          emergency_contact_phone,
          client_ip,
          status,
          submitted_at,
          emailed_at,
          paid_at,
          created_at,
          OCTET_LENGTH(pdf) AS pdf_size
        FROM coaching_waivers
        ${filters.length ? `WHERE ${filters.join(' AND ')}` : ''}
        ORDER BY created_at DESC
        LIMIT $${params.length}
      `,
      params
    );

    return res.json({ success: true, waivers: rows });
  } catch (err) {
    console.error('Error listing coaching waivers:', err);
    return res.status(500).json({ success: false, error: 'Unable to list coaching waivers.' });
  }
});

app.get('/admin/coaching-waivers/:waiverId/pdf', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  try {
    const { rows } = await pool.query(
      `
        SELECT waiver_id, pdf
        FROM coaching_waivers
        WHERE waiver_id = $1
        LIMIT 1
      `,
      [req.params.waiverId]
    );

    if (!rows.length) {
      return res.status(404).json({ success: false, error: 'Waiver not found.' });
    }

    res.setHeader('Content-Type', 'application/pdf');
    res.setHeader('Content-Disposition', `attachment; filename=coaching-waiver-${rows[0].waiver_id}.pdf`);
    return res.send(rows[0].pdf);
  } catch (err) {
    console.error('Error downloading coaching waiver PDF:', err);
    return res.status(500).json({ success: false, error: 'Unable to download coaching waiver PDF.' });
  }
});

app.get('/admin/coaching-waivers-pending-email', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const limit = Math.min(Math.max(parseInt(req.query.limit || '25', 10) || 25, 1), 100);

  try {
    const { rows } = await pool.query(
      `
        SELECT
          waiver_id,
          subscription_id,
          order_id,
          order_name,
          customer_email,
          parent_first_name,
          parent_last_name,
          participant_name,
          emergency_contact_name,
          emergency_contact_phone,
          client_ip,
          status,
          waiver_payload,
          submitted_at,
          paid_at,
          created_at,
          OCTET_LENGTH(pdf) AS pdf_size
        FROM coaching_waivers
        WHERE status IN ('paid', 'submitted')
          AND emailed_at IS NULL
        ORDER BY paid_at ASC NULLS LAST, submitted_at ASC NULLS LAST, created_at ASC
        LIMIT $1
      `,
      [limit]
    );

    return res.json({ success: true, waivers: rows });
  } catch (err) {
    console.error('Error listing coaching waivers pending email:', err);
    return res.status(500).json({ success: false, error: 'Unable to list waivers pending email.' });
  }
});

app.post('/admin/coaching-waivers/:waiverId/mark-emailed', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  try {
    const { rows } = await pool.query(
      `
        UPDATE coaching_waivers
        SET emailed_at = NOW(), updated_at = NOW()
        WHERE waiver_id = $1
        RETURNING waiver_id, customer_email, status, emailed_at
      `,
      [req.params.waiverId]
    );

    if (!rows.length) {
      return res.status(404).json({ success: false, error: 'Waiver not found.' });
    }

    return res.json({ success: true, waiver: rows[0] });
  } catch (err) {
    console.error('Error marking coaching waiver emailed:', err);
    return res.status(500).json({ success: false, error: 'Unable to mark waiver emailed.' });
  }
});

app.post('/admin/coaching-waivers/:waiverId/test-payment', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  const waiverId = req.params.waiverId;
  const subscriptionId = String(req.body?.subscription_id || req.query.subscription_id || `TEST-SUB-${Date.now()}`);
  const orderId = String(req.body?.order_id || req.query.order_id || `TEST-ORDER-${Date.now()}`);
  const orderName = String(req.body?.order_name || req.query.order_name || `#TEST-${Date.now()}`);

  try {
    const { rows } = await pool.query(
      `
        UPDATE coaching_waivers
        SET
          subscription_id = $2,
          order_id = $3,
          order_name = $4,
          status = 'paid',
          paid_at = NOW(),
          updated_at = NOW()
        WHERE waiver_id = $1
        RETURNING
          waiver_id,
          subscription_id,
          order_id,
          order_name,
          customer_email,
          participant_name,
          status,
          paid_at,
          OCTET_LENGTH(pdf) AS pdf_size
      `,
      [waiverId, subscriptionId, orderId, orderName]
    );

    if (!rows.length) {
      return res.status(404).json({ success: false, error: 'Waiver not found.' });
    }

    return res.json({ success: true, waiver: rows[0] });
  } catch (err) {
    console.error('Error applying test coaching waiver payment:', err);
    return res.status(500).json({ success: false, error: 'Unable to apply test payment.' });
  }
});

async function sendVacationConfirmationEmail(toEmail, updatedBillingAttempts, vacation = {}) {
  const rowsHtml = updatedBillingAttempts.map(attempt => `
    <tr>
      <td>${attempt.original_date.slice(0,10)}</td>
      <td>${attempt.date.slice(0,10)}</td>
    </tr>
  `).join('');

  const calendarDays = vacation.calendar_days ?? vacation.number_of_days ?? '';
  const holidayDays = vacation.holiday_days ?? 0;
  const creditDays = vacation.shift_days ?? '';

  const html = `
    <p>Hi,</p>
    <p>Your vacation request has been processed.</p>
    <table border="1" cellpadding="5" cellspacing="0">
      <tr><th align="left">Participant</th><td>${escapeHtml(vacation.child_name || '')}</td></tr>
      <tr><th align="left">Product</th><td>${escapeHtml(vacation.product_title || '')}</td></tr>
      <tr><th align="left">Vacation Dates</th><td>${escapeHtml(vacation.from_date || '')} to ${escapeHtml(vacation.to_date || '')}</td></tr>
      <tr><th align="left">Calendar Days</th><td>${escapeHtml(calendarDays)}</td></tr>
      <tr><th align="left">Holiday Closure Days</th><td>${escapeHtml(holidayDays)}</td></tr>
      <tr><th align="left">Credit Days</th><td>${escapeHtml(creditDays)}</td></tr>
    </table>
    <p>Here are the updated billing attempts:</p>
    <table border="1" cellpadding="5" cellspacing="0">
      <tr>
        <th>Original Date</th>
        <th>New Date</th>
      </tr>
      ${rowsHtml}
    </table>
    <p>Thank you,<br>MLCA Coaching</p>
  `;

  const msg = {
    to: toEmail,
    from: process.env.EMAIL_FROM,
    subject: 'Vacation Request Confirmation',
    html,
  };

  await sgMail.send(msg);
  console.log('Vacation confirmation email sent to', toEmail);
}

const getVacationScheduleAlertRecipients = () =>
  parseEmailList(
    process.env.VACATION_SCHEDULE_ALERT_EMAILS ||
    process.env.VACATION_ADMIN_EMAILS ||
    process.env.ADMIN_EMAILS ||
    process.env.WAIVER_ADMIN_EMAILS ||
    ''
  );

async function sendVacationScheduleUpdateAlert(context = {}) {
  const recipients = getVacationScheduleAlertRecipients();
  if (!recipients.length) {
    console.error('Vacation schedule update alert skipped: no admin recipients configured.');
    return { skipped: true, reason: 'missing_recipients' };
  }

  const rows = [
    ['Vacation ID', context.vacation_id],
    ['Customer ID', context.customer_id],
    ['Customer Email', context.customer_email],
    ['Participant', context.child_name],
    ['Product', context.product_title],
    ['Subscription ID', context.subscription_id],
    ['Billing Attempt ID', context.billing_attempt_id],
    ['Vacation Dates', `${context.from_date || ''} to ${context.to_date || ''}`],
    ['Requested Vacation Days', context.requested_shift_days || context.shift_days],
    ['Holiday Closure Days Excluded', context.holiday_days_excluded],
    ['Payment Schedule Shift Days', context.shift_days],
    ['Original Payment Date', context.original_payment_date],
    ['Expected Payment Date', context.expected_payment_date],
    ['Actual Payment Date', context.actual_payment_date],
    ['Reason', context.alert_reason]
  ];

  const detailsHtml = rows
    .filter(([, value]) => value !== undefined && value !== null && value !== '')
    .map(([label, value]) => `
      <tr>
        <th align="left" style="padding:4px 8px;border:1px solid #ddd;">${escapeHtml(label)}</th>
        <td style="padding:4px 8px;border:1px solid #ddd;">${escapeHtml(value)}</td>
      </tr>
    `).join('');

  await sgMail.send({
    to: recipients,
    from: getEmailFrom() || process.env.EMAIL_FROM,
    subject: 'Vacation schedule update needs manual review',
    html: `
      <p>A vacation request was saved, but the Seal payment schedule was not confirmed as updated.</p>
      <table border="0" cellpadding="0" cellspacing="0" style="border-collapse:collapse;">
        ${detailsHtml}
      </table>
      <p>Please update the schedule manually in Seal if needed.</p>
    `,
    text: [
      'A vacation request was saved, but the Seal payment schedule was not confirmed as updated.',
      '',
      ...rows
        .filter(([, value]) => value !== undefined && value !== null && value !== '')
        .map(([label, value]) => `${label}: ${value}`),
      '',
      'Please update the schedule manually in Seal if needed.'
    ].join('\n')
  });

  console.log('Vacation schedule update alert sent to', recipients.join(', '));
  return { success: true, recipients };
}

async function notifyVacationScheduleUpdateFailure(context) {
  try {
    return await sendVacationScheduleUpdateAlert(context);
  } catch (err) {
    console.error('Vacation schedule update alert failed:', getSendgridErrorDetails(err));
    return { success: false, error: getSendgridErrorDetails(err) };
  }
}


// -------------------- Submit vacation request (with overlap check + paid schedule validation) --------------------
app.post('/vacation-request', async (req, res) => {
  const {
    customer_id,
    child_name,
    from_date,
    to_date,
    shift_days,
    reason,
    subscription_id,
    billing_attempt_id
  } = req.body;

  if (!customer_id || !child_name || !from_date || !to_date || shift_days === undefined || shift_days === null || shift_days === '' || !subscription_id || (billing_attempt_id === undefined)) {
    return res.status(400).json({ success: false, error: 'Please complete all required fields and try again.' });
  }

  const today = getDateStringInTimeZone(new Date());
  if (from_date <= today) {
    return res.status(400).json({
      success: false,
      error: 'Vacation start date must be a future date.'
    });
  }

  if (to_date <= from_date) {
    return res.status(400).json({
      success: false,
      error: 'Vacation end date must be after the start date.'
    });
  }

  try {
    // 1) Fetch subscription details from Seal
    const sealRes = await fetch(`https://app.sealsubscriptions.com/shopify/merchant/api/subscription?id=${encodeURIComponent(subscription_id)}`, {
      headers: { 'X-Seal-Token': SEAL_TOKEN, 'Content-Type': 'application/json' }
    });

    if (!sealRes.ok) {
      const errText = await sealRes.text();
      console.error('Seal API fetch subscription failed:', errText);
      return res.status(502).json({ success: false, error: 'We could not verify this subscription right now. Please try again in a few minutes.' });
    }

    const subscriptionData = await sealRes.json();
    const billingAttempts = subscriptionData.payload?.billing_attempts || [];
    const subscriptionItems = subscriptionData.payload?.items || [];
    const productTitle = subscriptionItems[0]?.title || '';
    const customerEmail = subscriptionData.payload?.email;

    const holidayResult = await pool.query(`
      SELECT id, name, from_date::text, to_date::text
      FROM holidays
      WHERE from_date <= $2::date
        AND to_date >= $1::date
      ORDER BY from_date, name
    `, [from_date, to_date]);
    const holidayCalculation = getHolidayCalculation(from_date, to_date, holidayResult.rows);
    const calculation = isWomensCricketProduct(productTitle)
      ? {
          ...holidayCalculation,
          holiday_days: 0,
          shift_days: holidayCalculation.calendar_days,
          holidays: []
        }
      : holidayCalculation;

    if (calculation.shift_days < 21) {
      return res.status(400).json({
        success: false,
        error: `Vacation must include at least 21 credit days. Your selected dates contain ${calculation.calendar_days} calendar days, including ${calculation.holiday_days} holiday days, leaving ${calculation.shift_days} credit days.`,
        calculation
      });
    }

    const requestedShiftDays = calculation.calendar_days;
    const holidayDaysExcluded = calculation.holiday_days;
    const effectiveShiftDays = calculation.shift_days;

    // 2) Compute firstBillingAttemptDate based on unpaid/future attempts
    let firstBillingAttemptDate = null;
    const now = new Date();
    if (billingAttempts.length > 0) {
      const nextAttempt = billingAttempts.find(attempt => {
        const attemptDate = new Date(attempt.date);
        return (!attempt.status || attempt.status.toLowerCase() !== 'completed') && attemptDate >= now;
      });
      firstBillingAttemptDate = nextAttempt ? new Date(nextAttempt.date) : new Date(billingAttempts[0].date);
    }

    if (firstBillingAttemptDate && new Date(from_date) > firstBillingAttemptDate) {
      const billingDateLabel = firstBillingAttemptDate.toLocaleDateString('en-US', {
        month: '2-digit',
        day: '2-digit',
        year: 'numeric'
      });

      return res.status(400).json({
        success: false,
        error: `A payment is scheduled for ${billingDateLabel} before your vacation starts. Please allow that payment to complete, then submit your vacation request.`
      });
    }

    // 3) Check for overlapping vacations
    const overlapSql = `
      SELECT * FROM vacation_requests
      WHERE customer_id = $1
        AND child_name = $2
        AND (
          ($3::date <= to_date AND $3::date >= from_date)
          OR
          ($4::date <= to_date AND $4::date >= from_date)
          OR
          (from_date <= $5::date AND to_date >= $6::date)
        )
      LIMIT 1
    `;
    const overlapParams = [customer_id, child_name, from_date, to_date, from_date, to_date];
    const overlapRes = await pool.query(overlapSql, overlapParams);
    if (overlapRes.rows.length > 0) {
      const r = overlapRes.rows[0];
      const existingFromLabel = new Date(r.from_date).toLocaleDateString('en-US', {
        month: '2-digit',
        day: '2-digit',
        year: 'numeric'
      });
      const existingToLabel = new Date(r.to_date).toLocaleDateString('en-US', {
        month: '2-digit',
        day: '2-digit',
        year: 'numeric'
      });

      return res.status(409).json({
        success: false,
        error: `There is already a vacation request from ${existingFromLabel} to ${existingToLabel}. Please choose dates that do not overlap with an existing request.`
      });
    }

    // 4) Insert vacation request
    const insertSql = `
      INSERT INTO vacation_requests
      (customer_id, child_name, from_date, to_date, shift_days, reason, product_title, subscription_id, billing_attempt_id, email_sent,email_id, number_of_days, calendar_days, holiday_days, holiday_details)
      VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,'N',$10,$11,$11,$12,$13::jsonb)
      RETURNING id, customer_id, child_name, from_date::text, to_date::text, shift_days, reason, product_title, subscription_id, billing_attempt_id,email_id, number_of_days, calendar_days, holiday_days, holiday_details
    `;
    const insertParams = [customer_id, child_name, from_date, to_date, effectiveShiftDays, reason || null, productTitle || null, subscription_id, billing_attempt_id || null, customerEmail, calculation.calendar_days, calculation.holiday_days, JSON.stringify(calculation.holidays)];
    const insertResult = await pool.query(insertSql, insertParams);
    const savedVacation = insertResult.rows[0];

    let scheduleUpdate = {
      attempted: false,
      success: false,
      status: 'not_attempted',
      message: 'No upcoming unpaid billing attempt was found.'
    };

    const alertBase = {
      vacation_id: savedVacation.id,
      customer_id,
      customer_email: customerEmail,
      child_name,
      product_title: productTitle,
      subscription_id,
      from_date,
      to_date,
      shift_days: effectiveShiftDays,
      requested_shift_days: requestedShiftDays,
      holiday_days_excluded: holidayDaysExcluded
    };

    const nextAttempt = getNextUnpaidBillingAttempt(billingAttempts);
    let latestBillingAttempts = billingAttempts;

    if (!nextAttempt) {
      await notifyVacationScheduleUpdateFailure({
        ...alertBase,
        billing_attempt_id,
        alert_reason: 'No upcoming unpaid billing attempt was found after the vacation request was saved.'
      });
    } else if (!nextAttempt.id) {
      await notifyVacationScheduleUpdateFailure({
        ...alertBase,
        billing_attempt_id,
        original_payment_date: nextAttempt.date,
        expected_payment_date: addDaysToDateString(nextAttempt.date, effectiveShiftDays),
        alert_reason: 'The upcoming unpaid billing attempt is missing an ID, so it could not be rescheduled.'
      });
      scheduleUpdate = {
        attempted: false,
        success: false,
        status: 'missing_billing_attempt_id',
        message: 'Upcoming billing attempt is missing an ID.'
      };
    } else {
      const newPaymentDate = addDaysToDateString(nextAttempt.date, effectiveShiftDays);
      scheduleUpdate = {
        attempted: true,
        success: false,
        status: 'failed',
        billing_attempt_id: nextAttempt.id,
        original_payment_date: nextAttempt.date,
        expected_payment_date: newPaymentDate,
        requested_shift_days: requestedShiftDays,
        holiday_days_excluded: holidayDaysExcluded,
        effective_shift_days: effectiveShiftDays
      };

      try {
        const rescheduleResult = await rescheduleSealBillingAttemptWithConflictRetry({
          billingAttemptId: nextAttempt.id,
          subscriptionId: subscription_id,
          date: newPaymentDate
        });
        const confirmedPaymentDate = rescheduleResult.date;

        const refreshedDetail = await fetchSealSubscriptionDetail(subscription_id);
        latestBillingAttempts = refreshedDetail.billing_attempts || [];
        const refreshedAttempt = latestBillingAttempts.find(attempt => String(attempt.id) === String(nextAttempt.id));
        const actualPaymentDate = refreshedAttempt?.date ? String(refreshedAttempt.date).slice(0, 10) : '';

        if (actualPaymentDate !== confirmedPaymentDate) {
          await notifyVacationScheduleUpdateFailure({
            ...alertBase,
            billing_attempt_id: nextAttempt.id,
            original_payment_date: nextAttempt.date,
            expected_payment_date: confirmedPaymentDate,
            actual_payment_date: refreshedAttempt?.date,
            alert_reason: rescheduleResult.retry_used
              ? `Seal accepted the one-day-earlier retry after conflict (${rescheduleResult.first_error}), but the refreshed billing attempt date did not match the expected date.`
              : 'Seal accepted the reschedule request, but the refreshed billing attempt date did not match the expected date.'
          });
          scheduleUpdate = {
            ...scheduleUpdate,
            expected_payment_date: confirmedPaymentDate,
            retry_used: rescheduleResult.retry_used,
            first_error: rescheduleResult.first_error || null,
            status: 'unconfirmed',
            actual_payment_date: refreshedAttempt?.date || null,
            message: 'Schedule update could not be confirmed.'
          };
        } else {
          scheduleUpdate = {
            ...scheduleUpdate,
            expected_payment_date: confirmedPaymentDate,
            retry_used: rescheduleResult.retry_used,
            first_error: rescheduleResult.first_error || null,
            success: true,
            status: rescheduleResult.retry_used ? 'updated_after_conflict_retry' : 'updated',
            actual_payment_date: refreshedAttempt.date
          };
        }
      } catch (err) {
        await notifyVacationScheduleUpdateFailure({
          ...alertBase,
          billing_attempt_id: nextAttempt.id,
          original_payment_date: nextAttempt.date,
          expected_payment_date: newPaymentDate,
          alert_reason: err.message || 'Seal reschedule request failed.'
        });
        scheduleUpdate = {
          ...scheduleUpdate,
          status: 'failed',
          message: err.message || 'Schedule update failed.'
        };
      }
    }

    // 5) Return the latest Seal attempts; include the original date for the attempt we moved.
    const updatedBillingAttempts = latestBillingAttempts.map(attempt => ({
      ...attempt,
      original_date: nextAttempt && String(attempt.id) === String(nextAttempt.id)
        ? nextAttempt.date
        : attempt.date
    }));

    

    return res.json({ 
      success: true, 
      updated: { billing_attempts: updatedBillingAttempts },
      schedule_update: {
        ...scheduleUpdate,
        requested_shift_days: requestedShiftDays,
        holiday_days_excluded: holidayDaysExcluded,
        effective_shift_days: effectiveShiftDays,
        calculation,
        excluded_holidays: calculation.holidays
      },
      vacation: savedVacation,
      id: savedVacation.id
    });

  } catch (err) {
    console.error('Error submitting vacation request:', err);
    return res.status(500).json({ success: false, error: 'We could not submit your vacation request right now. Please try again in a few minutes.' });
  }
});



// -------------------- Modify vacation (adjust billing if active) --------------------
app.post('/vacation-modify', async (req, res) => {
  const { vacation_id, new_to_date } = req.body;

  if (!vacation_id || !new_to_date) {
    return res.status(400).json({ success: false, error: 'Missing required fields' });
  }

  try {
    // Fetch the vacation record
    const { rows } = await pool.query('SELECT * FROM vacation_requests WHERE id = $1', [vacation_id]);
    if (rows.length === 0) {
      return res.status(404).json({ success: false, error: 'Vacation not found' });
    }

    const vacation = rows[0];
    const today = new Date();
    const start = new Date(vacation.from_date);
    const end = new Date(vacation.to_date);
    const newEnd = new Date(new_to_date);

    // Rule: can modify only if vacation is ongoing (today between from/to)
    if (!(today >= start && today <= end)) {
      return res.status(400).json({
        success: false,
        error: 'Vacation cannot be modified because it is not currently active.',
      });
    }

    // Compute change in duration (days)
    const oldDays = Math.ceil((end - start) / (1000 * 60 * 60 * 24));
    const newDays = Math.ceil((newEnd - start) / (1000 * 60 * 60 * 24));
    const changeInDays = newDays - oldDays;

    // Update vacation record
    await pool.query(
      'UPDATE vacation_requests SET to_date = $1 WHERE id = $2',
      [new_to_date, vacation_id]
    );

    // Adjust billing via your existing Seal reschedule endpoint
    const shiftResponse = await adjustBilling(
      vacation.subscription_id,
      changeInDays
    );

    res.json({
      success: true,
      message: `Vacation updated successfully. Shifted billing by ${changeInDays} days.`,
      shift_days: changeInDays,
      seal_response: shiftResponse,
    });
  } catch (err) {
    console.error('Error modifying vacation:', err);
    res.status(500).json({ success: false, error: 'Internal server error' });
  }
});

// Helper function to adjust billing schedule in Seal
async function adjustBilling(subscriptionId, shiftDays) {
  try {
    const response = await fetch(
      'https://app.sealsubscriptions.com/shopify/merchant/api/subscription-billing-attempt',
      {
        method: 'PUT',
        headers: {
          'X-Seal-Token': SEAL_TOKEN,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({
          subscription_id: subscriptionId,
          shift_days: shiftDays,
          action: 'reschedule',
          reset_schedule: "true",
        }),
      }
    );

    return await response.json();
  } catch (err) {
    console.error('Billing adjustment error:', err);
    return { success: false, error: 'Failed to update billing schedule' };
  }
}

// -------------------- Seal Upcoming Payments CSV (ROBUST FULL VERSION) --------------------
app.get('/seal-upcoming-payments', async (req, res) => {
  if (!requireAdminKey(req, res)) return;

  try {

    const month = req.query.month; // YYYY-MM
    if (!month) {
      return res.status(400).send("Month required. Format: YYYY-MM");
    }

    const startDate = new Date(`${month}-01`);
    const endDate = new Date(startDate);
    endDate.setMonth(endDate.getMonth() + 1);

    // =========================
    // STEP 1: GET ALL SUBSCRIPTIONS
    // =========================
    let page = 1;
    let hasMore = true;
    let subs = [];

    while (hasMore) {
      const resSubs = await fetch(
        `https://app.sealsubscriptions.com/shopify/merchant/api/subscriptions?page=${page}`,
        {
          headers: {
            'X-Seal-Token': SEAL_TOKEN,
            'Content-Type': 'application/json'
          }
        }
      );

      if (!resSubs.ok) {
        const errText = await resSubs.text();
        console.error("Seal list error:", errText);
        throw new Error("Failed to fetch subscriptions");
      }

      const data = await resSubs.json();
      const batch = data.payload?.subscriptions || [];

      // ACTIVE ONLY (ALL CAPS)
      const activeBatch = batch.filter(s =>
        (s.status || '').toUpperCase() === 'ACTIVE'
      );

      subs.push(...activeBatch);

      console.log(`Page ${page} → Total: ${batch.length}, Active: ${activeBatch.length}`);

      if (batch.length === 0 || batch.length < 50) {
        hasMore = false;
      } else {
        page++;
      }
    }

    console.log("TOTAL ACTIVE SUBSCRIPTIONS:", subs.length);

    // =========================
    // CSV HEADER
    // =========================
    const escapeCsv = (value = '') =>
      `"${String(value ?? '').replace(/"/g, '""')}"`;

    let csv =
`Subscription ID,Product,Next Payment Date,Amount,Parent First Name,Parent Last Name,Parent Email,Parent Mobile,Participant Name,Age,Emergency Contact,Medical Notes,Child DOB,Program Level,Billing Interval\n`;

    const now = new Date();
    const reportRows = [];

    // =========================
    // STEP 2: DETAILS LOOP
    // =========================
    for (const sub of subs) {

      try {

        const detailRes = await fetch(
          `https://app.sealsubscriptions.com/shopify/merchant/api/subscription?id=${sub.id}`,
          {
            headers: {
              'X-Seal-Token': SEAL_TOKEN,
              'Content-Type': 'application/json'
            }
          }
        );

        if (!detailRes.ok) continue;

        const detailData = await detailRes.json();
        const detail = detailData.payload || {};

        const item = detail.items?.[0];
        if (!item) continue;

        const props = item.properties || [];

        // =========================
        // PROPERTY PARSER (:: SAFE)
        // =========================
        const getProp = (key) => {
          const searchKey = key.trim().toLowerCase();

          for (const p of props) {
            const normalized = (p.key || '')
              .replace(/:+$/, '')
              .trim()
              .toLowerCase();

            if (normalized === searchKey) {
              return p.value || '';
            }
          }
          return '';
        };

        // =========================
        // NEXT PAYMENT LOGIC
        // =========================
        const billingAttempts = detail.billing_attempts || [];

        const nextAttempt = billingAttempts
          .filter(a => a.date)
          .map(a => ({
            ...a,
            parsedDate: new Date(a.date)
          }))
          .filter(a => a.parsedDate >= now)
          .sort((a, b) => a.parsedDate - b.parsedDate)[0];

        if (!nextAttempt) continue;

        const nextDateObj = new Date(nextAttempt.date);

        // =========================
        // MONTH FILTER
        // =========================
        if (nextDateObj < startDate || nextDateObj >= endDate) {
          continue;
        }

        const amount = item.price ? `$${item.price}` : '';

        // =========================
        // DATE CLEANING (REMOVE TIME)
        // =========================
        const cleanDate = (iso) => {
          if (!iso) return '';
          return iso.split("T")[0];
        };

        const nextPaymentDate = cleanDate(nextAttempt.date);
        const childFirstName = getProp('Child First Name');
        const childLastName = getProp('Child Last Name');
        const childFullName = `${childFirstName || ''} ${childLastName || ''}`.replace(/\s+/g, ' ').trim();

        // 2026-05-20: Upcoming payments supports both child-based coaching subscriptions and participant-based outdoor/women's products.
        const participantName = getProp('Participant Name') || childFullName;
        const age = getProp('Age');
        const emergencyContact = getProp('Emergency Contact');
        const medicalNotes = getProp('Medical Notes');

        // =========================
        // CSV ROW
        // =========================
        reportRows.push({
          nextPaymentDate,
          nextPaymentTime: nextDateObj.getTime(),
          values: [
          sub.id,
          item.title || '',
          nextPaymentDate,
          amount,
          getProp('Parent First Name'),
          getProp('Parent Last Name'),
          getProp('Parent Email'),
          getProp('Parent Mobile'),
          participantName,
          age,
          emergencyContact,
          medicalNotes,
          getProp('Child DOB'),
          getProp('Program Level') || item.title || '',
          getProp('Billing Interval') || sub.billing_interval || ''
          ]
        });

      } catch (err) {
        console.error("Subscription error:", sub.id, err);
        continue;
      }
    }

    // 2026-05-20: Sort upcoming payment report by Next Payment Date.
    reportRows
      .sort((a, b) => a.nextPaymentTime - b.nextPaymentTime)
      .forEach(row => {
        csv += row.values.map(escapeCsv).join(',') + '\n';
      });

    // =========================
    // OUTPUT CSV
    // =========================
    res.setHeader('Content-Type', 'text/csv');
    res.setHeader(
      'Content-Disposition',
      `attachment; filename=seal_upcoming_${month}.csv`
    );

    res.send(csv);

  } catch (err) {
    console.error("Upcoming payment error:", err);
    res.status(500).send("Failed to generate report");
  }
});

// Start server
app.listen(PORT, () => {
  console.log(`Proxy server listening on http://localhost:${PORT}`);
});
