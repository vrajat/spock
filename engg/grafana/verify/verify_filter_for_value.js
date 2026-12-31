#!/usr/bin/env node
// Drive stock Grafana 13.4.1 Explore against an already-running `spock serve`
// and click the stock "Filter for value in query A" button on the attribute
// corpus (#31/#34). Used by verify.sh when Node can resolve `playwright`.
//
//   GRAFANA_URL=http://127.0.0.1:<port> DS_UID=spock-attributes \
//     NODE_PATH=<node_modules with playwright> \
//     node verify_filter_for_value.js
//
// The Explore range is the captured three-minute window
// (1797768000000..1797768179999) so the same 640x1200 viewport emits the
// captured 500ms date_histogram alongside the logs query. The assertions here
// are the emitted pane/query-string, the exact log rows/hit ids Grafana renders
// from spock's response, and that the 500ms query/response succeeds without a
// Grafana error.

'use strict';

const GRAFANA = (process.env.GRAFANA_URL || '').replace(/\/+$/, '');
if (!GRAFANA) {
  console.error('GRAFANA_URL is required');
  process.exit(2);
}
const DS_UID = process.env.DS_UID || 'spock-attributes';

// 12:00:00.000Z to 12:02:59.999Z: the captured three-minute Explore range that
// makes stock Grafana emit the captured 500ms log-volume histogram.
const FROM_MS = process.env.VERIFY_FROM_MS || '1797768000000';
const TO_MS = process.env.VERIFY_TO_MS || '1797768179999';

const ROW_BODY = 'attribute row written by the api container';

const FLOWS = [
  {
    name: 'container-api',
    field: 'container',
    value: 'api',
    query: 'container:"api"',
    // Only at-end has container=api in the captured three-minute range.
    ids: ['at-end'],
    messages: ['attribute row written by the api container'],
  },
  {
    name: 'builtin-title-checkout',
    field: 'title',
    value: 'checkout',
    query: 'title:"checkout"',
    // The four built-in title=checkout rows in the captured three-minute range,
    // newest first. (other-service has title=payments; attribute keys colliding
    // with title are covered by the collision fixture and tests.)
    ids: ['at-end', 'success', 'retry', 'at-start'],
    messages: [
      'attribute row written by the api container',
      'attribute row order completed in the worker',
      'attribute row retrying in the worker',
      'attribute row starting in the worker',
    ],
  },
];

function exploreUrl() {
  const pane = {
    a: {
      datasource: DS_UID,
      queries: [
        {
          refId: 'A',
          datasource: { type: 'grafana-opensearch-datasource', uid: DS_UID },
          query: '',
          queryType: 'lucene',
          luceneQueryType: 'Logs',
          alias: '',
          metrics: [{ type: 'logs', id: '1', settings: { size: '500' } }],
          bucketAggs: [],
          format: 'logs',
          timeField: '@timestamp',
        },
      ],
      range: { from: FROM_MS, to: TO_MS },
      compact: false,
    },
  };
  return `${GRAFANA}/explore?orgId=1&schemaVersion=1&panes=${encodeURIComponent(JSON.stringify(pane))}`;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function collapseLogsVolume(page) {
  const toggle = page.locator('button', { hasText: 'Logs volume' }).first();
  await toggle.waitFor({ state: 'visible', timeout: 30000 });
  if ((await toggle.getAttribute('aria-expanded')) !== 'false') {
    await toggle.click();
    await page.waitForFunction(() => {
      const button = [...document.querySelectorAll('button')].find((b) =>
        (b.innerText || '').includes('Logs volume'),
      );
      return button && button.getAttribute('aria-expanded') === 'false';
    });
  }
  await page.waitForTimeout(300);
}

async function clickFilterForValue(page, field, value) {
  const buttons = page.getByRole('button', { name: 'Filter for value in query A' });
  const count = await buttons.count();
  for (let i = 0; i < count; i++) {
    const matches = await buttons.nth(i).evaluate(
      (el, args) => {
        let p = el.parentElement;
        for (let depth = 0; depth < 8 && p; depth++, p = p.parentElement) {
          const lines = (p.innerText || '')
            .split('\n')
            .map((line) => line.trim())
            .filter(Boolean);
          if (lines[0] === args.field && lines.slice(1).join('\n').includes(args.value)) {
            return true;
          }
        }
        return false;
      },
      { field, value },
    );
    if (matches) {
      await buttons.nth(i).click();
      return true;
    }
  }
  throw new Error(`no "Filter for value" button found for ${field}=${value}`);
}

function requestHasQuery(postData, expected) {
  try {
    const body = JSON.parse(postData || '{}');
    return (body.queries || []).some((q) => typeof q.query === 'string' && q.query === expected);
  } catch (err) {
    return false;
  }
}

function columnValues(body, name) {
  for (const frame of body?.results?.A?.frames || []) {
    const fields = frame.schema?.fields || [];
    const values = frame.data?.values || [];
    for (let i = 0; i < Math.min(fields.length, values.length); i++) {
      if (fields[i].name === name) return values[i];
    }
  }
  return null;
}

function messageValues(body) {
  const frames = body?.results?.A?.frames || [];
  const candidates = [];
  for (const frame of frames) {
    const fields = frame.schema?.fields || [];
    const values = frame.data?.values || [];
    for (let i = 0; i < Math.min(fields.length, values.length); i++) {
      const vals = values[i] || [];
      if (vals.length && vals.every((v) => v === null || typeof v === 'string')) {
        const strings = vals.filter(Boolean);
        if (!strings.length) continue;
        const name = (fields[i].name || '').toLowerCase();
        const preferred = ['body', 'message', 'line', 'log'].includes(name) ? 1 : 0;
        candidates.push({ preferred, count: strings.length, name: fields[i].name, values: strings });
      }
    }
  }
  if (!candidates.length) return null;
  candidates.sort((a, b) => b.preferred - a.preferred || b.count - a.count);
  return candidates[0];
}

async function runFlow(browser, flow) {
  const page = await browser.newPage({ viewport: { width: 640, height: 1200 } });
  try {
    await page.goto(exploreUrl(), { waitUntil: 'networkidle' });
    await page.getByText(ROW_BODY).first().waitFor({ state: 'visible', timeout: 30000 });
    await page.waitForLoadState('networkidle');
    await collapseLogsVolume(page);
    await page.waitForLoadState('networkidle');
    await page.waitForTimeout(500);

    await page.getByText(ROW_BODY).first().click();
    const filterButton = page.getByRole('button', { name: 'Filter for value in query A' }).first();
    await filterButton.waitFor({ state: 'visible', timeout: 15000 });
    await page.waitForTimeout(300);

    // Collect `/api/ds/query` responses whose request carries the clicked query.
    const matched = [];
    const listener = (resp) => {
      if (!resp.url().includes('/api/ds/query')) return;
      if (resp.request().method() !== 'POST') return;
      const postData = resp.request().postData();
      if (requestHasQuery(postData, flow.query)) matched.push({ resp, postData });
    };
    page.on('response', listener);

    await clickFilterForValue(page, flow.field, flow.value);
    await page.waitForFunction(
      (expected) => document.body.innerText.includes(expected),
      flow.query,
      { timeout: 15000 },
    );

    let chosen = null;
    let lastSeen = null;
    const seen = new WeakSet();
    const deadline = Date.now() + 20000;
    while (Date.now() < deadline && !chosen) {
      for (const entry of matched) {
        const { resp, postData } = entry;
        if (seen.has(resp)) continue;
        seen.add(resp);
        if (resp.status() !== 200) {
          lastSeen = `HTTP ${resp.status()}`;
          continue;
        }
        const body = await resp.json().catch(() => null);
        if (!body) continue;
        if (body.results?.A?.error) {
          lastSeen = `Grafana error: ${body.results.A.error}`;
          continue;
        }
        if (body.results?.A?.status && body.results.A.status !== 200) {
          lastSeen = `Grafana result status ${body.results.A.status}`;
          continue;
        }
        const msg = messageValues(body);
        if (!msg) {
          lastSeen = 'no string message column';
          continue;
        }
        if (JSON.stringify(msg.values) !== JSON.stringify(flow.messages)) {
          lastSeen = `messages ${JSON.stringify(msg.values)} expected ${JSON.stringify(flow.messages)}`;
          continue;
        }
        const ids = columnValues(body, '_id');
        if (JSON.stringify(ids) !== JSON.stringify(flow.ids)) {
          lastSeen = `ids ${JSON.stringify(ids)} expected ${JSON.stringify(flow.ids)}`;
          continue;
        }
        const parsedRequest = JSON.parse(postData || '{}');
        const targets = (parsedRequest.queries || []).filter(
          (q) => q.query === flow.query,
        );
        if (!targets.length) {
          lastSeen = 'no /api/ds/query target matched the clicked query';
          continue;
        }
        const target = targets[0];
        // The stock OpenSearch backend derives the logs-volume date_histogram from
        // the Explore interval: 500ms over the captured three-minute range.
        const intervalMs = parsedRequest.intervalMs ?? target.intervalMs;
        if (Number(intervalMs) !== 500) {
          lastSeen = `Explore intervalMs ${JSON.stringify(intervalMs)} is not 500 for the captured 500ms histogram`;
          continue;
        }
        const explicitHistogram = (target.bucketAggs || []).find(
          (b) => b && b.type === 'date_histogram',
        );
        let hasContainerField = false;
        for (const frame of body.results?.A?.frames || []) {
          for (let i = 0; i < (frame.schema?.fields || []).length; i++) {
            const f = frame.schema.fields[i];
            if (f.name === 'container' && (frame.data?.values?.[i] || []).includes('api')) {
              hasContainerField = true;
            }
          }
        }
        chosen = {
          body,
          name: msg.name,
          hasContainerField,
          intervalMs: Number(intervalMs),
          explicitHistogram: Boolean(explicitHistogram),
        };
      }
      if (!chosen) await sleep(200);
    }
    if (!chosen) {
      throw new Error(
        `${flow.name}: no /api/ds/query response matched ${JSON.stringify(flow.query)} ids ${JSON.stringify(flow.ids)} messages ${JSON.stringify(flow.messages)} (last: ${lastSeen})`,
      );
    }
    return {
      name: flow.name,
      query: flow.query,
      messageField: chosen.name,
      messages: flow.messages,
      ids: flow.ids,
      containerField: chosen.hasContainerField,
      intervalMs: chosen.intervalMs,
    };
  } finally {
    await page.close();
  }
}

async function main() {
  let playwright;
  try {
    playwright = require('playwright');
  } catch (err) {
    console.error(
      'cannot require node module "playwright"; set NODE_PATH to a node_modules directory that has playwright',
    );
    process.exit(2);
  }
  const browser = await playwright.chromium.launch({
    headless: true,
    args: ['--no-sandbox', '--disable-dev-shm-usage'],
  });
  try {
    const results = [];
    for (const flow of FLOWS) {
      results.push(await runFlow(browser, flow));
    }
    for (const r of results) {
      console.log(
        `  ui flow ${r.name}: query=${JSON.stringify(r.query)} messageField=${JSON.stringify(r.messageField)} rows=${r.messages.length} ids=${r.ids.join(',')} intervalMs=${r.intervalMs} containerField=${r.containerField}`,
      );
    }
  } finally {
    await browser.close();
  }
}

main().catch((err) => {
  console.error(`FILTER-FOR-VALUE UI CHECK FAILED: ${err.stack || err.message || err}`);
  process.exit(1);
});
