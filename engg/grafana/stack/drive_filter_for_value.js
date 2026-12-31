#!/usr/bin/env node
// Drive one stock Grafana "Filter for value" click in Explore logs and check
// the request the recording proxy captured for it.
//
//   NODE_PATH=<node_modules with playwright> node drive_filter_for_value.js \
//       --flow filter-for-value
//   NODE_PATH=<node_modules with playwright> node drive_filter_for_value.js \
//       --flow filter-for-value-title
//
// The shell driver (drive_attributes.sh) seeds attribute-logs, runs one flow
// per capture segment (the proxy records a page load's own queries too, so
// each click gets a clean capture log), and combines the segments.
//
// Required: the stack from ./run.sh is up, Node has `playwright` resolvable,
// and Chromium is installed for that Playwright. If /tmp is too small for a
// browser profile, point TMPDIR at a larger scratch directory.

'use strict';

const fs = require('fs');
const path = require('path');

const RIG_DIR = __dirname;
const GRAFANA = 'http://localhost:3300';
const PROXY = 'http://localhost:19200';
const DS_UID = 'spock-attributes';
const CAPTURE = path.join(RIG_DIR, '.state', 'captures', 'capture.jsonl');

const FROM_MS = '1797768000000'; // 2026-12-20T12:00:00.000Z
const TO_MS = '1797768179999';   // 2026-12-20T12:02:59.999Z

const ROW_BODY = 'attribute row written by the api container';

const FLOWS = {
  'filter-for-value': {
    field: 'container',
    value: 'api',
    query: 'container:"api"',
    hitIds: ['at-end'],
  },
  'filter-for-value-title': {
    field: 'title',
    value: 'checkout',
    query: 'title:"checkout"',
    hitIds: ['at-end', 'success', 'retry', 'at-start'],
  },
};

function usage(message) {
  if (message) console.error(message);
  console.error(`usage: node ${path.basename(__filename)} --flow <${Object.keys(FLOWS).join('|')}>`);
  process.exit(2);
}

function parseArgs(argv) {
  let flow = null;
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === '--flow') {
      flow = argv[++i];
    } else {
      usage(`unknown argument: ${argv[i]}`);
    }
  }
  if (!flow) usage('--flow is required');
  if (!FLOWS[flow]) usage(`unknown flow: ${flow}`);
  return flow;
}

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

async function mark(label) {
  const res = await fetch(`${PROXY}/_spockcapture/mark/${label}`, { method: 'POST' });
  if (!res.ok) throw new Error(`marker ${label} returned HTTP ${res.status}`);
  await res.text();
}

function captureLines() {
  try {
    return fs
      .readFileSync(CAPTURE, 'utf8')
      .split('\n')
      .filter(Boolean)
      .map((line) => JSON.parse(line));
  } catch (err) {
    if (err.code === 'ENOENT') return [];
    throw err;
  }
}

function entriesAfter(lines, label) {
  let index = -1;
  for (let i = lines.length - 1; i >= 0; i--) {
    if (lines[i].marker === label) {
      index = i;
      break;
    }
  }
  return index < 0 ? [] : lines.slice(index + 1);
}

async function waitForFlow(label, timeoutMs = 20000) {
  const started = Date.now();
  let lastCount = -1;
  let stableSince = Date.now();
  while (Date.now() - started < timeoutMs) {
    const entries = entriesAfter(captureLines(), label);
    if (entries.length !== lastCount) {
      lastCount = entries.length;
      stableSince = Date.now();
    }
    if (lastCount >= 1 && Date.now() - stableSince >= 700) {
      return entries;
    }
    await sleep(100);
  }
  throw new Error(`timed out waiting for the proxy capture of flow ${label}`);
}

async function collapseLogsVolume(page) {
  // With the Logs volume panel expanded, each query change issues a second
  // /api/ds/query (the volume histogram) concurrently with the logs query;
  // two concurrent proxy records can land in either order. Collapsing the
  // panel leaves the click with one logs request, as the Explore UI shows.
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
      return;
    }
  }
  throw new Error(`no "Filter for value" button found for ${field}=${value}`);
}

function expectedNdjson(item) {
  const lines = item.request_body.text.split('\n').filter(Boolean);
  if (lines.length < 2) throw new Error('captured _msearch body is not NDJSON pairs');
  return { header: JSON.parse(lines[0]), body: JSON.parse(lines[1]) };
}

async function main() {
  const flowName = parseArgs(process.argv.slice(2));
  const flow = FLOWS[flowName];

  let playwright;
  try {
    playwright = require('playwright');
  } catch (err) {
    throw new Error(
      'cannot require node module "playwright"; set NODE_PATH to a node_modules directory that has playwright',
    );
  }

  const browser = await playwright.chromium.launch({
    headless: true,
    args: ['--no-sandbox', '--disable-dev-shm-usage'],
  });
  try {
    const page = await browser.newPage({ viewport: { width: 640, height: 1200 } });
    await page.goto(exploreUrl(), { waitUntil: 'networkidle' });
    await page.getByText(ROW_BODY).waitFor({ state: 'visible', timeout: 30000 });
    await page.waitForLoadState('networkidle');
    await collapseLogsVolume(page);
    await page.waitForLoadState('networkidle');
    await page.waitForTimeout(500);

    // Expand the row, then mark the capture exactly at the click.
    await page.getByText(ROW_BODY).click();
    const filterButton = page.getByRole('button', { name: 'Filter for value in query A' }).first();
    await filterButton.waitFor({ state: 'visible', timeout: 15000 });
    await page.waitForTimeout(300);

    // Drop the page-load traffic recorded before the click; the capture
    // segment for this flow starts at the marker and holds only the click.
    // (The proxy container writes the log as root, so unlink it rather than
    // truncating in place.)
    fs.rmSync(CAPTURE, { force: true });
    await mark(flowName);
    await clickFilterForValue(page, flow.field, flow.value);

    // Grafana moves the pane query to the clicked field filter.
    await page.waitForFunction(
      (expected) => document.body.innerText.includes(expected),
      flow.query,
      { timeout: 15000 },
    );

    const entries = await waitForFlow(flowName);
    if (entries.length !== 1) {
      throw new Error(
        `flow ${flowName}: expected exactly 1 captured request after the marker, got ${entries.length}`,
      );
    }
    const entry = entries[0];
    if (entry.method !== 'POST' || entry.path !== '/_msearch') {
      throw new Error(`flow ${flowName}: unexpected request ${entry.method} ${entry.path}`);
    }
    const { header, body } = expectedNdjson(entry);
    if (header.index !== 'attribute-logs') {
      throw new Error(`flow ${flowName}: unexpected _msearch index ${JSON.stringify(header.index)}`);
    }
    const filters = body.query?.bool?.filter || [];
    const queryString = filters.find((clause) => clause.query_string)?.query_string?.query;
    if (queryString !== flow.query) {
      throw new Error(
        `flow ${flowName}: captured query_string is ${JSON.stringify(queryString)}, expected ${JSON.stringify(flow.query)}`,
      );
    }
    if (entry.response_status !== 200) {
      throw new Error(`flow ${flowName}: captured response status ${entry.response_status}`);
    }
    const response = JSON.parse(entry.response_body.text);
    const item = response.responses?.[0];
    const ids = (item?.hits?.hits || []).map((hit) => hit._id);
    if (JSON.stringify(ids) !== JSON.stringify(flow.hitIds)) {
      throw new Error(
        `flow ${flowName}: captured hit ids ${JSON.stringify(ids)}, expected ${JSON.stringify(flow.hitIds)}`,
      );
    }
    console.log(
      `   ${flowName}: ${flow.field} -> ${queryString}, ${ids.length} hit(s) ${ids.join(', ')}`,
    );
  } finally {
    await browser.close();
  }
}

main().catch((err) => {
  console.error(`FILTER CAPTURE FAILED: ${err.stack || err.message || err}`);
  process.exit(1);
});
