// Cost calculator on cost.md. Every rate below is a measured W1M number;
// see the "What the calculator assumes" section of the page.
(function () {
  const PRICE = { get: 0.0004 / 1000, put: 0.005 / 1000, gbMonth: 0.023 };
  const MONTH_S = 30 * 24 * 3600;
  const GB_PER_MDOC = 1.0;          // 1M W1M documents store as 1.0 GB after a merge
  const WORKING_SET_GIB_PER_MDOC = 0.71; // 725 MiB of blocks touched by 10,000 NQ questions
  const READER_DISK_GIB = 220;      // NVMe on an m6gd.xlarge
  const READER_GIB = 16;

  // GETs per query for each cache state, by segment count.
  const getsPerQuery = {
    warm: () => 0.75,                       // NQ, 1 GiB disk tier, last 1,000 questions, 8 segments
    memory: (s) => s,                       // NQ, no disk tier: about 8 GETs at 8 segments, so 1 per segment
    cold: (s) => 16.9 + 5.8 * (s - 1),      // fresh process, 1 to 10 segments on S3
  };

  const fmtCount = (n) => {
    if (n >= 1e9) return +(n / 1e9).toPrecision(3) + "B";
    if (n >= 1e6) return +(n / 1e6).toPrecision(3) + "M";
    if (n >= 1e3) return +(n / 1e3).toPrecision(3) + "k";
    return +n.toPrecision(3) + "";
  };
  const usd = (x) => {
    if (x === 0) return "$0";
    if (x >= 100) return "$" + Math.round(x).toLocaleString("en-US");
    if (x >= 1) return "$" + x.toFixed(2);
    return "$" + x.toPrecision(2);
  };

  function init() {
    const root = document.getElementById("costcalc");
    if (!root || root.dataset.ready) return;
    root.dataset.ready = "1";
    const inp = {};
    root.querySelectorAll("[data-in]").forEach((el) => {
      inp[el.dataset.in] = el;
      el.addEventListener("input", update);
    });
    const out = (k, v) => root.querySelectorAll(`[data-out="${k}"]`).forEach((e) => (e.textContent = v));

    function update() {
      const nDocs = Math.pow(10, 6 + +inp.docs.value); // 1M to 10B
      const segs = +inp.segs.value;
      const changed = inp.changed.value == 0 ? 0 : Math.pow(10, +inp.changed.value + 1); // 0, then 100 to 10M
      const merges = +inp.merges.value;
      const qps = Math.pow(10, +inp.qps.value);
      const cache = inp.cache.value;
      const perReader = +inp.perreader.value;
      const price = +inp.price.value;

      const mdocs = nDocs / 1e6;
      const storedGB = GB_PER_MDOC * mdocs;
      const queries = qps * MONTH_S;
      const readers = Math.max(1, Math.ceil(qps / perReader));

      const gpq = getsPerQuery[cache](segs);
      const queryGets = gpq * queries;
      const pollGets = readers * MONTH_S; // each busy reader checks root.json at most once a second
      // A batch: about 9 PUTs plus 1 per 10,000 documents, and 11 GETs plus 0.39 per 1,000 (1% and 10% W1M batches).
      const batchDocs = changed;
      const writePuts = changed ? 30 * (9 + batchDocs / 1e4) : 0;
      const writeGets = changed ? 30 * (11 + 0.39 * batchDocs / 1e3) : 0;
      // A merge rewrites the index: 125 PUTs and 1,085 GETs per 1M documents.
      const mergePuts = merges * 125 * mdocs;
      const mergeGets = merges * 1085 * mdocs;

      const rows = [
        { k: "Storage", how: `${fmtCount(storedGB < 1 ? storedGB * 1000 : storedGB)} ${storedGB < 1 ? "MB" : "GB"} at $0.023 per GB-month`, v: storedGB * PRICE.gbMonth, s3: true },
        { k: "Query GETs", how: `${fmtCount(queries)} queries × ${+gpq.toPrecision(3)} GETs`, v: queryGets * PRICE.get, s3: true },
        { k: "Refresh checks", how: `${readers} reader${readers > 1 ? "s" : ""} × 1 GET a second`, v: pollGets * PRICE.get, s3: true },
        { k: "Writes", how: changed ? `one batch a day of ${fmtCount(changed)} documents` : "no writes", v: writePuts * PRICE.put + writeGets * PRICE.get, s3: true },
        { k: "Merges", how: `${merges} a month, each rewrites ${fmtCount(nDocs)} documents`, v: mergePuts * PRICE.put + mergeGets * PRICE.get, s3: true },
        { k: "Readers", how: `${readers} × ${usd(price)} an hour, all month`, v: readers * price * 720, s3: false },
      ];
      const total = rows.reduce((a, r) => a + r.v, 0);
      const s3 = rows.filter((r) => r.s3).reduce((a, r) => a + r.v, 0);

      out("docs", fmtCount(nDocs));
      out("segs", segs);
      out("changed", changed ? fmtCount(changed) : "none");
      out("merges", merges);
      out("qps", +qps.toPrecision(2));
      out("perreader", perReader);
      out("price", "$" + price.toFixed(2));
      out("total", usd(total));
      out("per1k", usd(queries ? (total / queries) * 1000 : 0));
      out("s3", Math.round((100 * s3) / total) + "%");
      out("readers", readers);
      out("readerword", readers > 1 ? "readers" : "reader");

      const bar = root.querySelector(".calc-bar");
      bar.innerHTML = rows
        .map((r, i) => `<span class="seg c${i}" style="flex-basis:${(100 * r.v) / total}%" title="${r.k}: ${usd(r.v)}"></span>`)
        .join("");
      root.querySelector(".calc-table tbody").innerHTML = rows
        .map((r, i) => `<tr><td><span class="sw c${i}"></span>${r.k}</td><td>${r.how}</td><td style="text-align:right">${usd(r.v)}</td></tr>`)
        .join("");

      const ws = WORKING_SET_GIB_PER_MDOC * mdocs;
      let note = "";
      if (cache === "warm" && ws > READER_DISK_GIB)
        note = `The working set, about ${ws >= 1024 ? +(ws / 1024).toPrecision(2) + " TiB" : Math.round(ws) + " GiB"}, will not fit on one reader's ${READER_DISK_GIB} GiB disk, so the 0.75 GETs a query will not hold. Split the index across readers.`;
      else if (storedGB > 1000)
        note = "This is far past the 1M documents measured; read every figure as a straight-line guess.";
      out("note", note);
    }
    update();
  }

  if (window.document$) window.document$.subscribe(init);
  else document.addEventListener("DOMContentLoaded", init);
})();
