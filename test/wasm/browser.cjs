const assert = require('node:assert/strict');
const fs = require('node:fs');
const http = require('node:http');
const path = require('node:path');
const { build } = require('esbuild');
const { chromium } = require('playwright-core');

async function main() {
  const extension = path.resolve(process.argv[2]);
  const arch = process.argv[3] || 'wasm_eh';
  assert.ok(['wasm_eh', 'wasm_threads'].includes(arch));
  const dist = path.dirname(require.resolve('@duckdb/duckdb-wasm'));
  const bundle = await build({
    stdin: { contents: "export * from '@duckdb/duckdb-wasm';", resolveDir: __dirname },
    bundle: true, format: 'esm', platform: 'browser', write: false,
  });
  const server = http.createServer((request, response) => {
    response.setHeader('Cross-Origin-Opener-Policy', 'same-origin');
    response.setHeader('Cross-Origin-Embedder-Policy', 'require-corp');
    const files = {
      '/': { data: '<!DOCTYPE html><title>Bloom WebAssembly test</title>', type: 'text/html' },
      '/bundle.mjs': { data: bundle.outputFiles[0].contents, type: 'text/javascript' },
      '/bloom.duckdb_extension.wasm': { file: extension, type: 'application/wasm' },
    };
    let entry = files[request.url];
    if (!entry && /^\/dist\/[A-Za-z0-9_.-]+$/.test(request.url)) {
      entry = { file: path.join(dist, path.basename(request.url)),
                type: request.url.endsWith('.wasm') ? 'application/wasm' : 'text/javascript' };
    }
    if (!entry || (entry.file && !fs.existsSync(entry.file))) {
      response.writeHead(404).end();
      return;
    }
    response.setHeader('Content-Type', entry.type);
    if (entry.file) fs.createReadStream(entry.file).pipe(response);
    else response.end(entry.data);
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  let browser;
  try {
    browser = await chromium.launch({ headless: true, executablePath: process.env.BROWSER_BIN || undefined });
    const page = await browser.newPage();
    page.on('console', msg => console.log(msg.type(), msg.text()));
    page.on('pageerror', error => console.error(error));
    await page.goto('http://127.0.0.1:' + server.address().port);
    const result = await page.evaluate(async arch => {
      const duckdb = await import('/bundle.mjs');
      const threaded = arch === 'wasm_threads';
      const runtime = threaded ? 'threads' : 'base';
      const db = new duckdb.AsyncDuckDB(new duckdb.VoidLogger(),
        new Worker(`/dist/duckdb-browser-${runtime}.worker.js`));
      await db.instantiate(`/dist/duckdb-${runtime}.wasm`,
        threaded ? `/dist/duckdb-browser-${runtime}.pthread.worker.js` : undefined);
      await db.open({ allowUnsignedExtensions: true });
      const conn = await db.connect();
      const query = async sql => (await conn.query(sql)).toArray().map(row => Object.values(row.toJSON()).map(String));
      try {
        const version = (await query('SELECT version()'))[0][0];
        const platform = (await query('PRAGMA platform'))[0][0];
        await query("LOAD '" + location.origin + "/bloom.duckdb_extension.wasm'");
        const enabled = (await query("SELECT current_setting('enable_bloom')"))[0][0];
        await query(`SET threads=${threaded ? 2 : 1}; SET memory_limit='2GB'; SET bloom_sample_size=1000; SET bloom_sample_memory_cache=false;`);
        await query("CREATE TABLE fact AS SELECT i::INTEGER AS id, (i%1000)::INTEGER AS k, ('v'||i)::VARCHAR AS payload FROM range(30000) t(i)");
        await query("CREATE TABLE dim AS SELECT i::INTEGER AS k, (i%100=0) AS keep FROM range(1000) t(i)");
        await query("CREATE TABLE bridge AS SELECT i::INTEGER AS id FROM range(30000) t(i) WHERE i%3=0");
        const sql = 'SELECT count(*), sum(f.id), sum(length(f.payload)) FROM fact f JOIN dim d USING(k) JOIN bridge b USING(id) WHERE d.keep';
        await query('SET enable_bloom=false');
        const reference = await query(sql);
        await query('SET enable_bloom=true');
        await query("SET bloom_log_transfer_steps=true; SET enable_profiling='json'; SET profiling_output='bloom-profile.json'");
        const prepared = await query(sql);
        await query('PRAGMA disable_profiling');
        const profile = (await query("SELECT content FROM read_text('bloom-profile.json')"))[0][0];
        await query("SET bloom_sample_mode='instant'");
        const instant = await query(sql);
        const settings = await query("SELECT current_setting('threads'), current_setting('memory_limit')");
        return { version, platform, enabled, reference, prepared, instant, settings,
                 profileHasBloom: /BLOOM_MEMORY_SCAN|__internal_bloom_rpt_filter/.test(profile) };
      } finally {
        await conn.close();
        await db.terminate();
      }
    }, arch);
    assert.equal(result.version, 'v2.0.1');
    assert.equal(result.platform, arch);
    assert.equal(result.enabled, 'true');
    assert.deepEqual(result.prepared, result.reference);
    assert.deepEqual(result.instant, result.reference);
    assert.deepEqual(result.reference, [['100', '1485000', '560']]);
    assert.equal(result.profileHasBloom, true, 'expected an actual Bloom plan rewrite');
    assert.equal(result.settings[0][0], arch === 'wasm_threads' ? '2' : '1');
    assert.equal(result.settings[0][1], '1.8 GiB');
    console.log(JSON.stringify(result));
  } finally {
    if (browser) await browser.close();
    server.close();
  }
}

main().catch(error => { console.error(error); process.exitCode = 1; });
