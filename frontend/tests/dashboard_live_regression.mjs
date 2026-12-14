// Exercise the actual Vite/React dashboard against synthetic, in-browser API/WS routes.
// This is not a real Supabase, PLC or network latency test.
import assert from 'node:assert/strict';
import { createServer } from 'vite';
import { chromium } from 'playwright';

process.env.VITE_APP_ENV = 'demo';
process.env.VITE_SUPABASE_URL = '';
process.env.VITE_SUPABASE_PUBLISHABLE_KEY = '';
const server = await createServer({server:{host:'127.0.0.1',port:0,strictPort:true}});
let browser;
const machine = (id, temp, timestamp, quality='GOOD', message_id=id+'-'+timestamp) => ({
  machine_id:id, tenant_id:'synthetic-tenant', factory_id:'synthetic-factory',
  gateway_id:'synthetic-gateway', timestamp, source:'simulation', quality, message_id,
  values:{temperature_actual:temp,temperature_target:750,machine_state:'HEATING',burner_active:true},
});
const recent = new Date().toISOString();
const old = new Date(Date.now()-60000).toISOString();
const melt = 'furnace-melt-01', hold='furnace-hold-01';
let rows = [machine(melt,700,recent),machine(hold,500,old)];
const sockets=[];
try {
  await server.listen();
  const address = server.httpServer.address();
  browser=await chromium.launch({headless:true});
  const page=await browser.newPage();
  page.setDefaultTimeout(15000);
  await page.route('**/api/machines', route=>route.fulfill({json:rows}));
  await page.route('**/api/factories', route=>route.fulfill({json:[{id:'synthetic-factory',tenant_id:'synthetic-tenant',name:'Tesis A'},{id:'synthetic-factory-b',tenant_id:'synthetic-tenant',name:'Tesis B'}]}));
  await page.route('**/api/gateway/health', route=>route.fulfill({json:[]}));
  await page.route('**/api/alarms', route=>route.fulfill({json:[
    {id:'ended',machine_id:melt,status:'ended',severity:'warning',title:'Eski alarm',timestamp:old,source:'simulation'}
  ]}));
  await page.route('**/api/telemetry/history?*', route=>{
    const id=new URL(route.request().url()).searchParams.get('machine_id');
    return route.fulfill({json:rows.filter(row=>row.machine_id===id)});
  });
  await page.routeWebSocket(/\/api\/ws\/telemetry\?/, ws=>{sockets.push(ws)});
  await page.goto('http://127.0.0.1:'+address.port);
  const meltRow=page.locator('.machine-row').filter({hasText:'Eritme Fırını 01'});
  const holdRow=page.locator('.machine-row').filter({hasText:'Bekletme Fırını 01'});
  await meltRow.getByText('700.0',{exact:false}).waitFor();
  await holdRow.getByText(/ESKİ \/ GEÇERSİZ ZAMAN/).waitFor();
  await page.getByTestId('stream-status').getByText('Canlı bağlantı açık').waitFor();
  await page.locator('.stat-card').filter({hasText:'AKTİF ALARM'}).getByText('00',{exact:true}).waitFor();
  const send = row=>sockets.at(-1).send(JSON.stringify({type:'telemetry',data:row}));
  const updated=machine(melt,720,new Date().toISOString());
  send(updated);
  await meltRow.getByText('720.0',{exact:false}).waitFor();
  send(machine(melt,600,old));
  // Force a stale REST result after a newer live snapshot.
  const response=page.waitForResponse(r=>r.url().endsWith('/api/machines'));
  await page.getByRole('button',{name:'Verileri yenile'}).click();
  await response;
  await page.waitForTimeout(150);
  assert.match(await meltRow.innerText(),/720\.0/);
  send(machine(melt,999,new Date(Date.now()+1000).toISOString(),'BAD'));
  await meltRow.getByText('VERİ KALİTESİ · BAD').waitFor();
  assert.doesNotMatch(await meltRow.innerText(),/999\.0/);
  // Queue a live history sample, then immediately switch machines.
  send(machine(melt,725,new Date(Date.now()+1100).toISOString()));
  await page.getByLabel('Trend makinesi').selectOption(hold);
  await page.waitForTimeout(1000);
  assert.match(await page.locator('.chart-panel').innerText(),/Bekletme Fırını 01/);
  assert.doesNotMatch(await page.locator('.chart-panel .chart-legend').innerText(),/725/);
  const socketCount=sockets.length;
  await sockets.at(-1).close();
  await page.getByTestId('stream-status').getByText(/Canlı bağlantı yok/).waitFor();
  await page.getByTestId('stream-status').getByText('Canlı bağlantı açık').waitFor();
  assert.ok(sockets.length>socketCount,'WebSocket must reconnect');
  send(machine(hold,510,new Date().toISOString()));
  await holdRow.getByText('510.0',{exact:false}).waitFor();
  // Add a second authorized factory; filters must affect only the presentation.
  const secondFactory = {...machine('other-furnace',640,new Date().toISOString()),factory_id:'synthetic-factory-b'};
  rows = [...rows,secondFactory];
  await page.getByRole('button',{name:'Verileri yenile'}).click();
  const otherRow=page.locator('.machine-row').filter({hasText:'other-furnace'});
  await otherRow.waitFor();
  await page.getByLabel('Fabrika',{exact:true}).selectOption(JSON.stringify(['synthetic-tenant','synthetic-factory-b']));
  await otherRow.waitFor();
  assert.equal(await meltRow.count(),0);
  await page.getByLabel('Trend makinesi').getByRole('option',{name:'other-furnace'}).waitFor({state:'attached'});
  await page.getByLabel('Makine ara').fill('nonexistent');
  await page.getByText('Eşleşen makine bulunamadı.',{exact:false}).waitFor();
  await page.getByRole('button',{name:'Filtreleri temizle'}).click();
  await otherRow.waitFor();
  await page.getByLabel('Fabrika',{exact:true}).selectOption('');
  await meltRow.waitFor();
  await page.getByLabel('Makine durum filtresi').selectOption('fresh');
  await otherRow.waitFor();
  await page.getByLabel('Makine durum filtresi').selectOption('all');
  await page.getByRole('button',{name:'Bekletme Fırını 01 trendini göster'}).click();
  assert.equal(await page.getByLabel('Trend makinesi').inputValue(),hold);
  await page.setViewportSize({width:390,height:844});
  await page.getByRole('button',{name:'Menüyü aç'}).click();
  await page.getByRole('link',{name:'Fırınlar',exact:true}).click();
  assert.equal(await page.getByRole('button',{name:'Menüyü aç'}).getAttribute('aria-expanded'),'false');
  assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth+1),'Mobile must not scroll horizontally');
  console.log('Operations panel regression passed: factory scope, search, status filter, trend selection and mobile navigation.');
  await page.getByRole('heading',{name:'Üretim durumu'}).waitFor();
  console.log('Dashboard live regression passed: actual React, stale snapshot, invalid quality, alarm status, selection and WebSocket reconnect.');
}finally{
  if(browser)await browser.close();
  await server.close();
}
