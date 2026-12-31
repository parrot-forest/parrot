import {chromium} from 'playwright-core'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import {execFileSync} from 'node:child_process'
import {fileURLToPath} from 'node:url'

const root=fileURLToPath(new URL('../../',import.meta.url))
const book=new URL('../index.html#api',import.meta.url)
const data=JSON.parse(fs.readFileSync(new URL('../api/inventory.js',import.meta.url),'utf8').slice('window.inventory='.length))
const libs=Object.values(data.libs)
assert.equal(libs.length,38)
assert.match(data.revision,/^[a-f0-9]{40}$/)
if(fs.existsSync(root+'.git')){
  execFileSync('git',['diff','--exit-code','--quiet',data.revision,'--','crates','interop','Cargo.toml','Cargo.lock'],{cwd:root})
}
const lengths=new Map()
let count=0
for(const lib of libs){
  for(const [symbol,,file,line] of lib.rows){
    assert(file && !file.startsWith('/') && !file.includes('..'),symbol)
    if(!lengths.has(file))lengths.set(file,fs.readFileSync(root+file,'utf8').split('\n').length)
    assert(line>0 && line<=lengths.get(file),symbol)
    count++
  }
}
const checks=[
  ['parrot_api::stable::RequestDeadline::after','稳定入口'],
  ['parrot_orchestration_core::FlowDefinition','稳定入口'],
  ['parrot_agent_provider_api::Provider','稳定入口'],
  ['parrot_orchestration_scheme_api::wire::SchemeWireEnvelope','稳定入口'],
  ['parrot_orchestration_runtime::NodeExecutor','锁版可用'],
  ['parrot_orchestration_parrot_adapter::ActorNodeAdapter','锁版可用'],
  ['parrot_orchestration_agent_adapter::AgentActivity','锁版可用'],
  ['parrot_orchestration_parrot_adapter::ActorStreamServer::with_value_limits','实验 / 慎用'],
  ['parrot_orchestration_parrot_adapter::ActorNodeAdapter::with_stream_value_limits','实验 / 慎用'],
  ['parrot_orchestration_parrot_adapter::ManagedActorNode::with_stream_value_limits','实验 / 慎用'],
  ['parrot_orchestration_parrot_adapter::ActorNodeAdapter::require_stream_hop_budget','实验 / 慎用'],
  ['parrot_orchestration_parrot_adapter::ManagedActorNode::require_stream_hop_budget','实验 / 慎用'],
  ['parrot_remote::RemoteActorRef::deliver_with_hop_budget','实验 / 慎用'],
  ['parrot_remote::RemoteActorRef::ask_with_hop_budget','实验 / 慎用'],
  ['parrot_remote::RemoteActorRef::deliver_with_ack_and_hop_budget','实验 / 慎用'],
  ['parrot_orchestration_scheme_api::InlineSchemeHost','不要新用'],
  ['parrot_orchestration_runtime::TimerStore::due','不要新用'],
  ['parrot_remote::Frame::route_hint','不要新用']
]
const browser=await chromium.launch({channel:'chrome',headless:true})
try{
  const page=await browser.newPage()
  page.setDefaultTimeout(4000)
  await page.goto(book.href)
  assert.equal(await page.innerText('#revision'),data.revision.slice(0,12))
  for(const [name,label] of checks){
    await page.fill('#symbol',name)
    const first=page.locator('#results details').first()
    assert.equal(await first.locator('summary code').textContent(),name)
    assert.equal(await first.locator('.risk').innerText(),label,name)
    await first.locator('summary').click()
    const remote=await first.locator('a[href^="https://"]').getAttribute('href')
    assert(remote.includes('/blob/'+data.revision+'/'),name)
  }
  for(const width of [320,390]){
    await page.setViewportSize({width,height:870})
    for(const id of ['home','api','remote','sharding','fsm','scheme']){
      await page.goto(new URL('../index.html#'+id,import.meta.url).href)
      await page.waitForSelector('nav a.active[href="#'+id+'"]',{state:'attached'})
      const overflow=await page.locator('article .table').evaluateAll(tables=>tables.filter(t=>t.scrollWidth>t.clientWidth+1).length)
      assert.equal(overflow,0,id+' at '+width)
    }
  }
  console.log(data.revision,libs.length,'libraries',count,'paths',checks.length,'risk checks passed')
}finally{await browser.close()}
