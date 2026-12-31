'use strict'
const $=s=>document.querySelector(s)
const all=s=>Array.from(document.querySelectorAll(s))
function element(tag,text='',href){
  const el=document.createElement(tag)
  el.textContent=text
  if(href) el.setAttribute('href',href)
  return el
}
const pages=all('template')
const labels=['稳定入口','锁版可用','实验 / 慎用','不要新用']
function level([path,kind,file,line,sig,desc,deprecated]){
  if(deprecated||path.includes('::test_support')||file.includes('/compatibility')||
    (path.startsWith('parrot_orchestration_scheme_api::')&&!path.includes('::wire')))return 3
  if(/::(require_stream_hop_budget|with_stream_value_limits)$/.test(path))return 2
  if(/^parrot(_api)?::stable::/.test(path)&&!/(::new|::into_dyn|::install_termination_recipient)$/.test(path)&&!path.endsWith('::*'))return 0
  if(/^parrot_orchestration_core::(FlowDefinition|FlowId|FlowVersion|NodeSpec|NodeTypeId|TransitionSpec|TransitionCondition|ExecutionProfile|OrchestrationValue|MediaValue|MediaReference|SchemaDescriptor|SchemaRef|SchemaRegistry|EventEnvelope|EventKind|OrchestrationEvent|CapabilitySet|CapabilityPolicy|BudgetSnapshot|ResourceCost|NodeRetryPolicy|SideEffectClass|JoinPolicy|LoopPolicy)(::|$)/.test(path)||
     /^parrot_agent_provider_api::(Provider|ProviderCapabilities|ModelRequest|ModelResponse|ProviderEvent|ProviderError|ProviderId|RequestId|Usage|FinishReason)(::|$)/.test(path)||
     /^parrot_orchestration_scheme_api::wire(::|$)/.test(path))return 0
  if(/^parrot_(orchestration_core|agent_provider_api)::/.test(path)||
    /^parrot_orchestration_runtime::(NodeExecutor|MemoryNode|NodeRegistry|CancellationHandle|NodeError|RuntimeError|RunRequest|RunResult|RunStatus|RunCommand|OrchestrationApplication|EventBus|ExecutionDispatcher|CheckpointStore|TimerStore|EventStore|AtomicEventStore|AtomicDurableStore|IdempotencyStore|OutboxStore|LeaseStore|CasStore)(::|$)/.test(path)||
    /^parrot_orchestration_(parrot_adapter::(ActorNodeAdapter|ActorNodeBinding|ActorNodeRequest|ActorNodeResponse|ActorCallMode|DeliveryReceipt|DeliveryReceiptStatus|DeliveryReceiptProvider|StreamSink)|agent_adapter::(AgentActivity|AgentActivityStatus|AgentActivityError|AgentWorker))(::|$)/.test(path)||
    /^parrot_(decision_core::(RuleSet|DecisionTable|Rule|Predicate|DecisionResult|ConflictStrategy)|workflow_core::(WorkflowDefinition|ActivitySpec|TimerSpec|SubflowSpec|WaitEventSpec|HumanTaskSpec)|node::sharding::ShardHostPolicy|config::ParrotConfig)(::|$)/.test(path))return 1
  return 2
}
function topic(lib){
  for(const [key,id] of [['scheme','scheme'],['fsm','fsm'],['workflow','workflow'],['decision','decision'],['agent_adapter','adapters'],['parrot_adapter','adapters'],['agent','agent'],['orchestration_durable','durable'],['orchestration','graph'],['remote','remote'],['node','sharding'],['cpp','interop'],['config','host'],['app','host'],['abi','host'],['wasm','host']])if(lib.includes(key))return id
  return 'actor'
}
const libs=Object.values(window.inventory.libs)
const rows=libs.flatMap(lib=>lib.rows.map(row=>({row,lib,level:level(row),name:row[0].toLowerCase()})))
rows.sort((a,b)=>a.level-b.level||a.name.localeCompare(b.name))
function search(){
 $('#revision').textContent=window.inventory.revision.slice(0,12)
 const pkg=$('#pkg'),risk=$('#risk'),q=$('#symbol')
 for(const lib of libs)pkg.add(new Option(lib.pkg,lib.pkg))
 let page=0
 function render(){
  const term=q.value.trim().toLowerCase().replaceAll('-','_')
  const filtered=rows.filter(x=>(!pkg.value||x.lib.pkg===pkg.value)&&(!risk.value||labels[x.level]===risk.value)&&x.name.includes(term))
  if(term)filtered.sort((a,b)=>Number(b.name.endsWith('::'+term))-Number(a.name.endsWith('::'+term))||a.name.length-b.name.length)
  const box=$('#results')
  box.replaceChildren()
  const n=12,total=Math.ceil(filtered.length/n)
  $('#count').textContent=filtered.length.toLocaleString('zh-CN')+' 条公开路径'
  $('#pager').hidden=!total
  $('#pager span').textContent=(page+1)+' / '+total
  $('#prev').disabled=page===0
  $('#next').disabled=page+1>=total
  if(!total)box.append(element('p','没有匹配结果，请检查名称或更改筛选条件。'))
  for(const {row,lib,level} of filtered.slice(page*n,(page+1)*n)){
   const [name,kind,file,line,sig,doc,deprecated]=row
   const item=element('details'),title=element('summary'),badge=element('small',labels[level])
   badge.className='risk r'+level
   const path=element('code')
   name.split('::').forEach((part,i)=>{
    if(i)path.append('::',element('wbr'))
    path.append(part)
   })
   title.append(path,badge)
   item.append(title,element('b',lib.pkg+' '+lib.version+'  ·  '+kind))
   if(sig)item.append(element('pre',sig))
   if(doc)item.append(element('p',doc))
   const note=deprecated?'源码已标注弃用，请查替代表。':[
    '兼容导向的公开契约。升级时核对字段、枚举及功能开关。',
    '锁定依赖与契约版本，升级前回归验证。',
    '在应用边界隔离。此路径未单独确认兼容性，使用前复核目标环境。',
    '仅供旧工程迁移或测试，避免用于新业务。'][level]
   item.append(element('p',note))
   if(lib.flags.length)item.append(element('p','包内可选特性 · '+lib.flags.join(' / ')))
   const local=element('a',file+':'+line,'../'+file)
   const remote=element('a','固定版本源码 ↗','https://github.com/parrot-forest/parrot/blob/'+window.inventory.revision+'/'+file+'#L'+line)
   const guide=element('a','使用指南 →','#'+topic(name.split('::')[0]))
   item.append(local,element('br'),remote,'　',guide)
   box.append(item)
  }
 }
 for(const el of [pkg,risk,q])el.oninput=()=>{page=0;render()}
 for(const [id,delta] of [['#prev',-1],['#next',1]])$(id).onclick=()=>{page+=delta;render();$('.search').scrollIntoView()}
 render()
}
function show(){
 const [key,hash]=location.hash.slice(1).split('/')
 const page=pages.find(p=>p.id==='page-'+key)||pages[0]
 const current=page.id.slice(5)
 const index=pages.indexOf(page)
 document.title=page.dataset.title+' · Parrot'
 $('#group').textContent=page.dataset.group+'   /   '+String(index+1).padStart(2,'0')
 $('#md').href=page.dataset.source
 $('article').replaceChildren(page.content.cloneNode(true))
 for(const table of all('article table')){
   const headers=Array.from(table.tHead?.rows[0]?.cells||[],cell=>cell.textContent.trim())
   if(!headers.length||headers.some(label=>!label))continue
   table.classList.add('labeled')
   for(const cell of table.querySelectorAll('tbody td'))cell.dataset.label=headers[cell.cellIndex]
 }
 if(current==='api')search()
 $('#outline').replaceChildren()
 const heads=all('article h2,article h3')
 heads.forEach((el,i)=>{
   el.id='part-'+i
   const link=element('a',el.textContent,'#'+current+'/'+i)
   link.className=el.tagName
   $('#outline').append(link)
 })
 $('footer').replaceChildren()
 if(index)$('footer').append(element('a','← '+pages[index-1].dataset.title,'#'+pages[index-1].id.slice(5)))
 if(index<pages.length-1)$('footer').append(element('a',pages[index+1].dataset.title+' →','#'+pages[index+1].id.slice(5)))
 for(const a of all('nav a'))a.classList.toggle('active',a.hash==='#'+current)
 const active=$('nav a.active')
 if(active)active.scrollIntoView({block:'nearest'})
 document.body.classList.remove('opened')
 if(heads[hash])heads[hash].scrollIntoView()
 else window.scrollTo(0,0)
 for(const btn of all('.copy'))btn.onclick=async()=>{
   const code=btn.closest('.listing').querySelector('code')
   try{await navigator.clipboard.writeText(code.textContent)}
   catch{const range=document.createRange();range.selectNodeContents(code);getSelection().removeAllRanges();getSelection().addRange(range);if(!document.execCommand('copy'))return}
   const html=btn.innerHTML;btn.textContent='已复制';setTimeout(()=>btn.innerHTML=html,1400)
 }
}
$('#menu').onclick=()=>document.body.classList.toggle('opened')
$('#theme').onclick=()=>document.body.classList.toggle('dark')
document.addEventListener('keydown',e=>{if(e.key==='Escape')document.body.classList.remove('opened')})
document.addEventListener('click',e=>{
 const a=e.target.closest('a')
 if(a?.getAttribute('href')===location.hash)show()
 if(!e.target.closest('nav,#menu'))document.body.classList.remove('opened')
})
window.onhashchange=show
show()
