import {chromium} from 'playwright-core'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import {fileURLToPath} from 'node:url'
const root=new URL('../index.html',import.meta.url)
const browser=await chromium.launch({channel:'chrome',headless:true})
try{
const p=await browser.newPage()
p.setDefaultTimeout(4000)
const errors=[]
p.on('pageerror',e=>errors.push(e.message))
p.on('requestfailed',r=>errors.push(r.url()))
await p.goto(root.href)
const links=await p.evaluate(()=>[...document.querySelectorAll('nav a')].map(x=>x.hash))
const chapterCount=await p.locator('template[id^="page-"]').count()
assert.equal(links.length,chapterCount)
const orchestrationLinks=await p.evaluate(()=>{
 const section=[...document.querySelectorAll('nav section')].find(node=>node.textContent.includes('编排专题'))
 return section?[...section.querySelectorAll('a')].map(node=>node.hash):[]
})
assert.equal(orchestrationLinks.length,16)
const counts=await p.evaluate(()=>{
 const seen=new Set()
 return [...document.querySelectorAll('template[data-source^="orchestration/"]')].map(page=>{
  const copy=page.content.cloneNode(true)
  copy.querySelectorAll('pre,code,a,blockquote,h1,h2,h3,h4,h5,h6').forEach(el=>el.remove())
  let count=0
  for(const block of copy.querySelectorAll('p,li,td')){
   if(!copy.contains(block))continue
   const key=(block.textContent.match(/\p{Script=Han}/gu)||[]).join('')
   if(!seen.has(key))count+=key.length
   seen.add(key)
   block.remove()
  }
  return [page.dataset.source,count]
 })
})
console.table(counts)
assert.equal(counts.length,16)
assert(counts.every(([,n])=>n>=2000))
assert(counts.reduce((sum,[,n])=>sum+n,0)>=40000)
const sources=await p.evaluate(()=>[...document.querySelectorAll('template[data-source^="orchestration/"]')].map(x=>x.innerHTML).join('\n'))
assert(!/docs\/|T37-|progress\/evidence|\/Users\//.test(sources))
assert.equal(new Set(links).size,links.length)
const snap=async name=>{if(process.env.CAPTURES)await p.screenshot({path:process.env.CAPTURES+'/'+name+'.png'})}
for(const width of [1440,390,320]){
 await p.setViewportSize({width,height:870})
 for(const hash of links){
  await p.evaluate(h=>{location.hash=h},hash)
  await p.waitForFunction(h=>document.querySelector('nav a.active')?.hash===h,hash)
  const result=await p.evaluate(()=>({
   heading:document.querySelector('article h1')?.textContent,
   overflow:document.documentElement.scrollWidth-innerWidth,
   urls:Array.from(document.querySelectorAll('article a,#md'),x=>x.getAttribute('href'))
  }))
  assert(result.heading,hash)
  assert(result.overflow<=1,hash+' '+width+' overflow '+result.overflow)
  for(const href of result.urls){
   if(href.startsWith('#'))assert(links.includes(href.split('/')[0]),href)
   else if(!/^https?:/.test(href))assert(fs.existsSync(fileURLToPath(new URL(href,root))),href)
  }
  if(['#home','#api','#actor','#architecture'].includes(hash))await snap(hash.slice(1)+width)
 }
 if(width<820){await p.click('#menu');await p.click('nav a[href="#api"]')}
 else await p.click('.lookup')
 await p.fill('#symbol','TimerStore::due')
 assert.match(await p.innerText('#results'),/不要新用/)
 await p.fill('#symbol','NodeExecutor')
 await p.click('#results summary >> nth=0')
 assert.match(await p.innerText('#results'),/固定版本源码/)
 await p.selectOption('#risk','不要新用')
 assert.match(await p.innerText('#results'),/没有匹配/)
 await p.fill('#symbol','')
 await p.selectOption('#pkg','parrot-orchestration-scheme-api')
 assert.match(await p.innerText('#results'),/compatibility|Scheme/)
 await p.selectOption('#pkg','')
 await p.selectOption('#risk','')
 await p.click('#next')
 assert.match(await p.innerText('#pager span'),/^2 /)
 await p.click('#prev')
 await p.click('#theme')
 await snap('theme'+width)
 await p.click('#theme')
 console.log(width,links.length,'chapters, navigation, links, search, filters, pager, theme')
}
assert.deepEqual(errors,[])
}finally{await browser.close()}
