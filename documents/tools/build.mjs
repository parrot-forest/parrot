import fs from 'node:fs'
import {fileURLToPath} from 'node:url'
import path from 'node:path'
import {marked} from 'marked'
import hljs from 'highlight.js'
process.chdir(fileURLToPath(new URL('..',import.meta.url)))
const read=f=>fs.readFileSync(f,'utf8')
const esc=s=>s.replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;')
const groups=[
 ['开发手册','book-open',['README']],
 ['架构设计','layers',['README','execution','recovery','extensions','deployment','boundaries','components'].map(p=>'architecture/'+p)],
 ['API 使用指南','braces',['README','actor','lifecycle','host','remote','sharding','graph','adapters','durable','workflow','decision','fsm','agent','media','errors','observability','testing','release','scheme','interop','stability','compatibility'].map(p=>'api/'+p)],
 ['编排专题','book-open-text',fs.readdirSync('orchestration').filter(f=>/^\d\d-.*\.md$/.test(f)).sort().map(f=>'orchestration/'+f.slice(0,-3))],
 ['WebSearch 案例','globe',['README',...fs.readdirSync('cases/websearch').filter(p=>/^\d+.*\.md$/.test(p)).sort().map(f=>f.slice(0,-3))].map(p=>'cases/websearch/'+p)]
]
const pages=groups.flatMap(g=>g[2])
const id=f=>f==='README'?'home':f.replace(/\/README$/,'').split('/').at(-1)
const icon=n=>read('tools/node_modules/lucide-static/icons/'+n+'.svg').replace('<svg','<svg aria-hidden="true"')
const button=(name,label,key)=>`<button id="${key}" type="button" title="${label}" aria-label="${label}">${icon(name)}</button>`
const templates=[]
function entry(f,group){
 const md=read(f+'.md')
 const title=md.match(/^# (.*)$/m)[1].replaceAll('\x60','')
 const label=f==='README'?'阅读路线':f.endsWith('websearch/README')?'案例概览':title.replace(/^第[一二三四五六七八九十]+章[： ·]+/,'')
 let html=marked.parse(md,{renderer:new class extends marked.Renderer{
   code({text,lang}){
    const language=lang?.split(',')[0]||'text'
    const content=hljs.getLanguage(language)?hljs.highlight(text,{language}).value:esc(text)
    return '<div class="listing"><div>'+esc(language)+'<button type="button" title="复制代码" aria-label="复制代码" class="copy">'+icon('copy')+'</button></div><pre><code>'+content+'</code></pre></div>'
   }
   html({text}){return text.startsWith('<!--')?text:esc(text)}
 }})
 html=html.replace(/href="([^"]*)"/g,(all,link)=>{
   if(/^[a-z]+:|^#/.test(link))return all
   const [encodedRel,anchor]=link.split('#')
   const rel=decodeURIComponent(encodedRel)
   const target=path.posix.join(path.dirname(f),rel)
   if(target==='index.html')return 'href="#home"'
   if(pages.includes(target.replace(/\.md$/,'')))return 'href="#'+id(target.slice(0,-3))+(anchor?'/'+anchor:'')+'"'
   if(!fs.existsSync(decodeURI(target)))throw Error('Broken link '+f+' '+target)
   return 'href="'+target+(anchor?'#'+anchor:'')+'"'
 }).replace(/<table>/g,'<div class="table"><table>').replace(/<\/table>/g,'</table></div>')
 if(f==='README'){
  html=html.replace(/<p><a href="#home">.*?<\/p>/,'<div class="paths">'+groups.slice(1).map(([label,i,items])=>'<a href="#'+id(items[0])+'">'+icon(i)+label+icon('arrow-up-right')+'</a>').join('')+'</div>')
  html=html.replace('</h1>', '</h1><div class="stamp">Rust · '+pages.length+' 篇手册 · 38 个库</div>')
 }
 html=html.replace('<!-- inventory -->',read('tools/search.html')).replace('<!-- layers -->',read('tools/layers.html'))
 templates.push('<template id="page-'+id(f)+'" data-title="'+esc(label)+'" data-group="'+group+'" data-source="'+f+'.md">'+html+'</template>')
 return '<a href="#'+id(f)+'">'+esc(label)+'</a>'
}
const menu=groups.map(([t,i,items])=>'<section><b>'+icon(i)+t+'</b>'+items.map(f=>entry(f,t)).join('')+'</section>').join('')
fs.writeFileSync('index.html',`<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Parrot 开发者手册</title><link href="style.css" rel="stylesheet"><link rel="icon" href="../assets/logo.jpg"></head>
<body><header>${button("menu","章节目录","menu")}
<a class="brand" href="#home"><img src="../assets/logo.jpg" alt="">Parrot <span>开发者手册</span></a>
<a class="lookup" href="#api">${icon("search")}查找 API</a>
${button("sun-moon","切换明暗主题","theme")}</header>
<div id="layout"><nav id="sidebar" aria-label="章节">${menu}</nav>
<main><div class="crumb"><span id="group"></span><a id="md">Markdown ${icon("file-text")}</a></div>
<article></article><footer></footer></main>
<aside><b>本页目录</b><div id="outline"></div><a href="#api">API 索引 ${icon("arrow-up-right")}</a></aside></div>
<noscript>请阅读 <a href="README.md">Markdown 版</a></noscript>
${templates.join("\n")}
<script src="api/inventory.js"></script><script src="reader.js"></script></body></html>
`)
console.log(templates.length+' chapters')
