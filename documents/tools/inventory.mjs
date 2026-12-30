import fs from 'node:fs'
import path from 'node:path'
import {execFileSync} from 'node:child_process'
import {fileURLToPath} from 'node:url'
import assert from 'node:assert/strict'

const out=fileURLToPath(new URL('../api/inventory.js',import.meta.url))
const root=path.resolve(process.argv[2]||'.'),dir=path.resolve(process.argv[3]||'target/doc')
const git=(...args)=>execFileSync('git',args,{cwd:root,encoding:'utf8'}).trim()
const revision=git('rev-parse','HEAD')
assert(!git('status','--porcelain','--','crates','interop','Cargo.toml','Cargo.lock'),'use clean sources')
const special={parrot_scheme:'interop/scheme',parrot_scheme_derive:'interop/scheme/derive',parrot_fsm_scheme:'interop/fsm-scheme'}
const files=new Map()
function source(span,lib){
 if(!span)return ['',0,'']
 const file=path.join(special[lib]||'',span.filename)
 if(path.isAbsolute(file)||file.includes('..')||!fs.existsSync(path.join(root,file)))return ['',0,'']
 if(!files.has(file))files.set(file,fs.readFileSync(path.join(root,file),'utf8').split('\n'))
 const [line,col]=span.begin
 const s=files.get(file).slice(line-1,Math.min(line+19,span.end[0]))
 s[0]=s[0].slice(col-1)
 return [file,line,s.join('\n').split(/[{;]/,1)[0].replace(/\s+/g,' ').trim().slice(0,500)]
}
const libs={}
for(const name of fs.readdirSync(dir).filter(f=>/^parrot(?:_\w+)?\.json$/.test(f)).sort()){
 const {index,root:id,format_version,crate_version:version}=JSON.parse(fs.readFileSync(path.join(dir,name)))
 const lib=index[id].name
 assert.equal(format_version,60)
 const file=source(index[id].span,lib)[0]
 const manifest=file.split('/src/')[0]+'/Cargo.toml'
 const toml=fs.readFileSync(path.join(root,manifest),'utf8')
 const pkg=/^name\s*=\s*"([^"]+)"/m.exec(toml)[1]
 const features=(toml.split('[features]')[1]||'').split(/^\[/m)[0]
 const flags=[...features.matchAll(/^([\w-]+)\s*=/gm)].map(m=>m[1])
 const entries=new Map()
 function walk(n,parent='',alias,inherit=false,seen=new Set(),deprecated=false){
  const item=index[n]
  if(!item||item.crate_id!==0||seen.has(n)||(!inherit&&item.visibility!=='public'))return
  const [kind,val]=Object.entries(item.inner)[0]
  const next=new Set(seen).add(n)
  deprecated=deprecated||!!item.deprecation
  let label=alias||item.name
  if(kind==='use'){
   const spec=index[val.id]
   if(spec?.crate_id===0){
    if(!val.is_glob)return walk(val.id,parent,val.name,true,next,deprecated)
    if(spec.inner.module){
     for(const k of spec.inner.module.items)walk(k,parent,null,false,next,deprecated)
     return
    }
   }
   label=val.is_glob?val.source+'::*':val.name
  }
  if(!label||label==='_')return
  const full=parent?parent+'::'+label:label
  const [file,line,sig]=source(item.span,lib)
  if(parent)entries.set(full+' '+kind,[full,kind,file,line,
     ['function','assoc_type','type_alias','use','constant','static','trait'].includes(kind)?sig:'',
     item.docs?.split(/\n\s*\n/)[0]?.slice(0,460)||'',deprecated?1:0])
  if(kind==='module'||kind==='trait')for(const c of val.items)walk(c,full,null,kind==='trait',next,deprecated)
  if(kind==='enum')for(const c of val.variants)walk(c,full,null,true,next,deprecated)
  if(kind==='struct'||kind==='variant')for(const c of val.kind?.plain?.fields||val.kind?.struct?.fields||[])walk(c,full,null,kind==='variant',next,deprecated)
  for(const imp of val?.impls||[]){
    const impl=index[imp]?.inner.impl
    if(impl&&!impl.trait)for(const c of impl.items)walk(c,full,null,false,next,deprecated)
  }
 }
 walk(id,'',null,true)
 const rows=[...entries.values()].sort((a,b)=>a[0]<b[0]?-1:a[0]>b[0]?1:0)
 libs[lib]={pkg,version,manifest,flags,rows}
 console.log(pkg,version,rows.length)
}
assert.equal(Object.keys(libs).length,38)
fs.writeFileSync(out,'window.inventory='+JSON.stringify({revision,libs})+'\n')
