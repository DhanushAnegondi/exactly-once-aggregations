import pathlib
import sys

from playwright.sync_api import sync_playwright

OUT = pathlib.Path(__file__).resolve().parents[1]
SP = OUT.parents[1] / "results/screens"
SP.mkdir(parents=True, exist_ok=True)
names = sys.argv[1:] or [p.stem for p in sorted(OUT.glob("*.html"))]
JS = """() => { const s=document.getElementById('fig'); const W=s.viewBox.baseVal.width,H=s.viewBox.baseVal.height;
  const fonts=[...document.fonts].filter(f=>f.status==='loaded').map(f=>f.family+' '+f.weight+' '+f.style);
  const T=[...s.querySelectorAll('text')].map(t=>{const r=t.getBBox();return {s:t.textContent,x:r.x,y:r.y,w:r.width,h:r.height,fs:+t.getAttribute('font-size')}});
  const out=T.filter(t=>t.x<0||t.y<0||t.x+t.w>W||t.y+t.h>H).map(t=>t.s);
  const ov=[];
  for(let i=0;i<T.length;i++)for(let j=i+1;j<T.length;j++){const a=T[i],b=T[j];
    const ix=Math.min(a.x+a.w,b.x+b.w)-Math.max(a.x,b.x), iy=Math.min(a.y+a.h,b.y+b.h)-Math.max(a.y,b.y);
    if(ix>2&&iy>4) ov.push([a.s,b.s]);}
  // text wider than the rect that contains its anchor point
  const R=[...s.querySelectorAll('rect')].filter(r=>r.getAttribute('fill')!=='#ffffff'||r.getAttribute('width')<W).map(r=>({x:+r.getAttribute('x'),y:+r.getAttribute('y'),w:+r.getAttribute('width'),h:+r.getAttribute('height')}));
  const spill=[];
  T.forEach(t=>{const cx=t.x+t.w/2,cy=t.y+t.h/2; const c=R.filter(r=>r.w<W-100&&cx>r.x&&cx<r.x+r.w&&cy>r.y&&cy<r.y+r.h).sort((a,b)=>a.w*a.h-b.w*b.h)[0];
    if(c&&(t.x<c.x+2||t.x+t.w>c.x+c.w-2||t.y+t.h>c.y+c.h+2)) spill.push(t.s)});
  return {out, ov, spill, min:Math.min(...T.map(t=>t.fs)), fonts}}"""
with sync_playwright() as p:
    b = p.chromium.launch(executable_path="/usr/bin/google-chrome", args=["--no-sandbox"])
    for n in names:
        pg = b.new_page(viewport={"width": 1456, "height": 900}, device_scale_factor=2)
        errs = []
        pg.on("console", lambda m, errs=errs: errs.append(m.text) if m.type == "error" else None)
        pg.on("pageerror", lambda e, errs=errs: errs.append(str(e)))
        pg.goto(f"file://{OUT}/{n}.html")
        pg.evaluate("document.fonts.ready")
        pg.wait_for_timeout(300)
        r = pg.evaluate(JS)
        pg.locator("#fig").screenshot(path=str(OUT / f"{n}.png"))
        pg2 = b.new_page(viewport={"width": 900, "height": 900}, device_scale_factor=1)
        pg2.goto(f"file://{OUT}/{n}.html")
        pg2.wait_for_timeout(300)
        pg2.locator("#fig").screenshot(path=str(SP / f"{n}-900.png"))
        print(
            n,
            "console_errors=",
            errs,
            "outside=",
            r["out"],
            "overlap=",
            r["ov"],
            "spill=",
            r["spill"],
            "min_font=",
            r["min"],
            "fonts=",
            r["fonts"],
        )
    b.close()
