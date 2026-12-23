import json, sys, re
from pathlib import Path
root=Path(r'D:\桌面\考研英语')
def summarize(o, depth=0):
    if isinstance(o,dict):
        out={}
        for k,v in o.items():
            kl=k.lower()
            if isinstance(v,(dict,list)) and depth<2: out[k]=summarize(v,depth+1)
            elif isinstance(v,bool): out[k]=v
            elif isinstance(v,(int,float)): out[k]=v
            elif isinstance(v,str):
                if any(t in kl for t in ('at','time','started','updated','expires')) and re.match(r'^20\d\d-\d\d-\d\dT',v): out[k]=v
                elif any(t in kl for t in ('status','active','pending','mode','state','type','kind')): out[k]=v[:80]
                else: out[k]='<str:'+str(len(v))+'chars>'
            else: out[k]=type(v).__name__
        return out
    if isinstance(o,list):
        return {'list_length':len(o),'first_item':summarize(o[0],depth+1) if o and isinstance(o[0],dict) and depth<2 else None}
    if isinstance(o,str): return '<str:'+str(len(o))+'chars>'
    return o
for rel in ['var/v3-tasks/active-chunk.json','var/v3-tasks/last-claim.json','var/v3-tasks/current-session.json']:
    p=root/rel
    try:
        x=json.loads(p.read_text(encoding='utf-8'))
        print(rel, json.dumps(summarize(x),ensure_ascii=False))
    except Exception as e: print(rel, type(e).__name__)