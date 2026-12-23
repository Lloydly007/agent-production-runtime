import json
from pathlib import Path
p=Path(r'D:\桌面\考研英语\reports\full-production-status.v1.json')
x=json.loads(p.read_text(encoding='utf-8'))
def shape(v,depth=0,maxdepth=2):
    if isinstance(v,dict):
        if depth>=maxdepth: return {'type':'object','keys':len(v)}
        return {k:shape(val,depth+1,maxdepth) for k,val in list(v.items())[:40]}
    if isinstance(v,list):
        return {'type':'array','len':len(v),'first_keys':list(v[0].keys()) if v and isinstance(v[0],dict) else None}
    if isinstance(v,str): return 'str('+str(len(v))+')'
    return v
print(json.dumps(shape(x),ensure_ascii=False,indent=2))
for k in ['schemaVersion','generatedAt','at','capturedAt','updatedAt']:
    if k in x: print(k,x[k])
print('--- scalar top-level ---')
for k,v in x.items():
    if not isinstance(v,(dict,list)): print(k,repr(v)[:200])
print('--- small scalar dicts ---')
for k,v in x.items():
    if isinstance(v,dict) and len(json.dumps(v))<4000: print(k,json.dumps(v,ensure_ascii=False,indent=2))