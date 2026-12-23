import json, sys
from pathlib import Path
p=Path(r'D:\桌面\考研英语\reports\v3-execution-checkpoint.v1.json')
x=json.loads(p.read_text(encoding='utf-8'))
print('TOP_KEYS',list(x.keys()))
for k in ['schemaVersion','updatedAt']: print(k,x.get(k))
for k in ['progress','backlog','tasks','usage','standards']:
    print('---',k,'---'); print(json.dumps(x.get(k),ensure_ascii=False,indent=2))
for k in ['decisions','nextPriorities']:
    v=x.get(k); print('---',k,'---','type',type(v).__name__,'len',len(v) if hasattr(v,'__len__') else None)
    if isinstance(v,list):
        for i,a in enumerate(v[:20]):
            if isinstance(a,dict): print(i, list(a.keys()))