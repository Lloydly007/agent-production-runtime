from pathlib import Path
import json,re,sys
md=Path(r'D:\APR\research\production-db-evidence.md').read_text(encoding='utf-8').splitlines()
bad=[]; block=[]
for i,l in enumerate(md,1):
    if l.startswith('|'):
        block.append((i,l.count('|')))
    else:
        if block:
            counts={c for _,c in block}
            if len(counts)>1: bad.append(block)
            block=[]
if block:
    counts={c for _,c in block}
    if len(counts)>1: bad.append(block)
print('table_column_pipe_mismatches',len(bad))
for b in bad: print(b)
print('md_lines',len(md),'chars',sum(len(x)+1 for x in md))
j=json.loads(Path(r'D:\APR\research\production-db-evidence.v1.json').read_text(encoding='utf-8'))
print('json_valid',True,'bytes',Path(r'D:\APR\research\production-db-evidence.v1.json').stat().st_size)