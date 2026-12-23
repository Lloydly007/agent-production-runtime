import sqlite3,json,sys,pathlib
p=pathlib.Path(sys.argv[1]); s=json.load(open(sys.argv[2],encoding='utf-8'))
c=sqlite3.connect(p.as_uri()+'?mode=ro',uri=True); c.execute('PRAGMA query_only=ON')
print('integrity',s['integrity_check'],'quick',s['quick_check'],'foreign_keys',s['foreign_key_check_count'],'journal',s['pragma_journal_mode'])
tables=[o['name'] for o in s['objects'] if o['type']=='table' and not o['name'].startswith('sqlite_')]
print('tables',[(t,c.execute('SELECT COUNT(*) FROM "'+t+'"').fetchone()[0]) for t in tables])
for o in s['objects']:
    if o['type']=='table' and not o['name'].startswith('sqlite_'): print(o['name'],'columns',[x['name'] for x in o.get('columns',[])])