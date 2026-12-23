import sqlite3, json, sys
from pathlib import Path
db = Path(sys.argv[1]).resolve()
out = Path(sys.argv[2]).resolve()
uri = db.as_uri() + '?mode=ro'
con = sqlite3.connect(uri, uri=True)
con.execute('PRAGMA query_only=ON')
res = {'database': str(db), 'opened_mode': 'ro; query_only=ON', 'sqlite_version': sqlite3.sqlite_version}
res['integrity_check'] = [r[0] for r in con.execute('PRAGMA integrity_check')]
res['quick_check'] = [r[0] for r in con.execute('PRAGMA quick_check')]
res['foreign_key_check_count'] = len(list(con.execute('PRAGMA foreign_key_check')))
for p in ['user_version','application_id','page_size','page_count','freelist_count','journal_mode','auto_vacuum']:
    res['pragma_'+p] = con.execute('PRAGMA '+p).fetchone()[0]
masters = list(con.execute("SELECT type,name,tbl_name,COALESCE(sql,'') FROM sqlite_schema WHERE name NOT LIKE 'sqlite_autoindex_%' ORDER BY type,name"))
res['objects'] = []
for typ,name,tbl,sql in masters:
    o = {'type':typ,'name':name,'table':tbl}
    if typ in ('table','view'):
        try:
            o['columns'] = [{'cid':r[0],'name':r[1],'type':r[2],'notnull':r[3],'default':r[4],'pk':r[5]} for r in con.execute('PRAGMA table_info("'+name.replace('"','""')+'")')]
        except Exception as e: o['columns_error'] = type(e).__name__
        try:
            o['foreign_keys'] = [[r[0],r[1],r[2],r[3],r[4],r[5],r[6]] for r in con.execute('PRAGMA foreign_key_list("'+name.replace('"','""')+'")')]
        except Exception as e: o['fk_error'] = type(e).__name__
    o['sql'] = sql
    res['objects'].append(o)
out.write_text(json.dumps(res, ensure_ascii=False, indent=2)+'\n', encoding='utf-8')
print(json.dumps(res, ensure_ascii=False, indent=2))