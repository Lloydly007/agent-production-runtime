import sqlite3, sys, json
from pathlib import Path
p=Path(sys.argv[1]).resolve(); con=sqlite3.connect(p.as_uri()+'?mode=ro', uri=True); con.execute('PRAGMA query_only=ON')
for t in ['tasks','task_attempts','task_artifacts','task_deps','usage_ledger','budgets','scheduler_meta','sqlite_sequence']:
    print(t, con.execute(f'SELECT COUNT(*) FROM {t}').fetchone()[0])
print('tasks status', list(con.execute('SELECT status, COUNT(*) n FROM tasks GROUP BY status ORDER BY n DESC')))
print('attempts status', list(con.execute('SELECT status, COUNT(*) n FROM task_attempts GROUP BY status ORDER BY n DESC')))
print('artifacts schema', list(con.execute('SELECT schema_version, COUNT(*) n FROM task_artifacts GROUP BY schema_version ORDER BY n DESC')))
print('usage source', list(con.execute('SELECT usage_source, COUNT(*) n FROM usage_ledger GROUP BY usage_source ORDER BY n DESC')))
print('budget keys', list(con.execute('SELECT budget_key, COUNT(*) n FROM tasks GROUP BY budget_key ORDER BY n DESC')))
print('task types/status', list(con.execute('SELECT task_type,status,COUNT(*) n FROM tasks GROUP BY task_type,status ORDER BY task_type,status')))
print('task time', list(con.execute('SELECT MIN(created_at),MAX(created_at),MIN(updated_at),MAX(updated_at),MIN(completed_at),MAX(completed_at) FROM tasks')))
print('running leases', list(con.execute("SELECT COUNT(*), SUM(lease_token IS NOT NULL), SUM(lease_owner IS NOT NULL), SUM(lease_expires_at IS NOT NULL), MIN(lease_expires_at), MAX(lease_expires_at), MIN(updated_at), MAX(updated_at), MAX(attempts) FROM tasks WHERE status='running'")))
print('meta keys', [r[0] for r in con.execute('SELECT key FROM scheduler_meta ORDER BY key')])