import sqlite3, sys, json, hashlib
from pathlib import Path
from collections import Counter
from datetime import datetime, timezone, timedelta
db=Path(sys.argv[1]).resolve(); out=Path(sys.argv[2]).resolve()
snap=datetime.fromisoformat('2026-12-23T17:47:46.3318669+08:00').astimezone(timezone.utc)
formal=datetime.fromisoformat('2026-12-23T08:16:42.533+00:00')
def fmt(x): return x.astimezone(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00','Z')
con=sqlite3.connect(db.as_uri()+'?mode=ro',uri=True); con.row_factory=sqlite3.Row; con.execute('PRAGMA query_only=ON')
R={'formal_start_utc':fmt(formal),'snapshot_time_utc':fmt(snap)}
# --- anomaly owner aggregates ---
R['revised_task']=[{k:r[k] for k in r.keys()} for r in con.execute("SELECT task_type,status,revision,attempts,max_attempts,error_code,lease_token IS NOT NULL lease_token_populated,lease_owner IS NOT NULL lease_owner_populated,lease_expires_at,created_at,updated_at,completed_at FROM tasks WHERE revision>1")]
R['revised_task_attempt_rows']=[dict(r) for r in con.execute("SELECT a.revision,a.attempt_no,a.status,a.error_code,a.started_at,a.finished_at FROM task_attempts a JOIN tasks t ON t.id=a.task_id WHERE t.revision>1 ORDER BY a.id")]
R['task_id_mismatch_by_type']={}
for r in con.execute('SELECT id,dedup_key,task_type FROM tasks'):
    calc='job_'+hashlib.sha256(('netem-task-v1|'+r['dedup_key']).encode()).hexdigest()[:24]
    if calc!=r['id']: R['task_id_mismatch_by_type'][r['task_type']]=R['task_id_mismatch_by_type'].get(r['task_type'],0)+1
# latest attempt mismatch by task type and before/after formal start
q="""WITH ranked AS (SELECT a.*, ROW_NUMBER() OVER (PARTITION BY a.task_id ORDER BY a.attempt_no DESC, a.id DESC) rn FROM task_attempts a)
SELECT t.task_type, t.status task_status, a.status attempt_status,
 SUM(CASE WHEN t.completed_at>=? THEN 1 ELSE 0 END) in_formal_window,
 SUM(CASE WHEN t.completed_at IS NOT NULL AND t.completed_at<? THEN 1 ELSE 0 END) before_formal_window
FROM ranked a JOIN tasks t ON t.id=a.task_id WHERE a.rn=1 AND ((t.status='succeeded' AND a.status<>'succeeded') OR (t.status='failed' AND a.status='running'))
GROUP BY t.task_type,t.status,a.status ORDER BY t.status,t.task_type,a.status"""
R['latest_attempt_mismatch_detail']=[dict(r) for r in con.execute(q,(fmt(formal),fmt(formal)))]
R['succeeded_tasks_without_artifacts']=con.execute("SELECT COUNT(*) FROM tasks t WHERE t.status='succeeded' AND NOT EXISTS (SELECT 1 FROM task_artifacts a WHERE a.task_id=t.id)").fetchone()[0]
R['succeeded_tasks_latest_attempt_succeeded']=con.execute("""WITH ranked AS (SELECT a.*, ROW_NUMBER() OVER (PARTITION BY a.task_id ORDER BY a.attempt_no DESC,a.id DESC) rn FROM task_attempts a) SELECT COUNT(*) FROM ranked a JOIN tasks t ON t.id=a.task_id WHERE a.rn=1 AND t.status='succeeded' AND a.status='succeeded'""").fetchone()[0]
R['artifact_mismatch_rows']=[dict(r) for r in con.execute("SELECT t.task_type,t.status, CASE WHEN a.revision=t.revision THEN 'current_task_revision' ELSE 'old_task_revision' END revision_relation, COUNT(*) rows_count FROM task_artifacts a JOIN tasks t ON t.id=a.task_id WHERE t.status<>'succeeded' OR a.revision<>t.revision GROUP BY t.task_type,t.status,revision_relation")]
R['artifact_rows_succeeded_task_current_revision']=con.execute("SELECT COUNT(*) FROM task_artifacts a JOIN tasks t ON t.id=a.task_id WHERE t.status='succeeded' AND a.revision=t.revision").fetchone()[0]
R['artifact_verified_equal_completed_for_succeeded']=con.execute("SELECT COUNT(*) FROM task_artifacts a JOIN tasks t ON t.id=a.task_id WHERE t.status='succeeded' AND a.revision=t.revision AND a.verified_at=t.completed_at").fetchone()[0]
# tasks with terminal failed but attempts<max and error codes
R['failed_under_max_by_error']=[dict(r) for r in con.execute("SELECT error_code, attempts, COUNT(*) n FROM tasks WHERE status='failed' AND attempts<max_attempts GROUP BY error_code,attempts ORDER BY n DESC")]
# --- task_attempts duplicate natural key ---
R['attempt_natural_key']={'rows':con.execute('SELECT COUNT(*) FROM task_attempts').fetchone()[0], 'distinct_task_revision_attemptno':con.execute('SELECT COUNT(*) FROM (SELECT DISTINCT task_id,revision,attempt_no FROM task_attempts)').fetchone()[0]}
R['attempt_natural_key']['multiplicity_distribution']={str(r['c']):r['n'] for r in con.execute('SELECT c, COUNT(*) n FROM (SELECT task_id,revision,attempt_no,COUNT(*) c FROM task_attempts GROUP BY task_id,revision,attempt_no) GROUP BY c ORDER BY c')}
# --- usage duplicate analysis ---
U={}
U['distinct_attempt_pairs']=con.execute('SELECT COUNT(*) FROM (SELECT DISTINCT task_id,revision,attempt_no FROM usage_ledger)').fetchone()[0]
U['rows']=con.execute('SELECT COUNT(*) FROM usage_ledger').fetchone()[0]
U['pair_multiplicity_distribution']={str(r['c']):r['n'] for r in con.execute('SELECT c, COUNT(*) n FROM (SELECT task_id,revision,attempt_no,COUNT(*) c FROM usage_ledger GROUP BY task_id,revision,attempt_no HAVING c>1) GROUP BY c ORDER BY c')}
U['duplicate_pair_count']=con.execute('SELECT COUNT(*) FROM (SELECT task_id,revision,attempt_no,COUNT(*) c FROM usage_ledger GROUP BY task_id,revision,attempt_no HAVING c>1)').fetchone()[0]
U['extra_rows_above_one_per_pair']=con.execute('SELECT SUM(c-1) FROM (SELECT COUNT(*) c FROM usage_ledger GROUP BY task_id,revision,attempt_no HAVING c>1)').fetchone()[0]
U['duplicate_pairs_by_task_type']={r['task_type']:r['n'] for r in con.execute("SELECT t.task_type,COUNT(*) n FROM (SELECT task_id,revision,attempt_no,COUNT(*) c FROM usage_ledger GROUP BY task_id,revision,attempt_no HAVING c>1) d JOIN tasks t ON t.id=d.task_id GROUP BY t.task_type ORDER BY n DESC")}
U['duplicate_pairs_time_range']=list(con.execute("SELECT MIN(recorded_at),MAX(recorded_at) FROM usage_ledger u WHERE (task_id,revision,attempt_no) IN (SELECT task_id,revision,attempt_no FROM usage_ledger GROUP BY task_id,revision,attempt_no HAVING COUNT(*)>1)").fetchone())
# pairs with differing values across rows
diffs={'input_tokens':0,'output_tokens':0,'cached_input_tokens':0,'model_calls':0,'agent_starts':0}
rows=con.execute("SELECT task_id,revision,attempt_no,COUNT(*) c,COUNT(DISTINCT COALESCE(input_tokens,-1)) di,COUNT(DISTINCT COALESCE(output_tokens,-1)) do,COUNT(DISTINCT COALESCE(cached_input_tokens,-1)) dc,COUNT(DISTINCT COALESCE(model_calls,-1)) dm,COUNT(DISTINCT COALESCE(agent_starts,-1)) da FROM usage_ledger GROUP BY task_id,revision,attempt_no HAVING c>1").fetchall()
for r in rows:
    diffs['input_tokens']+=r['di']>1; diffs['output_tokens']+=r['do']>1; diffs['cached_input_tokens']+=r['dc']>1; diffs['model_calls']+=r['dm']>1; diffs['agent_starts']+=r['da']>1
U['duplicate_pairs_with_varying_values']=diffs
# totals all rows vs one row per natural key (MAX id)
def sumquery(sql): return con.execute(sql).fetchone()[0] or 0
cols=['input_tokens','output_tokens','cached_input_tokens','model_calls','agent_starts']
U['totals_all_rows_vs_dedup_max_id']={}
for c in cols:
    allv=sumquery(f'SELECT SUM({c}) FROM usage_ledger')
    ded=sumquery(f'SELECT SUM({c}) FROM usage_ledger u WHERE u.id=(SELECT MAX(v.id) FROM usage_ledger v WHERE v.task_id=u.task_id AND v.revision=u.revision AND v.attempt_no=u.attempt_no)')
    U['totals_all_rows_vs_dedup_max_id'][c]={'all_rows':allv,'one_row_per_attempt_pair':ded,'extra_rows_delta':allv-ded}
R['usage_duplicates']=U
# --- time windows ---
W={}
start=fmt(formal)
W['attempts_started_in_formal_window']={'rows':con.execute('SELECT COUNT(*) FROM task_attempts WHERE started_at>=?',(start,)).fetchone()[0],'distinct_tasks':con.execute('SELECT COUNT(DISTINCT task_id) FROM task_attempts WHERE started_at>=?',(start,)).fetchone()[0]}
W['attempts_in_formal_window_by_status']={r['status']:r['n'] for r in con.execute('SELECT status,COUNT(*) n FROM task_attempts WHERE started_at>=? GROUP BY status',(start,))}
W['attempts_in_formal_window_by_type']={r['task_type']:r['n'] for r in con.execute('SELECT t.task_type,COUNT(*) n FROM task_attempts a JOIN tasks t ON t.id=a.task_id WHERE a.started_at>=? GROUP BY t.task_type ORDER BY n DESC',(start,))}
W['attempts_per_task_in_formal_window']={str(r['c']):r['n'] for r in con.execute('SELECT c,COUNT(*) n FROM (SELECT task_id,COUNT(*) c FROM task_attempts WHERE started_at>=? GROUP BY task_id) GROUP BY c ORDER BY c',(start,))}
W['succeeded_attempts_per_task_in_formal_window_gt1']=con.execute("SELECT COUNT(*) FROM (SELECT task_id,COUNT(*) c FROM task_attempts WHERE started_at>=? AND status='succeeded' GROUP BY task_id HAVING c>1)",(start,)).fetchone()[0]
W['attempts_in_formal_window_error_codes']={r['error_code'] or '(null)':r['n'] for r in con.execute('SELECT error_code,COUNT(*) n FROM task_attempts WHERE started_at>=? GROUP BY error_code',(start,))}
W['tasks_updated_in_formal_window']={'rows':con.execute('SELECT COUNT(*) FROM tasks WHERE updated_at>=?',(start,)).fetchone()[0],'by_status':{r['status']:r['n'] for r in con.execute('SELECT status,COUNT(*) n FROM tasks WHERE updated_at>=? GROUP BY status',(start,))},'by_type_status':{r['task_type']+'|'+r['status']:r['n'] for r in con.execute('SELECT task_type,status,COUNT(*) n FROM tasks WHERE updated_at>=? GROUP BY task_type,status',(start,))}}
W['tasks_completed_in_formal_window']={'rows':con.execute('SELECT COUNT(*) FROM tasks WHERE completed_at>=?',(start,)).fetchone()[0],'by_status':{r['status']:r['n'] for r in con.execute('SELECT status,COUNT(*) n FROM tasks WHERE completed_at>=? GROUP BY status',(start,))},'by_type_status':{r['task_type']+'|'+r['status']:r['n'] for r in con.execute('SELECT task_type,status,COUNT(*) n FROM tasks WHERE completed_at>=? GROUP BY task_type,status',(start,))}}
W['tasks_created_in_formal_window_by_type_status']={r['task_type']+'|'+r['status']:r['n'] for r in con.execute('SELECT task_type,status,COUNT(*) n FROM tasks WHERE created_at>=? GROUP BY task_type,status',(start,))}
W['usage_in_formal_window']={'rows':con.execute('SELECT COUNT(*) FROM usage_ledger WHERE recorded_at>=?',(start,)).fetchone()[0],'by_source':{r['usage_source']:r['n'] for r in con.execute('SELECT usage_source,COUNT(*) n FROM usage_ledger WHERE recorded_at>=? GROUP BY usage_source',(start,))},'totals':{r['name']:r['v'] for r in con.execute("SELECT 'input_tokens' name,COALESCE(SUM(input_tokens),0) v FROM usage_ledger WHERE recorded_at>=? UNION ALL SELECT 'output_tokens',COALESCE(SUM(output_tokens),0) FROM usage_ledger WHERE recorded_at>=? UNION ALL SELECT 'cached_input_tokens',COALESCE(SUM(cached_input_tokens),0) FROM usage_ledger WHERE recorded_at>=? UNION ALL SELECT 'model_calls',COALESCE(SUM(model_calls),0) FROM usage_ledger WHERE recorded_at>=? UNION ALL SELECT 'agent_starts',COALESCE(SUM(agent_starts),0) FROM usage_ledger WHERE recorded_at>=?",(start,start,start,start,start))}}
W['artifacts_in_formal_window']={'rows':con.execute('SELECT COUNT(*) FROM task_artifacts WHERE verified_at>=?',(start,)).fetchone()[0],'distinct_tasks':con.execute('SELECT COUNT(DISTINCT task_id) FROM task_artifacts WHERE verified_at>=?',(start,)).fetchone()[0],'by_type':{r['task_type']:r['n'] for r in con.execute('SELECT t.task_type,COUNT(*) n FROM task_artifacts a JOIN tasks t ON t.id=a.task_id WHERE a.verified_at>=? GROUP BY t.task_type ORDER BY n DESC',(start,))}}
# production window specific stale/anomaly flags
W['succeeded_with_latest_attempt_not_succeeded_in_window']=sum(d.get('in_formal_window',0) or 0 for d in R['latest_attempt_mismatch_detail'])
R['formal_window_checks']=W
out.write_text(json.dumps(R,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
print(json.dumps(R,ensure_ascii=False,indent=2))
