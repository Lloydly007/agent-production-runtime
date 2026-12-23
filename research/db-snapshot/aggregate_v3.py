import sqlite3, json, sys, re, hashlib
from pathlib import Path
from datetime import datetime, timezone, timedelta
from collections import Counter

db = Path(sys.argv[1]).resolve()
out_path = Path(sys.argv[2]).resolve()
snapshot_time_iso = sys.argv[3] if len(sys.argv) > 3 else datetime.now(timezone.utc).isoformat()
def dt(s):
    if s is None: return None
    s=str(s)
    if s.endswith('Z'): s=s[:-1]+'+00:00'
    return datetime.fromisoformat(s)
def iso_z(x):
    return x.astimezone(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00','Z')
snap_dt = dt(snapshot_time_iso)
CST = timezone(timedelta(hours=8))
def timeinfo(d):
    if d is None: return None
    return {'utc': iso_z(d), 'local_plus08': d.astimezone(CST).isoformat(timespec='milliseconds')}
def numeric(v):
    return float(v) if isinstance(v,(int,float)) else 0.0
def is_sha(v):
    return isinstance(v,str) and re.fullmatch(r'[0-9a-f]{64}', v) is not None

con = sqlite3.connect(db.as_uri()+'?mode=ro', uri=True)
con.row_factory = sqlite3.Row
con.execute('PRAGMA query_only=ON')
R = {}
R['sample'] = {'snapshot_opened_readonly': True, 'snapshot_time_utc': iso_z(snap_dt), 'snapshot_time_local_plus08': snap_dt.astimezone(CST).isoformat(timespec='milliseconds'), 'analysis_time_utc': iso_z(datetime.now(timezone.utc))}
R['integrity'] = {'integrity_check': [r[0] for r in con.execute('PRAGMA integrity_check')], 'quick_check': [r[0] for r in con.execute('PRAGMA quick_check')], 'foreign_key_check_count': len(list(con.execute('PRAGMA foreign_key_check'))), 'journal_mode': con.execute('PRAGMA journal_mode').fetchone()[0], 'page_count': con.execute('PRAGMA page_count').fetchone()[0], 'page_size': con.execute('PRAGMA page_size').fetchone()[0], 'freelist_count': con.execute('PRAGMA freelist_count').fetchone()[0], 'user_version': con.execute('PRAGMA user_version').fetchone()[0], 'application_id': con.execute('PRAGMA application_id').fetchone()[0]}
R['row_counts'] = {t: con.execute('SELECT COUNT(*) FROM "'+t+'"').fetchone()[0] for t in ['tasks','task_attempts','task_artifacts','task_deps','usage_ledger','budgets','scheduler_meta','sqlite_sequence']}
R['sqlite_sequence'] = {r['name']: r['seq'] for r in con.execute('SELECT name, seq FROM sqlite_sequence ORDER BY name')}

# ---- tasks ----
T = {}
T['status_counts'] = {r['status']: r['n'] for r in con.execute('SELECT status, COUNT(*) n FROM tasks GROUP BY status ORDER BY n DESC')}
T['task_type_status'] = {}
for r in con.execute('SELECT task_type,status,COUNT(*) n FROM tasks GROUP BY task_type,status ORDER BY task_type,status'):
    T['task_type_status'].setdefault(r['task_type'], {})[r['status']] = r['n']
T['entity_type_counts'] = {r['entity_type']: r['n'] for r in con.execute('SELECT entity_type, COUNT(*) n FROM tasks GROUP BY entity_type ORDER BY n DESC')}
T['budget_key_counts'] = {r['budget_key']: r['n'] for r in con.execute('SELECT budget_key, COUNT(*) n FROM tasks GROUP BY budget_key ORDER BY n DESC')}
T['revision_counts'] = {str(r['revision']): r['n'] for r in con.execute('SELECT revision, COUNT(*) n FROM tasks GROUP BY revision ORDER BY revision')}
T['attempts_per_task_counts'] = {str(r['attempts']): r['n'] for r in con.execute('SELECT attempts, COUNT(*) n FROM tasks GROUP BY attempts ORDER BY attempts')}
T['max_attempts_counts'] = {str(r['max_attempts']): r['n'] for r in con.execute('SELECT max_attempts, COUNT(*) n FROM tasks GROUP BY max_attempts ORDER BY max_attempts')}
T['status_attempts_summary'] = {}
for r in con.execute("SELECT status, COUNT(*) n, SUM(attempts) sum_attempts, MAX(attempts) max_attempts, MIN(created_at) min_created, MAX(created_at) max_created, MIN(updated_at) min_updated, MAX(updated_at) max_updated, MIN(completed_at) min_completed, MAX(completed_at) max_completed FROM tasks GROUP BY status"):
    T['status_attempts_summary'][r['status']] = {'tasks':r['n'],'sum_attempts':r['sum_attempts'],'max_attempts_observed':r['max_attempts'],'min_created_at':r['min_created'],'max_created_at':r['max_created'],'min_updated_at':r['min_updated'],'max_updated_at':r['max_updated'],'min_completed_at':r['min_completed'],'max_completed_at':r['max_completed']}
T['time_ranges'] = {k: con.execute(f'SELECT MIN({k}), MAX({k}) FROM tasks').fetchone() for k in ['created_at','updated_at','completed_at']}
T['time_ranges'] = {k:{'min':v[0],'max':v[1]} for k,v in T['time_ranges'].items()}
T['updated_age_seconds_at_snapshot'] = {}
for mins in [5,15,60,360]:
    cutoff = iso_z(snap_dt - timedelta(minutes=mins))
    T['updated_age_seconds_at_snapshot'][f'updated_within_{mins}m'] = con.execute('SELECT COUNT(*) FROM tasks WHERE updated_at >= ?', (cutoff,)).fetchone()[0]
T['latest_events'] = {}
for expr in ["MAX(updated_at)","MAX(completed_at)","MAX(created_at)","MAX(CASE WHEN status='running' THEN updated_at END)","MAX(CASE WHEN status='pending' THEN created_at END)","MAX(CASE WHEN status='failed' THEN updated_at END)"]:
    v=con.execute(f'SELECT {expr} FROM tasks').fetchone()[0]
    T['latest_events'][expr] = timeinfo(dt(v)) if v else None
T['field_population'] = {}
for c in ['lease_token','lease_owner','lease_expires_at','not_before','result_json','result_hash','error_code','error_message','completed_at']:
    T['field_population'][c] = {'non_null': con.execute(f'SELECT COUNT(*) FROM tasks WHERE {c} IS NOT NULL').fetchone()[0], 'null': con.execute(f'SELECT COUNT(*) FROM tasks WHERE {c} IS NULL').fetchone()[0]}
T['status_nonnull_fields'] = {}
for st in T['status_counts']:
    row = con.execute("SELECT COUNT(*) n, SUM(lease_token IS NOT NULL) tok, SUM(lease_owner IS NOT NULL) own, SUM(lease_expires_at IS NOT NULL) exp, SUM(not_before IS NOT NULL) nb, SUM(result_hash IS NOT NULL) rh, SUM(error_code IS NOT NULL) ec, SUM(completed_at IS NOT NULL) comp FROM tasks WHERE status=?", (st,)).fetchone()
    T['status_nonnull_fields'][st] = {k:row[k] for k in row.keys()}
T['pending_not_before'] = {'non_null': con.execute("SELECT COUNT(*) FROM tasks WHERE status='pending' AND not_before IS NOT NULL").fetchone()[0], 'min': con.execute("SELECT MIN(not_before) FROM tasks WHERE status='pending'").fetchone()[0], 'max': con.execute("SELECT MAX(not_before) FROM tasks WHERE status='pending'").fetchone()[0], 'due_by_snapshot': con.execute("SELECT COUNT(*) FROM tasks WHERE status='pending' AND not_before IS NOT NULL AND not_before <= ?", (iso_z(snap_dt),)).fetchone()[0]}
T['error_codes_terminal'] = {r['error_code'] or '(null)': r['n'] for r in con.execute("SELECT error_code, COUNT(*) n FROM tasks WHERE status IN ('failed','quarantined','cancelled') GROUP BY error_code ORDER BY n DESC")}
T['attempts_vs_max_by_status'] = {}
for r in con.execute("SELECT status, SUM(attempts >= max_attempts) exhausted, SUM(attempts < max_attempts) below_max FROM tasks GROUP BY status"):
    T['attempts_vs_max_by_status'][r['status']] = {'attempts_gte_max_attempts':r['exhausted'],'attempts_lt_max_attempts':r['below_max']}
# failed tasks attempts detail
T['failed_tasks_detail'] = [dict(r) for r in con.execute("SELECT attempts, max_attempts, COUNT(*) n FROM tasks WHERE status IN ('failed','quarantined') GROUP BY attempts,max_attempts ORDER BY attempts")]
# hash / idempotency checks (no raw content leaves script)
sha_re = re.compile(r'^[0-9a-f]{64}$')
id_ok=0; id_bad=0; inhash_ok=0; inhash_bad=0; rh_present=0; rh_valid=0; rh_invalid=0; rh_recalc_same=0; rh_recalc_diff=0; rh_recalc_error=0
for r in con.execute('SELECT id,dedup_key,input_json,input_hash,result_json,result_hash,status FROM tasks'):
    calc_id='job_'+hashlib.sha256(('netem-task-v1|'+r['dedup_key']).encode('utf-8')).hexdigest()[:24]
    if r['id']==calc_id: id_ok+=1
    else: id_bad+=1
    if hashlib.sha256(str(r['input_json']).encode('utf-8')).hexdigest()==r['input_hash']: inhash_ok+=1
    else: inhash_bad+=1
    if r['result_hash'] is not None:
        rh_present+=1
        if sha_re.fullmatch(r['result_hash']): rh_valid+=1
        else: rh_invalid+=1
        if r['result_json'] is not None:
            try:
                obj=json.loads(r['result_json'])
                canon=json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(',',':'))
                # JS canonical numbers: integers parsed as int; no NaN in canonical stored JSON
                actual=hashlib.sha256(canon.encode('utf-8')).hexdigest()
                if actual==r['result_hash']: rh_recalc_same+=1
                else: rh_recalc_diff+=1
            except Exception:
                rh_recalc_error+=1
        else:
            rh_recalc_error+=1
T['hash_idempotency_checks'] = {
    'dedup_key_total': con.execute('SELECT COUNT(*) FROM tasks').fetchone()[0],
    'dedup_key_distinct': con.execute('SELECT COUNT(DISTINCT dedup_key) FROM tasks').fetchone()[0],
    'task_id_matches_sha256_prefix_of_dedup_key': id_ok, 'task_id_mismatch': id_bad,
    'input_hash_matches_exact_stored_input_json_bytes_sha256': inhash_ok, 'input_hash_mismatch': inhash_bad,
    'result_hash_non_null': rh_present, 'result_hash_64hex': rh_valid, 'result_hash_not_64hex': rh_invalid,
    'result_hash_recomputed_equal': rh_recalc_same, 'result_hash_recomputed_not_equal': rh_recalc_diff, 'result_hash_recompute_error': rh_recalc_error,
    'result_hash_null_among_succeeded': con.execute("SELECT COUNT(*) FROM tasks WHERE status='succeeded' AND result_hash IS NULL").fetchone()[0],
    'result_json_null_among_succeeded': con.execute("SELECT COUNT(*) FROM tasks WHERE status='succeeded' AND result_json IS NULL").fetchone()[0]
}
# revised tasks summary
rev_tasks=[r for r in con.execute('SELECT id, revision, attempts, status FROM tasks WHERE revision>1')]
rev_ids=set(r['id'] for r in rev_tasks)
T['revised_tasks'] = {'count':len(rev_tasks),'by_status':dict(Counter(r['status'] for r in rev_tasks)),'by_revision':dict(Counter(str(r['revision']) for r in rev_tasks))}
if rev_ids:
    qmarks=','.join('?'*len(rev_ids))
    ar=con.execute(f'SELECT COUNT(*) total, COUNT(DISTINCT task_id) tasks, SUM(status=\'succeeded\') succ, SUM(status=\'failed_retryable\') retryable, SUM(status=\'failed\') failed, SUM(status=\'timed_out\') timedout, SUM(status=\'running\') running FROM task_attempts WHERE task_id IN ({qmarks})', tuple(rev_ids)).fetchone()
    T['revised_tasks']['attempt_rows'] = {k:ar[k] or 0 for k in ar.keys()}
    T['revised_tasks']['attempt_rows_outside_current_revision'] = con.execute(f"SELECT COUNT(*) FROM task_attempts a JOIN tasks t ON t.id=a.task_id WHERE t.revision>1 AND a.task_id IN ({qmarks}) AND a.revision < t.revision", tuple(rev_ids)).fetchone()[0]
R['tasks']=T

# ---- task_attempts ----
A={}
A['status_counts']={r['status']:r['n'] for r in con.execute('SELECT status, COUNT(*) n FROM task_attempts GROUP BY status ORDER BY n DESC')}
A['attempt_no_counts']={str(r['attempt_no']):r['n'] for r in con.execute('SELECT attempt_no, COUNT(*) n FROM task_attempts GROUP BY attempt_no ORDER BY attempt_no')}
A['error_codes']={r['error_code'] or '(null)':r['n'] for r in con.execute('SELECT error_code, COUNT(*) n FROM task_attempts GROUP BY error_code ORDER BY n DESC')}
A['status_error_codes']={}
for r in con.execute("SELECT status, COALESCE(error_code,'(null)') ec, COUNT(*) n FROM task_attempts GROUP BY status,error_code ORDER BY status,n DESC"):
    A['status_error_codes'].setdefault(r['status'],{})[r['ec']]=r['n']
A['time_ranges']={'min_started_at':con.execute('SELECT MIN(started_at) FROM task_attempts').fetchone()[0],'max_started_at':con.execute('SELECT MAX(started_at) FROM task_attempts').fetchone()[0],'min_finished_at':con.execute('SELECT MIN(finished_at) FROM task_attempts').fetchone()[0],'max_finished_at':con.execute('SELECT MAX(finished_at) FROM task_attempts').fetchone()[0]}
A['finished_at_missing_by_status']={r['status']:{'total':r['n'],'missing_finished_at':r['missing']} for r in con.execute('SELECT status, COUNT(*) n, SUM(finished_at IS NULL) missing FROM task_attempts GROUP BY status')}
A['per_task_row_count_distribution']={str(r['c']):r['n'] for r in con.execute('SELECT c, COUNT(*) n FROM (SELECT task_id, COUNT(*) c FROM task_attempts GROUP BY task_id) GROUP BY c ORDER BY c')}
A['orphan_attempts_no_task']=con.execute('SELECT COUNT(*) FROM task_attempts a LEFT JOIN tasks t ON t.id=a.task_id WHERE t.id IS NULL').fetchone()[0]
A['distinct_tasks_with_attempts']=con.execute('SELECT COUNT(DISTINCT task_id) FROM task_attempts').fetchone()[0]
A['tasks_without_attempts_by_status']={r['status']:r['n'] for r in con.execute("SELECT t.status, COUNT(*) n FROM tasks t WHERE NOT EXISTS (SELECT 1 FROM task_attempts a WHERE a.task_id=t.id) GROUP BY t.status")}
# latest attempt per task matrix
A['latest_attempt_vs_task_status']={}
q="""WITH ranked AS (SELECT a.*, ROW_NUMBER() OVER (PARTITION BY a.task_id ORDER BY a.attempt_no DESC, a.id DESC) rn FROM task_attempts a)
SELECT t.status task_status, a.status attempt_status, COUNT(*) n FROM ranked a JOIN tasks t ON t.id=a.task_id WHERE a.rn=1 GROUP BY t.status,a.status ORDER BY t.status,a.status"""
for r in con.execute(q): A['latest_attempt_vs_task_status'].setdefault(r['task_status'],{})[r['attempt_status']]=r['n']
# mismatch categories
A['latest_attempt_mismatch_count']=con.execute("""WITH ranked AS (SELECT a.*, ROW_NUMBER() OVER (PARTITION BY a.task_id ORDER BY a.attempt_no DESC, a.id DESC) rn FROM task_attempts a)
SELECT COUNT(*) FROM ranked a JOIN tasks t ON t.id=a.task_id WHERE a.rn=1 AND NOT ((t.status='succeeded' AND a.status='succeeded') OR (t.status='failed' AND a.status IN ('failed','timed_out','failed_retryable')) OR (t.status='pending' AND a.status IN ('failed_retryable','timed_out')) OR (t.status='cancelled' AND a.status IN ('failed_retryable','timed_out')))""").fetchone()[0]
# list safe running attempt details joined tasks
running_attempts=[]
q="""SELECT a.status attempt_status,a.attempt_no,a.revision attempt_revision,a.started_at,a.finished_at,a.error_code,t.status task_status,t.task_type,t.revision task_revision,t.attempts task_attempts,t.max_attempts,t.lease_token IS NOT NULL has_task_lease_token,t.lease_owner IS NOT NULL has_task_lease_owner,t.lease_expires_at task_lease_expires_at,t.updated_at task_updated_at,t.completed_at task_completed_at FROM task_attempts a LEFT JOIN tasks t ON t.id=a.task_id WHERE a.status='running'"""
for r in con.execute(q):
    d=dict(r)
    d['started_age_seconds_at_snapshot']=round((snap_dt-dt(d['started_at'])).total_seconds(),3) if d['started_at'] else None
    d['task_updated_age_seconds_at_snapshot']=round((snap_dt-dt(d['task_updated_at'])).total_seconds(),3) if d.get('task_updated_at') else None
    running_attempts.append(d)
A['running_attempt_rows_at_snapshot']=running_attempts
# attempts per task where attempt_no vs task attempts mismatch
A['latest_attempt_no_ne_task_attempts']=con.execute("""WITH ranked AS (SELECT a.*, ROW_NUMBER() OVER (PARTITION BY a.task_id ORDER BY a.id DESC) rn FROM task_attempts a)
SELECT COUNT(*) FROM ranked a JOIN tasks t ON t.id=a.task_id WHERE a.rn=1 AND a.attempt_no<>t.attempts""").fetchone()[0]
# per revision
A['revision_counts']={str(r['revision']):r['n'] for r in con.execute('SELECT revision, COUNT(*) n FROM task_attempts GROUP BY revision ORDER BY revision')}
A['revision_gt_task_revision_rows']=con.execute('SELECT COUNT(*) FROM task_attempts a JOIN tasks t ON t.id=a.task_id WHERE a.revision>t.revision').fetchone()[0]
# attempts with attempt_no>1
A['tasks_with_attempt_no_gt_1']=con.execute('SELECT COUNT(DISTINCT task_id) FROM task_attempts WHERE attempt_no>1').fetchone()[0]
# distinct lease tokens in attempts and tasks (don't expose)
A['distinct_lease_tokens_attempts']=con.execute('SELECT COUNT(DISTINCT lease_token) FROM task_attempts').fetchone()[0]
A['null_lease_token_attempts']=con.execute('SELECT COUNT(*) FROM task_attempts WHERE lease_token IS NULL OR lease_token=\'\'').fetchone()[0]
A['null_worker_id_attempts']=con.execute('SELECT COUNT(*) FROM task_attempts WHERE worker_id IS NULL OR worker_id=\'\'').fetchone()[0]
R['attempts']=A

# ---- task_artifacts ----
F={}
F['total']=con.execute('SELECT COUNT(*) FROM task_artifacts').fetchone()[0]
F['distinct_tasks']=con.execute('SELECT COUNT(DISTINCT task_id) FROM task_artifacts').fetchone()[0]
F['by_schema_version']={r['schema_version']:r['n'] for r in con.execute('SELECT schema_version, COUNT(*) n FROM task_artifacts GROUP BY schema_version ORDER BY n DESC')}
F['by_owner_task_type']={}
for r in con.execute('SELECT t.task_type, COUNT(*) n, COUNT(DISTINCT a.task_id) tasks, COALESCE(SUM(a.bytes),0) bytes FROM task_artifacts a JOIN tasks t ON t.id=a.task_id GROUP BY t.task_type ORDER BY n DESC'):
    F['by_owner_task_type'][r['task_type']]={'artifact_rows':r['n'],'distinct_tasks':r['tasks'],'sum_bytes':r['bytes']}
F['by_owner_task_status']={r['status']:r['n'] for r in con.execute('SELECT t.status, COUNT(*) n FROM task_artifacts a JOIN tasks t ON t.id=a.task_id GROUP BY t.status')}
F['sha256_valid_64hex']=con.execute("SELECT COUNT(*) FROM task_artifacts WHERE length(sha256)=64 AND sha256 NOT GLOB '*[^0-9a-f]*'").fetchone()[0]
F['sha256_invalid']=F['total']-F['sha256_valid_64hex']
F['sha256_distinct']=con.execute('SELECT COUNT(DISTINCT sha256) FROM task_artifacts').fetchone()[0]
F['bytes_sum']=con.execute('SELECT COALESCE(SUM(bytes),0) FROM task_artifacts').fetchone()[0]
F['bytes_min']=con.execute('SELECT MIN(bytes) FROM task_artifacts').fetchone()[0]
F['bytes_max']=con.execute('SELECT MAX(bytes) FROM task_artifacts').fetchone()[0]
F['nonpositive_bytes']=con.execute('SELECT COUNT(*) FROM task_artifacts WHERE bytes<=0').fetchone()[0]
F['verified_at_range']={'min':con.execute('SELECT MIN(verified_at) FROM task_artifacts').fetchone()[0],'max':con.execute('SELECT MAX(verified_at) FROM task_artifacts').fetchone()[0]}
F['orphan_artifacts_no_task']=con.execute('SELECT COUNT(*) FROM task_artifacts a LEFT JOIN tasks t ON t.id=a.task_id WHERE t.id IS NULL').fetchone()[0]
F['verified_at_equals_task_completed_at']=con.execute('SELECT COUNT(*) FROM task_artifacts a JOIN tasks t ON t.id=a.task_id AND a.revision=t.revision WHERE a.verified_at=t.completed_at').fetchone()[0]
F['artifact_task_revision_ne_task_current_revision']=con.execute('SELECT COUNT(*) FROM task_artifacts a JOIN tasks t ON t.id=a.task_id WHERE a.revision<>t.revision').fetchone()[0]
F['artifact_tasks_without_succeeded_task']=con.execute("SELECT COUNT(DISTINCT a.task_id) FROM task_artifacts a JOIN tasks t ON t.id=a.task_id WHERE t.status<>'succeeded'").fetchone()[0]
F['artifact_tasks_with_succeeded_task_and_matching_attempt']=con.execute("SELECT COUNT(DISTINCT a.task_id) FROM task_artifacts a JOIN tasks t ON t.id=a.task_id JOIN task_attempts x ON x.task_id=a.task_id AND x.revision=a.revision AND x.attempt_no=t.attempts AND x.status='succeeded' WHERE t.status='succeeded'").fetchone()[0]
R['artifacts']=F

# ---- usage ledger ----
U={}
U['total_rows']=con.execute('SELECT COUNT(*) FROM usage_ledger').fetchone()[0]
U['distinct_tasks']=con.execute('SELECT COUNT(DISTINCT task_id) FROM usage_ledger').fetchone()[0]
U['distinct_task_attempt_pairs']=con.execute('SELECT COUNT(*) FROM (SELECT DISTINCT task_id,revision,attempt_no FROM usage_ledger)').fetchone()[0]
U['duplicate_task_attempt_pairs']=con.execute("SELECT COUNT(*) FROM (SELECT task_id,revision,attempt_no,COUNT(*) c FROM usage_ledger GROUP BY task_id,revision,attempt_no HAVING c>1)").fetchone()[0]
U['by_source']={r['usage_source']:r['n'] for r in con.execute('SELECT usage_source, COUNT(*) n FROM usage_ledger GROUP BY usage_source')}
U['pricing_configured_counts']={str(r['pricing_configured']):r['n'] for r in con.execute('SELECT pricing_configured, COUNT(*) n FROM usage_ledger GROUP BY pricing_configured')}
U['by_budget_key']={r['budget_key']:r['n'] for r in con.execute('SELECT budget_key, COUNT(*) n FROM usage_ledger GROUP BY budget_key')}
U['recorded_at_range']={'min':con.execute('SELECT MIN(recorded_at) FROM usage_ledger').fetchone()[0],'max':con.execute('SELECT MAX(recorded_at) FROM usage_ledger').fetchone()[0]}
U['by_task_type']={}
for r in con.execute('SELECT t.task_type, COUNT(*) runs, SUM(u.model_calls) model_calls, SUM(u.agent_starts) agent_starts, SUM(u.input_tokens) input_tokens, SUM(u.output_tokens) output_tokens, SUM(u.cached_input_tokens) cached_input_tokens, SUM(u.reasoning_tokens) reasoning_tokens, SUM(u.input_chars) input_chars, SUM(u.output_chars) output_chars, SUM(u.file_bytes_read) file_bytes_read, SUM(CASE WHEN u.pricing_configured=1 THEN u.estimated_cost_usd ELSE 0 END) configured_cost_usd FROM usage_ledger u JOIN tasks t ON t.id=u.task_id GROUP BY t.task_type ORDER BY runs DESC'):
    U['by_task_type'][r['task_type']]={k:(r[k] if isinstance(r[k],(int,float)) or r[k] is None else r[k]) for k in r.keys() if k!='task_type'}
cols=['input_tokens','output_tokens','reasoning_tokens','cached_input_tokens','input_chars','output_chars','estimated_input_tokens','estimated_output_tokens','model_calls','agent_starts','file_bytes_read','estimated_cost_usd']
U['numeric_columns']={}
for c in cols:
    row=con.execute(f'SELECT COUNT({c}) non_null, COALESCE(SUM({c}),0) sum_value, MIN({c}) min_value, MAX({c}) max_value FROM usage_ledger').fetchone()
    U['numeric_columns'][c]={k:row[k] for k in row.keys()}
U['cost_configured_only']={'rows':con.execute('SELECT COUNT(*) FROM usage_ledger WHERE pricing_configured=1').fetchone()[0],'sum_estimated_cost_usd':con.execute('SELECT COALESCE(SUM(estimated_cost_usd),0) FROM usage_ledger WHERE pricing_configured=1').fetchone()[0],'sum_estimated_cost_usd_all_rows':con.execute('SELECT COALESCE(SUM(estimated_cost_usd),0) FROM usage_ledger').fetchone()[0]}
U['by_source_token_sums']={}
for r in con.execute('SELECT usage_source, COUNT(*) n, COALESCE(SUM(input_tokens),0) input_tokens, COALESCE(SUM(output_tokens),0) output_tokens, COALESCE(SUM(cached_input_tokens),0) cached_input_tokens, COALESCE(SUM(reasoning_tokens),0) reasoning_tokens, COALESCE(SUM(model_calls),0) model_calls, COALESCE(SUM(agent_starts),0) agent_starts, COALESCE(SUM(input_chars),0) input_chars, COALESCE(SUM(output_chars),0) output_chars FROM usage_ledger GROUP BY usage_source'):
    U['by_source_token_sums'][r['usage_source']]={k:r[k] for k in r.keys() if k!='usage_source'}
U['attempts_without_usage_by_status']={r['status']:r['n'] for r in con.execute("SELECT a.status, COUNT(*) n FROM task_attempts a LEFT JOIN usage_ledger u ON u.task_id=a.task_id AND u.revision=a.revision AND u.attempt_no=a.attempt_no WHERE u.id IS NULL GROUP BY a.status")}
U['usage_without_attempt']=con.execute('SELECT COUNT(*) FROM usage_ledger u WHERE NOT EXISTS (SELECT 1 FROM task_attempts a WHERE a.task_id=u.task_id AND a.revision=u.revision AND a.attempt_no=u.attempt_no)').fetchone()[0]
U['usage_task_status']={r['status']:r['n'] for r in con.execute('SELECT t.status, COUNT(*) n FROM usage_ledger u JOIN tasks t ON t.id=u.task_id GROUP BY t.status')}
U['usage_current_revision_rows']=con.execute('SELECT COUNT(*) FROM usage_ledger u JOIN tasks t ON t.id=u.task_id WHERE u.revision=t.revision').fetchone()[0]
R['usage']=U

# ---- budgets (non-sensitive numeric policy only) ----
R['budgets']=[{k:(r[k].isoformat() if isinstance(r[k],datetime) else r[k]) for k in ['budget_key','max_input_tokens','max_output_tokens','max_estimated_tokens','max_cost_usd','max_model_calls','max_agent_starts','max_starts_per_minute','max_pending','updated_at'] if k in r.keys()} for r in con.execute('SELECT * FROM budgets ORDER BY budget_key')]

# ---- scheduler_meta (sanitized summaries only) ----
M={}
for r in con.execute('SELECT key,value FROM scheduler_meta ORDER BY key'):
    k,v=r['key'],r['value']; item={'value_length_chars':len(v)}
    try:
        x=json.loads(v)
    except Exception:
        item['parse']='non_json'; M[k]=item; continue
    item['json_type']=type(x).__name__
    if k in ('schema_version','schemaVersion','promptVersions'):
        if isinstance(x,dict): item['value']=x
        else: item['value']=x
    elif k=='rebuild_needed':
        item['count']=len(x) if isinstance(x,list) else None
        item['items']=x if isinstance(x,list) and all(isinstance(i,str) for i in x) else None
    elif k=='last_advance' and isinstance(x,dict):
        item['at']=x.get('at'); item['summary']=x.get('summary'); item['result_count']=len(x.get('results',[])) if isinstance(x.get('results'),list) else None
        item['outcome_counts']=dict(Counter(y.get('outcome') for y in x.get('results',[]) if isinstance(y,dict))) if isinstance(x.get('results'),list) else None
    elif k=='last_rebuild' and isinstance(x,dict):
        item['at']=x.get('at')
        if isinstance(x.get('stages'),list):
            item['stage_status_counts']=dict(Counter(f"{y.get('stage')}:{y.get('status')}" for y in x['stages'] if isinstance(y,dict)))
            item['stage_ms_total']=sum(numeric(y.get('ms')) for y in x['stages'] if isinstance(y,dict))
    elif k=='last_rebuild_error' and isinstance(x,dict):
        item['at']=x.get('at'); item['stage']=x.get('stage'); item['tail_length']=len(str(x.get('tail','')))
    M[k]=item
R['scheduler_meta']=M

# ---- deps ----
D={'rows':con.execute('SELECT COUNT(*) FROM task_deps').fetchone()[0],'distinct_tasks':con.execute('SELECT COUNT(DISTINCT task_id) FROM task_deps').fetchone()[0],'distinct_depends_on':con.execute('SELECT COUNT(DISTINCT depends_on) FROM task_deps').fetchone()[0],'dangling_refs':con.execute('SELECT COUNT(*) FROM task_deps d LEFT JOIN tasks a ON a.id=d.task_id LEFT JOIN tasks b ON b.id=d.depends_on WHERE a.id IS NULL OR b.id IS NULL').fetchone()[0],'parent_status_counts':{r['status']:r['n'] for r in con.execute('SELECT p.status, COUNT(*) n FROM task_deps d JOIN tasks p ON p.id=d.depends_on GROUP BY p.status')}}
R['dependencies']=D

out_path.write_text(json.dumps(R,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
print(json.dumps(R,ensure_ascii=False,indent=2))
