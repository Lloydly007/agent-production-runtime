import sqlite3,json,sys
from pathlib import Path
root=Path(r'D:\\桌面\\考研英语')
db=Path(sys.argv[1]).resolve(); out=Path(sys.argv[2]).resolve()
con=sqlite3.connect(db.as_uri()+'?mode=ro',uri=True); con.row_factory=sqlite3.Row; con.execute('PRAGMA query_only=ON')
cp=json.loads((root/'reports/v3-execution-checkpoint.v1.json').read_text(encoding='utf-8'))
fs=json.loads((root/'reports/full-production-status.v1.json').read_text(encoding='utf-8'))
R={}
# task counts compare
db_tc={}
for r in con.execute('SELECT task_type,status,COUNT(*) n FROM tasks GROUP BY task_type,status'):
    db_tc.setdefault(r['task_type'],{})[r['status']]=r['n']
R['checkpoint_updatedAt']=cp['updatedAt']; R['checkpoint_capturedAt']=cp['progress']['capturedAt']; R['status_generatedAt']=fs['generatedAt']
R['task_counts_exact_match']=db_tc==cp['tasks']['counts']
R['running_exact_match']=(cp['tasks']['running']==[]) and (con.execute("SELECT COUNT(*) FROM tasks WHERE status='running'").fetchone()[0]==0)
R['rebuildNeeded_exact_match']=(cp['tasks']['rebuildNeeded']==[])
# usage compare
dbu={}
for r in con.execute('SELECT t.task_type AS type,COUNT(*) runs,SUM(u.model_calls) modelCalls,SUM(u.input_tokens) inputTokens,SUM(u.output_tokens) outputTokens,SUM(u.cached_input_tokens) cacheReadTokens,SUM(u.agent_starts) agentStarts FROM usage_ledger u JOIN tasks t ON t.id=u.task_id GROUP BY t.task_type'):
    d=dict(r); d['totalTokens']=d['inputTokens']+d['outputTokens']+d['cacheReadTokens']; dbu[d.pop('type')]=d
R['usage_by_task_type_exact_match']=dbu==cp['usage']['byTaskType']
R['usage_totals_from_db']={k:sum(v[k] for v in dbu.values()) for k in ['runs','modelCalls','inputTokens','outputTokens','cacheReadTokens','agentStarts','totalTokens']}
# full status totals vs checkpoint progress
R['status_to_checkpoint_progress_match']={
 'plannedBatches':fs['totals']['plannedBatches']==cp['progress']['batches']['planned'],
 'generatedBatches':fs['totals']['generatedBatches']==cp['progress']['batches']['generated'],
 'auditedBatches':fs['totals']['auditedBatches']==cp['progress']['batches']['audited'],
 'passedItems':fs['totals']['passedItems']==cp['progress']['batches']['auditedItemsPass'],
 'reviseItems':fs['totals']['reviseItems']==cp['progress']['batches']['auditedItemsRevise'],
 'passedProfiles':fs['totals']['passedProfiles']==cp['progress']['batches']['auditedProfilesPass'],
 'failedProfiles':fs['totals']['failedProfiles']==cp['progress']['batches']['auditedProfilesFail'],
 'invalidVerdicts':fs['totals']['invalidVerdicts']==cp['progress']['batches']['invalidVerdicts'],
 'usableItems':fs['canonical']['usableItems']==cp['progress']['usableItems'],
 'aiAuditedProfiles':fs['canonical']['aiAuditedProfiles']==cp['progress']['aiAuditedProfiles'],
 'counts_equal':fs['canonical']['counts']==cp['progress']['itemCounts'] if False else None
}
# actual counts keys checkpoint itemCounts subset
R['status_to_checkpoint_progress_match']['canonical_usable_candidate_quarantined_rejected_total']=all(fs['canonical']['counts'][k]==cp['progress']['itemCounts'][k] for k in ['total','usable','candidate','quarantined','rejected'])
# report window claims
start='2026-12-23T08:16:42.533Z'
u=con.execute("SELECT COUNT(*) rows,SUM(model_calls) mc,SUM(input_tokens) it,SUM(output_tokens) ot,SUM(cached_input_tokens) ct,SUM(agent_starts) ast FROM usage_ledger WHERE recorded_at>=?",(start,)).fetchone()
a=con.execute("SELECT COUNT(*) n,SUM(status='succeeded') succ,SUM(status<>'succeeded') nonsucc,COUNT(DISTINCT task_id) tasks FROM task_attempts WHERE started_at>=?",(start,)).fetchone()
R['formal_window_db']={'attempt_rows':a['n'],'attempt_tasks':a['tasks'],'attempt_succeeded':a['succ'],'attempt_non_succeeded':a['nonsucc'],'usage_rows':u['rows'],'model_calls':u['mc'],'input_tokens':u['it'],'output_tokens':u['ot'],'cache_read_tokens':u['ct'],'agent_starts':u['ast']}
R['formal_window_report_match']={'model_calls_676':u['mc']==676,'input_3697783':u['it']==3697783,'output_7010752':u['ot']==7010752,'cache_46577792':u['ct']==46577792,'agent_starts_144':u['ast']==144,'usage_rows_144':u['rows']==144,'attempts_succeeded_144':a['n']==144 and a['succ']==144}
# report cumulative arithmetic
R['report_cumulative_usage_arithmetic']={'input':54630188,'output':78572343,'cache':1325384704,'sum':54630188+78572343+1325384704,'report_total':1458587235}
out.write_text(json.dumps(R,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
print(json.dumps(R,ensure_ascii=False,indent=2))
