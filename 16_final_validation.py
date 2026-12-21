# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 16 — Read-only deployment preflight
# MAGIC Run on serverless compute. This checks notebook identity, not app service principal permissions.
# COMMAND ----------
import re, zipfile, io
from pyspark.sql import functions as F
checks=[]
def check(name, fn):
    try:
        ok, detail=fn(); checks.append((name,'PASS' if ok else 'FAIL',str(detail)))
    except Exception as e:
        checks.append((name,'FAIL',type(e).__name__+': '+str(e)[:300]))
base='workspace.presales.'
required={
 'gold_project_history':'industry project_name service_category business_problem solution_delivered technology_stack',
 'generated_proposal_json':'proposal_id client_name project_title industry created_at proposal_json',
 'proposal_document_history':'proposal_id client_id client_name project_title industry version pdf_path docx_path created_date created_at status',
 'app_users':'email role active', 'app_audit':'email',
 'app_user_settings':'email default_page default_industry trend_granularity timezone updated_at'}
def schema_check(t, cols):
    missing=set(cols.split())-set(spark.table(base+t).columns)
    return not missing, 'Missing: '+', '.join(sorted(missing)) if missing else 'Required columns present'
for t,cols in required.items(): check(t,lambda t=t,cols=cols:schema_check(t,cols))
# COMMAND ----------
def zero(sql):
    n=spark.sql(sql).count(); return n==0,f'{n} offending groups or rows'
check('Unique proposal IDs',lambda:zero('SELECT proposal_id FROM workspace.presales.generated_proposal_json GROUP BY proposal_id HAVING count(*)>1 OR proposal_id IS NULL'))
check('Unique document versions',lambda:zero('SELECT proposal_id,version FROM workspace.presales.proposal_document_history GROUP BY proposal_id,version HAVING count(*)>1 OR proposal_id IS NULL OR version IS NULL'))
check('No orphan history',lambda:zero('SELECT h.proposal_id FROM workspace.presales.proposal_document_history h LEFT ANTI JOIN workspace.presales.generated_proposal_json p ON h.proposal_id=p.proposal_id'))
check('Unique normalized user emails',lambda:zero('SELECT lower(trim(email)) FROM workspace.presales.app_users GROUP BY lower(trim(email)) HAVING count(*)>1 OR lower(trim(email)) IS NULL'))
check('Valid roles',lambda:zero("SELECT email FROM workspace.presales.app_users WHERE role IS NULL OR role NOT IN ('admin','analyst','viewer') OR active IS NULL"))
check('Active administrator',lambda:(spark.table(base+'app_users').filter("role='admin' AND active=true").limit(1).count()==1,'At least one active admin required'))
check('Unique settings',lambda:zero('SELECT email FROM workspace.presales.app_user_settings GROUP BY email HAVING count(*)>1 OR email IS NULL'))
# COMMAND ----------
root='/Volumes/workspace/presales/proposal_documents/'
def volume():
    dbutils.fs.ls(root); return True,'Volume readable by notebook identity'
check('Volume access',volume)
def sample_files():
    rows=spark.table(base+'proposal_document_history').filter("status='stored'").orderBy(F.desc('created_at')).select('pdf_path','docx_path').limit(5).collect()
    if not rows: return False,'No stored documents; generate a test proposal first'
    for r in rows:
        for path in r:
            if not path or not path.startswith(root) or '..' in path.split('/'): return False,'Invalid volume path'
        with open(r.pdf_path,'rb') as f:
            if f.read(5)!=b'%PDF-': return False,'Invalid PDF header'
        with zipfile.ZipFile(r.docx_path) as z:
            if 'word/document.xml' not in z.namelist() or z.testzip(): return False,'Invalid DOCX archive'
    return True,f'{len(rows)} recent document pairs checked; visual review still required'
check('Stored document sample',sample_files)
# COMMAND ----------
display(spark.createDataFrame(checks,'test string, status string, detail string'))
print('PREFLIGHT PASSED — MANUAL APP TESTS REQUIRED' if all(x[1]=='PASS' for x in checks) else 'PREFLIGHT FAILED — REVIEW RESULTS')
