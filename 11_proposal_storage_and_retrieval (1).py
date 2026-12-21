# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 11 — DataPattern proposal storage and retrieval
# MAGIC Run Phase 10 first. Local /tmp files may not be shared between notebooks. If unavailable, upload both documents to a Unity Catalog volume and specify their paths below. Alternatively run the storage cells in the Phase 10 notebook session.

# COMMAND ----------
from pathlib import Path
from datetime import datetime, timezone
import hashlib, json, re, shutil, uuid, zipfile
from pyspark.sql import functions as F

CATALOG = 'workspace'
SCHEMA = 'presales'
BASE = Path('/Volumes/workspace/presales/proposal_documents')
SOURCE = 'workspace.presales.generated_proposal_json'
HISTORY = 'workspace.presales.proposal_document_history'
for key, default in [('proposal_id',''), ('pdf_source',''), ('docx_source',''), ('action','browse'), ('filter_industry',''), ('filter_client',''), ('filter_date',''), ('retrieve_version','')]:
    dbutils.widgets.text(key, default)

# COMMAND ----------
spark.sql('CREATE VOLUME IF NOT EXISTS workspace.presales.proposal_documents')
spark.sql(f'''CREATE TABLE IF NOT EXISTS {HISTORY} (
 proposal_id STRING, client_id STRING, client_name STRING, project_title STRING,
 industry STRING, version INT, pdf_path STRING, docx_path STRING,
 created_date DATE, created_at TIMESTAMP, status STRING
) USING DELTA''')
print('STORAGE FOUNDATION READY')

# COMMAND ----------
# Browse available Phase 9 proposals.
display(spark.table(SOURCE).select('proposal_id','client_name','project_title','industry','created_at').orderBy(F.desc('created_at')))

# COMMAND ----------
def digest(path):
    h = hashlib.sha256()
    with open(path,'rb') as f:
        for block in iter(lambda:f.read(1024*1024), b''):
            h.update(block)
    return h.hexdigest()

def check_files(pdf, docx):
    with open(pdf,'rb') as f:
        if f.read(5) != b'%PDF-': raise ValueError('Invalid PDF header')
    with zipfile.ZipFile(docx) as z:
        if 'word/document.xml' not in z.namelist() or z.testzip() is not None:
            raise ValueError('Invalid DOCX')

def store_proposal(pid, pdf, docx):
    if not re.fullmatch(r'[A-Za-z0-9_-]+',pid): raise ValueError('Invalid proposal ID')
    rows = spark.table(SOURCE).filter(F.col('proposal_id')==pid).orderBy(F.desc('created_at')).limit(1).collect()
    if not rows: raise ValueError('Proposal ID not found in Phase 9')
    p = json.loads(rows[0]['proposal_json'])
    if p['proposal_id'] != pid: raise ValueError('Proposal ID mismatch')
    pdf, docx = Path(pdf), Path(docx)
    if not pdf.is_file() or not docx.is_file(): raise FileNotFoundError('Both Phase 10 files must be accessible. Supply actual volume paths or run in Phase 10 session.')
    check_files(pdf,docx)
    prior = spark.table(HISTORY).filter(F.col('proposal_id')==pid)
    for r in prior.orderBy(F.desc('version')).collect():
        if Path(r.pdf_path).is_file() and Path(r.docx_path).is_file() and digest(pdf)==digest(r.pdf_path) and digest(docx)==digest(r.docx_path):
            print('Identical documents already stored, version',r.version); return
    version = (prior.agg(F.max('version')).first()[0] or 0)+1
    now = datetime.now(timezone.utc)
    folder = BASE / now.strftime('%Y/%m/%d') / pid / f'v{version}'
    folder.mkdir(parents=True, exist_ok=False)
    target_pdf, target_docx = folder/'Proposal.pdf', folder/'Proposal.docx'
    shutil.copyfile(pdf,target_pdf); shutil.copyfile(docx,target_docx)
    check_files(target_pdf,target_docx)
    if digest(pdf)!=digest(target_pdf) or digest(docx)!=digest(target_docx): raise IOError('Copy integrity check failed')
    record = [(pid,p['client_id'],p['client_name'],p['project_title'],p['industry'],version,str(target_pdf),str(target_docx),now.date(),now,'stored')]
    schema = 'proposal_id string, client_id string, client_name string, project_title string, industry string, version int, pdf_path string, docx_path string, created_date date, created_at timestamp, status string'
    spark.createDataFrame(record,schema).write.mode('append').saveAsTable(HISTORY)
    print('PROPOSAL STORAGE SUCCESSFUL',pid,'version',version)
    print(target_pdf); print(target_docx)

# COMMAND ----------
action = dbutils.widgets.get('action').strip().lower()
pid = dbutils.widgets.get('proposal_id').strip()
if action not in ('browse','store','retrieve'): raise ValueError('action must be browse, store or retrieve')
if action == 'store':
    if not pid: raise ValueError('Enter proposal_id')
    pdf = dbutils.widgets.get('pdf_source').strip()
    docx = dbutils.widgets.get('docx_source').strip()
    if not pdf or not docx: raise ValueError('Enter actual Phase 10 PDF and DOCX paths')
    store_proposal(pid,pdf,docx)
else:
    print('Storage skipped; action:',action)

# COMMAND ----------
# Search history with optional filters (date format YYYY-MM-DD).
history = spark.table(HISTORY)
for widget,col in [('filter_industry','industry'),('filter_client','client_name')]:
    value = dbutils.widgets.get(widget).strip()
    if value: history = history.filter(F.lower(F.col(col)).contains(value.lower()))
value = dbutils.widgets.get('filter_date').strip()
if value: history = history.filter(F.col('created_date')==F.lit(datetime.strptime(value,'%Y-%m-%d').date()))
if pid: history = history.filter(F.col('proposal_id')==pid)
display(history.orderBy(F.desc('created_at')))

# COMMAND ----------
if action == 'retrieve':
    if not pid: raise ValueError('Enter proposal_id')
    selected = spark.table(HISTORY).filter(F.col('proposal_id')==pid)
    v = dbutils.widgets.get('retrieve_version').strip()
    if v: selected = selected.filter(F.col('version')==int(v))
    row = selected.orderBy(F.desc('version')).first()
    if row is None: raise ValueError('Stored document version not found')
    check_files(Path(row.pdf_path),Path(row.docx_path))
    print('RETRIEVAL VALIDATED')
    print('PDF:',row.pdf_path,'SHA256:',digest(row.pdf_path))
    print('DOCX:',row.docx_path,'SHA256:',digest(row.docx_path))
    print('Download through Catalog Explorer > workspace > presales > proposal_documents, navigating to the printed paths.')

# COMMAND ----------
# Validate all stored versions (metadata and physical file availability).
issues=[]
all_rows=spark.table(HISTORY)
for r in all_rows.toLocalIterator():
    try: check_files(Path(r.pdf_path),Path(r.docx_path))
    except Exception as e: issues.append((r.proposal_id,r.version,str(e)))
duplicates=all_rows.groupBy('proposal_id','version').count().filter(F.col('count')>1).count()
if issues or duplicates: raise RuntimeError(f'Validation failed: {issues}; duplicate version keys: {duplicates}')
count=all_rows.count()
print('Stored versions:',count)
print('PHASE 11 STORAGE VALIDATED' if count else 'FOUNDATION READY — store a document pair to complete validation')
