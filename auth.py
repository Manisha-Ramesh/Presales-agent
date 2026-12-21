import os
import streamlit as st
from databricks import sql
from databricks.sdk.core import Config

def connect():
    cfg=Config()
    return sql.connect(server_hostname=cfg.host.removeprefix('https://').rstrip('/'),http_path='/sql/1.0/warehouses/'+os.environ['DATABRICKS_WAREHOUSE_ID'],credentials_provider=lambda:cfg.authenticate)

def require_user():
    # Trust this header ONLY behind the authenticated Databricks Apps proxy.
    email=st.context.headers.get('X-Forwarded-Email','').strip().lower()
    if not email:
        st.error('Sign in through the authenticated Databricks Apps URL.'); st.stop()
    try:
        with connect() as conn, conn.cursor() as cur:
            cur.execute('SELECT role,active FROM workspace.presales.app_users WHERE email=?',[email])
            rows=cur.fetchall()
            allowed=len(rows)==1 and rows[0][1] is True and rows[0][0] in ('admin','analyst','viewer')
            if not allowed or st.session_state.get('audited_email')!=email:
                cur.execute('INSERT INTO workspace.presales.app_audit VALUES (?, ?, current_timestamp())',[email,'session_authorized' if allowed else 'access_denied'])
    except Exception:
        st.error('Access verification unavailable. Contact your administrator.'); st.stop()
    if not allowed:
        st.error('Your account is not authorized. Contact your administrator.'); st.stop()
    st.session_state['audited_email']=email
    return email,rows[0][0]
