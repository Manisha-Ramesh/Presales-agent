import streamlit as st
from auth import connect

DEFAULTS = dict(default_page='Dashboard', default_industry='', trend_granularity='Daily', timezone='Asia/Kolkata')
PAGES=['Dashboard','Proposal history']
ZONES=['Asia/Kolkata','UTC','America/New_York','Europe/London']

def load_settings(email):
    with connect() as conn, conn.cursor() as cur:
        cur.execute('SELECT default_page, default_industry, trend_granularity, timezone FROM workspace.presales.app_user_settings WHERE email=?',[email])
        rows=cur.fetchall()
    if len(rows)>1: raise RuntimeError('Duplicate user settings')
    if not rows: return DEFAULTS.copy()
    d=dict(zip(DEFAULTS,rows[0]))
    for k,allowed in [('default_page',PAGES),('trend_granularity',['Daily','Monthly']),('timezone',ZONES)]:
        if d[k] not in allowed: d[k]=DEFAULTS[k]
    d['default_industry']=d['default_industry'] or ''
    return d

def save_settings(email,d):
    with connect() as conn, conn.cursor() as cur:
        cur.execute('''MERGE INTO workspace.presales.app_user_settings t
        USING (SELECT ? AS email, ? AS default_page, ? AS default_industry, ? AS trend_granularity, ? AS timezone) s
        ON t.email=s.email WHEN MATCHED THEN UPDATE SET
        t.default_page=s.default_page,t.default_industry=s.default_industry,t.trend_granularity=s.trend_granularity,t.timezone=s.timezone,t.updated_at=current_timestamp()
        WHEN NOT MATCHED THEN INSERT (email,default_page,default_industry,trend_granularity,timezone,updated_at)
        VALUES(s.email,s.default_page,s.default_industry,s.trend_granularity,s.timezone,current_timestamp())''',[email]+[d[k] for k in DEFAULTS])

def render_settings(email,role,d):
    st.title('Settings')
    st.caption('Preferences are saved to your authenticated account.')
    st.text('Email: '+email+' | Role: '+role)
    with st.form('preferences'):
        page=st.selectbox('Default landing page',PAGES,index=PAGES.index(d['default_page']))
        industry=st.text_input('Default industry (exact name; blank for all)',d['default_industry'])
        trend=st.selectbox('Proposal trend',['Daily','Monthly'],index=['Daily','Monthly'].index(d['trend_granularity']))
        zone=st.selectbox('Dashboard timezone',ZONES,index=ZONES.index(d['timezone']))
        save=st.form_submit_button('Save settings',type='primary')
        reset=st.form_submit_button('Restore defaults')
    if save or reset:
        values=DEFAULTS.copy() if reset else dict(default_page=page,default_industry=industry.strip(),trend_granularity=trend,timezone=zone)
        try:
            save_settings(email,values)
            if load_settings(email)!=values: raise RuntimeError('Read-back mismatch')
        except Exception:
            st.error('Settings could not be saved or verified. Check table permissions.'); return
        st.session_state.pop('industry_filter',None)
        st.success('Settings saved and verified. Preferences apply when you return to the dashboard; landing page applies on next session.')
