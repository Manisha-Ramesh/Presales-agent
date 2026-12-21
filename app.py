import os
import pandas as pd
import streamlit as st
import plotly.express as px
from databricks import sql
from databricks.sdk.core import Config

st.set_page_config(page_title='DataPattern | Pre-Sales Intelligence', layout='wide')
from auth import require_user
email, role = require_user()
st.sidebar.caption(email + ' | ' + role)
NAVY='#123B60'; ORANGE='#F58220'
st.markdown('''<style>[data-testid="stSidebar"] {background:#123B60;} [data-testid="stSidebar"] [data-testid="stMarkdownContainer"] {color:white;} h1,h2,h3 {color:#123B60;} [data-testid="stMetric"] {border:1px solid #dce5ed;border-radius:10px;padding:16px;} .stDownloadButton button {border-color:#123B60;color:#123B60;}</style>''',unsafe_allow_html=True)
def load():
    cfg=Config()
    warehouse=os.environ['DATABRICKS_WAREHOUSE_ID']
    with sql.connect(server_hostname=cfg.host.replace('https://','').rstrip('/'), http_path=f'/sql/1.0/warehouses/{warehouse}', credentials_provider=lambda:cfg.authenticate) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT proposal_id, client_name, project_title, industry, created_at FROM workspace.presales.generated_proposal_json')
            proposals=cur.fetchall_arrow().to_pandas()
            cur.execute('SELECT proposal_id, version, created_date, created_at, status FROM workspace.presales.proposal_document_history')
            history=cur.fetchall_arrow().to_pandas()
    return proposals,history
st.sidebar.title('DataPattern')
from settings import load_settings, render_settings, PAGES
try:
    prefs=load_settings(email)
except Exception:
    st.error('Settings unavailable. Run Phase 14 setup and check permissions.'); st.stop()
if st.session_state.get('settings_identity') != email:
    for key in ('navigation','industry_filter'):
        st.session_state.pop(key,None)
    st.session_state['settings_identity']=email
page=st.sidebar.radio('Navigation',PAGES+(['Create New Proposal'] if role in ('admin','analyst') else [])+['Settings'],index=PAGES.index(prefs['default_page']),key='navigation',label_visibility='collapsed')
if page=='Create New Proposal':
    from integration import create_page
    create_page(role)
    st.stop()
if page=='Settings':
    render_settings(email,role,prefs)
    st.stop()
st.title('Pre-Sales Intelligence' if page=='Dashboard' else 'Proposal history')
st.caption('Enterprise proposal analytics • Databricks')
try:
    p,h=load()
except Exception as e:
    st.error('Unable to load proposal tables. Check warehouse configuration and app permissions.')
    st.stop()
p['created_at']=pd.to_datetime(p['created_at'],utc=True,errors='coerce').dt.tz_convert(prefs['timezone'])
p['date']=p['created_at'].dt.date
p['industry']=p['industry'].fillna('Not recorded')
industry_options=sorted(p.industry.unique())
industries=st.sidebar.multiselect('Industry',industry_options,default=[prefs['default_industry']] if prefs['default_industry'] in industry_options else [],key='industry_filter')
valid=p.date.dropna()
if not valid.empty:
    dates=st.sidebar.date_input('Date range',(valid.min(),valid.max()))
    if len(dates)==2: p=p[p.date.between(*dates)]
if industries: p=p[p.industry.isin(industries)]
q=st.sidebar.text_input('Search client or project')
if q: p=p[p.client_name.fillna('').str.contains(q,case=False,regex=False)|p.project_title.fillna('').str.contains(q,case=False,regex=False)]
h=h[h.proposal_id.isin(p.proposal_id)]
stored=h[h.status=='stored']
if page=='Dashboard':
    cols=st.columns(4)
    for c,(label,value) in zip(cols,[('Proposals',p.proposal_id.nunique()),('Clients',p.client_name.nunique()),('Industries',p.industry.nunique()),('Stored proposals',stored.proposal_id.nunique())]): c.metric(label,value)
    if p.empty: st.info('No proposals match the selected filters.')
    else:
        a,b=st.columns(2)
        trend=p.assign(period=p['date'] if prefs['trend_granularity']=='Daily' else p.created_at.dt.strftime('%Y-%m')).groupby('period').proposal_id.nunique().reset_index(name='Proposals')
        a.plotly_chart(px.line(trend,x='period',y='Proposals',markers=True,title=prefs['trend_granularity']+' proposal activity',color_discrete_sequence=[NAVY]),use_container_width=True)
        ind=p.groupby('industry').proposal_id.nunique().reset_index(name='Proposals').sort_values('Proposals',ascending=False)
        b.plotly_chart(px.pie(ind,names='industry',values='Proposals',hole=.6,title='Industry distribution',color_discrete_sequence=[NAVY,'#49779b','#92b4ce',ORANGE,'#c7d9e8']),use_container_width=True)
        a,b=st.columns(2)
        a.plotly_chart(px.bar(ind,x='Proposals',y='industry',orientation='h',title='Proposals by industry',color_discrete_sequence=[NAVY]).update_yaxes(autorange='reversed'),use_container_width=True)
        n=p.proposal_id.nunique(); s=stored.proposal_id.nunique()
        b.plotly_chart(px.bar(pd.DataFrame({'Status':['Stored','Awaiting storage'],'Count':[s,n-s]}),x='Status',y='Count',title='Document storage coverage',color_discrete_sequence=[NAVY]),use_container_width=True)
        st.subheader('Monthly activity')
        monthly=p.assign(Month=p.created_at.dt.strftime('%Y-%m')).groupby('Month').proposal_id.nunique().reset_index(name='Proposals')
        st.plotly_chart(px.bar(monthly,x='Month',y='Proposals',color_discrete_sequence=[NAVY]),use_container_width=True)
st.subheader('Recent proposals' if page=='Dashboard' else 'Filtered proposals')
view=p[['proposal_id','client_name','project_title','industry','created_at']].sort_values('created_at',ascending=False)
st.dataframe(view,hide_index=True,use_container_width=True)
if role in ('admin','analyst'):
    st.download_button('Export proposal history CSV',view.to_csv(index=False).encode(),'proposal_history.csv','text/csv')
if page=='Proposal history':
    st.subheader('Document versions')
    st.dataframe(h.sort_values('created_at',ascending=False),hide_index=True,use_container_width=True)

    if not h.empty:
        from integration import downloads
        downloads(st.selectbox('Select proposal for download', sorted(h.proposal_id.unique())))
