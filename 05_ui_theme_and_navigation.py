"""Phase 5 Streamlit UI. Import from the existing authenticated app.py.
Call render_ui only after Phase 4 verifies identity. Pass server-authorized
page names and a logout callback. No database writes or authentication bypass.
"""
from pathlib import Path
import streamlit as st

PAGES = ('Dashboard', 'Create Proposal', 'Client Management', 'Proposal History', 'Review & Approval', 'Analytics', 'Settings', 'User Profile')
CSS = '''<style>
.stApp {background:#F4F7FA;color:#17324D;}
[data-testid="stSidebar"] {background:#102F4C;}
[data-testid="stSidebar"] label,[data-testid="stSidebar"] p,[data-testid="stSidebar"] h2 {color:white;}
h1,h2,h3 {color:#123B60;}
[data-testid="stMetric"] {background:white;border:1px solid #DCE4EC;border-radius:10px;padding:16px;}
[data-testid="stMetricValue"] {color:#123B60;font-weight:700;}
.stButton button[kind="primary"] {background:#245D91;color:white;border-color:#245D91;}
[data-testid="stVerticalBlockBorderWrapper"] {border-color:#DCE4EC;}
</style>'''

def render_ui(*, email, allowed_pages, logout, load_metrics=None, page_handlers=None, logo_path=None):
    """allowed_pages must come from Phase 4 server-side authorization.
    load_metrics(filters) optionally returns a dict keyed by KPI labels.
    page_handlers maps authorized page names to existing callable services/UI.
    """
    if not email or not callable(logout):
        st.error('Verified session required.')
        st.stop()
    pages = [p for p in PAGES if p in allowed_pages]
    if not pages:
        st.error('Access denied.')
        st.stop()
    st.markdown(CSS, unsafe_allow_html=True)
    with st.sidebar:
        if logo_path and Path(logo_path).is_file():
            st.image(str(logo_path), width=180)
        else:
            st.markdown('## DataPattern')
        st.markdown('<div style="width:48px;height:4px;background:#F58220"></div>', unsafe_allow_html=True)
        st.caption('AI PRE-SALES AGENT')
        st.write(email)
        if st.session_state.get('dp_page') not in pages:
            st.session_state['dp_page'] = pages[0]
        page = st.radio('Navigation', pages, key='dp_page', label_visibility='collapsed')
        if st.button('Logout', use_container_width=True):
            logout()
            st.stop()
    if page not in pages:
        st.stop()
    if page != 'Dashboard':
        handler = (page_handlers or {}).get(page)
        if handler:
            handler()  # handler must independently enforce backend permissions
        else:
            st.title(page)
            st.info('Page foundation — functionality will be integrated in a later phase.')
        return
    left,right = st.columns([3,1])
    left.title('Presales Dashboard')
    left.caption('Overview of your presales activities')
    def go_create():
        st.session_state['dp_page'] = 'Create Proposal'
    if 'Create Proposal' in pages:
        right.button('Create New Proposal', type='primary', on_click=go_create)
    cols = st.columns(3)
    filters = {'date':cols[0].date_input('Date', value=None),
               'month':cols[1].selectbox('Month',['All']+list(range(1,13))),
               'year':cols[2].number_input('Year (0 = All)', min_value=0,max_value=9999,value=0)}
    cols = st.columns(3)
    filters.update(industry=cols[0].text_input('Industry (blank = All)'),
                   priority=cols[1].selectbox('Priority',['All','High','Medium','Low']),
                   status=cols[2].selectbox('Status',['All','Draft','Generated','Pending Review','Approved','Rejected','Revision Requested']))
    metrics = {}
    if load_metrics:
        try:
            metrics = load_metrics(filters)
        except Exception:
            st.error('Unable to retrieve dashboard metrics. Check the database connection.')
    else:
        st.info('Live analytics integration is pending. No sample business data is displayed.')
    labels = ['Total Proposals','This Month','Total Clients','Approved','Pending','Draft','High Priority','Medium Priority','Low Priority']
    for start in range(0,9,3):
        for col,label in zip(st.columns(3),labels[start:start+3]):
            col.metric(label, metrics.get(label,'—'))
    for pair in [('Monthly Proposal Trend','Proposal Status'),('Industry Distribution','Priority Analysis'),('Technology Utilization','Approval Analysis')]:
        for col,label in zip(st.columns(2),pair):
            with col.container(border=True):
                st.subheader(label)
                st.caption('Chart data integration pending.')
