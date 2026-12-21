"""Phase 6 UI module. Requires existing authenticated, authorized backend callbacks.
Callbacks must enforce permissions, validate input, and persist to Databricks.
No schema changes or authentication bypass are performed here.
"""
import uuid
import streamlit as st


def render_client_management(*, authorize, list_clients, save_client):
    if not authorize('clients.read'):
        st.error('Access denied.'); return
    st.title('Client Management')
    search = st.text_input('Search clients')
    try:
        rows = list_clients(search)
        st.dataframe(rows, use_container_width=True)
    except Exception:
        st.error('Unable to retrieve clients.'); return
    if not authorize('clients.create'):
        return
    with st.form('dp_new_client'):
        st.subheader('Add Client')
        cid = st.text_input('Client ID', max_chars=80)
        name = st.text_input('Client Name', max_chars=200)
        industry = st.text_input('Industry', max_chars=100)
        submitted = st.form_submit_button('Save Client', type='primary')
    if submitted:
        if not all(x.strip() for x in (cid,name,industry)):
            st.warning('Complete all required fields.'); return
        if not authorize('clients.create'):
            st.error('Access denied.'); return
        try:
            save_client({'client_id':cid.strip(),'client_name':name.strip(),'industry':industry.strip()})
        except Exception:
            st.error('Client could not be saved. Check duplicate ID and database connection.'); return
        st.success('Client saved.'); st.rerun()


def render_requirement_input(*, authorize, list_clients, save_requirement):
    if not authorize('requirements.create') or not authorize('clients.read'):
        st.error('Access denied.'); return
    st.title('Create Proposal')
    st.caption('Capture client requirements before AI analysis.')
    try:
        clients = list(list_clients(''))
        options = {str(c['client_id']):c for c in clients}
    except Exception:
        st.error('Unable to retrieve clients.'); return
    if not options:
        st.info('Create a client in Client Management first.'); return
    if 'dp_requirement_request' not in st.session_state:
        st.session_state.dp_requirement_request = str(uuid.uuid4())
    cid = st.selectbox('Client', list(options), format_func=lambda k: f"{options[k]['client_name']} ({k})")
    st.write('Industry:', options[cid]['industry'])
    with st.form('dp_requirement_form'):
        title = st.text_input('Project Title', max_chars=250)
        domain = st.text_input('Business Domain', max_chars=150)
        priority = st.selectbox('Priority', ['High','Medium','Low'], index=1)
        requirements = st.text_area('Client Requirements', height=240, max_chars=50000)
        submitted = st.form_submit_button('Save Requirements', type='primary')
    if submitted:
        if not all(x.strip() for x in (title,domain,requirements)):
            st.warning('Complete all required fields.'); return
        if not authorize('requirements.create'):
            st.error('Access denied.'); return
        payload = dict(requirement_id=st.session_state.dp_requirement_request, client_id=cid, project_title=title.strip(), business_domain=domain.strip(), priority=priority, requirements=requirements.strip())
        try:
            saved_id = save_requirement(payload)
        except Exception:
            st.error('Save failed. Retry using the same request ID.'); return
        st.session_state.dp_requirement_request = str(uuid.uuid4())
        st.success(f'Requirements saved: {saved_id}')
        st.caption('AI analysis and proposal generation will be connected in the next phases.')


def build_page_handlers(*, authorize, list_clients, save_client, save_requirement):
    return {
        'Client Management': lambda: render_client_management(authorize=authorize,list_clients=list_clients,save_client=save_client),
        'Create Proposal': lambda: render_requirement_input(authorize=authorize,list_clients=list_clients,save_requirement=save_requirement),
    }
