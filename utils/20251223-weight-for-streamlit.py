# ==========================================
# CONFIGURATION
# ==========================================

import os
import io
import re
import time
import ssl
import pandas as pd
import streamlit as st
import plotly.express as px
from datetime import datetime
from google.oauth2.credentials import Credentials
from google.auth.transport.requests import Request
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaIoBaseDownload, MediaIoBaseUpload

# ==========================================
# 1. CONFIGURATION
# ==========================================
VERSION_INFO = 'version 20261212_oauth_fix'
FOLDER_ID = '15RsQDnJLZTqmqmpQrUsJ-BDEODOmDm5k'
MASTER_CSV_NAME = "processed_weight_data_cache.csv"
DATE_WHEN_DIAGNOSED_WITH_DIABETES_TYPE_2 = '2025-05-12'
USE_OTHER_START_DATE = ''
CHOSEN_START_DATE = USE_OTHER_START_DATE or DATE_WHEN_DIAGNOSED_WITH_DIABETES_TYPE_2
CHOSEN_START_DATE_DATE_FORMAT = pd.to_datetime(CHOSEN_START_DATE)
SCOPES = ["https://www.googleapis.com/auth/drive"]

try:
    import read_my_file as rmf
except ImportError:
    rmf = None

# ==========================================
# 2. PAGE CONFIG
# ==========================================
page_layout = st.sidebar.radio("Page layout:", options=['centered', 'wide'])
st.set_page_config(layout=page_layout, page_title="Weight Tracker")

# ==========================================
# 3. HELPER FUNCTIONS
# ==========================================

def execute_with_retry(callable_fn, retries=3, base_delay=1.0):
    """Retries transient SSL/socket and 5xx Drive API errors."""
    for attempt in range(retries):
        try:
            return callable_fn()
        except ssl.SSLError:
            if attempt == retries - 1:
                raise
            time.sleep(base_delay * (2 ** attempt))
        except HttpError as e:
            status = getattr(e.resp, "status", None)
            if status in (429, 500, 502, 503, 504) and attempt < retries - 1:
                time.sleep(base_delay * (2 ** attempt))
                continue
            raise


def parse_txt_content(content, file_id="unknown"):
    """Parses your specific text format."""
    rows = []
    lines = content.strip().split('\n')

    if len(lines) < 3:
        return []

    # Header: "Time:08:22, Fri,12/ 19/2025"
    header_line = lines[1]
    if "Time:" not in header_line:
        return []

    try:
        parts = header_line.split(',')
        time_str = parts[0].split('Time:')[1].strip()
        day_name = parts[1].strip()
        date_str = parts[2].strip()
    except Exception:
        return []

    # Body: "Weight:90.4kg  ↑   Overweight"
    for line in lines[2:]:
        if ':' not in line:
            continue
        try:
            key_part, rest_part = line.split(':', 1)
            attribute = key_part.strip()
            tokens = re.split(r'\s+', rest_part.strip())

            raw_value = tokens[0]
            clean_value = raw_value.replace('kg', '').replace('%', '').replace('kcal', '')
            info_symbol = tokens[1] if len(tokens) > 1 else ""
            info_txt = " ".join(tokens[2:]) if len(tokens) > 2 else ""

            row = [day_name, date_str, time_str, attribute, clean_value, info_symbol, info_txt, file_id]
            rows.append(row)
        except Exception:
            continue
    return rows


@st.cache_resource
def get_drive_service():
    """Authenticates with Google Drive using OAuth user refresh token."""
    try:
        if "gcp_oauth" in st.secrets:
            cfg = st.secrets["gcp_oauth"]
            creds = Credentials(
                token=None,
                refresh_token=cfg["refresh_token"],
                token_uri="https://oauth2.googleapis.com/token",
                client_id=cfg["client_id"],
                client_secret=cfg["client_secret"],
                scopes=SCOPES,
            )
            if not creds.valid:
                creds.refresh(Request())
            return build("drive", "v3", credentials=creds, cache_discovery=False)
    except Exception as e:
        st.error(f"OAuth initialization failed: {e}")

    return None


def download_file_content(service, file_id):
    def _download():
        request = service.files().get_media(fileId=file_id)
        fh = io.BytesIO()
        downloader = MediaIoBaseDownload(fh, request)
        done = False
        while not done:
            _, done = downloader.next_chunk()
        fh.seek(0)
        return fh.read().decode('utf-8')

    try:
        return execute_with_retry(_download)
    except Exception:
        return ""


def get_master_cache(service, folder_id):
    q = f"'{folder_id}' in parents and name = '{MASTER_CSV_NAME}' and trashed=false"
    results = execute_with_retry(
        lambda: service.files().list(q=q, fields="files(id)").execute()
    )
    files = results.get('files', [])
    if not files:
        return None, None

    csv_id = files[0]['id']
    content = download_file_content(service, csv_id)
    try:
        return pd.read_csv(io.StringIO(content)), csv_id
    except Exception:
        return None, csv_id


def upload_master_cache(service, df, folder_id, existing_id=None):
    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False)
    media_body = MediaIoBaseUpload(
        io.BytesIO(csv_buffer.getvalue().encode('utf-8')),
        mimetype='text/csv',
    )

    try:
        if existing_id:
            execute_with_retry(
                lambda: service.files().update(fileId=existing_id, media_body=media_body).execute()
            )
        else:
            meta = {'name': MASTER_CSV_NAME, 'parents': [folder_id]}
            execute_with_retry(
                lambda: service.files().create(body=meta, media_body=media_body).execute()
            )
        return True
    except Exception as e:
        st.error(f"⚠️ UPLOAD FAILED: {e}")
        return False


def sync_drive_data(_service, folder_id):
    """Incremental Sync Logic."""
    master_df, master_id = get_master_cache(_service, folder_id)

    cols = ['day_name', 'date', 'time', 'attribute', 'value', 'info_symbol', 'info_txt', 'source_file_id']

    if master_df is None:
        master_df = pd.DataFrame(columns=cols)

    processed_ids = set(master_df['source_file_id'].unique()) if not master_df.empty else set()

    all_files_meta = []
    page_token = None
    while True:
        q = f"'{folder_id}' in parents and name contains '.txt' and trashed=false"
        current_token = page_token
        res = execute_with_retry(
            lambda tok=current_token: _service.files().list(
                q=q,
                fields="nextPageToken, files(id, name)",
                pageToken=tok,
            ).execute()
        )
        all_files_meta.extend(res.get('files', []))
        page_token = res.get('nextPageToken')
        if not page_token:
            break

    new_files = [f for f in all_files_meta if f['id'] not in processed_ids]

    if new_files:
        new_rows = []
        status_text = st.empty()
        prog_bar = st.progress(0)

        for i, f in enumerate(new_files):
            if i % 10 == 0:
                status_text.text(f"Syncing new file {i+1}/{len(new_files)}...")
                prog_bar.progress((i + 1) / len(new_files))

            content = download_file_content(_service, f['id'])
            if content:
                new_rows.extend(parse_txt_content(content, f['id']))

        prog_bar.empty()
        status_text.empty()

        if new_rows:
            new_df = pd.DataFrame(new_rows, columns=cols)
            full_df = pd.concat([master_df, new_df], ignore_index=True)

            status_text.text("Updating Cloud Cache (Saving to Google Drive)...")
            success = upload_master_cache(_service, full_df, folder_id, master_id)
            if success:
                st.toast("Cache Saved Successfully!", icon="✅")
            status_text.empty()

            return full_df
        else:
            st.warning("Downloaded files but found NO valid data rows. Parser might be mismatching.")

    return master_df


def bmi_to_kg_list(bmi_range, bmi_step, bmi_shift_down, height):
    bmi_dict = dict()
    separator = ' ______ '
    bmi_vs_kg = str(height) + ' cm:  '
    height /= 100
    for bmi in bmi_range:
        for dec in range(0, int(1 / bmi_step), int(10 * bmi_step)):
            bmi_dec = bmi + dec / 10 - bmi_shift_down
            bmi_dict[bmi_dec] = round(bmi_dec * height ** 2, 1)
            bmi_vs_kg = ''.join([bmi_vs_kg, str(bmi_dec), ' = ', f'{bmi_dict[bmi_dec]:.1f}', ' kg, '])
            bmi_vs_kg = bmi_vs_kg.replace(', ', separator)

    return bmi_vs_kg[:-len(separator)], bmi_dict


# ==========================================
# 4. MAIN APP LOGIC
# ==========================================

os_environ_hostname = os.environ.get('HOSTNAME', 'unknown-host')
st.write('\'HOSTNAME\' if known: ', os_environ_hostname)

# --- DATA LOADING SWITCH ---
is_cloud = "gcp_oauth" in st.secrets
df = pd.DataFrame()

if is_cloud:
    service = get_drive_service()
    if service:
        with st.spinner("Syncing Google Drive..."):
            df = sync_drive_data(service, FOLDER_ID)
    else:
        st.error("Cloud Auth Failed.")
else:
    # Local Logic
    drive = 'u:'
    path_a = 'OneDrive'
    path_b = 'DRIVE_GOOGLE'
    path_c = 'Adoric health'

    if os.environ.get('HOSTNAME') == 'streamlit':
        full_path = os.getcwd() + '/weight-checks-adoric-or-salter-mibody/Data'
    else:
        full_path = os.path.join(drive, '/', path_a, path_b, path_c)
        if not os.path.exists(full_path):
            full_path = './Data'

    if rmf:
        data_line_by_line, numer_of_files, _ = rmf.read_files_to_list(full_path)
        df = pd.DataFrame(data_line_by_line)
        df.columns = ['day_name', 'date', 'time', 'attribute', 'value', 'info_symbol', 'info_txt']

# ==========================================
# 5. DATA PRE-PROCESSING & VISUALS
# ==========================================

if not df.empty:
    df['date'] = df['date'].astype(str)
    df['time'] = df['time'].astype(str)

    df['date_time'] = pd.to_datetime(
        df['date'] + ' ' + df['time'],
        format='mixed',
        errors='coerce',
    )
    df = df.dropna(subset=['date_time'])

    pivoted_df = df.pivot_table(
        index='date_time',
        columns='attribute',
        values='value',
        aggfunc='first',
    )

    if 'BMR' in pivoted_df.columns:
        pivoted_df = pivoted_df.drop(columns='BMR')

    pivoted_df = pivoted_df.sort_index(ascending=False)

    # --- ORIGINAL VISUALS ---
    the_first_valid_entry = st.date_input(
        "Remove entries before (consider 2022-01-01):",
        CHOSEN_START_DATE_DATE_FORMAT,
    )

    days_since = (pd.Timestamp.today() - pd.to_datetime(the_first_valid_entry)).days
    number_of_recent_readings = abs(days_since) if days_since != 0 else 28

    fig_01_df = pivoted_df.copy()
    fig_01_df = fig_01_df[fig_01_df.index >= str(the_first_valid_entry)]

    cols_to_numeric = ['Weight', 'BMI', 'Bone Mass', 'Muscle Mass', 'Body fat', 'Visceral fat', 'Body water']
    for c in cols_to_numeric:
        if c in fig_01_df.columns:
            fig_01_df[c] = pd.to_numeric(fig_01_df[c], errors='coerce')

    h1 = 182
    h2 = h1
    bmi_shift_up = 1
    bmi_shift_down = 0.5
    days_for_mean = 14
    my_bmi_base = fig_01_df['Weight'][:days_for_mean].mean()
    bmi_end = int(my_bmi_base / ((h1 / 100) ** 2) + bmi_shift_up)
    bmi_start = bmi_end - 1
    bmi_step = 0.1

    resultant_bmi_data = bmi_to_kg_list(range(bmi_start, bmi_end + 1), bmi_step, bmi_shift_down, h1)

    st.warning(VERSION_INFO)
    st.dataframe(pd.DataFrame([resultant_bmi_data[1]]), hide_index=True)

    if h1 != h2:
        st.write(bmi_to_kg_list(range(bmi_start, bmi_end + 1), bmi_step, h2))
    st.warning(f'All readings for {days_since} days')

    if 'Weight' in fig_01_df.columns and 'BMI' in fig_01_df.columns:
        st.dataframe(fig_01_df[['Weight', 'BMI']])

        start_date = fig_01_df.index[0].date()
        max_weight = fig_01_df['Weight'].max()
        min_weight = fig_01_df['Weight'].min()
        weight_today = fig_01_df['Weight'].iloc[0]
        trendline_window = '28D'
        trendline_window_long = '90D'

        fig_01 = px.scatter(
            fig_01_df,
            y='Weight',
            trendline='rolling',
            trendline_options=dict(function="mean", window=trendline_window),
            trendline_color_override="red",
            range_y=(min_weight - 1, max_weight + 1),
            hover_data=['Weight'],
        )
        fig_01.update_xaxes(
            showgrid=True,
            gridwidth=1,
            gridcolor='#dfdfdf',
            tick0=(pd.Timestamp.today().date() - pd.Timedelta(number_of_recent_readings, 'D')),
            dtick=7 * 24 * 60 * 60 * 1000,
            tickangle=90,
        )
        fig_01.update_yaxes(showgrid=True, gridwidth=1, gridcolor='#dfdfdf', dtick=1)

        week_day_today = datetime.today().strftime('%A')[:3].upper()

        st.warning(f'Weight readings and a \'{trendline_window}\' trendline')
        st.plotly_chart(fig_01)

        fig_01 = px.scatter(
            fig_01_df,
            y='Weight',
            trendline='rolling',
            trendline_options=dict(function="mean", window=trendline_window_long),
            trendline_color_override="orange",
            range_y=(min_weight - 1, max_weight + 1),
            hover_data=['Weight'],
        )
        fig_01.update_xaxes(
            showgrid=True,
            gridwidth=1,
            gridcolor='#dfdfdf',
            tick0=(pd.Timestamp.today().date() - pd.Timedelta(number_of_recent_readings, 'D')),
            dtick=7 * 24 * 60 * 60 * 1000,
            tickangle=90,
        )
        fig_01.update_yaxes(showgrid=True, gridwidth=1, gridcolor='#dfdfdf', dtick=1)
        st.warning(f'Weight readings and a \'{trendline_window_long}\' trendline')
        st.plotly_chart(fig_01)

        col1, col2, col3, col4, col5 = st.columns([2, 1, 1, 1, 1])
        with col1:
            st.metric('start date', str(the_first_valid_entry))
        with col2:
            st.metric('max weight', max_weight)
        with col3:
            st.metric('min weight', min_weight)
        with col4:
            st.metric('max weight range', round(max_weight - min_weight, 1))
        with col5:
            st.metric('change till today', round(max_weight - weight_today, 1))

        st.warning('What is our preferred average calculations range?')
        frequency_for_agg = st.radio(
            f"Select mothly, weekly (week end Sun), weekly (week end Fri), (week end today: {week_day_today})",
            [f"W-{week_day_today}", "ME", "W-SUN", "W-FRI"],
            captions=[
                f"Weekly {week_day_today} (today)",
                "Monthly",
                "Weekly Sun",
                "Weekly Fri",
            ],
            horizontal=True,
        )

        weight_weekly_average_df = fig_01_df.drop(
            columns=['Bone Mass', 'Muscle Mass', 'Body fat', 'Visceral fat', 'Body water'],
            errors='ignore',
        ).copy()

        weight_weekly_average_df = weight_weekly_average_df.resample(frequency_for_agg).mean().round(1)
        weight_weekly_average_df = weight_weekly_average_df.sort_index(ascending=False)

        weight_weekly_average_df['weight_change'] = (
            weight_weekly_average_df['Weight'] - weight_weekly_average_df['Weight'].shift(-1)
        )

        weight_weekly_average_df = weight_weekly_average_df.reset_index()
        weight_weekly_average_df['date_time'] = pd.to_datetime(weight_weekly_average_df['date_time']).dt.date
        weight_weekly_average_df = weight_weekly_average_df.set_index('date_time')
        weight_weekly_average_df = weight_weekly_average_df.rename(
            columns={'BMI': 'average_bmi', 'Weight': 'average_weight'}
        )

        st.dataframe(weight_weekly_average_df)

st.write(os.getcwd())
