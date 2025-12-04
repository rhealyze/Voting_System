import streamlit as st
import time
import psycopg2
from kafka import KafkaConsumer
import simplejson as json
import pandas as pd
import matplotlib.pyplot as plt
import numpy as np
from streamlit_autorefresh import st_autorefresh
import math

# ---------- DB FUNCTIONS ----------

def fetch_voting_stats():
    conn = psycopg2.connect("host=localhost dbname=voting user=postgres password=postgres")
    cur = conn.cursor()

    # Fetch total number of voters
    cur.execute("SELECT COUNT(*) AS voters_count FROM voters")
    voters_count = cur.fetchone()[0]

    # Fetch total number of candidates
    cur.execute("SELECT COUNT(*) AS candidates_count FROM candidates")
    candidates_count = cur.fetchone()[0]

    cur.close()
    conn.close()
    return voters_count, candidates_count

# ---------- KAFKA FUNCTIONS ----------

def create_kafka_consumer(topic_name):
    consumer = KafkaConsumer(
        topic_name,
        bootstrap_servers='localhost:9092',
        auto_offset_reset='earliest',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    return consumer

def fetch_data_from_kafka(consumer):
    messages = consumer.poll(timeout_ms=1000)
    data = []

    for message in messages.values():
        for sub_message in message:
            data.append(sub_message.value)

    return data

# ---------- PLOTTING FUNCTIONS ----------

def plot_colored_bar_chart(results: pd.DataFrame):
    fig, ax = plt.subplots()
    labels = results['candidate_name']
    colors = plt.cm.viridis(np.linspace(0, 1, len(labels)))
    ax.bar(labels, results['total_votes'], color=colors)
    ax.set_xlabel('Candidate')
    ax.set_ylabel('Total Votes')
    ax.set_title('Vote Counts per Candidate')
    plt.xticks(rotation=90)
    plt.tight_layout()
    return fig

def plot_donut_chart(data: pd.DataFrame, title='Donut Chart', chart_type='candidate'):
    if chart_type == 'candidate':
        labels = list(data['candidate_name'])
    elif chart_type == 'gender':
        labels = list(data['gender'])
    else:
        labels = list(data.index.astype(str))

    sizes = list(data['total_votes'])

    fig, ax = plt.subplots()
    wedges, texts, autotexts = ax.pie(
        sizes, labels=labels, autopct='%1.1f%%', startangle=140
    )
    # Donut effect
    centre_circle = plt.Circle((0, 0), 0.70, fc='white')
    fig.gca().add_artist(centre_circle)

    ax.axis('equal')
    plt.title(title)
    plt.tight_layout()
    return fig

# ---------- TABLE PAGINATION ----------

@st.cache_data(show_spinner=False)
def split_frame(input_df, rows):
    df = [input_df.loc[i:i+rows-1, :] for i in range(0, len(input_df), rows)]
    return df

def paginate_table(table_data: pd.DataFrame):
    top_menu = st.columns(3)

    with top_menu[0]:
        sort = st.radio("Sort Data", options=['Yes', 'No'], horizontal=True, index=1)

    if sort == 'Yes':
        with top_menu[1]:
            sort_field = st.selectbox("Sort By", options=table_data.columns)
        with top_menu[2]:
            sort_direction = st.radio("Direction", options=["⬆️", "⬇️"], horizontal=True)
        table_data = table_data.sort_values(
            by=sort_field,
            ascending=(sort_direction == "⬆️"),
            ignore_index=True
        )

    pagination = st.container()

    bottom_menu = st.columns((4, 1, 1))

    with bottom_menu[2]:
        batch_size = st.selectbox("Page Size", options=[10, 25, 50, 100])
    with bottom_menu[1]:
        total_pages = max(1, math.ceil(len(table_data) / batch_size))
        current_page = st.number_input(
            "Page",
            min_value=1,
            max_value=total_pages,
            step=1
        )

    with bottom_menu[0]:
        st.markdown(f"Page **{current_page}** of **{total_pages}**")

    pages = split_frame(table_data, batch_size)
    pagination.dataframe(data=pages[current_page - 1], use_container_width=True)

# ---------- MAIN DASHBOARD UPDATE ----------

def update_data():
    last_refresh = st.empty()
    last_refresh.text(f"Last refresh at: {time.strftime('%Y-%m-%d %H:%M:%S')}")

    # fetch voting statistics
    voters_count, candidates_count = fetch_voting_stats()

    st.markdown("---")
    col1, col2 = st.columns(2)
    col1.metric("Total Voters", voters_count)
    col2.metric("Total Candidates", candidates_count)

    # Votes per candidate
    consumer = create_kafka_consumer("aggregated_votes_per_candidate")
    data = fetch_data_from_kafka(consumer)
    consumer.close()

    if not data:
        st.warning("No vote data received from Kafka yet.")
        return

    results = pd.DataFrame(data)

    if results.empty:
        st.warning("No vote data available to display.")
        return

    if 'total_votes' not in results.columns:
        st.error("Expected 'total_votes' column in results.")
        st.write(results.head())
        return

    leading_candidate = results.loc[results['total_votes'].idxmax()]

    st.markdown("---")
    st.header('Leading Candidate')
    col1, col2 = st.columns(2)
    with col1:
        if 'photo_url' in leading_candidate and leading_candidate['photo_url']:
            st.image(leading_candidate['photo_url'], width=200)
        else:
            st.write("No photo available.")
    with col2:
        st.header(leading_candidate.get('candidate_name', 'Unknown'))
        st.subheader(leading_candidate.get('party_affiliation', 'Unknown'))
        st.subheader(f"Total Votes: {leading_candidate['total_votes']}")

    st.markdown("---")
    st.header('Statistics')

    # Clean results table
    cols = ['candidate_id', 'candidate_name', 'party_affiliation', 'total_votes']
    available_cols = [c for c in cols if c in results.columns]
    results = results[available_cols].reset_index(drop=True)

    col1, col2 = st.columns(2)

    with col1:
        bar_fig = plot_colored_bar_chart(results)
        st.pyplot(bar_fig)

    with col2:
        donut_fig = plot_donut_chart(results, title='Vote Distribution', chart_type='candidate')
        st.pyplot(donut_fig)

    st.subheader("Candidate-wise Votes")
    paginate_table(results)

    # Turnout by location
    location_consumer = create_kafka_consumer("aggregated_turnout_by_location")
    location_data = fetch_data_from_kafka(location_consumer)
    location_consumer.close()

    if location_data:
        location_result = pd.DataFrame(location_data)

        if {'state', 'count'}.issubset(location_result.columns):
            location_result = location_result.loc[
                location_result.groupby('state')['count'].idxmax()
            ]
            location_result = location_result.reset_index(drop=True)

            st.header("Location of Voters (Top Turnout by State)")
            st.table(location_result)
        else:
            st.warning("Location data does not have 'state' and 'count' columns.")
    else:
        st.info("No location turnout data available yet.")

# ---------- SIDEBAR ----------

# Sidebar layout
def sidebar():
    # Initialize last update time if not present in session state
    if st.session_state.get('last_update') is None:
        st.session_state['last_update'] = time.time()

    # Slider to control refresh interval
    refresh_interval = st.sidebar.slider("Refresh interval (seconds)", 5, 60, 10)
    st_autorefresh(interval=refresh_interval * 1000, key="auto")

    # Button to manually refresh data
    if st.sidebar.button('Refresh Data'):
        update_data()

# ---------- APP ENTRY POINT ----------

st.title("Realtime Election Voting Dashboard")

sidebar()
update_data()
