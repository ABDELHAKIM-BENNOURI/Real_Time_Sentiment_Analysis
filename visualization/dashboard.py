import streamlit as st
import pandas as pd
import time
import os
import json
from kafka import KafkaConsumer
from collections import deque
import plotly.express as px
import plotly.graph_objects as go
from textblob import TextBlob
from datetime import datetime

# --- CONFIGURATION ---
st.set_page_config(
    page_title="Premier League Pulse | Expert Analytics",
    page_icon="⚽",
    layout="wide",
    initial_sidebar_state="expanded"
)

KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka:9092')
TOPIC_NAME = os.getenv('KAFKA_TOPIC', 'youtube_comments')

# --- PROFESSIONAL THEME & CSS ---
def load_design_system():
    st.markdown("""
        <style>
        @import url('https://fonts.googleapis.com/css2?family=Outfit:wght@300;400;600;700&display=swap');
        
        :root {
            --bg-primary: #040507;
            --bg-secondary: #0D1117;
            --accent-primary: #58A6FF;
            --accent-secondary: #BC8CF2;
            --text-main: #C9D1D9;
            --glass-bg: rgba(22, 27, 34, 0.6);
            --border-color: rgba(255, 255, 255, 0.1);
        }

        .stApp {
            background: radial-gradient(circle at top right, #1a1e2e, #040507);
            color: var(--text-main);
            font-family: 'Outfit', sans-serif;
        }
        
        /* Glassmorphism Containers */
        [data-testid="stMetric"] {
            background: var(--glass-bg) !important;
            backdrop-filter: blur(10px);
            border: 1px solid var(--border-color) !important;
            padding: 20px !important;
            border-radius: 16px !important;
            box-shadow: 0 8px 32px 0 rgba(0, 0, 0, 0.3) !important;
        }
        
        /* Custom Card Class */
        .premium-card {
            background: var(--glass-bg);
            backdrop-filter: blur(10px);
            border: 1px solid var(--border-color);
            padding: 20px;
            border-radius: 16px;
            margin-bottom: 20px;
        }
        
        /* Headers */
        h1, h2, h3 {
            font-family: 'Outfit', sans-serif !important;
            font-weight: 700 !important;
        }
        
        .main-title {
            background: linear-gradient(135deg, #58A6FF 0%, #BC8CF2 100%);
            -webkit-background-clip: text;
            -webkit-text-fill-color: transparent;
            font-size: 3.2rem !important;
            font-weight: 800 !important;
            letter-spacing: -1.5px !important;
            margin-bottom: 0px !important;
        }
        
        /* Chat Feed Styling */
        .chat-container {
            background: rgba(13, 17, 23, 0.5);
            border: 1px solid var(--border-color);
            border-radius: 16px;
            padding: 15px;
            max-height: 800px;
            overflow-y: auto;
        }
        
        .chat-bubble {
            padding: 12px 18px;
            border-radius: 14px;
            margin-bottom: 12px;
            font-size: 0.9rem;
            border: 1px solid rgba(255,255,255,0.03);
            transition: transform 0.2s ease;
        }
        .chat-bubble:hover { transform: translateX(5px); }
        
        .chat-pos { background: rgba(35, 134, 54, 0.1); border-left: 5px solid #238636; }
        .chat-neg { background: rgba(248, 81, 73, 0.1); border-left: 5px solid #f85149; }
        .chat-neu { background: rgba(139, 148, 158, 0.05); border-left: 5px solid #8b949e; }
        
        .author-info {
            font-weight: 700;
            color: #58A6FF;
            font-size: 0.8rem;
            margin-bottom: 5px;
            display: flex;
            justify-content: space-between;
        }
        
        .timestamp { color: #8b949e; font-weight: 400; }

        /* Sidebar stats */
        .sidebar-stat {
            background: rgba(22, 27, 34, 0.8);
            padding: 12px;
            border-radius: 12px;
            margin-bottom: 10px;
            border: 1px solid var(--border-color);
        }
        
        .top-author-item {
            display: flex;
            justify-content: space-between;
            padding: 8px 0;
            border-bottom: 1px solid rgba(255,255,255,0.05);
            font-size: 0.85rem;
        }
        </style>
    """, unsafe_allow_html=True)

load_design_system()

# --- ANALYTICS UTILS ---
def analyze_sentiment(text):
    if not text: return 'Neutral'
    text_lower = text.lower()
    
    positive_keywords = [
        'goal', 'gol', 'scored', 'score', 'scoring', 'assist', 'mo salah', 'skiller', 'skills', 'baller',
        'what a goal', 'screamer', 'banger', 'header', 'power shot', 'oh my god', 'oh my gosh',
        'win', 'winning', 'lead', 'leading', 'ahead', 'th best', 'god player', 'arni slot', 'la la la la la',
        'dominating', 'control', 'clean sheet', 'god takle', 'wow', 'gg', 'alison', 'szobozlai',
        'great', 'amazing', 'brilliant', 'fantastic', 'excellent', 'golden boy', 'on fire',
        'world class', 'top class', 'class', 'unreal', 'insane', 
        'come on', 'cmon', "let's go", 'vamos', 'well played', 
        'nice one', 'love this team', 'proud', 'respect', 'reds', 'never walk alone', 'wirtz', 'ekitike', 'virgil',
        '🔥', '💪', '⚽', '👏', '😍'
    ]

    negative_keywords = [
        'concede', 'conceded', 'own goal', 'error', 'mistake', 'howler', 'blunder',
        'lose', 'losing', 'loser', 'bottled', 'dominated', 'struggling', 'collapse',
        'bad', 'terrible', 'awful', 'poor', 'useless', 'trash', 'rubbish', 'pathetic',
        'disaster', 'embarrassing', 'shambles', 'ref', 'referee', 'var', 'robbed', 
        'cheated', 'corrupt', 'joke decision', 'pain', 'hate this', 'so bad', 
        'wake up', 'sack', 'bench him', '😡', '🤬', '💩', '👎'
    ]

    pos_count = sum(1 for w in positive_keywords if w in text_lower)
    neg_count = sum(1 for w in negative_keywords if w in text_lower)
    
    if pos_count > neg_count: return 'Positive'
    elif neg_count > pos_count: return 'Negative'
    
    polarity = TextBlob(text).sentiment.polarity
    if polarity > 0.1: return 'Positive'
    elif polarity < -0.1: return 'Negative'
    return 'Neutral'

def extract_keywords(text):
    text_lower = text.lower()
    match_keywords = [
        'goal', 'offside', 'var', 'penalty', 'yellow', 'red', 'save', 
        'shot', 'corner', 'foul', 'ref', 'sack', 'bench', 'sub', 'assist'
    ]
    return [k for k in match_keywords if k in text_lower]

# --- SESSION STATE ---
if 'comments' not in st.session_state:
    st.session_state.comments = deque(maxlen=200)
if 'sentiment_counts' not in st.session_state:
    st.session_state.sentiment_counts = {'Positive': 0, 'Negative': 0, 'Neutral': 0}
if 'video_counts' not in st.session_state:
    st.session_state.video_counts = {}
if 'keyword_counts' not in st.session_state:
    st.session_state.keyword_counts = {}
if 'author_counts' not in st.session_state:
    st.session_state.author_counts = {}
if 'start_time' not in st.session_state:
    st.session_state.start_time = datetime.now()
if 'history' not in st.session_state:
    st.session_state.history = deque(maxlen=100)

# --- DATA INGESTION ---
@st.cache_resource
def get_consumer():
    try:
        return KafkaConsumer(
            TOPIC_NAME,
            bootstrap_servers=KAFKA_BROKER,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest',
            enable_auto_commit=True,
            consumer_timeout_ms=500
        )
    except: return None

def bridge_kafka():
    consumer = get_consumer()
    if not consumer: return
    try:
        batch = consumer.poll(timeout_ms=500, max_records=50)
        for tp, records in batch.items():
            for record in records:
                msg = record.value
                content = msg.get('messageContent', '')
                sentiment = analyze_sentiment(content)
                author = msg.get('authorName', 'User')
                
                # In-memory analytics
                st.session_state.sentiment_counts[sentiment] += 1
                st.session_state.author_counts[author] = st.session_state.author_counts.get(author, 0) + 1
                
                found_k = extract_keywords(content)
                for k in found_k:
                    st.session_state.keyword_counts[k] = st.session_state.keyword_counts.get(k, 0) + 1
                
                vid = msg.get('videoId', 'Live')
                st.session_state.video_counts[vid] = st.session_state.video_counts.get(vid, 0) + 1
                
                entry = {
                    'author': author,
                    'text': content,
                    'sentiment': sentiment,
                    'time': datetime.now().strftime("%H:%M:%S")
                }
                st.session_state.comments.appendleft(entry)
                
                # Update history (smoothed trend data)
                st.session_state.history.append({
                    'time': datetime.now(),
                    'pos': st.session_state.sentiment_counts['Positive'],
                    'neg': st.session_state.sentiment_counts['Negative'],
                    'neu': st.session_state.sentiment_counts['Neutral'],
                })
    except: pass

bridge_kafka()

# --- SIDEBAR ---
with st.sidebar:
    st.image("https://upload.wikimedia.org/wikipedia/en/f/f2/Premier_League_Logo.svg", width=120)
    st.markdown("<h2 style='text-align:center;'>PULSE CORE</h2>", unsafe_allow_html=True)
    
    uptime = (datetime.now() - st.session_state.start_time).seconds
    st.markdown(f"""
    <div class='sidebar-stat'>
        <small style='color:#8b949e'>SYSTEM UPTIME</small><br>
        <span style='font-size:1.2rem; font-weight:700;'>{uptime // 60}m {uptime % 60}s</span>
    </div>
    <div class='sidebar-stat'>
        <small style='color:#8b949e'>DATA THROUGHPUT</small><br>
        <span style='font-size:1.2rem; font-weight:700;'>{sum(st.session_state.sentiment_counts.values())} msgs</span>
    </div>
    """, unsafe_allow_html=True)
    
    st.markdown("### Top Contributors")
    top_authors = sorted(st.session_state.author_counts.items(), key=lambda x: x[1], reverse=True)[:5]
    for auth, count in top_authors:
        st.markdown(f"""
        <div class='top-author-item'>
            <span>{auth}</span>
            <span style='color:#58A6FF; font-weight:700;'>{count}</span>
        </div>
        """, unsafe_allow_html=True)

# --- MAIN DASHBOARD ---
head_col, icon_col = st.columns([4, 1])
with head_col:
    st.markdown("<h1 class='main-title'>Premier League Pulse</h1>", unsafe_allow_html=True)
    st.markdown("<p style='color:#8b949e; font-size:1.1rem; margin-top:-10px;'>Advanced Live Sentiment Analytics & Fan Intelligence</p>", unsafe_allow_html=True)

# KPI ROW
total = sum(st.session_state.sentiment_counts.values())
pos = st.session_state.sentiment_counts['Positive']
neg = st.session_state.sentiment_counts['Negative']
neu = st.session_state.sentiment_counts['Neutral']
score = int((pos / (pos + neg + 0.0001) * 100)) if (pos+neg) > 0 else 0

k1, k2, k3, k4 = st.columns(4)
k1.metric("Live Insights", total)
k2.metric("Positive Vibe", f"{int(pos/total*100) if total > 0 else 0}%", "↑")
k3.metric("Negative Vibe", f"{int(neg/total*100) if total > 0 else 0}%", "↓", delta_color="inverse")
k4.metric("Fan Sentiment", f"{score}/100")

st.markdown("---")

# ANALYTICS GRID
col_left, col_right = st.columns([2, 1])

with col_left:
    # Charts Top Row
    c1, c2 = st.columns(2)
    
    with c1:
        st.markdown("### Sentiment Composition")
        fig_donut = px.pie(
            names=['Positive', 'Negative', 'Neutral'],
            values=[pos, neg, neu],
            hole=0.6,
            color=['Positive', 'Negative', 'Neutral'],
            color_discrete_map={'Positive': '#238636', 'Negative': '#f85149', 'Neutral': '#8b949e'}
        )
        fig_donut.update_layout(
            margin=dict(l=0, r=0, t=0, b=0),
            height=250,
            showlegend=False,
            paper_bgcolor='rgba(0,0,0,0)',
            plot_bgcolor='rgba(0,0,0,0)'
        )
        st.plotly_chart(fig_donut, use_container_width=True)

    with c2:
        st.markdown("### Trending Topics")
        df_k = pd.DataFrame([{'Keyword': k.upper(), 'Count': v} for k, v in st.session_state.keyword_counts.items()])
        if not df_k.empty:
            df_k = df_k.sort_values('Count', ascending=True).tail(6)
            fig_k = px.bar(df_k, x='Count', y='Keyword', orientation='h', 
                           color_discrete_sequence=['#58A6FF'])
            fig_k.update_layout(
                margin=dict(l=0, r=0, t=0, b=0),
                height=250,
                xaxis={'showgrid': False, 'visible': False},
                yaxis={'showgrid': False},
                paper_bgcolor='rgba(0,0,0,0)',
                plot_bgcolor='rgba(0,0,0,0)',
                font={'color': '#8b949e'}
            )
            st.plotly_chart(fig_k, use_container_width=True)
        else:
            st.info("Detecting match events...")

    # Timeline Row
    st.markdown("### Sentiment Evolution (Smoothed)")
    if len(st.session_state.history) > 5:
        df_h = pd.DataFrame(list(st.session_state.history))
        # Add rolling average for "smoothing"
        df_h['pos_smooth'] = df_h['pos'].rolling(window=5).mean()
        df_h['neg_smooth'] = df_h['neg'].rolling(window=5).mean()
        
        fig_h = go.Figure()
        fig_h.add_trace(go.Scatter(x=df_h['time'], y=df_h['pos_smooth'], name="Positivity", 
                                  line=dict(color='#238636', width=4, shape='spline')))
        fig_h.add_trace(go.Scatter(x=df_h['time'], y=df_h['neg_smooth'], name="Negativity", 
                                  line=dict(color='#f85149', width=4, shape='spline')))
        
        # Check for Peaks (Pulse Peaks)
        diff = df_h['pos'].diff().tail(1).iloc[0] if len(df_h) > 1 else 0
        if diff > 5: # Sudden jump in positivity
            st.toast("🔥 PULSE SPIKE DETECTED! Possible Goal?", icon="⚽")

        fig_h.update_layout(
            height=320, 
            margin=dict(l=0, r=0, t=10, b=0), 
            paper_bgcolor='rgba(0,0,0,0)', 
            plot_bgcolor='rgba(0,0,0,0)',
            font={'color': '#8b949e'},
            legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
            xaxis={'showgrid': False},
            yaxis={'showgrid': False}
        )
        st.plotly_chart(fig_h, use_container_width=True)

with col_right:
    st.markdown("### 💬 Live Analysis Feed")
    st.markdown("<div class='chat-container'>", unsafe_allow_html=True)
    
    for c in list(st.session_state.comments)[:25]:
        s_style = "chat-neu"
        if c['sentiment'] == 'Positive': s_style = "chat-pos"
        elif c['sentiment'] == 'Negative': s_style = "chat-neg"
        
        st.markdown(f"""
        <div class="chat-bubble {s_style}">
            <div class="author-info">
                <span>{c['author']}</span>
                <span class="timestamp">{c['time']}</span>
            </div>
            {c['text']}
        </div>
        """, unsafe_allow_html=True)
    
    if not st.session_state.comments:
        st.write("Listening for engine updates...")
    st.markdown("</div>", unsafe_allow_html=True)

# AUTO REFRESH
time.sleep(1.5)
st.rerun()
