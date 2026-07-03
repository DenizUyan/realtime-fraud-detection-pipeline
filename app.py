import json
import pickle
import pandas as pd
import time
import streamlit as st
from kafka import KafkaConsumer

# 1. Sayfa Yapılandırması ve Koyu Tema Desteği
st.set_page_config(
    page_title="Real-Time Analytics Dashboard", 
    layout="wide",
    initial_sidebar_state="collapsed"
)

# Profesyonel görünüm için özel CSS
st.markdown("""
    <style>
    .block-container {padding-top: 2rem; padding-bottom: 0rem;}
    h1 {font-weight: 800; color: #F8F9FA;}
    h3 {font-weight: 600; color: #ADB5BD;}
    .stDataFrame {border: 1px solid #2D3139; border-radius: 4px;}
    </style>
""", unsafe_allow_html=True)

# Kurumsal Başlık Alanı
st.title("Real-Time Stream Analytics & Anomaly Detection Pipeline")
st.markdown("<p style='color:#6C757D; font-size:1.1rem; margin-top:-10px;'>Enterprise Fraud Monitoring & Risk Mitigation System</p>", unsafe_allow_html=True)
st.markdown("---")

# 2. ML Modelini Yükle
with open('model.pkl', 'rb') as f:
    model = pickle.load(f)

LOCATION_MAP = {'TR': 1, 'PL': 2, 'DE': 3, 'GB': 4}

# 3. Yönetici Metrik Alanları (Sabit)
metric_col1, metric_col2, metric_col3 = st.columns(3)

with metric_col1:
    total_metric = st.empty()
with metric_col2:
    anomaly_metric = st.empty()
with metric_col3:
    ratio_metric = st.empty()

st.markdown("<br>", unsafe_allow_html=True)
st.subheader("Live Transaction Stream Analysis")

# Canlı Tablo Alanı
table_spot = st.empty()

# Sayaçlar ve Veri Deposu (Session State)
if 'total_count' not in st.session_state:
    st.session_state.total_count = 0
    st.session_state.anomaly_count = 0
    st.session_state.all_txs = []

# 4. Kafka Bağlantısı
@st.cache_resource
def get_consumer():
    return KafkaConsumer(
        'financial_transactions',
        bootstrap_servers=['localhost:9092'],
        auto_offset_reset='latest',
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )

try:
    consumer = get_consumer()
except Exception as e:
    st.error(f"Kafka Connection Error: {e}")
    st.stop()

# Canlı Tüketim ve Analiz Döngüsü
for message in consumer:
    tx = message.value
    st.session_state.total_count += 1
    
    # Model Tahmini
    loc_code = LOCATION_MAP.get(tx['location'], 9)
    input_data = pd.DataFrame([{'amount': tx['amount'], 'location_code': loc_code}])
    prediction = model.predict(input_data)[0]
    
    status = "CRITICAL / RISK" if prediction == -1 else "APPROVED"
    if prediction == -1:
        st.session_state.anomaly_count += 1
        
    # Veriyi listeye ekleme (En güncel veri üstte)
    st.session_state.all_txs.insert(0, {
        "Timestamp": tx['timestamp'],
        "Transaction ID": tx['transaction_id'],
        "User ID": tx['user_id'],
        "Amount": f"{tx['amount']:.2f} PLN",
        "Location": tx['location'],
        "Security Status": status
    })
    
    st.session_state.all_txs = st.session_state.all_txs[:15]
    ratio = (st.session_state.anomaly_count / st.session_state.total_count) * 100
    
    # Metrikleri kurumsal bir dille güncelleme
    total_metric.metric(label="Total Processed Transactions", value=f"{st.session_state.total_count:,}")
    anomaly_metric.metric(
        label="Detected Anomalies (Fraud)", 
        value=st.session_state.anomaly_count, 
        delta=f"{st.session_state.anomaly_count} Flagged", 
        delta_color="inverse"
    )
    ratio_metric.metric(label="Anomaly Ratio", value=f"% {ratio:.2f}")
        
    # Tabloyu Güncelle
    df_display = pd.DataFrame(st.session_state.all_txs)
    table_spot.dataframe(df_display, use_container_width=True)
        
    time.sleep(0.05)