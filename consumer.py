import json
import pickle
import pandas as pd
from kafka import KafkaConsumer

# 1. Eğittiğimiz Makine Öğrenmesi modelini yüklüyoruz
with open('model.pkl', 'rb') as f:
    model = pickle.load(f)

# Lokasyon kodlarını modele uydurmak için sözlük (train_model.py ile senkronize)
LOCATION_MAP = {'TR': 1, 'PL': 2, 'DE': 3, 'GB': 4}

# 2. Kafka Consumer bağlantısını kuruyoruz (financial_transactions başlığını dinle)
# 2. Kafka Consumer bağlantısını kuruyoruz
consumer = KafkaConsumer(
    'financial_transactions',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='latest',
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))  # <- serializer yerine deserializer yaptık
)

print("🕵️‍♂️ Canlı Anomali Dedektörü devrede... Veri hattı dinleniyor...\n")

try:
    for message in consumer:
        tx = message.value
        
        # Lokasyon kodunu sayıya çevir, listede yoksa '9' (diğer) ata
        loc_code = LOCATION_MAP.get(tx['location'], 9)
        
        # Modelin beklediği formatta mini bir veri çerçevesi (DataFrame) oluşturuyoruz
        input_data = pd.DataFrame([{
            'amount': tx['amount'],
            'location_code': loc_code
        }])
        
        # Isolation Forest tahmini: 1 = Normal, -1 = Anomali
        prediction = model.predict(input_data)[0]
        
        # Sonucu ekrana şık bir şekilde basalım
        if prediction == -1:
            print(f"🚨 [KIRMIZI ALARM] Şüpheli İşlem Yakalandı!")
            print(f"   ID: {tx['transaction_id']} | Tutar: {tx['amount']} | Lokasyon: {tx['location']} | Kullanıcı: {tx['user_id']}\n")
        else:
            print(f"✅ [TEMİZ] ID: {tx['transaction_id']} | Tutar: {tx['amount']} | Lokasyon: {tx['location']}")
            
except KeyboardInterrupt:
    print("\n🛑 Dedektör durduruldu.")