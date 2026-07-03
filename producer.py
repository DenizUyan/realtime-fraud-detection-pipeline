import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer

# 1. Lokalimizdeki Kafka Broker'a bağlantı kuruyoruz
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC_NAME = 'financial_transactions'

def generate_transaction():
    """Gerçekçi ve canlı finansal işlem verisi üretir."""
    user_id = f"USER_{random.randint(1000, 9999)}"
    device_id = f"DEV_{random.randint(10, 99)}"
    
    # %95 normal işlem, %5 şüpheli işlem (Anomali/Fraud) üretiyoruz
    if random.random() > 0.05:
        # Normal Harcama Senaryosu
        amount = round(random.uniform(10.0, 500.0), 2)
        location = random.choice(['TR', 'PL', 'DE', 'GB'])
        is_anomaly_ground_truth = 0
    else:
        # Anomali Senaryosu: Çok yüksek tutar veya riskli lokasyon
        amount = round(random.uniform(5000.0, 15000.0), 2)
        location = random.choice(['KY', 'NK'])  # Şüpheli kıyı bankaları / bölgeler
        is_anomaly_ground_truth = 1

    return {
        "transaction_id": f"TXN_{int(time.time() * 1000)}",
        "user_id": user_id,
        "device_id": device_id,
        "amount": amount,
        "location": location,
        "timestamp": datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        "label": is_anomaly_ground_truth  # Modelin başarısını ölçmek için gerçek etiket
    }

if __name__ == "__main__":
    print("🚀 Canlı veri üretimi ve Kafka akışı başlatılıyor...")
    try:
        while True:
            tx = generate_transaction()
            # Veriyi Kafka'daki başlığa (topic) gönderiyoruz
            producer.send(TOPIC_NAME, value=tx)
            print(f"📡 Gönderildi -> ID: {tx['transaction_id']} | Tutar: {tx['amount']} TL/PLN | Lokasyon: {tx['location']}")
            
            # Canlı akış hissi için rastgele bekleme süresi (0.2 - 0.8 saniye)
            time.sleep(random.uniform(0.2, 0.8))
    except KeyboardInterrupt:
        print("\n🛑 Akış kullanıcı tarafından durduruldu.")
    finally:
        producer.close()