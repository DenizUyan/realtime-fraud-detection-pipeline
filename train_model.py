import pickle
import pandas as pd
import numpy as np
from sklearn.ensemble import IsolationForest

print("🧠 Model eğitim verisi simüle ediliyor...")

# Modelin normal harcama alışkanlıklarını öğrenmesi için temiz veri üretiyoruz
# Gerçek hayatta bunu geçmiş geçmiş banka verilerinden çekerdik
normal_amounts = np.random.uniform(10.0, 500.0, 5000)
# Kategorik lokasyonları basitçe sayısal verilere eşliyoruz (TR: 1, PL: 2, DE: 3, GB: 4, Diğer: 9)
normal_locations = np.random.choice([1, 2, 3, 4], 5000)

df_train = pd.DataFrame({
    'amount': normal_amounts,
    'location_code': normal_locations
})

# Isolation Forest modelini tanımlıyoruz
# contamination=0.05 (%5 anomali oranı beklediğimizi söylüyoruz)
model = IsolationForest(n_estimators=100, contamination=0.05, random_state=42)

print("🏋️‍♂️ Model eğitiliyor (Isolation Forest)...")
model.fit(df_train)

# Modeli canlı consumer script'inde kullanmak üzere kaydediyoruz
with open('model.pkl', 'wb') as f:
    pickle.dump(model, f)

print("💾 Model 'model.pkl' olarak başarıyla kaydedildi!")