import os
import pandas as pd
import numpy as np
from sqlalchemy import create_engine
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report
from sklearn.preprocessing import LabelEncoder
import joblib
import json

# Percorsi file
script_dir = os.path.dirname(os.path.abspath(__file__))
db_path = os.path.join(script_dir, 'database.db')
DATABASE_URL = f"sqlite:///{db_path}"
MODEL_FILE = os.path.join(script_dir, 'anomaly_model.joblib')

def train_supervised_model():
    print("🔌 Connessione al database...")

    if not os.path.exists(db_path):
        print("❌ ERRORE: Il file database.db non esiste!")
        return None, None
    
    engine = create_engine(DATABASE_URL)
    
    try:
        # 1. Carichiamo SOLO i dati etichettati/verificati (verified_by_user = 1)
        # Nel seed abbiamo messo verified_by_user=True per tutto, quindi va bene.
        query = "SELECT * FROM event_logs WHERE verified_by_user = 1"
        df = pd.read_sql(query, engine)
    except Exception as e:
        print(f"❌ Errore lettura DB: {e}")
        return None, None
    
    if df.empty:
        print("⚠️ Nessun dato verificato.")
        return None, None

    print(f"📊 Dati caricati: {len(df)} eventi.")

    # 2. FEATURE ENGINEERING (Trasformazione Dati)
    # Dobbiamo replicare esattamente la logica delle anomalie
    
    # A. Ordina per dispositivo e tempo (fondamentale per il calcolo del delta tempo)
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    df = df.sort_values(by=['device_id', 'timestamp'])

    # B. Calcolo Tempo dall'ultimo evento (time_since_last_event)
    # Raggruppa per cassetta e calcola la differenza in secondi col rigo precedente
    df['time_since_last_event'] = df.groupby('device_id')['timestamp'].diff().dt.total_seconds()
    df['time_since_last_event'] = df['time_since_last_event'].fillna(3600) # Se è il primo evento, fingiamo sia passata 1 ora

    # C. Feature Temporali (Ciclo orario + Giorno settimana)
    df['hour'] = df['timestamp'].dt.hour
    df['day_of_week'] = df['timestamp'].dt.dayofweek # 0=Lun, 6=Dom    
    df['hour_sin'] = np.sin(2 * np.pi * df['hour'] / 24.0)
    df['hour_cos'] = np.cos(2 * np.pi * df['hour'] / 24.0)
    # 1 se è il postino, 0 se è l'utente (o altro)
    # Questo permette al modello di capire "Domenica + Postino = MALE", "Domenica + Utente = BENE"
    df['is_postino'] = df['actor_type'].apply(lambda x: 1 if x == 'postino' else 0)

    le = LabelEncoder()
    df['device_id_encoded'] = le.fit_transform(df['device_id']) # Trasforma stringhe in numeri

    # --- ASSEGNAZIONE PESI (LOGICA ROBUSTA) ---
    # Di base peso 50 (Assumiamo che tutto sia importante)
    df['sample_weight'] = 50.0

    # Se è un dato generato automaticamente dal seed (ha il tag [AUTO]), abbassiamo il peso a 1.
    # Questo significa che i dati reali (senza tag) varranno 50 volte di più.
    if 'details' in df.columns:
        # Cerca la stringa [AUTO] nei dettagli.
        # na=False gestisce eventuali campi vuoti (che saranno considerati Reali -> peso 50)
        is_auto = df['details'].str.contains(r"\[AUTO\]", case=False, regex=True, na=False)
        df.loc[is_auto, 'sample_weight'] = 1.0

    # 3. SELEZIONE FEATURE X e TARGET y
    features = ['hour_sin', 'hour_cos', 'day_of_week', 'time_since_last_event', 'is_postino', 'device_id_encoded']
    X = df[features]
    y = df['is_anomaly'] # 0 o 1
    weights = df['sample_weight'] # Estraiamo i pesi

    # 4. ADDESTRAMENTO
    print("🧠 Addestramento RandomForest in corso...")
    # Usiamo RandomForest perché gestisce bene regole miste (Orario + Giorno + Sequenza)
    model = RandomForestClassifier(n_estimators=100, random_state=42, class_weight='balanced')
    model.fit(X, y, sample_weight=weights)

    # Report rapido
    print("\n--- Report Performance ---")
    print(classification_report(y, model.predict(X)))

    # 5. SALVATAGGIO (Salva SIA il modello CHE l'encoder)
    joblib.dump(model, MODEL_FILE)
    joblib.dump(le, os.path.join(script_dir, 'device_encoder.joblib'))
    print("✅ Modello e Encoder salvati")

    return model, le

if __name__ == "__main__":
    train_supervised_model()