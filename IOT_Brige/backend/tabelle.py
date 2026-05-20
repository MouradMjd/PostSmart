from sqlalchemy import create_engine, Column, Integer, String, DateTime, Float, Boolean, desc
from sqlalchemy.orm import declarative_base, sessionmaker
from datetime import datetime, timezone


# --- DATABASE SETUP ---
DATABASE_URL = "sqlite:///database.db"
engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

# ===============================================================
# DEFINIZIONE TABELLE (MODELLI DATI)
# ===============================================================

# 1. TABELLA EVENTI (Log Storico per ML e Statistiche)
class EventLog(Base):
    __tablename__ = "event_logs"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    device_id = Column(String, nullable=False) # Es. "cassetta-001"
    
    # TIMESTAMP: Fondamentale per istogrammi e ML
    timestamp = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    
    event_type = Column(String) # "ritiro_utente", "consegna_pacco", "manomissione", "accesso_nfc"
    details = Column(String, nullable=True)
    
    # ACTOR: Chi ha fatto l'azione?
    actor_type = Column(String, nullable=False) # 'utente', 'postino', 'sistema'
    actor_id = Column(String, nullable=True)    # ID Telegram o UID Tag
    
    # ZONA: Per filtrare gli eventi per zona
    zone = Column(String, nullable=False)

    # ML Supervisionato
    is_anomaly = Column(Integer, default=0) 
    verified_by_user = Column(Boolean, default=False) 

# 2. TABELLA STATO CASSETTE (Configurazione e Stato Corrente)
class MailboxInfo(Base):
    __tablename__ = "mailbox_info"
    
    device_id = Column(String, primary_key=True) # Es. "cassetta-001"
    name = Column(String, nullable=False)        # Es. "Famiglia Rossi"
    address = Column(String, nullable=True)
    id_telegram = Column(String, nullable=True)  # Salvato come stringa
    
    # ZONA
    zone = Column(String, nullable=False)
    
    # --- NUOVO CAMPO DI SICUREZZA ---
    activation_code = Column(String, nullable=True) # Es. "A1B2"

    # COORDINATE
    position_lat = Column(Float, nullable=True)
    position_lon = Column(Float, nullable=True)
    
    # STATO ATTUALE
    tamper_status = Column(String, default="ok")     # "ok", "tampered"
    content_status = Column(String, default="vuoto") # "vuoto", "pacco", "lettera"

# 3. TABELLA TAG AUTORIZZATI
class AuthorizedTag(Base):
    __tablename__ = "authorized_tags"
    uid = Column(String, primary_key=True)
    owner = Column(String, nullable=False) # Es. "Poste Italiane"

Base.metadata.create_all(bind=engine)
