# =================================================================
# PROGETTO: PostaSmart Connect - Bridge & Bot v2.5 (Parallelizzato Fidelity)
# ARCHITETTURA: Multi-Threaded su base main_bot1.py ESATTA
# =================================================================

import io
import os
import logging
import asyncio
import uuid 
from datetime import datetime, timedelta, timezone
from PIL import Image, ImageDraw, ImageFont
import threading
import time
import cv2
from matplotlib import pyplot as plt
import numpy as np
import easyocr
import paho.mqtt.client as mqtt
from sqlalchemy import desc
from telegram import Update, Bot, InlineKeyboardButton, InlineKeyboardMarkup, ReplyKeyboardMarkup, ReplyKeyboardRemove
from telegram.ext import Application, CommandHandler, CallbackQueryHandler, ContextTypes
from telegram.ext import ConversationHandler, MessageHandler, filters
from ultralytics import YOLO
from collections import Counter
import re 
import json 
from geopy.geocoders import Nominatim
import joblib
import pandas as pd
from concurrent.futures import ThreadPoolExecutor # <--- MODIFICA 1: IMPORT NECESSARIO

from anomaly_detector import train_supervised_model
from tabelle import SessionLocal, MailboxInfo, EventLog, AuthorizedTag

# --- CONFIGURAZIONE ---
VALID_ZONES = [
    "Modena_Est", 
    "Modena_Ovest", 
    "Modena_Nord", 
    "Modena_Sud", 
    "Modena-Enzo-Ferrari"
]

import os
from dotenv import load_dotenv

# Carica le variabili dal file .env
load_dotenv()

# --- CONFIGURAZIONE DA VARIABILI D'AMBIENTE ---
LOCAL_MQTT_BROKER_IP = os.getenv("LOCAL_MQTT_BROKER_IP", "127.0.0.1")
LOCAL_MQTT_PORT = int(os.getenv("LOCAL_MQTT_PORT", 1883))
BASE_TOPIC = os.getenv("BASE_TOPIC", "postasmart")

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_GROUP_ID_ALERTS = os.getenv("TELEGRAM_GROUP_ID_ALERTS")

if not TELEGRAM_BOT_TOKEN:
    raise ValueError("ERRORE: TELEGRAM_BOT_TOKEN non trovato nel file .env")

# --- LOGGING ---
logging.basicConfig(format="%(asctime)s - %(name)s - %(levelname)s - %(message)s", level=logging.INFO)
logger = logging.getLogger(__name__)

# --- MODIFICA 2: CONFIGURAZIONE PARALLELISMO ---
executor = ThreadPoolExecutor(max_workers=4)
inventory_lock = threading.Lock()

# INVENTARIO VOLATILE DELLE CASETTE
mailbox_inventory = {}

# TRACCIAMENTO RICHIESTE MANUALI FOTO
manual_photo_requests = set()
manual_requests_lock = threading.Lock()

# --- EVENT LOOP GLOBALE ---
global_event_loop = None

print("Caricamento del modello YOLOv8 in corso...")
yolo_model = YOLO('best.pt') 
print("Modello YOLO pronto.")

# --- INIZIALIZZAZIONE MODELLO ANOMALIE ---
script_dir = os.path.dirname(os.path.abspath(__file__))
device_encoder = None

try:
    model_path = os.path.join(script_dir, 'anomaly_model.joblib')
    encoder_path = os.path.join(script_dir, 'device_encoder.joblib')

    anomaly_model = joblib.load(model_path)
    device_encoder = joblib.load(encoder_path)
    logger.info("✅ Modello Anomaly Detection caricato con successo.")
except Exception as e:
    anomaly_model = None
    logger.error(f"❌ Errore caricamento modello anomaly: {e}. Esegui anomaly_detector.py")

geolocator = Nominatim(user_agent="postasmart_bot_v2")

# --- INIZIALIZZAZIONE GLOBALE BOT ---
telegram_bot = Bot(token=TELEGRAM_BOT_TOKEN)

# ===============================================================
# UTILITY DATABASE
# ===============================================================

def log_event(device_id, event_type, actor_type, actor_id=None, details=None, zone=None):
    """Log intelligente: cerca la zona se non viene fornita"""
    db = SessionLocal()
    try:
        if not zone:
            try:
                device = db.query(MailboxInfo).filter_by(device_id=device_id).first()
                if device:
                    zone = device.zone
                else:
                    zone = "Sconosciuta"
            except:
                zone = "Sconosciuta"

        new_event = EventLog(
            device_id=device_id,
            event_type=event_type,
            actor_type=actor_type,
            actor_id=actor_id,
            details=details,
            zone=zone 
        )
        db.add(new_event)
        db.commit()
        evt_id = new_event.id 
        check_for_anomaly(evt_id)
    finally:
        db.close()

def get_last_opener(device_id):
    """Trova chi ha effettuato l'ultimo accesso NFC su questa cassetta"""
    session = SessionLocal()
    last_event = session.query(EventLog).filter(
        EventLog.device_id == device_id,
        EventLog.event_type.in_(["accesso_nfc", "ritiro_utente", "richiesta_apertura"])
    ).order_by(desc(EventLog.timestamp)).first()
    session.close()
    
    if last_event and last_event.actor_id:
        return last_event.actor_id
    return "Sconosciuto"


# ===============================================================
# GESTIONE MQTT (PARALLELIZZATA)
# ===============================================================

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        logger.info(f"Connesso al Broker! Ascolto universale su '{BASE_TOPIC}/#'")
        client.subscribe(f"{BASE_TOPIC}/+/status/#")
        client.subscribe(f"{BASE_TOPIC}/+/nfc/request")
        client.subscribe(f"{BASE_TOPIC}/+/image/raw")
    else:
        logger.error(f"Connessione fallita: {rc}")

# --- MODIFICA 3: Logica originale spostata in funzione worker ---
def process_mqtt_event(topic, payload_bytes):
    """
    Contiene la logica originale di on_message, adattata per girare nei thread.
    Sostituisce 'msg.topic' con 'topic' e 'msg.payload' con 'payload_bytes'.
    """
    topic_parts = topic.split('/')
    
    if len(topic_parts) < 3: return
    device_id = topic_parts[1] 

    # Gestione Immagine per Analisi
# Gestione Immagine per Analisi
    if "image/raw" in topic:
        image_bytes = payload_bytes
        # --- INIZIO MODIFICA GESTIONE MANUALE ---
        is_manual_request = False
        with manual_requests_lock:

            if device_id in manual_photo_requests:
                is_manual_request = True
                manual_photo_requests.remove(device_id)
        
        # Carichiamo la sessione e i dati della cassetta subito, ci serviranno per entrambi i casi
        session = SessionLocal()
        mailbox = session.query(MailboxInfo).filter_by(device_id=device_id).first()
        
        if not mailbox or not mailbox.id_telegram:
            session.close()
            return

        # Definiamo la tastiera di controllo una volta sola per riutilizzarla
        keyboard_manomissione = [
            [InlineKeyboardButton("📸 Richiedi altra foto", callback_data=f"req_photo_{device_id}")],
            [InlineKeyboardButton("✅ Falso Allarme (Spegni)", callback_data=f"false_alarm_{device_id}_{mailbox.zone}")],
            [InlineKeyboardButton("⚠️ Conferma Danno", callback_data=f"confirm_tamper_{device_id}")]
        ]
        markup_manomissione = InlineKeyboardMarkup(keyboard_manomissione)

        # CASO 1: Richiesta Manuale (Utente ha premuto il bottone)
        if is_manual_request:
            logger.info(f"Gestione richiesta FOTO MANUALE per {device_id}")
            # 1. Manda la foto
            asyncio.run_coroutine_threadsafe(
                send_telegram_photo(mailbox.id_telegram, payload_bytes, "📸 **Ecco la foto richiesta** (Live)"), 
                global_event_loop
            )
            
            # 2. SE è in manomissione, rimanda subito il menu sotto la foto
            if mailbox.tamper_status == "tampered":
                asyncio.run_coroutine_threadsafe(
                    telegram_bot.send_message(
                        chat_id=mailbox.id_telegram, 
                        text="⚠️ **SISTEMA IN ALLARME**\nScegli come procedere:", 
                        reply_markup=markup_manomissione, 
                        parse_mode='Markdown'
                    ),
                    global_event_loop
                )
            
            session.close()
            return 

        # CASO 2: Allarme in corso (Foto automatica/evento tamper)
        if mailbox.tamper_status == "tampered":
            logger.info(f"Stato allarme attivo su {device_id}: invio sequenza foto + menu.")
            
            # 1. Inviamo la foto
            caption_foto = f"📸 **Istantanea dalla cassetta: {mailbox.name}**"
            asyncio.run_coroutine_threadsafe(
                send_telegram_photo(mailbox.id_telegram, payload_bytes, caption_foto), 
                global_event_loop
            )

            # 2. Inviamo il menu di controllo
            testo_allarme = (f"⚠️ **RILEVATA MANOMISSIONE**\n\n"
                             f"Cosa vuoi fare per la cassetta `{device_id}`?")
            
            asyncio.run_coroutine_threadsafe(
                telegram_bot.send_message(
                    chat_id=mailbox.id_telegram, 
                    text=testo_allarme, 
                    reply_markup=markup_manomissione, 
                    parse_mode='Markdown'
                ),
                global_event_loop
            )
            
            session.close()
            return
        
        # --- FINE MODIFICA GESTIONE MANUALE ---
        
        save_folder = "immagini_ricevute"
        try:
            if not os.path.exists(save_folder): os.makedirs(save_folder)
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            file_path = os.path.join(save_folder, f"{device_id}_{timestamp}.jpg")
            with open(file_path, "wb") as image_file: image_file.write(image_bytes)
            logger.info(f"Immagine da {device_id} salvata in '{file_path}'")
        except Exception as e:
            logger.error(f"Errore durante il salvataggio dell'immagine: {e}")

        # Chiamata a funzione YOLO (ora thread-safe internamente)
        new_items, removed_items, total_items_now = process_image_with_yolo_and_ocr(device_id, image_bytes)
        
        session = SessionLocal()
        mailbox = session.query(MailboxInfo).filter_by(device_id=device_id).first()
        
        if mailbox:
            mailbox_name_str = mailbox.name
            # LETTURA PROTETTA LOCK
            with inventory_lock:
                current_items = mailbox_inventory.get(device_id, [])
            
            ids_only = [item['id'] for item in current_items]
            
            mailbox.content_status = json.dumps(ids_only)
            user_id_to_notify = int(mailbox.id_telegram) if mailbox.id_telegram else None
            session.commit()
        else:
            user_id_to_notify = None
            session.close() 
            return

        session.close() 
        
        if not user_id_to_notify: return
        
        opener_name = get_last_opener(device_id)

# --- LOGICA NOTIFICA UNIFICATA (VERSIONE ROBUSTA) ---
        opener_name = get_last_opener(device_id)
        testo_consegna = ""
        testo_ritiro = ""

        # 1. Analisi Nuovi Arrivi
        if new_items:
            log_event(device_id, "consegna", actor_type="postino", actor_id=opener_name, details=f"{len(new_items)} oggetti")
            counts = Counter([item['type'] for item in new_items])
            testo_consegna = "\n📬 **Nuovi Arrivi:**"
            for it_type, count in counts.items():
                testo_consegna += f"\n- {count} x {it_type.capitalize()}"

        # 2. Analisi Rimozioni (Indipendente dall'if sopra)
        if removed_items:
            log_event(device_id, "ritiro_utente", actor_type="utente", actor_id=opener_name, details=f"{len(removed_items)} rimossi")
            counts = Counter([item['type'] for item in removed_items])
            testo_ritiro = "\n✅ **Oggetti Ritratti:**"
            for it_type, count in counts.items():
                testo_ritiro += f"\n- {count} x {it_type.capitalize()}"

        # 3. Costruzione e Invio Messaggio
        if testo_consegna or testo_ritiro:
            messaggio_completo = (
                f"🔄 **Aggiornamento: {mailbox_name_str}**\n"
                f"{testo_consegna}"
                f"{testo_ritiro}\n\n"
                f"👤 Operazione di: **{opener_name}**"
            )
            
            logger.info(f"Inviando notifica unificata a {user_id_to_notify}...")
            
            asyncio.run_coroutine_threadsafe(
                send_telegram_photo(user_id_to_notify, image_bytes, messaggio_completo), 
                global_event_loop
            )
        else:
            logger.info("Nessun cambiamento rilevato, nessun messaggio inviato.")

        return # Esce dalla funzione dopo l'invio
    
    # Gestione Stringhe
    try:
        payload_str = payload_bytes.decode('utf-8')
    except:
        return

    if "nfc/request" in topic:
        tag_uid = payload_str
        logger.info(f"Ricevuta richiesta NFC da {device_id} con UID: {tag_uid}")
        
        db = SessionLocal()
        tag_info = db.query(AuthorizedTag).filter(AuthorizedTag.uid == tag_uid).first()
        mailbox = db.query(MailboxInfo).filter_by(device_id=device_id).first() 
        db.close()

        command_topic = f"{BASE_TOPIC}/{device_id}/command"
        access_granted = False
        actor_name = "Sconosciuto"

        MASTER_KEYS = ["Poste Italiane", "GLS", "Amazon", "SDA", "Bartolini", "BRT"]

        if tag_info:
            actor_name = tag_info.owner
            if actor_name in MASTER_KEYS:
                logger.info(f"Accesso MASTER garantito per '{actor_name}'.")
                access_granted = True
            elif mailbox:
                if actor_name == mailbox.name or actor_name == mailbox.device_id:
                    logger.info(f"Accesso PROPRIETARIO garantito per '{actor_name}' su {device_id}.")
                    access_granted = True
                else:
                    logger.warning(f"Tentativo accesso VICINO DI CASA: Tag di '{actor_name}' su cassetta di '{mailbox.name}'.")
                    access_granted = False
            else:
                logger.warning("Cassetta non registrata, nego accesso standard.")
                access_granted = False

        if access_granted:
            local_mqtt_client.publish(command_topic, "ACCESSO_GARANTITO")
            log_event(device_id, "accesso_nfc", actor_type="operatore" if actor_name in MASTER_KEYS else "utente", actor_id=actor_name)
        else:
            if tag_info:
                logger.warning(f"Accesso NEGATO per '{actor_name}' su cassetta {device_id} (Non autorizzato qui).")
            else:
                logger.warning(f"Accesso NEGATO per UID sconosciuto {tag_uid}.")
            
            local_mqtt_client.publish(command_topic, "ACCESSO_NEGATO")
            log_event(device_id, "accesso_negato", actor_type="sistema", actor_id=tag_uid)


# --- All'interno di process_mqtt_event, sezione "status/tamper" ---

    elif "status/tamper" in topic and payload_str == "FORZATA":
        db = SessionLocal()
        mailbox = db.query(MailboxInfo).filter_by(device_id=device_id).first()
        zone_id = "Sconosciuta" 
        
        if mailbox:
            mailbox.tamper_status = "tampered"
            user_id_notify = mailbox.id_telegram
            zone_id = mailbox.zone 
            device_name = mailbox.name 
            
            # --- NUOVO: NOTIFICA IMMEDIATA ALL'UTENTE ---
            if user_id_notify:
                testo_allarme_utente = (
                    f"⚠️ **ALLARME MANOMISSIONE RILEVATO!**\n\n"
                    f"La tua cassetta `{device_name}` ({device_id}) è stata forzata!\n"
                    f"Il sistema ha attivato il lockdown e i LED rossi."
                )
                
                keyboard = [
                    [InlineKeyboardButton("📸 Richiedi Foto Live", callback_data=f"req_photo_{device_id}")],
                    [InlineKeyboardButton("✅ Falso Allarme (Spegni)", callback_data=f"false_alarm_{device_id}_{zone_id}")],
                    [InlineKeyboardButton("⚠️ Conferma Danno", callback_data=f"confirm_tamper_{device_id}")]
                ]
                markup = InlineKeyboardMarkup(keyboard)
                
                asyncio.run_coroutine_threadsafe(
                    telegram_bot.send_message(chat_id=user_id_notify, text=testo_allarme_utente, reply_markup=markup, parse_mode='Markdown'),
                    global_event_loop
                )
        
        # Log dell'evento e Lockdown (Logica esistente)
        log_event(device_id, "manomissione", actor_type="sistema", details="Sensore forzatura", zone=zone_id)
        
        all_devs = db.query(MailboxInfo).filter_by(zone=zone_id).all()
        for dev in all_devs:
            local_mqtt_client.publish(f"{BASE_TOPIC}/{dev.device_id}/command", "LOCKDOWN")
            
        db.commit()
        db.close() 

        # Messaggio al gruppo Admin (Logica esistente)
        msg_alert_admin = f"🚨 **ALLARME ZONA {zone_id}** 🚨\n\nManomissione su `{device_id}`. LED Rossi attivi."
        asyncio.run_coroutine_threadsafe(
             send_telegram_message(TELEGRAM_GROUP_ID_ALERTS, msg_alert_admin), global_event_loop
        )


# --- MODIFICA 4: Nuovo Dispatcher Veloce ---
def on_message(client, userdata, msg):
    # Passiamo il compito al thread pool
    executor.submit(process_mqtt_event, msg.topic, msg.payload)

# ===============================================================
# ANALISI VISIVA (YOLO + LOCK)
# ===============================================================

def calculate_iou(box1, box2):
    x1 = max(box1[0], box2[0])
    y1 = max(box1[1], box2[1])
    x2 = min(box1[2], box2[2])
    y2 = min(box1[3], box2[3])
    intersection = max(0, x2 - x1) * max(0, y2 - y1)
    area1 = (box1[2] - box1[0]) * (box1[3] - box1[1])
    area2 = (box2[2] - box2[0]) * (box2[3] - box2[1])
    union = area1 + area2 - intersection
    if union == 0: return 0
    return intersection / union

def process_image_with_yolo_and_ocr(device_id, image_bytes):
    """
    Analisi con tracking posizionale + OCR.
    """
    logger.info(f"[{device_id}] Avvio processo di analisi visiva (Posizione + OCR)...")
    
    try:
        np_arr = np.frombuffer(image_bytes, np.uint8)
        img = cv2.imdecode(np_arr, cv2.IMREAD_COLOR)
        if img is None: return [], [], 0
        detections = yolo_model(img)[0]
    except Exception as e:
        logger.error(f"[{device_id}] Errore YOLO: {e}")
        return [], [], 0
    
    class_mapping = {"letter": "lettera", "package": "pacco"}
    
    # --- MODIFICA 5: Lettura protetta con Lock ---
    previous_inventory = []
    with inventory_lock:
        previous_inventory = mailbox_inventory.get(device_id, [])
    
    current_frame_items = []

    for box in detections.boxes:
        class_id = int(box.cls[0])
        class_name = detections.names[class_id]
        
        if class_name in class_mapping:
            mapped_name = class_mapping[class_name]
            xyxy = box.xyxy[0].cpu().numpy().astype(int)
            x1, y1, x2, y2 = xyxy

            cropped_img = img[y1:y2, x1:x2]
            
            matched_id = None
            best_iou = 0
            
            for prev_item in previous_inventory:
                if prev_item['type'] == mapped_name:
                    iou = calculate_iou(xyxy, prev_item['box'])
                    if iou > 0.3 and iou > best_iou:
                        best_iou = iou
                        matched_id = prev_item['id']
            
            if matched_id:
                final_id = matched_id
            else:
                final_id = f"{mapped_name}_{str(uuid.uuid4())[:8]}"

            current_frame_items.append({
                "id": final_id,
                "type": mapped_name,
                "text": "",
                "box": xyxy.tolist()
            })

    current_ids = {item['id']: item for item in current_frame_items}
    previous_ids = {item['id']: item for item in previous_inventory}
    
    new_items = [item for item in current_frame_items if item['id'] not in previous_ids]
    removed_items = [item for item in previous_inventory if item['id'] not in current_ids]
    
    # --- MODIFICA 6: Scrittura protetta con Lock ---
    with inventory_lock:
        mailbox_inventory[device_id] = current_frame_items
    
    if new_items: logger.info(f"[{device_id}] Rilevati {len(new_items)} NUOVI oggetti (basato su posizione).")
    if removed_items: logger.info(f"[{device_id}] Rilevati {len(removed_items)} oggetti RIMOSSI.")

    return new_items, removed_items, len(current_frame_items)

def init_db_data():
    session = SessionLocal()
    
    if not session.query(AuthorizedTag).first():
        session.add(AuthorizedTag(uid="0A-1B-2C-3D", owner="Poste Italiane"))
        session.add(AuthorizedTag(uid="AA-BB-CC-DD", owner="E4B8909E139C"))
        session.add(AuthorizedTag(uid="AA-BB-CC-DA", owner="B5E2C1A9"))

    devices_to_init = ["E4B8909E139C", "B5E2C1A9"] 

    for dev_id in devices_to_init:
        if not session.query(MailboxInfo).filter_by(device_id=dev_id).first():
            new_box = MailboxInfo(
                device_id=dev_id,
                activation_code="1234",
                name="Cassetta Nuova",
                id_telegram=None,
                zone="Sconosciuta",
                content_status="[]",
                tamper_status="ok",
                position_lat=0.0,
                position_lon=0.0
            )
            session.add(new_box)
            logger.info(f"DB: Creata cassetta vergine {dev_id}")
    
    session.commit()
    session.close()

# ===============================================================
# FUNZIONI ANOMALY DETECTION (ORIGINALI)
# ===============================================================
def check_for_anomaly(event_id, force_chat_id=None):
    if not anomaly_model:
        return
    
    db = SessionLocal()
    try:
        event = db.query(EventLog).filter(EventLog.id == event_id).first()
        if not event: 
            logger.warning(f"Evento {event_id} non trovato nel DB.")
            return

        last_event = db.query(EventLog).filter(
            EventLog.device_id == event.device_id, 
            EventLog.id != event.id,
            EventLog.timestamp < event.timestamp
        ).order_by(EventLog.timestamp.desc()).first()

        time_diff = 3600.0
        if last_event:
            time_diff = (event.timestamp - last_event.timestamp).total_seconds()
        
        device_code = 0
        try:
            device_code = device_encoder.transform([event.device_id])[0]
        except ValueError:
            logger.warning(f"Device {event.device_id} sconosciuto al modello. Uso valore default.")
            device_code = 0

        hour = event.timestamp.hour
        hour_sin = np.sin(2 * np.pi * hour / 24.0)
        hour_cos = np.cos(2 * np.pi * hour / 24.0)
        day_of_week = event.timestamp.weekday()
        is_postino = 1 if event.actor_type == 'postino' else 0

        features_data = pd.DataFrame([{
            'hour_sin': hour_sin,
            'hour_cos': hour_cos,
            'day_of_week': day_of_week,
            'time_since_last_event': time_diff,            
            'is_postino': is_postino,
            'device_id_encoded': device_code
        }])

        prediction = anomaly_model.predict(features_data)[0]
        probability = anomaly_model.predict_proba(features_data)[0][1]

        is_anomaly = (prediction == 1)
        
        logger.info(f"📊 Analisi anomalia evento {event_id} {event.details}  -> Anomalia: {is_anomaly} (Prob: {probability:.2f})")

        if is_anomaly:
            event.is_anomaly = 1
            db.commit()

            if force_chat_id:
                chat_id_dest = force_chat_id
                destinatario_nome = "Tester (Tu)"
            else:
                mailbox = db.query(MailboxInfo).filter(MailboxInfo.device_id == event.device_id).first()
                if mailbox and mailbox.id_telegram:
                    chat_id_dest = mailbox.id_telegram
                    destinatario_nome = mailbox.name
                else:
                    chat_id_dest = TELEGRAM_GROUP_ID_ALERTS
                    destinatario_nome = "Admin"    

            reason_text = determine_anomaly_reason(hour, day_of_week, time_diff, is_postino)

            keyboard = [
                [
                    InlineKeyboardButton("✅ È Normale", callback_data=f"feed_fake_{event.id}"),
                    InlineKeyboardButton("🚨 Confermo Anomalia", callback_data=f"feed_true_{event.id}")
                ]
            ]
            reply_markup = InlineKeyboardMarkup(keyboard)

            msg_text = (
                f"⚠️ **RILEVATA ATTIVITÀ SOSPETTA** ⚠️\n"
                f"Ciao {destinatario_nome}, il sistema ha notato qualcosa di insolito.\n\n"
                f"📦 **Cassetta:** `{event.device_id}`\n"
                f"📝 **Evento:** {event.event_type.replace('_', ' ').capitalize()}\n"
                f"🕒 **Orario:** {event.timestamp.strftime('%H:%M')} (Giorno: {day_of_week})\n"
                f"❓ **Motivo probabile:** `{reason_text}`\n\n"
                f"È tutto ok o devo preoccuparmi?"
            )
            
            if global_event_loop:
                 asyncio.run_coroutine_threadsafe(
                    telegram_bot.send_message(chat_id=chat_id_dest, text=msg_text, reply_markup=reply_markup, parse_mode='Markdown'),
                    global_event_loop
                )

    except Exception as e:
        logger.error(f"Errore check anomalia: {e}")
    finally:
        db.close()

def run_retraining_process():
    global anomaly_model, device_encoder
    logger.info("🧠 AVVIO RIADDESTRAMENTO MODELLO (Active Learning)")
    try:
        new_model, new_encoder = train_supervised_model()
        anomaly_model = new_model
        device_encoder = new_encoder
        logger.info("✅ MODELLO AGGIORNATO E RICARICATO CON SUCCESSO!")
    except Exception as e:
        logger.error(f"❌ Errore critico durante il retraining: {e}")

async def feedback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    
    data_parts = query.data.split('_')
    if len(data_parts) < 3: return
    
    action = data_parts[1]
    event_id = data_parts[2]
    
    db = SessionLocal()
    event = db.query(EventLog).filter(EventLog.id == event_id).first()
    
    if event:
        event.verified_by_user = True
        
        messaggio_finale = ""        
        user_choice_text = ""

        if action == "fake":
            event.is_anomaly = 0
            messaggio_finale = "✅ Grazie! Ho imparato che questo è un comportamento NORMALE."
            user_choice_text = "L'utente ha detto: NORMALE"
        elif action == "true":
            event.is_anomaly = 1
            messaggio_finale = "🚨 Grazie! Ho registrato questa anomalia confermata."
            user_choice_text = "L'utente ha confermato: ANOMALIA"
        
        db.commit()
        db.close()
        
        await query.edit_message_text(text=f"{query.message.text}\n\n👉 {messaggio_finale}")
        logger.info(f"FEEDBACK RICEVUTO ({event_id}): {user_choice_text}")

        training_thread = threading.Thread(target=run_retraining_process, daemon=True)
        training_thread.start()
        
    else:
        db.close()

def determine_anomaly_reason(hour, day_of_week, time_diff, is_postino):
    reasons = []
    if hour >= 23 or hour < 6:
        reasons.append("Orario notturno insolito")
    if day_of_week == 6 and is_postino == 1:
        reasons.append("Consegna di Domenica")
    if time_diff < 60:
        reasons.append("Ritiro/Consegna troppo ravvicinati")
    if not reasons:
        return "Comportamento statisticamente raro"
    return " + ".join(reasons)

async def test_anomaly_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    tester_id = update.effective_chat.id 

    #anto  : 44C070E81F84
    #murry : E4B8909E139C
    cassetta_id = "E4B8909E139C"

    logger.info("🧪 AVVIO TEST ANOMALIE")
    
    await update.message.reply_text("🧪 **AVVIO TEST ANOMALIE (ID REALI)**", parse_mode='Markdown')

    TEST_DATE = datetime(2025, 12, 2, tzinfo=timezone.utc)

    ts_mattina = TEST_DATE.replace(hour=10, minute=0, second=0)

    await update.message.reply_text("-- ☀️ TEST MATTINA (Ore 10:00) --")   
    log_event_test(
        device_id=cassetta_id, 
        event_type="ritiro_utente", actor_type="utente", actor_id="Famiglia Rossi", 
        timestamp=ts_mattina, 
        details="TEST: Mattina",
        target_chat_id=tester_id
    )

    ts_notte = TEST_DATE.replace(hour=3, minute=0, second=0)

    await update.message.reply_text("-- 🌙 TEST NOTTE (Ore 03:00) --")
    log_event_test(
        device_id=cassetta_id, 
        event_type="ritiro_utente", actor_type="utente", actor_id="Sconosciuto", 
        timestamp=ts_notte, 
        details="TEST: Notte",
        target_chat_id=tester_id
    )

    await update.message.reply_text("-- 📅 TEST DOMENICA - Atteso: Anomalia --")
    
    SUNDAY_DATE = datetime(2025, 12, 7, tzinfo=timezone.utc)
    ts_sunday = SUNDAY_DATE.replace(hour=11, minute=0, second=0)

    log_event_test(
        device_id=cassetta_id, 
        event_type="consegna", actor_type="postino", actor_id="Poste Italiane", 
        timestamp=ts_sunday, 
        details="TEST: Consegna Domenicale",
        target_chat_id=tester_id
    )

    base_ts = TEST_DATE.replace(hour=16, minute=30, second=0)

    await update.message.reply_text("--- ⏱️ Sequenza Rapida - Famiglia Rossi - Atteso: Anomalia ---")
    
    log_event_test(
        device_id=cassetta_id, 
        event_type="ritiro_utente", actor_type="utente", actor_id="Famiglia Rossi", 
        timestamp=base_ts, 
        details="TEST: Primo Ritiro Base",
        target_chat_id=tester_id
    )

    log_event_test(
        device_id=cassetta_id, 
        event_type="ritiro_utente", actor_type="utente", actor_id="Famiglia Rossi", 
        timestamp=base_ts + timedelta(seconds=20), 
        details="TEST: Secondo Ritiro Rapido (Atteso: ANOMALIA SEQUENZA)",
        target_chat_id=tester_id
    )

    await update.message.reply_text(
        "✅ **Test Allineato Completato!**\nVerifica che gli ID (E4B8909E139C) siano corretti nei log.", 
        parse_mode='Markdown'
    )

def log_event_test(device_id, event_type, actor_type, timestamp, actor_id=None, details=None, target_chat_id=None, zone=None):    
    db = SessionLocal()
    try:
        if not zone:
            try:
                device = db.query(MailboxInfo).filter_by(device_id=device_id).first()
                if device:
                    zone = device.zone
                else:
                    zone = "Sconosciuta"
            except:
                zone = "Sconosciuta"

        new_event = EventLog(
            timestamp=timestamp,
            device_id=device_id,
            event_type=event_type,
            actor_type=actor_type,
            actor_id=actor_id,
            details=details,
            zone=zone
        )
        db.add(new_event)
        db.commit()
        evt_id = new_event.id 
        check_for_anomaly(evt_id, force_chat_id=target_chat_id)
    except Exception as e:
        logger.error(f"Errore durante log_event_test: {e}")
    finally:
        db.close()

# ===============================================================
# FUNZIONI DI SUPPORTO E UTILITIES
# ===============================================================

async def send_telegram_message(chat_id, text):
    try:
        await telegram_bot.send_message(chat_id=chat_id, text=text, parse_mode='Markdown')
        logger.info(f"Messaggio inviato alla chat {chat_id}")
    except Exception as e:
        logger.error(f"Errore nell'invio del messaggio a {chat_id}: {e}")

async def send_telegram_photo(chat_id, photo_bytes, caption, reply_markup=None):
    try:
        await telegram_bot.send_photo(
            chat_id=chat_id, 
            photo=photo_bytes, 
            caption=caption, 
            parse_mode='Markdown',
            reply_markup=reply_markup 
        )
        logger.info(f"Foto inviata a {chat_id}")
    except Exception as e:
        logger.error(f"Errore nell'invio della foto a {chat_id}: {e}")


# ===============================================================
# SEZIONE BOT TELEGRAM (HANDLER DEI COMANDI)
# ===============================================================
async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    session = SessionLocal()
    mailbox = session.query(MailboxInfo).filter_by(id_telegram=str(user_id)).first()
    session.close()

    if not mailbox:
        await update.message.reply_text(
            "👋 **Benvenuto in PostaSmart!**\n\n"
            "Vedo che non hai ancora collegato nessuna cassetta.\n\n"
            "➡️ Per iniziare la configurazione, premi qui: /registra",
            parse_mode='Markdown'
        )
        return

    # --- MODIFICA: Aggiunto pulsante Richiedi Fotxo ---
    keyboard = [
        [InlineKeyboardButton("🔓 Apri Cassetta", callback_data="open_mailbox")],
        [InlineKeyboardButton("📸 Richiedi Foto", callback_data=f"req_photo_{mailbox.device_id}")]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)
    
    await update.message.reply_text(
        f"Ciao **{mailbox.name}**! 👋\n"
        f"La tua cassetta `{mailbox.device_id}` è online.\n"
        f"📍 {mailbox.address}\n\n"
        "Cosa vuoi fare?", 
        reply_markup=reply_markup,
        parse_mode='Markdown'
    )

async def button_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    
    if query.data.startswith("feed_"):
        await feedback_handler(update, context)
        return
    user_id = query.from_user.id

    session = SessionLocal()
    mailbox_row = session.query(MailboxInfo).filter_by(id_telegram=str(user_id)).first()
    
    if not mailbox_row: 
        session.close()
        await query.edit_message_text("Errore: Utente non autorizzato (Nessuna cassetta associata).")
        return

    target_device_id = mailbox_row.device_id
    actor_name = mailbox_row.name 
    
    session.close() 

    if query.data == "open_mailbox":
        logger.info(f"Comando 'open_mailbox' da Telegram per {target_device_id}")
        
        command_topic = f"{BASE_TOPIC}/{target_device_id}/command"
        local_mqtt_client.publish(command_topic, "APRI_UTENTE")
        
        log_event(
            device_id=target_device_id, 
            event_type="richiesta_apertura", 
            actor_type="utente", 
            actor_id=actor_name, 
            details=f"ID Telegram: {user_id}",
            zone=mailbox_row.zone
        )

        await query.edit_message_text(f"Comando di apertura inviato alla cassetta `{target_device_id}`!", parse_mode='Markdown')
        
    elif query.data.startswith("req_photo_"):
        dev_id = query.data.split("_")[2]
        
        # Registra la richiesta manuale
        with manual_requests_lock:
            manual_photo_requests.add(dev_id)

        # Pubblichiamo il comando alla cassetta
        local_mqtt_client.publish(f"{BASE_TOPIC}/{dev_id}/command", "SCATTA_FOTO")
        
        # Modifichiamo il messaggio attuale per confermare la richiesta
        await query.edit_message_text(
            text=f"🔄 Richiesta foto inviata a `{dev_id}`...\nAppena arriva, ti manderò un nuovo pannello di controllo.",
            parse_mode='Markdown'
        )

    elif query.data.startswith("false_alarm_"):
        parts = query.data.split("_")
        dev_id = parts[2]
        zone_id = parts[3]
        
        session = SessionLocal()
        devices = session.query(MailboxInfo).filter_by(zone=zone_id).all()
        for dev in devices:
            dev.tamper_status = "ok" 
            local_mqtt_client.publish(f"{BASE_TOPIC}/{dev.device_id}/command", "SICUREZZA_OK") 
        session.commit()
        session.close()
        
        # Il messaggio con i pulsanti viene sostituito da questa conferma
        await query.edit_message_text(text="✅ **Falso Allarme Gestito.**\nIl sistema è tornato in sicurezza.", parse_mode='Markdown')

    elif query.data.startswith("confirm_tamper_"):
        await query.edit_message_text(text="⚠️ **Danno Confermato.**\nL'allarme resta attivo. Usa /ripristina quando avrai riparato la cassetta.", parse_mode='Markdown')

    elif query.data.startswith("manual_reset_"):
        target_device_id = query.data.split("manual_reset_")[1] 
        
        session = SessionLocal()
        mailbox = session.query(MailboxInfo).filter_by(device_id=target_device_id).first()
        
        if mailbox:
            mailbox.tamper_status = "ok"
            session.commit()
            local_mqtt_client.publish(f"{BASE_TOPIC}/{mailbox.device_id}/command", "SICUREZZA_OK")
            await query.edit_message_text(f"✅ **Allarme Rientrato**\n\nI LED rossi sulla cassetta `{mailbox.name}` sono stati spenti.")
        else:
            await query.edit_message_text("❌ Errore: Dispositivo non trovato nel database.")
            
        session.close()


async def reset_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    session = SessionLocal()
    mailbox = session.query(MailboxInfo).filter_by(id_telegram=str(user_id)).first()
    session.close()
    
    if not mailbox:
        await update.message.reply_text("❌ Non hai nessuna cassetta associata a questo account Telegram.")
        return

    if mailbox.tamper_status != "tampered":
        await update.message.reply_text(f"🟢 La cassetta **{mailbox.name}** è già in sicurezza. Nessun allarme attivo.")
        return

    keyboard = [[InlineKeyboardButton("🟢 Spegni Mio Allarme", callback_data=f"manual_reset_{mailbox.device_id}")]]
    reply_markup = InlineKeyboardMarkup(keyboard)
    
    await update.message.reply_text(
        f"🔧 **Gestione Allarme: {mailbox.name}**\n\n"
        "Se hai verificato e riparato la tua cassetta, premi il pulsante qui sotto per spegnere i LED rossi.",
        reply_markup=reply_markup,
        parse_mode='Markdown'
    )

async def ripristina_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    
    session = SessionLocal()
    mailbox = session.query(MailboxInfo).filter_by(id_telegram=str(user_id)).first()
    session.close()
    
    if not mailbox:
        await update.message.reply_text("Non hai una cassetta associata.")
        return

    # if mailbox.tamper_status != "tampered":
    #     await update.message.reply_text("🟢 Il sistema è già sicuro. Nessun allarme attivo.")
    #     return

    keyboard = [[InlineKeyboardButton("🟢 Spegni Allarme (Riparazione Fatta)", callback_data=f"manual_reset_{mailbox.device_id}")]]
    reply_markup = InlineKeyboardMarkup(keyboard)
    
    await update.message.reply_text(
        "🔧 **Modalità Ripristino**\n\nUsa questo comando solo se hai verificato e riparato la cassetta.",
        reply_markup=reply_markup,
        parse_mode='Markdown'
    )
    
# ===============================================================
# FUNZIONI DATI MEDI (ORIGINALI DI MAIN_BOT1)
# ===============================================================

def generate_zone_avg_pickup_chart(zone_id):
    """
    Genera un grafico a barre che confronta l'orario medio di ritiro 
    di tutte le cassette in una specifica zona.
    Output: Buffer immagine (bytes)
    """
    session = SessionLocal()
    
    devices = session.query(MailboxInfo).filter(MailboxInfo.zone == zone_id).all()
    
    labels = []
    avg_hours = [] 

    for dev in devices:
        events = session.query(EventLog).filter(
            EventLog.device_id == dev.device_id,
            EventLog.event_type == "ritiro_utente"
        ).all()

        if events:
            total_minutes = sum([e.timestamp.hour * 60 + e.timestamp.minute for e in events])
            avg_minutes = total_minutes / len(events)
            
            avg_h_decimal = avg_minutes / 60.0
            
            if dev.address:
                display_label = dev.address
            elif dev.name:
                display_label = dev.name
            else:
                display_label = dev.device_id.replace("cassetta-", "C-")
            
            labels.append(display_label)
            avg_hours.append(avg_h_decimal)

    session.close()

    if not labels:
        return None

    plt.figure(figsize=(10, 6))
    bars = plt.bar(labels, avg_hours, color='#2E8B57') 

    plt.title(f'Abitudini di Ritiro nel Quartiere: {zone_id}')
    plt.ylabel('Orario del Giorno')
    plt.xlabel('Indirizzi')
    plt.ylim(0, 24) 
    plt.grid(axis='y', linestyle='--', alpha=0.5)
    plt.yticks(range(0, 25, 2)) 
    
    for bar, val in zip(bars, avg_hours):
        h = int(val)
        m = int((val - h) * 60)
        plt.text(bar.get_x() + bar.get_width()/2, val + 0.5, 
                 f"{h:02d}:{m:02d}", ha='center', fontweight='bold')
        
    plt.tight_layout() 

    buf = io.BytesIO()
    plt.savefig(buf, format='png')
    buf.seek(0)
    plt.close()
    
    return buf


def calculate_avg_pickup_time_text(device_id):
    """
    Calcola l'orario medio di ritiro per una cassetta e lo restituisce come testo (HH:MM).
    """
    session = SessionLocal()
    try:
        events = session.query(EventLog).filter(
            EventLog.device_id == device_id,
            EventLog.event_type == "ritiro_utente"
        ).all()

        if not events:
            return "N/D" 

        total_minutes = 0
        count = 0
        
        for e in events:
            minutes_from_midnight = e.timestamp.hour * 60 + e.timestamp.minute
            total_minutes += minutes_from_midnight
            count += 1
        
        if count == 0: return "N/D"

        avg_minutes = total_minutes / count
        
        avg_hour = int(avg_minutes // 60)
        avg_minute = int(avg_minutes % 60)
        
        return f"{avg_hour:02d}:{avg_minute:02d}"
        
    except Exception as e:
        logger.error(f"Errore calcolo media orario: {e}")
        return "Err"
    finally:
        session.close()
        
    
def generate_courier_stats_chart(device_id):
    """
    Genera un grafico che mostra l'orario medio di consegna 
    diviso per 'tipo di postino' (GLS, Poste, Amazon...).
    Output: Buffer immagine (bytes)
    """
    session = SessionLocal()
    
    events = session.query(EventLog).filter(
        EventLog.device_id == device_id,
        EventLog.event_type == "consegna"
    ).all()
    
    session.close()

    if not events:
        return None

    courier_data = {}

    for e in events:
        courier_name = e.actor_id if e.actor_id else "Sconosciuto"
        
        time_decimal = e.timestamp.hour + (e.timestamp.minute / 60.0)
        
        if courier_name not in courier_data:
            courier_data[courier_name] = []
        courier_data[courier_name].append(time_decimal)

    couriers = []
    avg_times = []

    for name, times_list in courier_data.items():
        avg = sum(times_list) / len(times_list)
        couriers.append(name)
        avg_times.append(avg)

    plt.figure(figsize=(8, 5))
    bars = plt.barh(couriers, avg_times, color='#4682B4') 

    plt.title('Orario Medio Passaggio Corrieri')
    plt.xlabel('Orario (Ore)')
    plt.xlim(7, 21) 
    plt.grid(axis='x', linestyle='--', alpha=0.5)

    for i, val in enumerate(avg_times):
        h = int(val)
        m = int((val - h) * 60)
        plt.text(val + 0.2, i, f"{h:02d}:{m:02d}", va='center', fontweight='bold', color='black')

    buf = io.BytesIO()
    plt.savefig(buf, format='png')
    buf.seek(0)
    plt.close()
    
    return buf

async def stats_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    Comando /stats: Genera e invia il grafico dei corrieri all'utente che lo chiede.
    """
    user_id = update.effective_user.id
    chat_id = update.effective_chat.id

    session = SessionLocal()
    mailbox = session.query(MailboxInfo).filter_by(id_telegram=str(user_id)).first()
    session.close()

    if not mailbox:
        await update.message.reply_text("❌ Errore: Non hai nessuna cassetta associata al tuo account.")
        return

    await update.message.reply_text("⏳ Generazione grafico in corso...")

    photo_buffer = generate_courier_stats_chart(mailbox.device_id)

    if photo_buffer:
        photo_buffer.seek(0)
        
        await send_telegram_photo(
            chat_id=chat_id,
            photo_bytes=photo_buffer,
            caption=f"📊 **Statistiche Corrieri**\nEcco gli orari medi di passaggio per `{mailbox.name}`."
        )
    else:
        await update.message.reply_text("📉 Non ci sono ancora abbastanza dati sui corrieri per generare il grafico.")



# ===============================================================
# LOGICA DI REGISTRAZIONE (WIZARD CON TASTO INDIETRO)
# ===============================================================

ASK_DEVICE_ID, ASK_ACTIVATION_CODE, ASK_NICKNAME, ASK_ADDRESS, ASK_ZONE = range(5)

back_markup = ReplyKeyboardMarkup(
    [["🔙 Indietro"], ["❌ Annulla"]], 
    one_time_keyboard=False, 
    resize_keyboard=True
)

async def back_to_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Ripartiamo dall'inizio. Inserisci l'**ID DISPOSITIVO** (es. `E4B8999E139C`):", 
        reply_markup=back_markup, 
        parse_mode='Markdown'
    )
    return ASK_DEVICE_ID

async def back_to_code(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Ok, reinserisci il **CODICE SEGRETO** (lo trovi nella scatola):", 
        reply_markup=back_markup
    )
    return ASK_ACTIVATION_CODE

async def back_to_name(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Ok, cambiamo il nome. Come vuoi chiamare la cassetta? (es. Ufficio)", 
        reply_markup=back_markup
    )
    return ASK_NICKNAME

async def back_to_address(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Ok, reinserisci l'**Indirizzo** (Via e Numero Civico):", 
        reply_markup=back_markup,
        parse_mode='Markdown'
    )
    return ASK_ADDRESS

async def reg_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "👋 **Benvenuto nel Wizard di Configurazione!**\n\n"
        "Per iniziare, inserisci l'**ID DISPOSITIVO** che trovi sull'etichetta.\n"
        "(Esempio: `E4B8909E139C`)",
        reply_markup=back_markup,
        parse_mode='Markdown'
    )
    return ASK_DEVICE_ID

async def reg_receive_id(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_input = update.message.text.strip()
    user_id = str(update.effective_user.id)
    if user_input == "❌ Annulla": return await reg_cancel(update, context)

    session = SessionLocal()
    mailbox = session.query(MailboxInfo).filter_by(device_id=user_input).first()
    session.close()

    if not mailbox:
        await update.message.reply_text("❌ ID non trovato nel database. Riprova.", reply_markup=back_markup)
        return ASK_DEVICE_ID 
    
    # Permetti se è vuota OPPURE se l'utente è già il proprietario
    if mailbox.id_telegram is not None and mailbox.id_telegram != user_id:
        await update.message.reply_text("❌ Errore: Questa cassetta appartiene a un altro utente.")
        return ConversationHandler.END

    context.user_data['reg_device_id'] = user_input
    
    await update.message.reply_text(
        "✅ Trovata.\nOra inserisci il **CODICE DI ATTIVAZIONE** (es. A1B2):", 
        reply_markup=back_markup,
        parse_mode='Markdown'
    )
    return ASK_ACTIVATION_CODE

async def reg_receive_code(update: Update, context: ContextTypes.DEFAULT_TYPE):
    code_input = update.message.text.strip()
    
    if code_input == "🔙 Indietro": return await back_to_start(update, context)

    dev_id = context.user_data['reg_device_id']
    
    session = SessionLocal()
    mailbox = session.query(MailboxInfo).filter_by(device_id=dev_id).first()
    real_code = mailbox.activation_code
    session.close()
    
    if real_code and real_code != code_input:
        await update.message.reply_text("❌ Codice errato! Riprova.", reply_markup=back_markup)
        return ASK_ACTIVATION_CODE 
    
    await update.message.reply_text(
        "🔓 **Codice Corretto!**\n\nScegli un **Nome** per la tua cassetta:\n(Es. 'Casa Mare', 'Ufficio', 'Villetta')", 
        reply_markup=back_markup,
        parse_mode='Markdown'
    )
    return ASK_NICKNAME

async def reg_receive_name(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.message.text == "🔙 Indietro": return await back_to_code(update, context)

    context.user_data['reg_name'] = update.message.text.strip()
    
    await update.message.reply_text(
        "📝 **Indirizzo**\n\nInserisci Via e Numero Civico.\n(Es. `Via Roma 10`)", 
        reply_markup=back_markup,
        parse_mode='Markdown'
    )
    return ASK_ADDRESS

async def reg_receive_address(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.message.text == "🔙 Indietro": return await back_to_name(update, context)

    context.user_data['reg_address'] = update.message.text.strip()
    
    keyboard = [
        [VALID_ZONES[0], VALID_ZONES[1]], 
        [VALID_ZONES[2], VALID_ZONES[3]], 
        [VALID_ZONES[4]],                 
        ["🔙 Indietro", "❌ Annulla"]     
    ]
    
    zone_markup = ReplyKeyboardMarkup(
        keyboard, 
        one_time_keyboard=True, 
        resize_keyboard=True
    )
    
    await update.message.reply_text(
        "🏙️ **Seleziona la Zona**\n\n"
        "In quale di queste aree si trova la cassetta?", 
        reply_markup=zone_markup,
        parse_mode='Markdown'
    )
    return ASK_ZONE

async def reg_receive_zone(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_input = update.message.text.strip()
    
    if user_input == "🔙 Indietro": return await back_to_address(update, context)
    if user_input == "❌ Annulla": return await reg_cancel(update, context)

    if user_input not in VALID_ZONES:
        await update.message.reply_text(
            "⚠️ **Zona non valida.**\nPer favore seleziona una delle zone dai pulsanti qui sotto.",
            reply_markup=ReplyKeyboardMarkup(
                [[VALID_ZONES[0], VALID_ZONES[1]], [VALID_ZONES[2], VALID_ZONES[3]], [VALID_ZONES[4]], ["🔙 Indietro", "❌ Annulla"]],
                resize_keyboard=True
            ),
            parse_mode='Markdown'
        )
        return ASK_ZONE 

    city_zone = user_input
    address_part = context.user_data['reg_address']
    dev_id = context.user_data['reg_device_id']
    
    await update.message.reply_text(
        "🔄 Configurazione in corso... Sto calcolando la posizione GPS.", 
        reply_markup=ReplyKeyboardRemove()
    )

    search_string = f"{address_part}, Modena" 
    
    lat, lon = 0.0, 0.0
    geo_msg = ""
    
    try:
        location = geolocator.geocode(search_string, timeout=10)
        if location:
            lat = location.latitude
            lon = location.longitude
            geo_msg = f"📍 Posizione GPS: {lat:.5f}, {lon:.5f}"
        else:
            geo_msg = "⚠️ Indirizzo non trovato (Coordinate 0,0)."
    except Exception as e:
        logger.error(f"Errore Geopy: {e}")
        geo_msg = "⚠️ Mappe non disponibili."

    session = SessionLocal()
    mailbox = session.query(MailboxInfo).filter_by(device_id=dev_id).first()
    
    if mailbox:
        mailbox.id_telegram = str(update.effective_user.id)
        mailbox.name = context.user_data['reg_name']
        mailbox.address = f"{address_part}, {city_zone}" 
        
        mailbox.zone = city_zone  
        
        mailbox.position_lat = lat
        mailbox.position_lon = lon
        
        session.commit()
        
        await update.message.reply_text(
            f"🎉 **CONFIGURAZIONE COMPLETATA!**\n\n"
            f"📦 Cassetta: `{mailbox.device_id}`\n"
            f"🏘️ Zona: **{mailbox.zone}**\n"
            f"👤 Proprietario: `{mailbox.name}`\n"
            f"{geo_msg}\n\n"
            "Usa /start per iniziare.",
            parse_mode='Markdown'
        )
    else:
        await update.message.reply_text("❌ Errore critico: Cassetta non trovata.")
        
    session.close()
    return ConversationHandler.END

async def reg_cancel(update, context):
    await update.message.reply_text(
        "🚫 Registrazione annullata.", 
        reply_markup=ReplyKeyboardRemove()
    )
    return ConversationHandler.END

# ===============================================================
# FUNZIONE PRINCIPALE (MODIFICATA PER PARALLELISMO)
# ===============================================================
def main():
    global local_mqtt_client, global_event_loop

    local_mqtt_client = mqtt.Client(client_id="PostaSmart-Server-Centrale")
    local_mqtt_client.on_connect = on_connect
    local_mqtt_client.on_message = on_message # <--- QUI COLLEGA IL DISPATCHER VELOCE
    local_mqtt_client.connect(LOCAL_MQTT_BROKER_IP, LOCAL_MQTT_PORT, 60)
    local_mqtt_client.loop_start()

    application = Application.builder().token(TELEGRAM_BOT_TOKEN).build()
    global_event_loop = asyncio.get_event_loop()
    
    conv_handler = ConversationHandler(
        entry_points=[CommandHandler('registra', reg_start)],
        states={
            ASK_DEVICE_ID: [
                MessageHandler(filters.Regex("^❌ Annulla$"), reg_cancel),
                MessageHandler(filters.TEXT & ~filters.COMMAND, reg_receive_id)
            ],
            ASK_ACTIVATION_CODE: [
                MessageHandler(filters.Regex("^🔙 Indietro$"), back_to_start), 
                MessageHandler(filters.Regex("^❌ Annulla$"), reg_cancel),
                MessageHandler(filters.TEXT & ~filters.COMMAND, reg_receive_code)
            ],
            ASK_NICKNAME: [
                MessageHandler(filters.Regex("^🔙 Indietro$"), back_to_code), 
                MessageHandler(filters.Regex("^❌ Annulla$"), reg_cancel),
                MessageHandler(filters.TEXT & ~filters.COMMAND, reg_receive_name)
            ],
            ASK_ADDRESS: [
                MessageHandler(filters.Regex("^🔙 Indietro$"), back_to_name), 
                MessageHandler(filters.Regex("^❌ Annulla$"), reg_cancel),
                MessageHandler(filters.TEXT & ~filters.COMMAND, reg_receive_address)
            ],
            ASK_ZONE: [
                MessageHandler(filters.Regex("^🔙 Indietro$"), back_to_address), 
                MessageHandler(filters.Regex("^❌ Annulla$"), reg_cancel),
                MessageHandler(filters.TEXT & ~filters.COMMAND, reg_receive_zone)
            ],
        },
        fallbacks=[CommandHandler('cancel', reg_cancel)]
    )
    application.add_handler(conv_handler)
    application.add_handler(CommandHandler("start", start_command))
    application.add_handler(CallbackQueryHandler(button_handler))
    application.add_handler(CommandHandler("ripristina", ripristina_command))    
    application.add_handler(CommandHandler("test_anomaly", test_anomaly_command)) 
    application.add_handler(CommandHandler("stats", stats_command))
    
    logger.info("Bridge avviato. Bot di Telegram in ascolto. Premi Ctrl+C per fermare.")
    
    application.run_polling()

    local_mqtt_client.loop_stop()
    local_mqtt_client.disconnect()
    logger.info("Bridge fermato correttamente.")

if __name__ == "__main__":
    main()