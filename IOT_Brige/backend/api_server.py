# api_server.py
from main_bot import calculate_avg_pickup_time_text, generate_zone_avg_pickup_chart
from flask import Flask, jsonify, send_file, request
from tabelle import SessionLocal, MailboxInfo # Importiamo dal file comune
import io
import matplotlib
matplotlib.use('Agg') # Importante per non crashare su macOS/Server
import matplotlib.pyplot as plt

app = Flask(__name__)
LOCATION_ID = "modena-Enzo-Ferrari"

# --- ROTTE API PER APP INVENTOR ---

@app.route('/api/map_data', methods=['GET'])
def get_map_data():
    """Dati JSON per i marker della mappa COMPLETI"""
    zona_richiesta = request.args.get('zona', default="modena-Enzo-Ferrari")
    
    session = SessionLocal()
    # Filtriamo per la zona richiesta invece che per quella fissa
    devices = session.query(MailboxInfo).filter_by(zone=zona_richiesta).all()
    session.close()

    data = []


    for dev in devices:
        # Per sicurezza convertiamo in stringa, nel caso arrivasse None o altro
        status = str(dev.content_status) 

            # 1. Priorità massima: ALLARME
        if dev.tamper_status == "tampered": 
            color = "Red"

            # 2. Controllo Pacco (es. "pacco_123xyz")
            # Controlla se la stringa inizia con "pacco_"
        elif "pacco_" in status: 
            color = "Orange"

            # 3. Controllo Lettera (es. "lettera_09e984380")
            # Controlla se la stringa inizia con "lettera_"
        elif "lettera_" in status: 
            color = "Blue"

            # 4. Se non è nessuno dei precedenti, è vuoto
        else: 
            color = "Green"

        # Recuperiamo l'indirizzo (se non c'è, usiamo il nome)
        indirizzo_display = dev.address if hasattr(dev, 'address') and dev.address else "Indirizzo non disponibile"
        
        # Mascheriamo il proprietario per privacy (es. mostra solo le ultime cifre o il nome se presente)
        owner_display = f"Utente {dev.id_telegram}" if dev.id_telegram else "Sconosciuto"
        
        orario_medio = calculate_avg_pickup_time_text(dev.device_id)

        data.append({
            "id": dev.device_id,
            "lat": dev.position_lat,
            "lon": dev.position_lon,
            "title": dev.name,           # Titolo del marker
            "address": indirizzo_display, # <--- NUOVO CAMPO
            "owner": owner_display,       # <--- NUOVO CAMPO
            "content": dev.content_status,# <--- NUOVO CAMPO (vuoto, lettera, pacco)
            "tamper": dev.tamper_status,  # <--- NUOVO CAMPO (ok, tampered)
            "avg_pickup": orario_medio,
            "color": color
        })
    return jsonify(data)

@app.route('/api/chart/zone', methods=['GET'])
def get_zone_chart():
    """Immagine PNG per l'Image component"""
    try:
        # CORREZIONE: Leggi la zona dall'URL, non usare quella fissa!
        zona_richiesta = request.args.get('zona', default="modena-Enzo-Ferrari")
        
        # Passa la zona richiesta alla funzione che genera il grafico
        buf = generate_zone_avg_pickup_chart(zona_richiesta)
        return send_file(buf, mimetype='image/png')
    except Exception as e:
        return str(e), 500
    
@app.route('/api/zones', methods=['GET'])
def get_zones_list():
    """Restituisce la lista dei quartieri e le loro coordinate centrali"""
    session = SessionLocal()
    
    # 1. Trova tutti i nomi di zona unici
    distinct_zones = session.query(MailboxInfo.zone).distinct().all()
    
    zones_data = []
    
    for zone_tuple in distinct_zones:
        zone_name = zone_tuple[0]
        if not zone_name: continue # Salta se nullo
        
        # 2. Calcola il centro geografico della zona
        # Prende tutte le lat/lon delle cassette di quella zona
        devices = session.query(MailboxInfo).filter_by(zone=zone_name).all()
        
        lats = [d.position_lat for d in devices if d.position_lat]
        lons = [d.position_lon for d in devices if d.position_lon]
        
        if lats and lons:
            center_lat = sum(lats) / len(lats)
            center_lon = sum(lons) / len(lons)
        else:
            # Default su Modena se non ci sono coordinate
            center_lat, center_lon = 44.6471, 10.9252 

        zones_data.append({
            "name": zone_name,
            "center_lat": center_lat,
            "center_lon": center_lon
        })
        
    session.close()
    return jsonify(zones_data)

if __name__ == '__main__':
    print("Avvio Server API per App Inventor...")
    # host='0.0.0.0' permette al telefono di connettersi
    app.run(host='0.0.0.0', port=5003)