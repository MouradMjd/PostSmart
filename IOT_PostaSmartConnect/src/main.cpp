// =================================================================
// PROGETTO: PostaSmart Connect - Firmware v3.9 (Logic Fix)
// FIX: Autorizzazione IMMEDIATA (senza ritardo LED) e rimozione Debounce
// =================================================================

#include <WiFi.h>
#include <PubSubClient.h> 
#include <FastLED.h> 
#include "esp_camera.h"
#include <Wire.h>
#include <Adafruit_PN532.h>

// --- 1. DEFINIZIONE PIN HARDWARE ---
#define PIN_FEEDBACK_SERRATURA  14 
#define PIN_MOSFET_LOCK         46 
#define PIN_FLASH_LED           3  
#define PIN_STRISCIA_LED        45 
#define PIN_NFC_SDA             21  
#define PIN_NFC_SCL             47  

// --- 2. CONFIGURAZIONE FOTOCAMERA (ESP32-S3) ---
#define CAM_PIN_PWDN    -1
#define CAM_PIN_RESET   -1
#define CAM_PIN_XCLK    15
#define CAM_PIN_SIOD    4
#define CAM_PIN_SIOC    5
#define CAM_PIN_D7      16
#define CAM_PIN_D6      17
#define CAM_PIN_D5      18
#define CAM_PIN_D4      12
#define CAM_PIN_D3      10
#define CAM_PIN_D2      8
#define CAM_PIN_D1      9
#define CAM_PIN_D0      11
#define CAM_PIN_VSYNC   6
#define CAM_PIN_HREF    7
#define CAM_PIN_PCLK    13

// --- 3. PARAMETRI DI CONFIGURAZIONE ---
#define WLAN_SSID       "SICUREZZA"
#define WLAN_PASS       "sicurezza"
#define MQTT_SERVER_IP  ""
#define MQTT_PORT       1883
#define MQTT_MAX_PACKET_SIZE 40000 
#define NUM_LEDS        30

// --- 4. TIMEOUT E DURATE (Millisecondi) ---
const unsigned long TIME_LOCK_IMPULSE     = 500;  
const unsigned long TIME_FLASH_STABILIZE  = 600;  
const unsigned long TIME_CAM_INIT         = 250;  
const unsigned long TIME_NFC_TIMEOUT      = 7000; 
const unsigned long TIME_LED_GRANT        = 1500; 
const unsigned long TIME_LED_DENY         = 3000; 
const unsigned long TIME_LED_USER         = 1500; 
const unsigned long COOLDOWN_DOOR         = 1000; 

// --- 5. STATI DEL SISTEMA ---
enum SystemState {
    STATE_IDLE,                 
    STATE_NFC_VERIFYING,        
    STATE_ACCESS_GRANTED_WAIT,  
    STATE_ACCESS_DENIED_WAIT,   
    STATE_USER_OPEN_WAIT,       
    STATE_UNLOCKING,            
    STATE_PHOTO_PREPARE,        
    STATE_PHOTO_INIT,           
    STATE_PHOTO_CAPTURE         
};

// --- 6. VARIABILI GLOBALI ---
SystemState currentState = STATE_IDLE;
unsigned long stateStartTime = 0; 
bool lockdownMode = false; 

char DEVICE_ID[20]; 
char TOPIC_NFC_REQUEST[60];
char TOPIC_TAMPER_STATUS[60];
char TOPIC_COMMAND[60];
char TOPIC_IMAGE_RAW[60];

WiFiClient wifiClient;
PubSubClient mqttClient(wifiClient);
Adafruit_PN532 nfc(PIN_NFC_SDA, PIN_NFC_SCL); 
CRGB leds[NUM_LEDS];

// Variabili ausiliarie
bool nfc_online = false;
unsigned long lastNfcReconnect = 0;
unsigned long lastMqttReconnect = 0;

// Logica Porta (Semplificata come richiesto)
bool doorWasClosed = true; 
unsigned long lastDoorEvent = 0;
bool isAuthorizedOpen = false; 

// Whitelist Offline
const int NUM_OFFLINE_TAGS = 3;
const char* validOfflineTags[NUM_OFFLINE_TAGS] = {"04-13-63-06", "D3-47-6A-06","F1-65-D2-06"};

// --- 7. PROTOTIPI FUNZIONI ---
void changeState(SystemState newState);
void runStateMachine();
void handlePeripheralsInIdle();
void handleDoorLogic();
void checkNFC();
void setup_wifi();
void reconnect_mqtt();
void mqtt_callback(char* topic, byte* payload, unsigned int length);
bool setup_nfc();
void configureCamera();
void setLeds(CRGB color);

// ===============================================================
// SETUP
// ===============================================================
void setup() {
    delay(2000); 
    Serial.begin(115200);

    uint64_t chipid = ESP.getEfuseMac(); 
    snprintf(DEVICE_ID, 20, "%04X%08X", (uint16_t)(chipid >> 32), (uint32_t)chipid);

    sprintf(TOPIC_NFC_REQUEST,    "postasmart/%s/nfc/request", DEVICE_ID);
    sprintf(TOPIC_TAMPER_STATUS,  "postasmart/%s/status/tamper", DEVICE_ID);
    sprintf(TOPIC_COMMAND,        "postasmart/%s/command", DEVICE_ID);
    sprintf(TOPIC_IMAGE_RAW,      "postasmart/%s/image/raw", DEVICE_ID);

    FastLED.addLeds<WS2812B, PIN_STRISCIA_LED, GRB>(leds, NUM_LEDS); 
    FastLED.setBrightness(100);
    setLeds(CRGB::Black);

    pinMode(PIN_FEEDBACK_SERRATURA, INPUT_PULLUP);
    pinMode(PIN_MOSFET_LOCK, OUTPUT);
    pinMode(PIN_FLASH_LED, OUTPUT);
    digitalWrite(PIN_MOSFET_LOCK, LOW);
    digitalWrite(PIN_FLASH_LED, LOW);
    
    // Lettura iniziale secca
    doorWasClosed = (digitalRead(PIN_FEEDBACK_SERRATURA) == LOW);

    setup_wifi();
    mqttClient.setServer(MQTT_SERVER_IP, MQTT_PORT);
    mqttClient.setCallback(mqtt_callback);
    mqttClient.setBufferSize(MQTT_MAX_PACKET_SIZE); 

    nfc_online = setup_nfc();
}

// ===============================================================
// LOOP PRINCIPALE
// ===============================================================
void loop() {
    if (!mqttClient.connected()) reconnect_mqtt();
    mqttClient.loop();

    if (!nfc_online && (millis() - lastNfcReconnect > 3000)) {
        nfc_online = setup_nfc();
        lastNfcReconnect = millis();
    }

    runStateMachine();
}

// ===============================================================
// GESTIONE MACCHINA A STATI
// ===============================================================

void changeState(SystemState newState) {
    currentState = newState;
    stateStartTime = millis();
    
    // --- MODIFICA CRUCIALE QUI ---
    // Impostiamo l'autorizzazione APPENA entriamo nello stato,
    // senza aspettare che finisca l'animazione LED.
    
    switch (currentState) {
        case STATE_IDLE:                
            if (lockdownMode) setLeds(CRGB::Red);
            else setLeds(CRGB::Black); 
            break;
            
        case STATE_NFC_VERIFYING:       
            setLeds(CRGB::Blue); 
            break;

        case STATE_ACCESS_GRANTED_WAIT: 
            setLeds(CRGB::Green); 
            isAuthorizedOpen = true; // <--- AUTORIZZAZIONE IMMEDIATA
            Serial.println("AUTORIZZAZIONE ATTIVA (Verde)");
            break;

        case STATE_ACCESS_DENIED_WAIT:  
            setLeds(CRGB::Red); 
            break;

        case STATE_USER_OPEN_WAIT:      
            setLeds(CRGB::Cyan); 
            isAuthorizedOpen = true; // <--- AUTORIZZAZIONE IMMEDIATA
            Serial.println("AUTORIZZAZIONE ATTIVA (Utente)");
            break;

        case STATE_UNLOCKING:           
            digitalWrite(PIN_MOSFET_LOCK, HIGH); 
            break;
        
        case STATE_PHOTO_PREPARE:       
            setLeds(CRGB::Black); 
            digitalWrite(PIN_FLASH_LED, HIGH); 
            break;
    }
    Serial.print("Stato cambiato a: "); Serial.println(currentState);
}

void runStateMachine() {
    unsigned long timeInState = millis() - stateStartTime;

    switch (currentState) {
        case STATE_IDLE:
            handlePeripheralsInIdle(); 
            break;

        case STATE_NFC_VERIFYING:
            if (timeInState > TIME_NFC_TIMEOUT) changeState(STATE_ACCESS_DENIED_WAIT);
            break;

        case STATE_ACCESS_GRANTED_WAIT:
            // Rimosso il codice che settava isAuthorizedOpen qui.
            // Ora aspettiamo solo il tempo del LED prima di scattare il magnete
            if (timeInState > TIME_LED_GRANT) {
                changeState(STATE_UNLOCKING);
            }
            break;

        case STATE_USER_OPEN_WAIT:
            // Rimosso il codice che settava isAuthorizedOpen qui.
            if (timeInState > TIME_LED_USER) {
                changeState(STATE_UNLOCKING);
            }
            break;

        case STATE_ACCESS_DENIED_WAIT:
            if (timeInState > TIME_LED_DENY) changeState(STATE_IDLE);
            break;

        case STATE_UNLOCKING:
            if (timeInState > TIME_LOCK_IMPULSE) {
                digitalWrite(PIN_MOSFET_LOCK, LOW);
                changeState(STATE_IDLE);
            }
            break;

        case STATE_PHOTO_PREPARE:
            if (timeInState > TIME_FLASH_STABILIZE) {
                configureCamera(); 
                changeState(STATE_PHOTO_INIT);
            }
            break;

        case STATE_PHOTO_INIT:
            if (timeInState > TIME_CAM_INIT) {
                changeState(STATE_PHOTO_CAPTURE);
            }
            break;

        case STATE_PHOTO_CAPTURE:
            {
                camera_fb_t *fb = esp_camera_fb_get(); 
                digitalWrite(PIN_FLASH_LED, LOW); 
                
                if (fb) {
                    mqttClient.publish(TOPIC_IMAGE_RAW, (const uint8_t*)fb->buf, fb->len, false);
                    esp_camera_fb_return(fb); 
                } 
                
                delay(50); 
                esp_camera_deinit(); 
                changeState(STATE_IDLE); 
            }
            break;
    }
}

// ===============================================================
// LOGICHE PERIFERICHE (Sensori)
// ===============================================================

void handlePeripheralsInIdle() {
    checkNFC(); 
    handleDoorLogic();
}

void handleDoorLogic() {
    if (millis() - lastDoorEvent < COOLDOWN_DOOR) return;

    bool currentDoorClosed = (digitalRead(PIN_FEEDBACK_SERRATURA) == LOW); 

    // --- RILEVAMENTO APERTURA ---
    if (doorWasClosed && !currentDoorClosed) {
        Serial.println("Evento: Porta APERTA");
        
        // Qui controlliamo la variabile che abbiamo settato in changeState
        if (!isAuthorizedOpen) {
            mqttClient.publish(TOPIC_TAMPER_STATUS, "FORZATA");
            Serial.println("ALLARME: Manomissione Rilevata!");
        } else {
            Serial.println("Apertura Autorizzata OK.");
        }
        
        doorWasClosed = false;
        lastDoorEvent = millis();
    }
    
    // --- RILEVAMENTO CHIUSURA ---
    else if (!doorWasClosed && currentDoorClosed) {
        Serial.println("Evento: Porta RICHUSA");
        
        // Resettiamo l'autorizzazione solo ALLA FINE del ciclo
        isAuthorizedOpen = false; 
        
        doorWasClosed = true;
        lastDoorEvent = millis();
        
        // Scatta foto
        changeState(STATE_PHOTO_PREPARE);
    }
}

void checkNFC() {
    if (!nfc_online) return;

    uint8_t uid[] = { 0, 0, 0, 0, 0, 0, 0 };
    uint8_t uidLength;
    
    if (nfc.readPassiveTargetID(PN532_MIFARE_ISO14443A, uid, &uidLength, 50)) {
        String uidString = "";
        for (uint8_t i = 0; i < uidLength; i++) {
            if (uid[i] < 0x10) uidString += "0";
            uidString += String(uid[i], HEX);
            if (i < uidLength - 1) uidString += "-";
        }
        uidString.toUpperCase();
        
        if (mqttClient.connected()) {
            mqttClient.publish(TOPIC_NFC_REQUEST, uidString.c_str());
            changeState(STATE_NFC_VERIFYING); 
        } else {
            bool valid = false;
            for (int i = 0; i < NUM_OFFLINE_TAGS; i++) {
                if (uidString == String(validOfflineTags[i])) { valid = true; break; }
            }
            if (valid) changeState(STATE_ACCESS_GRANTED_WAIT);
            else changeState(STATE_ACCESS_DENIED_WAIT);
        }
    }
}

// ===============================================================
// MQTT CALLBACK 
// ===============================================================
void mqtt_callback(char* topic, byte* payload, unsigned int length) {
    String message;
    for (int i = 0; i < length; i++) message += (char)payload[i];
    Serial.print("MQTT CMD: "); Serial.println(message);

    if (String(topic) == TOPIC_COMMAND) {
        
        if (message == "LOCKDOWN") {
            lockdownMode = true; 
            if (currentState == STATE_IDLE) setLeds(CRGB::Red); 
            return;
        }
        
        if (message == "SICUREZZA_OK") {
            lockdownMode = false; 
            if (currentState == STATE_IDLE) setLeds(CRGB::Black); 
            return;
        }

        if (message == "ACCESSO_GARANTITO") {
            if (currentState == STATE_NFC_VERIFYING) changeState(STATE_ACCESS_GRANTED_WAIT);
        }
        else if (message == "ACCESSO_NEGATO") {
            if (currentState == STATE_NFC_VERIFYING) changeState(STATE_ACCESS_DENIED_WAIT);
        }
        else if (message == "APRI_UTENTE") {
            if (currentState == STATE_IDLE) changeState(STATE_USER_OPEN_WAIT);
        }
        else if (message == "SCATTA_FOTO") {
            if (currentState == STATE_IDLE) changeState(STATE_PHOTO_PREPARE);
        }
    }
}

// ===============================================================
// UTILITY
// ===============================================================

void setLeds(CRGB color) {
    fill_solid(leds, NUM_LEDS, color);
    FastLED.show();
}

void setup_wifi() {
    WiFi.begin(WLAN_SSID, WLAN_PASS);
}

void reconnect_mqtt() {
    if (millis() - lastMqttReconnect > 5000) {
        lastMqttReconnect = millis();
        if (mqttClient.connect(DEVICE_ID)) {
            mqttClient.subscribe(TOPIC_COMMAND);
        }
    }
}

bool setup_nfc() {
    Wire.end(); delay(100);
    Wire.begin(PIN_NFC_SDA, PIN_NFC_SCL);
    nfc.begin();
    if (!nfc.getFirmwareVersion()) return false;
    nfc.SAMConfig();
    return true;
}

void configureCamera() {
    camera_config_t config;
    config.ledc_channel = LEDC_CHANNEL_0;
    config.ledc_timer = LEDC_TIMER_0;
    config.pin_d0 = CAM_PIN_D0; config.pin_d1 = CAM_PIN_D1;
    config.pin_d2 = CAM_PIN_D2; config.pin_d3 = CAM_PIN_D3;
    config.pin_d4 = CAM_PIN_D4; config.pin_d5 = CAM_PIN_D5;
    config.pin_d6 = CAM_PIN_D6; config.pin_d7 = CAM_PIN_D7;
    config.pin_xclk = CAM_PIN_XCLK; config.pin_pclk = CAM_PIN_PCLK;
    config.pin_vsync = CAM_PIN_VSYNC; config.pin_href = CAM_PIN_HREF;
    config.pin_sccb_sda = CAM_PIN_SIOD; config.pin_sccb_scl = CAM_PIN_SIOC;
    config.pin_pwdn = CAM_PIN_PWDN; config.pin_reset = CAM_PIN_RESET;
    config.xclk_freq_hz = 20000000;
    config.pixel_format = PIXFORMAT_JPEG;
    config.frame_size = FRAMESIZE_VGA;
    config.jpeg_quality = 12; 
    config.fb_count = 1;
    config.grab_mode = CAMERA_GRAB_LATEST;

    esp_camera_init(&config);
    sensor_t * s = esp_camera_sensor_get();
    if (s != NULL) {
        s->set_brightness(s, 1);
        s->set_gain_ctrl(s, 1);
        s->set_exposure_ctrl(s, 1);
        s->set_whitebal(s, 1); 
    }
}