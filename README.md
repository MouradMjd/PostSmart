# 📦 PostaSmart Connect: AI-Powered IoT Smart Locker

[cite_start]PostaSmart is an advanced IoT Smart Locker system designed to solve the growing problems of missed deliveries, package theft, and weather damage. By combining edge hardware (ESP32-S3) with an intelligent Python backend, PostaSmart provides a secure, automated, and highly interactive package management solution.

## 🌟 Key Features

* **📱 Remote Telegram Control:** Users interact with the locker entirely through a Telegram Bot. [cite_start]If a courier arrives without an authorized NFC tag, they can contact the user, who can instantly request a live photo and **unlock the locker remotely** via a Telegram command[cite: 231, 233, 622].
* [cite_start]**🧠 Intelligent Vision (YOLOv8):** The system integrates a fine-tuned YOLOv8 model running on the backend to visually detect, count, and differentiate between parcels and letters. [cite_start]It uses Intersection over Union (IoU) to track positional changes inside the locker[cite: 67, 164].
* [cite_start]**🕵️‍♂️ Anomaly Detection (Machine Learning):** A Random Forest Classifier analyzes historical delivery/pickup data (time, day of the week, user type) to detect suspicious activities[cite: 572, 573]. [cite_start]It features an **Active Learning** loop: the bot alerts the user of anomalies, and the user's feedback (via Telegram buttons) retrains the model automatically[cite: 580].
* [cite_start]**🛡️ Anti-Tamper Security:** Hardware-level physical breach detection (Reed switch + Solenoid sensor) triggers an immediate "Lockdown Mode"[cite: 180, 186]. [cite_start]The system flashes red RGB LEDs and sends critical alerts to the owner and a dedicated neighborhood security Telegram group[cite: 188, 208, 224].
* [cite_start]**🗺️ Interactive Dashboard:** Includes a REST API (Flask) serving a Mobile App (MIT App Inventor) to visualize locker statuses and average pickup times on an interactive neighborhood map[cite: 39, 461, 475].

## 🏗️ System Architecture

[cite_start]The project relies on a distributed architecture using a robust MQTT communication bridge[cite: 500].

### 1. Hardware Layer (Edge)
* [cite_start]**Microcontroller:** ESP32-S3 with an OV2640 Camera module[cite: 24, 303].
* [cite_start]**Access Control:** PN532 NFC Module for local authentication [cite: 301] [cite_start]and Integrated Solenoid Lock[cite: 31].
* [cite_start]**Sensors & Actuators:** Reed switch for door state monitoring [cite: 25][cite_start], RGB LED Strip for visual feedback (Idle, Verify, Granted, Denied, Lockdown)[cite: 23, 420, 423, 428, 433].
* [cite_start]**Firmware Logic:** C++ / PlatformIO implementing a strict non-blocking State Machine for fast peripheral handling and immediate authorization responses[cite: 418].

### 2. Backend & Cloud Layer (Server)
* [cite_start]**Core Engine (`main_bot.py`):** A multi-threaded Python orchestrator that handles MQTT dispatching, YOLOv8 inference, and Telegram asynchronous communication[cite: 30, 68].
* **Machine Learning (`anomaly_detector.py`):** Sklearn-based Random Forest model with automatic retraining pipelines based on SQLite data[cite: 34].
* **Database:** SQLite managed via SQLAlchemy to track `mailbox_info`, `event_logs`, and authorized tags[cite: 58, 540, 541].
* [cite_start]**API Server (`api_server.py`):** Flask application exposing JSON endpoints for dynamic mapping and matplotlib-generated statistical charts[cite: 39, 461, 466].
* **Deployment:** Hosteddoon a Proxmox VE server utilizing lightweight LXC containers[cite: 631, 632].
