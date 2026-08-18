# IoT och Cloud Dataflöden — praktiska övningar

Två fristående, individuella övningar som var för sig startas med en egen Docker Compose-fil. Du behöver aldrig starta del 1 för att kunna genomföra del 2.

```text
Del 1: Sensor ─HTTP→ Gateway ─MQTT→ Broker ─MQTT→ API

Del 2: Producer (simulerat API) → Kafka ─┬→ Dashboard
                                         ├→ Analytics
                                         └→ Router → RabbitMQ → Worker
```

## Övningens delar

### Del 1 — Från sensor till API med MQTT

Du startar en färdig sensor, gateway, MQTT-broker och ett API. Därefter undersöker du telemetri, topics, publish/subscribe, retained messages, Last Will och device identity.

**Schemalagd tid:** cirka 75 minuter.
**Med alla fördjupningsmoment:** cirka 120 minuter.

Följ instruktionerna i [`del-1/README.md`](del-1/README.md).

### Del 2 — Kafka, RabbitMQ och tåliga workers

Du följer samma mätning genom ett Apache Kafka-topic till flera konsumenter. Höga temperaturer blir separata larmjobb i RabbitMQ och behandlas av workers med retry och Dead Letter Queue. En webbaserad kontrollpanel visar flödet på `http://localhost:8080`.

**Schemalagd tid:** cirka 90 minuter.
**Med alla fördjupningsmoment:** cirka 150 minuter.

Följ instruktionerna i [`del-2/README.md`](del-2/README.md).

## Sambandet mellan delarna

Del 1 slutar när API:t har tagit emot validerad telemetri. Del 2 börjar där API:t i ett större system skulle publicera eventet `MeasurementReceived` till Kafka. För att del 2 ska kunna köras fristående finns en `producer` som simulerar denna del av API:t.

Du behöver därför inte genomföra del 1 för att börja med del 2. Båda delarna har färdig kod och egna Docker Compose-miljöer så att varje student börjar från samma fungerande utgångsläge.

## Starta rätt del

Del 1 startar endast sensor-, gateway- och MQTT-flödet:

```bash
cd del-1
docker compose up --build -d
```

Del 2 startar hela Kafka- och RabbitMQ-flödet, inklusive producent, konsumenter, worker och dashboard:

```bash
cd del-2
docker compose up --build -d
```

Compose-projekten heter `jensen-iot-del-1` respektive `jensen-iot-del-2`. Deras containrar och interna nätverk hålls därför separerade, även om båda delarna skulle vara startade samtidigt.

## Struktur

```text
jensen-iot/
├── README.md
├── del-1/
│   ├── README.md
│   ├── compose.yaml
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── sensor.py
│   ├── gateway.py
│   ├── api.py
│   └── mosquitto/config/mosquitto.conf
└── del-2/
    ├── README.md
    ├── compose.yaml
    ├── Dockerfile
    ├── frontend.py
    ├── requirements.txt
    ├── pipeline.py
    ├── static/
    └── templates/
```

## Förberedelser

Du behöver:

- Docker Desktop eller Docker Engine med Docker Compose
- terminal och kodeditor

Kontrollera installationen:

```bash
docker version
docker compose version
```

Kommandona fungerar i macOS, Linux och Windows PowerShell. Om ett terminalfönster ska fortsätta visa loggar öppnar du ett nytt terminalfönster för nästa kommando.
