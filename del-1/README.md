# Del 1 — Från sensor till API med MQTT

**Schemalagd tid:** cirka 75 minuter.
**Med fördjupningen om sampling:** cirka 120 minuter.
## Syfte

Ni ska följa en temperaturmätning genom ett litet IoT-system och se vad varje komponent gör.

```text
Sensor ──HTTP──> Gateway ──MQTT──> Broker ──MQTT──> API
```

Sensorn skickar ett lokalt HTTP-anrop till gatewayn. Gatewayn validerar mätningen och publicerar den med MQTT. Miljön förenklar internet till ett lokalt Docker-nätverk.

Gatewayn är en produktionsnära utbyggnad av Jensen IoT Platform och inte ett nytt krav i den ordinarie inlämningslaborationen.

| Komponent | Ansvar |
| --- | --- |
| `sensor` | Skapar temperaturmätningar och skickar dem med HTTP |
| `gateway` | Validerar identitet och mätdata samt publicerar med MQTT |
| `broker` | Distribuerar MQTT-meddelanden till prenumeranter |
| `api` | Prenumererar på telemetri och visar senaste värdet via HTTP |

## Lärandemål

Efter övningen ska ni kunna:

- förklara skillnaden mellan sensor, gateway, broker och API
- förklara varför sensorn använder HTTP lokalt och gatewayn använder MQTT vidare
- identifiera telemetri och beskriva varför tidsstämpel och `deviceId` behövs
- publicera och prenumerera på MQTT-topics
- förklara publish/subscribe, QoS 0/1, retained messages och Last Will
- visa hur gatewayn validerar device identity innan data skickas vidare
- resonera om sampling och datamängd

## Tidsplan

| Tid | Moment |
| --- | --- |
| 0–10 min | Starta miljön och kontrollera dataflödet |
| 10–20 min | Följ en mätning genom sensor, gateway och API |
| 20–30 min | Prenumerera på MQTT-topics |
| 30–50 min | Testa retained message och Last Will |
| 50–65 min | Testa device identity och gatewayns validering |
| 65–75 min | Rita arkitekturen och sammanfatta |

Under det schemalagda passet genomför ni moment 1–3 och 5–8. Moment 4 om sampling är en fördjupning som ni gör om läraren anger att det finns tid eller efter passet.

## Förberedelser

Alla kommandon körs från katalogen `del-1`.

```bash
docker version
docker compose version
```

## Scenario

Ett modernt lager har en temperatursensor. Sensorn kan bara skapa mätvärden. Gatewayn kontrollerar datan och skickar godkänd telemetri vidare. API:t visar den senaste kända mätningen.

```text
Sensor ──HTTP──> Gateway ──MQTT──> Broker ──MQTT──> API
          lokalt              internet
```

## 1. Starta IoT-systemet

```bash
docker compose up --build -d
docker compose ps
```

**Kontrollpunkt:** `broker`, `gateway`, `api` och `sensor` ska vara startade.

Följ hela flödet:

```bash
docker compose logs -f sensor gateway api
```

Avsluta loggvisningen med `Ctrl+C`; tjänsterna fortsätter köra.

### Diskutera

- Vilken komponent skapar mätvärdet?
- Vilken komponent validerar det?
- Vilken komponent presenterar det för en klient?

## 2. Följ en mätning

Öppna `http://localhost:8000/devices` eller kör:

```bash
curl http://localhost:8000/devices
```

Windows PowerShell kan använda:

```powershell
curl.exe http://localhost:8000/devices
```

Jämför fälten i API-svaret med loggarna från sensor och gateway.

### Kontrollpunkt

Ni ska kunna följa samma `deviceId` genom:

```text
POST /measurements
        ↓ gatewayn validerar
warehouse/telemetry/sensor-001/temperature
        ↓ brokern distribuerar
API:t prenumererar
        ↓
GET /devices
```

Sensorn känner bara till gatewayns HTTP-adress. Den känner inte till MQTT-brokern eller API:t.

## 3. Prenumerera direkt på MQTT

Öppna ett nytt terminalfönster:

```bash
docker compose exec broker mosquitto_sub -h localhost -t "warehouse/#" -v
```

### Titta efter

- Vilka topics används?
- Varför syns ingen `raw`-topic från sensorn?
- Vilken data tog gatewayn bort eller lade till innan publicering?
- Behöver sensorn känna till API:t?

## 4. Fördjupning — ändra sampling

I `compose.yaml`, ändra sensorns intervall från:

```yaml
SAMPLE_INTERVAL_SECONDS: "3"
```

till:

```yaml
SAMPLE_INTERVAL_SECONDS: "1"
```

Starta om sensorn:

```bash
docker compose up -d sensor
docker compose logs -f sensor
```

### Räkna

- Hur många mätningar skickas per minut med intervall 3 sekunder?
- Hur många skickas per dygn med intervall 1 sekund?
- När ger fler mätningar verkligt värde?

Återställ gärna intervallet till `3` innan ni fortsätter.

## 5. Retained message

Gatewayn publicerar senaste godkända temperatur med `retain=True`. Starta en helt ny prenumeration:

```bash
docker compose exec broker mosquitto_sub -h localhost -t "warehouse/telemetry/+/temperature" -v -C 1
```

**Förväntat resultat:** kommandot får ett värde direkt och avslutas. Det behöver inte vänta på sensorns nästa mätning.

### Diskutera

- Varför är detta användbart för en dashboard?
- Varför ersätter retained message inte en historikdatabas?

## 6. Last Will

Gatewayn är MQTT-klienten och har därför registrerat sitt eget `offline`-meddelande som Last Will. Följ status:

```bash
docker compose exec broker mosquitto_sub -h localhost -t "warehouse/status/+" -v
```

Öppna en annan terminal och stoppa gatewayn abrupt:

```bash
docker compose kill gateway
```

**Förväntat resultat:** brokern publicerar `warehouse/status/gateway-001 offline`. Sensorn börjar samtidigt logga `GATEWAY OFFLINE` eftersom dess lokala HTTP-anrop inte kan levereras.

Starta gatewayn igen:

```bash
docker compose up -d gateway
docker compose logs -f gateway
```

Vänta tills loggen visar `HTTP IN → MQTT` och avsluta sedan loggvisningen med `Ctrl+C`. Då vet ni att gatewayn har registrerat sensorn innan nästa test.

### Sensorstatus utan MQTT

Sensorn är inte själv ansluten till brokern och kan därför inte använda MQTT Last Will. Gatewayn markerar i stället sensorn som offline om ingen mätning kommit på åtta sekunder.

Stoppa bara sensorn och vänta:

```bash
docker compose stop sensor
```

**Förväntat resultat:** gatewayn publicerar `warehouse/status/sensor-001 offline` efter timeout.

Starta sensorn igen innan ni fortsätter:

```bash
docker compose start sensor
```

## 7. Device identity

Ändra bara sensorns `DEVICE_TOKEN` i `compose.yaml` till:

```yaml
DEVICE_TOKEN: wrong-token
```

Återskapa sensorn och följ gatewayns logg:

```bash
docker compose up -d sensor
docker compose logs -f gateway
```

**Förväntat resultat:** gatewayn skriver `REJECT fel token` och skickar inte mätningen vidare.

### Diskutera

- Varför räcker inte ett `deviceId` som skydd?
- Varför är en gemensam demo-token sämre än en unik identitet per enhet?
- Vad skulle certifikat tillföra i produktion?

Återställ token till `warehouse-demo-token` och återskapa sensorn:

```bash
docker compose up -d sensor
```

## 8. Rita systemet

Rita flödet och skriv vad varje pil transporterar:

```text
Sensor ──HTTP──> Gateway ──MQTT──> Broker ──MQTT──> API → Klient
```

Markera även:

- HTTP-endpointen `/measurements`
- telemetry topic
- status topic
- var validering sker
- var senaste värdet finns

## Reflektionsfrågor

Tänk först själv i två minuter. Jämför sedan era svar två och två. Motivera alltid svaret utifrån flödet ni har observerat.

1. Internetförbindelsen försvinner i tio minuter. Vilken komponent bör buffra mätningarna, och varför?
2. En dashboard startar efter att sensorn redan har skickat flera värden. Vad får dashboarden genom retained message, och vilken information saknas fortfarande?
3. Två fysiska sensorer använder av misstag samma `deviceId`. Vilka problem kan det skapa i API:t och dashboarden?
4. Lagret växer från en till tusen sensorer. Vad behöver ni ta hänsyn till innan ni väljer samplingsintervall?
5. API:t är tillfälligt nere men Mosquitto och gatewayn fungerar. Vilken data kan systemet fortfarande ta emot, och vad krävs för att inget viktigt ska förloras?

## Avsluta

```bash
docker compose down
```

## Sammanfattning

Förklara med egna ord:

1. Varför behövs en broker i publish/subscribe?
2. Vad gör gatewayn som sensorn och API:t inte gör?
3. När passar MQTT bättre än ett direkt HTTP-anrop?
4. Vad är skillnaden mellan retained message och Last Will?
