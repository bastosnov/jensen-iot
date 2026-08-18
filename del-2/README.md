# Del 2 — Kafka, RabbitMQ och tåliga workers

**Schemalagd tid:** cirka 90 minuter.
**Med alla fördjupningsmoment:** cirka 150 minuter.
## Syfte

Ni ska se skillnaden mellan en stream och en queue genom att följa riktiga meddelanden.

```text
                         ┌→ Web Dashboard
Producer → Kafka telemetry ├→ Analytics
                          └→ Router → RabbitMQ Queue → Worker
                                                        ↓
                                                   Retry / DLQ
```

Kafka-topic `telemetry` är streamen som flera konsumentgrupper kan läsa. RabbitMQ-kön `alert-jobs` fördelar larmjobb mellan workers. Systemen har medvetet olika ansvar så att skillnaden mellan stream och queue blir synlig.

`producer` simulerar den del av API:t som, efter validering i del 1, skulle publicera eventet `MeasurementReceived`. Därför kan övningen köras utan att del 1 är startad.

| Komponent | Ansvar |
| --- | --- |
| `producer` | Simulerar API:t och publicerar mätningar till Kafka |
| `kafka` | Lagrar telemetri som en återläsbar event-stream |
| `dashboard` | Läser samma stream och visualiserar flödet |
| `analytics` | Läser streamen i en egen konsumentgrupp |
| `router` | Gör höga temperaturer till larmjobb |
| `rabbitmq` | Köar larmjobb och fördelar dem mellan workers |
| `alert-worker` | Behandlar jobb samt hanterar retry och DLQ |

## Lärandemål

Efter övningen ska ni kunna:

- förklara varför flera konsumenter kan läsa samma stream-event
- använda dashboarden för att följa telemetri, kö och larm
- förklara varför ett queue-jobb normalt tas av en worker
- skilja mellan eventet `MeasurementReceived` och jobbet `SendTemperatureAlert`
- observera backpressure när producenten är snabbare än konsumenten
- beskriva när retry hjälper och när ett meddelande ska flyttas till DLQ
- resonera om idempotency, Edge/Cloud och skydd av sensordata

## Tidsplan

| Tid | Moment |
| --- | --- |
| 0–15 min | Starta systemet och öppna dashboarden |
| 15–30 min | Följ samma event genom Kafka till flera konsumenter |
| 30–45 min | Följ ett larmjobb genom RabbitMQ till en worker |
| 45–60 min | Skala workers och observera arbetsfördelning |
| 60–80 min | Observera retry och Dead Letter Queue |
| 80–90 min | Sammanfatta Kafka-, RabbitMQ- och workerflödet |

Under det schemalagda passet genomför ni moment 1–4 och 6 och går sedan till sammanfattningen. Moment 5 samt 7–9 är fördjupningar som ni gör om läraren anger att det finns tid eller efter passet.

## Förberedelser

Alla kommandon körs från katalogen `del-2`.

```bash
docker version
docker compose version
```

## Scenario

Temperatursensorer i ett modernt lager producerar kontinuerligt mätdata. I den här fristående övningen representerar `producer` det API som redan har tagit emot och validerat mätningarna.

- Dashboarden ska visa varje mätning.
- Analytics ska analysera varje mätning.
- Temperatur över 30 °C ska skapa larmjobbet `SendTemperatureAlert`.
- Ett larmjobb ska behandlas av en worker.

## 1. Starta dataflödet

```bash
docker compose up --build -d
docker compose ps -a
```

**Kontrollpunkt:** `kafka` och `rabbitmq` ska vara `healthy`. `producer`, `dashboard`, `analytics`, `router` och `alert-worker` ska vara `Up`.

Tjänsten `kafka-init` skapar övningens topics och avslutas sedan med status `Exited (0)`. Det betyder att initieringen lyckades.

Öppna dashboarden:

```text
http://localhost:8080
```

RabbitMQ har även ett administrationsgränssnitt:

```text
http://localhost:15672
```

Logga in med användarnamn `guest` och lösenord `guest`.

Kontrollera även dess health endpoint:

```bash
curl http://localhost:8080/health
```

Windows PowerShell kan använda:

```powershell
curl.exe http://localhost:8080/health
```

Följ backend-flödet i ett annat terminalfönster:

```bash
docker compose logs -f producer analytics router alert-worker
```

Avsluta loggvisningen med `Ctrl+C`; tjänsterna fortsätter köra.

### Kontrollpunkt

Ni ska se:

- `KAFKA telemetry` när producenten publicerar en mätning
- samma mätning i webbdashboarden och `ANALYTICS`-loggen
- `QUEUE` när temperaturen överstiger 30 °C
- `ALERT` när workern behandlar jobbet

Dashboarden ska visa:

- senaste temperatur och larmgräns
- graf över de senaste mätningarna
- antal events i streamen och jobb i kön
- behandlade larm och vilken worker som tog jobbet
- meddelanden som hamnat i Dead Letter Queue

## 2. Undersök Kafka-streamen

Läs fem events direkt från Kafka-topic `telemetry`:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic telemetry --from-beginning --max-messages 5
```

Visa topicens partitioner och senaste offsets:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic telemetry

docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic telemetry
```

### Diskutera

- Varför kan både webbdashboarden och analytics läsa samma Kafka-event?
- Vilka fält gör eventet möjligt att felsöka senare?
- Är Kafka bara för realtid, eller kan gamla events också läsas?

## 3. Undersök kön

Stoppa workern tillfälligt:

```bash
docker compose stop alert-worker
```

Vänta tills routern skapat några larmjobb och kontrollera RabbitMQ-kön:

```bash
docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers
```

Starta workern igen och följ kön:

```bash
docker compose start alert-worker
docker compose logs -f alert-worker
```

Kör `rabbitmqctl list_queues name messages consumers` igen i ett annat terminalfönster.

Titta samtidigt på kortet **Jobb i queue** i dashboarden. Det ska öka när workern är stoppad och minska när den startas igen.

### Diskutera

- Varför minskar kölängden?
- Kan dashboarden läsa samma queue-jobb efter workern?
- Varför är ett larm ett jobb men en temperaturmätning ett event?

## 4. Skala workers

Starta tre workers:

```bash
docker compose up -d --scale alert-worker=3
docker compose ps
docker compose logs -f alert-worker
```

### Titta efter

Varje `ALERT` innehåller containerns namn. Olika workers tar olika jobb, men samma jobb ska inte behandlas av alla workers.

Dashboardens lista **Behandlade larm** visar också vilken worker som tog respektive jobb.

### Tumregel

```text
Queue  → workers delar på jobben
Kafka → konsumentgrupper läser samma events oberoende av varandra
```

## 5. Fördjupning — skapa backpressure

Stoppa alla alert-workers:

```bash
docker compose stop alert-worker
```

Ändra `SAMPLE_INTERVAL_SECONDS` för `producer` i `compose.yaml` från `2` till `0.2` och återskapa producenten:

```bash
docker compose up -d producer
```

Följ kölängden flera gånger:

```bash
docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers
```

Dashboardens queue-räknare visar samma förändring visuellt.

### Diskutera

- Vilken komponent producerar snabbare än nästa steg hinner med?
- Vilka alternativ finns: fler workers, lägre sampling eller filtrering på edge?
- När skulle det vara farligt att kasta mätdata?

Återställ intervallet till `2` och starta workern:

```bash
docker compose up -d producer alert-worker
```

## 6. Retry och Dead Letter Queue

Var femtonde mätning över 30 °C innehåller ett simulerat permanent fel. Följ workern tills ni ser `RETRY` och `DLQ`:

```bash
docker compose logs -f alert-worker
```

Visa att RabbitMQ-kön `alert-dlq` innehåller meddelandet:

```bash
docker compose exec rabbitmq rabbitmqctl list_queues name messages consumers
```

Öppna även RabbitMQ Management på `http://localhost:15672`, välj **Queues and Streams** och sedan `alert-dlq`. Samma meddelande ska visas i dashboardens panel **Dead Letter Queue**.

### Diskutera

- Varför hjälper retry vid nätverksfel men inte vid ett permanent fel?
- Varför flyttas jobbet undan efter tre försök?
- Vilken information behöver sparas för felsökning och återkörning?

## 7. Fördjupning — idempotency

Anta att workern skickade ett SMS men kraschade innan jobbet markerades som klart. Samma jobb kan då levereras igen.

Designa en kontroll med `jobId`:

```text
Ta emot jobb
    ↓
Har jobId redan behandlats? ── ja → gör inget
    ↓ nej
Skicka larm och spara jobId
```

### Diskutera

- Var ska behandlade `jobId` sparas?
- Hur länge behöver de sparas?
- Varför ska samma jobb inte skicka två SMS?

Detta är en designuppgift. Ni behöver inte ändra koden.

## 8. Fördjupning — Edge eller Cloud?

Placera följande ansvar på edge eller i cloud:

- stoppa en maskin inom 20 ms
- lagra ett års temperaturhistorik
- visa dashboard för flera lager
- filtrera bort oförändrade värden
- träna en analysmodell på data från alla lager

Rita sedan ert flöde med samma komponenttyper som i övningen:

```text
Sensor → Edge/Gateway → API → Kafka ─┬→ Dashboard/Analytics
                                     └→ Router → RabbitMQ → Worker
```

Motivera minst två tradeoffs kring latency, nätverk, kostnad och drift.

## 9. Fördjupning — säkerhet

Anta att en angripare kan skriva egna events till Kafka-topic `telemetry` eller lägga egna jobb i RabbitMQ.

Beskriv hur ni skulle skydda ett produktionssystem med:

- unik device identity
- TLS
- rättigheter per Kafka-topic och RabbitMQ-kö
- validering i gateway/API

Kafka- och RabbitMQ-miljöerna i övningen är medvetet lokala och osäkrade. Exponera dem inte mot internet.

## Reflektionsfrågor

Tänk först själv i två minuter. Jämför sedan era svar två och två. Använd observationer från Kafka, RabbitMQ, loggarna och dashboarden i era motiveringar.

1. Dashboarden är nere i fem minuter medan Kafka fortsätter ta emot events. Vad bör dashboarden kunna läsa när den startar igen?
2. Två analytics-instanser använder samma Kafka-konsumentgrupp. Hur skiljer sig resultatet från om de använder var sin konsumentgrupp?
3. RabbitMQ-kön växer samtidigt som dashboarden fortsätter visa nya mätningar. Vad säger det om var flaskhalsen finns?
4. Workern skickar ett SMS men kraschar innan jobbet kvitteras. Hur förhindrar `jobId` att mottagaren får samma SMS två gånger?
5. Ett jobb ligger i `alert-dlq`. Vad behöver ni kontrollera innan ni skickar tillbaka det till `alert-jobs`?
6. Om ni bara fick övervaka ett mätvärde i systemet, vilket skulle ni välja och vilket problem skulle det hjälpa er upptäcka?

## Avsluta

Återställ eventuell ändring av sampling och kör:

```bash
docker compose down -v
```

## Sammanfattning

Förklara med egna ord:

1. Varför passar `MeasurementReceived` i en Kafka-stream?
2. Varför passar `SendTemperatureAlert` i en RabbitMQ-kö?
3. Vad visar en växande kö?
4. När ska ett jobb retryas och när ska det flyttas till DLQ?
