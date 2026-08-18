const elements = {
  connection: document.querySelector(".connection"),
  connectionText: document.querySelector("#connection-text"),
  temperatureCard: document.querySelector(".temperature-card"),
  temperature: document.querySelector("#temperature"),
  deviceId: document.querySelector("#device-id"),
  measurementTime: document.querySelector("#measurement-time"),
  streamLength: document.querySelector("#stream-length"),
  queueLength: document.querySelector("#queue-length"),
  processedAlerts: document.querySelector("#processed-alerts"),
  dlqLength: document.querySelector("#dlq-length"),
  chart: document.querySelector("#chart"),
  alerts: document.querySelector("#alerts"),
  dlq: document.querySelector("#dlq"),
};

function timeLabel(value) {
  if (!value) return "–";
  return new Intl.DateTimeFormat("sv-SE", { hour: "2-digit", minute: "2-digit", second: "2-digit" }).format(new Date(value));
}

function renderChart(measurements, limit) {
  elements.chart.replaceChildren();
  const values = measurements.map(item => Number(item.temperature));
  const max = Math.max(limit + 5, ...values, 40);
  for (const item of measurements) {
    const bar = document.createElement("div");
    const value = Number(item.temperature);
    bar.className = `bar${value > limit ? " alert" : ""}`;
    bar.style.height = `${Math.max(7, (value / max) * 100)}%`;
    bar.dataset.value = value.toFixed(1);
    bar.title = `${item.deviceId}: ${value.toFixed(1)} °C – ${timeLabel(item.occurredAt)}`;
    elements.chart.append(bar);
  }
}

function renderEvents(container, events, emptyMessage, isDlq = false) {
  container.replaceChildren();
  if (!events.length) {
    const empty = document.createElement("p");
    empty.className = "empty";
    empty.textContent = emptyMessage;
    container.append(empty);
    return;
  }
  for (const item of events) {
    const row = document.createElement("div");
    row.className = "event";
    const title = document.createElement("strong");
    title.textContent = item.deviceId || "Okänd enhet";
    const value = document.createElement("span");
    value.className = "value";
    value.textContent = `${Number(item.temperature).toFixed(1)} °C`;
    const detail = document.createElement("small");
    detail.textContent = isDlq
      ? `${item.reason || "Okänt fel"} · försök ${item.attempt || "–"}`
      : `${item.worker || "worker"} · ${timeLabel(item.processedAt)}`;
    row.append(title, value, detail);
    container.append(row);
  }
}

function render(state) {
  elements.connection.className = "connection online";
  elements.connectionText.textContent = "Live";
  const latest = state.latestMeasurement;
  if (latest) {
    const value = Number(latest.temperature);
    elements.temperature.textContent = value.toFixed(1);
    elements.deviceId.textContent = latest.deviceId;
    elements.measurementTime.textContent = timeLabel(latest.occurredAt);
    elements.temperatureCard.classList.toggle("alert", value > state.temperatureLimit);
  }
  elements.streamLength.textContent = state.metrics.streamLength;
  elements.queueLength.textContent = state.metrics.queueLength;
  elements.processedAlerts.textContent = state.metrics.processedAlerts;
  elements.dlqLength.textContent = state.metrics.dlqLength;
  renderChart(state.measurements, state.temperatureLimit);
  renderEvents(elements.alerts, state.alerts, "Inga larm ännu.");
  renderEvents(elements.dlq, state.dlq, "DLQ är tom.", true);
}

async function refresh() {
  try {
    const response = await fetch("/api/state", { cache: "no-store" });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    render(await response.json());
  } catch (error) {
    elements.connection.className = "connection offline";
    elements.connectionText.textContent = "Ingen kontakt";
  }
}

refresh();
setInterval(refresh, 1000);
