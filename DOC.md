# Documentación técnica

## 🛠 Herramientas utilizadas

- **Docker & Docker Compose** → para orquestar Zookeeper, Kafka y la API .NET.
- **Apache Kafka (Confluent Platform 7.7.0)** → sistema de mensajería distribuido.
- **Zookeeper** → servicio de coordinación usado por Kafka.
- **.NET 8 (ASP.NET Core Minimal API)** → expone endpoints REST y maneja el servidor SSE.
- **Confluent.Kafka (librería NuGet)** → cliente Kafka oficial para .NET.
- **SSE (Server-Sent Events)** → protocolo para enviar eventos del servidor al cliente en tiempo real.
- **cURL / navegador** → clientes de prueba.

## ⚙️ Cómo funciona la arquitectura

1. **Cliente → API**  
   El cliente (navegador o curl) envía un `POST /api/events` con un payload JSON.  
   La API produce ese mensaje en el tópico `events` de Kafka.

2. **Kafka → Consumer interno en .NET**  
   La API tiene un servicio en background que actúa como consumer del tópico `events`.  
   Cada vez que recibe un mensaje, lo reenvía al **hub SSE**.

3. **Hub SSE → Clientes conectados**  
   Los clientes que están suscritos a `GET /sse/stream` reciben los eventos en tiempo real usando **Server-Sent Events**.  
   El archivo `wwwroot/index.html` incluye un ejemplo simple de interfaz para enviar y mostrar eventos.

## 🔄 Flujo resumido

```
POST /api/events ─▶ Kafka topic "events" ─▶ Consumer interno ─▶ SSE Hub ─▶ Clientes suscritos
```

## 🚀 Casos de uso

- Notificaciones en tiempo real en apps web.
- Logs en vivo.
- Streaming de eventos desde backend a múltiples clientes.

---

## 📖 Archivos importantes

- `docker-compose.yml` → define Zookeeper, Kafka y NotifyApi.
- `kafka-init/create-topics.sh` → script para crear el tópico `events`.
- `NotifyApi/Program.cs` → API principal en .NET con producer, consumer y SSE.
- `NotifyApi/wwwroot/index.html` → ejemplo simple de frontend SSE.
