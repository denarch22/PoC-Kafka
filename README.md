# Kafka Notify (.NET 8 + Kafka + SSE)

Este proyecto es una POC mínima para manejar notificaciones/eventos usando **Kafka** y un front con **Server-Sent Events (SSE)**.

## 🚀 Cómo levantar el entorno

### 1) Clonar o descomprimir el proyecto

```bash
cd kafka-notify
```

### 2) Levantar con Docker

```bash
docker compose up -d --build
```

Esto inicia:
- **Zookeeper**
- **Kafka** (puerto interno `9092`, expuesto en host `29092`)
- **Init** que crea el tópico `events`
- **API .NET 8** en `http://localhost:5088`

### 3) Probar la aplicación

**Abrir el front en el navegador:**
```
http://localhost:5088
```

**Publicar un evento vía API:**
```bash
curl -X POST http://localhost:5088/api/events   -H "Content-Type: application/json"   -d '{"type":"demo","payload":"hola desde curl"}'
```

**Escuchar SSE en terminal:**
```bash
curl -N http://localhost:5088/sse/stream
```

Deberías ver los mensajes en tiempo real.

---

## ⚙️ Desarrollo local (opcional)

Si quieres correr la API fuera de Docker:

```bash
cd NotifyApi
dotnet restore
dotnet run
```

Accede a:
- `http://localhost:5088`
- `http://localhost:5088/sse/stream`

---

## 📌 Notas

- Dentro de Docker la API usa `Kafka__BootstrapServers=kafka:9092`
- Fuera de Docker la API usa `localhost:29092`
- El tópico `events` se crea automáticamente en el contenedor `kafka-init`
