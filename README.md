# Práctica 5 — Apache Kafka: Visualizador Bitcoin en tiempo real

Visualizador en tiempo real del **precio de Bitcoin** y del **hash rate** de la red, utilizando **Apache Kafka** como plataforma de streaming y **JFreeChart** para la representación gráfica con dos ejes Y independientes.

> Práctica 5 de la asignatura **Gestión de Datos**  
> Grado en Ingeniería Informática — Facultad de Ciencias Sociales de Talavera de la Reina  
> Autor: **Oussama Bolbaroud**  
> Curso 2025/2026

---

## 📋 Descripción

La aplicación sigue el patrón **publish/subscribe** de Kafka:

1. Un **Producer** consulta cada segundo dos APIs REST públicas (Binance y Mempool.space) y publica los datos en el topic `bitcoin-stats`.
2. Un **Consumer** se suscribe al topic, recibe los mensajes y los representa en una gráfica JFreeChart con dos ejes Y independientes (precio en USD a la izquierda, hash rate a la derecha).
3. La gráfica soporta hasta **10.000 medidas** con ventana deslizante, tal y como exige el enunciado.

### Arquitectura

```
┌───────────────┐     ┌──────────┐     ┌──────────────┐     ┌───────────┐
│ Binance API   │────▶│          │     │              │     │           │
│ Mempool.space │────▶│ Producer │────▶│    Kafka     │────▶│ Consumer  │
└───────────────┘     │  (Java)  │     │ bitcoin-stats│     │ (JFChart) │
                      └──────────┘     └──────────────┘     └───────────┘
```

---

## 🛠️ Tecnologías

| Tecnología | Versión | Uso |
|-----------|---------|-----|
| Apache Kafka | 3.9.2 | Plataforma de streaming |
| Apache ZooKeeper | 3.8.4 | Coordinación del cluster |
| Java (JDK) | 23 | Lenguaje de Producer y Consumer |
| Apache Maven | 3.9.9 | Gestión de dependencias |
| kafka-clients | 3.9.2 | Cliente Java para Kafka |
| OkHttp | 4.12.0 | Cliente HTTP para las APIs REST |
| org.json | 20240303 | Parseo de respuestas JSON |
| JFreeChart | 1.5.4 | Gráfica con dos ejes |

### APIs utilizadas

- **Binance**: `https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT` — precio BTC/USDT en tiempo real.
- **Mempool.space**: `https://mempool.space/api/v1/mining/hashrate/24h` — hash rate medio de las últimas 24 horas.


---

## 📁 Estructura del proyecto

```
bitcoin-kafka/
├── pom.xml                                         # Dependencias Maven
├── README.md
└── src/main/java/gestiondatos/
    ├── BitcoinProducer.java                        # Publica en Kafka cada segundo
    └── BitcoinConsumer.java                        # Consume y dibuja la gráfica
```

---

## ⚙️ Requisitos previos

- **Windows 10/11** (los comandos de Kafka son los `.bat` de Windows)
- **Java JDK 17 o superior** (probado con JDK 23)
- **Apache Maven 3.9+**
- **Apache Kafka 3.9.2** 

### Instalación de Kafka

1. Descarga Kafka desde https://dlcdn.apache.org/kafka/3.9.2/kafka_2.13-3.9.2.tgz
2. Descomprime en `C:\kafka` (es importante que la ruta sea corta; en Windows, rutas largas producen errores al arrancar los scripts).

## 🚀 Ejecución

Necesitas **4 terminales abiertas simultáneamente**. Ejecútalas en este orden exacto:

### Terminal 1 — ZooKeeper

```powershell
cd C:\kafka
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
```

Deja la ventana corriendo.

### Terminal 2 — Broker Kafka

```powershell
cd C:\kafka
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

Espera a ver `[KafkaServer id=0] started`. Déjala corriendo.

### (Solo la primera vez) Crear el topic

```powershell
cd C:\kafka
.\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --topic bitcoin-stats --partitions 1 --replication-factor 1
```

Verifica con:

```powershell
.\bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092
```

### Terminal 3 — Consumer (abre la ventana de la gráfica)

```powershell
cd C:\Users\<tu_usuario>\Documents\bitcoin-kafka
mvn clean compile exec:java "-Dexec.mainClass=gestiondatos.BitcoinConsumer"
```

Se abrirá una ventana con la gráfica vacía, esperando mensajes.

### Terminal 4 — Producer (empieza a publicar)

```powershell
cd C:\Users\<tu_usuario>\Documents\bitcoin-kafka
mvn exec:java "-Dexec.mainClass=gestiondatos.BitcoinProducer"
```

La gráfica del Consumer se empezará a pintar en tiempo real.

---

## 📊 Resultado

La ventana muestra una gráfica con:

- **Línea roja** (eje Y izquierdo, escala lineal): precio del Bitcoin en USD, actualizándose cada segundo.
- **Línea azul** (eje Y derecho, escala científica): hash rate de la red en H/s.
- **Eje X**: tiempo.
- **Ventana deslizante** de hasta 10.000 medidas.

Formato de mensaje publicado en el topic (separado por `;`):

```
1776181986271;75372.0;1.026355407123271E21

```

---

## 🛑 Parar el sistema

En cada terminal, **Ctrl+C** (y pulsa `S` para confirmar si pregunta):

1. Producer
2. Consumer
3. Kafka
4. ZooKeeper


