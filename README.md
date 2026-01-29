# End-to-End UPI Transaction Processing with Kafka, Node.js & MongoDB

A simple demo project that simulates UPI transactions. A producer generates transactions and sends them to Kafka. A Node.js server consumes those messages, checks if either sender or receiver UPI matches any UPI IDs stored in MongoDB, and saves matching transactions.

---

## Table of contents

* [Overview](#overview)
* [Prerequisites](#prerequisites)
* [Project setup](#project-setup)
* [MongoDB setup](#mongodb-setup)
* [Kafka setup](#kafka-setup)
* [Code (files)](#code-files)

  * [`producer.js`](#producerjs)
  * [`server.js`](#serverjs)
* [Running the application](#running-the-application)
* [Verify results in MongoDB](#verify-results-in-mongodb)
* [Troubleshooting & tips](#troubleshooting--tips)
* [Next steps / enhancements](#next-steps--enhancements)
* [Author & Contact](#author--contact)
* [License](#license)

---

## Overview

This repository demonstrates a minimal streaming pipeline:

1. `producer.js` creates fake UPI transactions every 3 seconds and publishes them to Kafka (`transactions-topic`).
2. `server.js` consumes messages from Kafka, checks if either the `sender_upi` or `receiver_upi` exists in the `upis` collection in MongoDB, and if yes, stores the full transaction in the `transactions` collection.

This is a local-demo oriented setup (localhost Kafka, local MongoDB). You can adapt connection strings and broker addresses for cloud or deployed environments.

---

## Prerequisites

Make sure the following are installed and accessible from your terminal:

* Node.js & npm

  ```bash
  node -v
  npm -v
  ```
* MongoDB (Community Server — `mongod` / `mongosh`)
* Apache Kafka (requires Zookeeper)

---

## Project setup

```bash
mkdir upi-transaction-monitor
cd upi-transaction-monitor

npm init -y
npm install kafkajs mongodb @faker-js/faker
```

---

## MongoDB setup

```js
use upi_transactions_db

db.upis.insertOne({ upi_id: "user-to-watch@bank" })

db.upis.find().pretty()
```

Collections used:

* `upis` – UPI IDs to monitor
* `transactions` – matching transactions stored by the consumer

---

## Kafka setup

### Start Zookeeper

```bash
# Mac / Linux
bin/zookeeper-server-start.sh config/zookeeper.properties

# Windows
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
```

### Start Kafka broker

```bash
# Mac / Linux
bin/kafka-server-start.sh config/server.properties

# Windows
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

### Create Kafka topic

```bash
# Mac / Linux
bin/kafka-topics.sh --create --topic transactions-topic --bootstrap-server localhost:9092

# Windows
.\bin\windows\kafka-topics.bat --create --topic transactions-topic --bootstrap-server localhost:9092
```

---

## Code files

### `producer.js`

Generates fake UPI transactions every 3 seconds and sends them to Kafka.

### `server.js`

Consumes Kafka messages, checks watched UPI IDs from MongoDB, and stores matching transactions.

*(Use the exact code as provided in the project description.)*

---

## Running the application

### Start the consumer (server)

```bash
node server.js
```

### Start the producer

```bash
node producer.js
```

You will see:

* Continuous transaction production in the producer terminal
* Real-time consumption and filtering in the server terminal
* Matching transactions stored in MongoDB

---

## Verify results in MongoDB

```js
use upi_transactions_db
db.transactions.find().pretty()
```

You should see only transactions involving monitored UPI IDs.

---

## Troubleshooting & tips

* Ensure Zookeeper starts **before** Kafka
* Verify Kafka broker is running on `localhost:9092`
* Ensure MongoDB is running locally
* Add a unique index on `transaction_id` to avoid duplicates:

  ```js
  db.transactions.createIndex({ transaction_id: 1 }, { unique: true })
  ```

---

## Author & Contact

**Created by:** Mokshith Balidi
**Contact:** [mokshithbalidi@gmail.com](mailto:mokshithbalidi@gmail.com)

---

## License

This project is intended for educational and learning purposes.
Feel free to use, modify, and extend it.

---
