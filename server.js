// server.js

const { Kafka } = require("kafkajs");
const { MongoClient } = require("mongodb");

// --- Configuration ---
// Kafka
const KAFKA_BROKERS = ["localhost:9092"];
const KAFKA_TOPIC = "transactions-topic";
const KAFKA_CLIENT_ID = "upi-consumer-server";
const KAFKA_GROUP_ID = "upi-transaction-group";

// MongoDB
const MONGO_URL = "mongodb://localhost:27017";
const MONGO_DB_NAME = "upi_transactions_db";
const UPIS_COLLECTION = "upis";
const TRANSACTIONS_COLLECTION = "transactions";

// --- Main Application Logic ---

async function main() {
  console.log("Starting UPI Transaction Monitor Server...");

  // 1. Connect to MongoDB
  const mongoClient = new MongoClient(MONGO_URL);
  await mongoClient.connect();
  console.log("Successfully connected to MongoDB.");
  const database = mongoClient.db(MONGO_DB_NAME);
  const upisCollection = database.collection(UPIS_COLLECTION);
  const transactionsCollection = database.collection(TRANSACTIONS_COLLECTION);

  // 2. Connect to Kafka as a Consumer
  const kafka = new Kafka({
    clientId: KAFKA_CLIENT_ID,
    brokers: KAFKA_BROKERS,
  });
  const consumer = kafka.consumer({ groupId: KAFKA_GROUP_ID });
  await consumer.connect();
  console.log("Successfully connected to Kafka as a consumer.");
  await consumer.subscribe({ topic: KAFKA_TOPIC, fromBeginning: true });
  console.log(`Subscribed to topic: ${KAFKA_TOPIC}`);

  // 3. Run the Consumer
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      try {
        // Kafka messages are Buffer objects, so we parse them to string, then to JSON
        const transaction = JSON.parse(message.value.toString());
        console.log(
          `\n[${new Date().toLocaleTimeString()}] Received transaction: ${
            transaction.transaction_id
          }`
        );
        console.log(
          `  ${transaction.sender_upi} -> ${transaction.receiver_upi} for ₹${transaction.amount}`
        );

        // 4. Check if the sender or receiver UPI needs to be watched
        const upiToWatch = await upisCollection.findOne({
          $or: [
            { upi_id: transaction.sender_upi },
            { upi_id: transaction.receiver_upi },
          ],
        });

        // 5. If a match is found, save the transaction
        if (upiToWatch) {
          console.log(
            `  ✅ MATCH FOUND! UPI: ${upiToWatch.upi_id}. Saving to database...`
          );
          await transactionsCollection.insertOne(transaction);
          console.log(
            `  ✅ Transaction ${transaction.transaction_id} saved successfully.`
          );
        } else {
          console.log(`  -- No match found. Ignoring this transaction.`);
        }
      } catch (error) {
        console.error("Error processing message:", error);
      }
    },
  });

  // Graceful shutdown
  const errorTypes = ["unhandledRejection", "uncaughtException"];
  const signalTraps = ["SIGTERM", "SIGINT", "SIGUSR2"];

  errorTypes.forEach((type) => {
    process.on(type, async (e) => {
      try {
        console.log(`process.on ${type}`);
        console.error(e);
        await consumer.disconnect();
        process.exit(0);
      } catch (_) {
        process.exit(1);
      }
    });
  });

  signalTraps.forEach((type) => {
    process.once(type, async () => {
      try {
        await consumer.disconnect();
      } finally {
        process.kill(process.pid, type);
      }
    });
  });
}

main().catch((error) => {
  console.error("An unexpected error occurred:", error);
  process.exit(1);
});
