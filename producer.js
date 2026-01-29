// producer.js

const { Kafka } = require("kafkajs");
const { faker } = require("@faker-js/faker");

// Kafka client configuration
const kafka = new Kafka({
  clientId: "upi-producer",
  brokers: ["localhost:9092"], // Your Kafka broker address
});

const producer = kafka.producer();
const topic = "transactions-topic";

// A list of sample UPIs to use for generating transactions
const sampleUpiIds = [
  "john.doe@bank",
  "6300283558@okicici",
  "8374829630@okhdfc",
  "7893798412@okicici",
  "9121329551@oksbi",
  "jane.smith@okhdfc",
  "test.user@paytm",
  "user-to-watch@bank", // This is the one we put in our DB!
  "random.person@sbi",
  "another.user@icici",
];

// Function to generate a random transaction
const createRandomTransaction = () => {
  const senderUpi = faker.helpers.arrayElement(sampleUpiIds);
  let receiverUpi = faker.helpers.arrayElement(sampleUpiIds);

  // Ensure sender and receiver are not the same
  while (senderUpi === receiverUpi) {
    receiverUpi = faker.helpers.arrayElement(sampleUpiIds);
  }

  const transaction = {
    sender_upi: senderUpi,
    receiver_upi: receiverUpi,
    amount: parseFloat(faker.finance.amount(10, 5000, 2)),
    timestamp: new Date().toISOString(),
    sender_name: faker.person.fullName(),
    receiver_name: faker.person.fullName(),
    transaction_id: faker.string.uuid(),
  };
  return transaction;
};

const runProducer = async () => {
  await producer.connect();
  console.log("Producer connected successfully.");

  // Send a new transaction every 3 seconds
  setInterval(async () => {
    try {
      const transaction = createRandomTransaction();

      // The message must be a string, so we stringify our JSON object
      const message = {
        value: JSON.stringify(transaction),
      };

      await producer.send({
        topic: topic,
        messages: [message],
      });

      console.log("Sent transaction:", transaction.transaction_id);

      // We specifically log if the transaction involves our watched UPI
      if (
        transaction.sender_upi === "user-to-watch@bank" ||
        transaction.receiver_upi === "user-to-watch@bank"
      ) {
        console.log(">>> Produced a transaction involving the watched UPI!");
      }
    } catch (error) {
      console.error("Error producing message:", error);
    }
  }, 3000); // 3000 milliseconds = 3 seconds
};

runProducer().catch(console.error);
