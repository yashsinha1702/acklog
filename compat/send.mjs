// Sends one message to a topic with kafkajs. The topic is created if it does
// not exist yet.
//
//   node send.mjs orders "hello there"
//   node send.mjs orders "hello there" 127.0.0.1:9093     another address, or several with commas in between
//
// Run "python watch.py orders" in another terminal to see the message arrive.
import { Kafka, logLevel } from 'kafkajs'

const [topic, text, address = '127.0.0.1:9092'] = process.argv.slice(2)
if (!topic || !text) {
  console.error('usage: node send.mjs <topic> <message> [address]')
  process.exit(1)
}

// If the leader goes away just now, the client tries again. The producer numbers what
// it sends, so a message that is sent twice is stored once.
const kafka = new Kafka({ clientId: 'send', brokers: address.split(','), logLevel: logLevel.NOTHING, retry: { retries: 4 } })
const admin = kafka.admin()
const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 })

// Creates the topic, or does nothing if it exists. If the broker hangs up while it does
// that, kafkajs does not try again by itself.
async function createTopic(tries = 5) {
  try {
    await admin.createTopics({ topics: [{ topic, numPartitions: 1 }] })
  } catch (error) {
    if (error.name !== 'KafkaJSConnectionClosedError' || tries === 1) throw error
    await new Promise(resolve => setTimeout(resolve, 500))
    await createTopic(tries - 1)
  }
}

try {
  await admin.connect()
  await createTopic()
  await admin.disconnect()

  await producer.connect()
  const [result] = await producer.send({ topic, messages: [{ value: text, partition: 0 }] })
  console.log(`stored in ${topic} at offset ${result.baseOffset}`)
  await producer.disconnect()
} catch (error) {
  console.error(`FAILED ${error.message}`)
  process.exit(1)
}
