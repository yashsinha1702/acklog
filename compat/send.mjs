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

const kafka = new Kafka({ clientId: 'send', brokers: address.split(','), logLevel: logLevel.NOTHING, retry: { retries: 0 } })
const admin = kafka.admin()
const producer = kafka.producer()

try {
  await admin.connect()
  await admin.createTopics({ topics: [{ topic, numPartitions: 1 }] }) // does nothing if the topic exists
  await admin.disconnect()

  await producer.connect()
  const [result] = await producer.send({ topic, messages: [{ value: text, partition: 0 }] })
  console.log(`stored in ${topic} at offset ${result.baseOffset}`)
  await producer.disconnect()
} catch (error) {
  console.error(`FAILED ${error.message}`)
  process.exit(1)
}
